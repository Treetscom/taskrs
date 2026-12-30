use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, TimeZone, Utc};
use futures_util::future::join_all;

use crate::{
    ScheduleSource, ScheduledTask, TaskEngine, TaskrsError, TaskrsResult, Trigger,
    message::TaskrsMessage,
};

/// Queries schedule sources and sends due tasks through an engine.
///
/// Runs forever when [`run`](Self::run) is called; abort the task
/// running it to stop.
pub struct Scheduler<E: TaskEngine> {
    engine: E,
    sources: Vec<Arc<dyn ScheduleSource>>,
}

impl<E: TaskEngine> Scheduler<E> {
    #[must_use]
    pub fn new(engine: E, sources: Vec<Arc<dyn ScheduleSource>>) -> Self {
        Self { engine, sources }
    }

    /// Start all sources, then the engine. On failure, already
    /// started sources are shut down in reverse order.
    pub async fn startup(&mut self) -> TaskrsResult<()> {
        let mut started: Vec<Arc<dyn ScheduleSource>> = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            if let Err(e) = source.startup().await {
                for started_source in started.iter().rev() {
                    let _ = started_source.shutdown().await;
                }
                return Err(e);
            }
            started.push(source.clone());
        }
        self.engine.startup().await
    }

    /// Shut down the engine, then all sources in reverse order.
    pub async fn shutdown(&mut self) -> TaskrsResult<()> {
        self.engine.shutdown().await?;
        for source in self.sources.iter().rev() {
            source.shutdown().await?;
        }
        Ok(())
    }

    /// Run the scheduling loop until the task is aborted.
    ///
    /// `update_interval` (default 1 minute) controls how often
    /// sources are re-queried; `loop_interval` (default 1 second)
    /// controls how often ready schedules are checked.
    /// `skip_first_run` suppresses cron schedules that are due in
    /// the current minute at startup. `send_timeout` bounds each
    /// individual send.
    pub async fn run(
        self,
        update_interval: Option<Duration>,
        loop_interval: Option<Duration>,
        skip_first_run: bool,
        send_timeout: Option<Duration>,
    ) -> TaskrsResult<()>
    where
        E: Send + Sync,
    {
        let update_interval = update_interval.unwrap_or(Duration::from_secs(60));
        let loop_interval = loop_interval.unwrap_or(Duration::from_secs(1));

        let mut updated_at = tokio::time::Instant::now();
        let mut cron_last_run: HashMap<uuid::Uuid, DateTime<Utc>> = HashMap::new();
        let mut interval_last_run: HashMap<uuid::Uuid, DateTime<Utc>> = HashMap::new();
        let mut time_sent: HashSet<uuid::Uuid> = HashSet::new();

        let mut scheduled = self.refresh_schedules().await;
        if skip_first_run {
            let now = Utc.timestamp_opt(Utc::now().timestamp(), 0).unwrap();
            for task_list in &scheduled {
                for task in task_list {
                    if matches!(task.trigger, Trigger::Cron(_)) {
                        cron_last_run.insert(task.schedule_id, now);
                    }
                }
            }
        }

        loop {
            let tick_started = tokio::time::Instant::now();
            let now = Utc::now();

            if tick_started.duration_since(updated_at) >= update_interval {
                scheduled = self.refresh_schedules().await;
                updated_at = tick_started;
                let ids: HashSet<uuid::Uuid> = scheduled
                    .iter()
                    .flat_map(|list| list.iter().map(|t| t.schedule_id))
                    .collect();
                cron_last_run.retain(|id, _| ids.contains(id));
                interval_last_run.retain(|id, _| ids.contains(id));
                time_sent.retain(|id| ids.contains(id));
            }

            // Sends are awaited sequentially: a publish is fast, and
            // this keeps the loop free of Send/Sync requirements on
            // the engine.
            for (source_idx, task_list) in scheduled.iter().enumerate() {
                for task in task_list {
                    if !is_ready(
                        task,
                        now,
                        &mut cron_last_run,
                        &mut interval_last_run,
                        &mut time_sent,
                    ) {
                        continue;
                    }
                    if let Err(e) = send_one(
                        self.sources[source_idx].as_ref(),
                        &self.engine,
                        task,
                        send_timeout,
                        &mut time_sent,
                    )
                    .await
                    {
                        tracing::error!(
                            schedule_id = %task.schedule_id,
                            task = %task.task_name,
                            error = %e,
                            "failed to send scheduled task"
                        );
                    }
                }
            }

            if let Some(delay) = loop_interval.checked_sub(tick_started.elapsed()) {
                tokio::time::sleep(delay).await;
            }
        }
    }

    async fn refresh_schedules(&self) -> Vec<Vec<ScheduledTask>>
    where
        E: Send + Sync,
    {
        join_all(self.sources.iter().map(|source| async move {
            match source.get_schedules().await {
                Ok(schedules) => schedules,
                Err(e) => {
                    tracing::error!(error = %e, "cannot get schedules from source");
                    Vec::new()
                }
            }
        }))
        .await
    }
}

/// Send a single schedule: `pre_send`, dispatch, `post_send`.
/// On dispatch failure a one-shot (`At`) schedule is unmarked so
/// the next tick retries it.
async fn send_one<E: TaskEngine + Send + Sync>(
    source: &dyn ScheduleSource,
    engine: &E,
    task: &ScheduledTask,
    send_timeout: Option<Duration>,
    time_sent: &mut HashSet<uuid::Uuid>,
) -> TaskrsResult<()> {
    let result = match send_timeout {
        Some(timeout) => tokio::time::timeout(timeout, dispatch(source, engine, task))
            .await
            .map_err(|_| TaskrsError::SendTimeout(timeout))?,
        None => dispatch(source, engine, task).await,
    };
    if result.is_err() && matches!(task.trigger, Trigger::At(_)) {
        time_sent.remove(&task.schedule_id);
    }
    result
}

async fn dispatch<E: TaskEngine + Send + Sync>(
    source: &dyn ScheduleSource,
    engine: &E,
    task: &ScheduledTask,
) -> TaskrsResult<()> {
    if let Err(e) = source.pre_send(task).await {
        if matches!(e, TaskrsError::ScheduleCancelled) {
            tracing::info!(
                schedule_id = %task.schedule_id,
                task = %task.task_name,
                "scheduled task cancelled by pre_send"
            );
            return Ok(());
        }
        return Err(e);
    }
    engine
        .send_inner(TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: task.task_name.clone(),
            payload: task.payload.clone(),
        })
        .await?;
    if let Err(e) = source.post_send(task).await {
        tracing::error!(
            schedule_id = %task.schedule_id,
            task = %task.task_name,
            error = %e,
            "post_send failed after task was sent"
        );
    }
    Ok(())
}

/// Evaluate whether `task` is due at `now`, marking last-run state
/// when it is. A failed one-shot send unmarks `time_sent` so the
/// next tick retries it.
fn is_ready(
    task: &ScheduledTask,
    now: DateTime<Utc>,
    cron_last_run: &mut HashMap<uuid::Uuid, DateTime<Utc>>,
    interval_last_run: &mut HashMap<uuid::Uuid, DateTime<Utc>>,
    time_sent: &mut HashSet<uuid::Uuid>,
) -> bool {
    match &task.trigger {
        Trigger::Cron(expr) => {
            let ready = cron_ready(expr, now, cron_last_run.get(&task.schedule_id).copied());
            if ready {
                cron_last_run.insert(task.schedule_id, now);
            }
            ready
        }
        Trigger::Interval(interval) => {
            let ready = interval_ready(
                *interval,
                now,
                interval_last_run.get(&task.schedule_id).copied(),
            );
            if ready {
                interval_last_run.insert(task.schedule_id, now);
            }
            ready
        }
        Trigger::At(at) => {
            let ready = at <= &now && !time_sent.contains(&task.schedule_id);
            if ready {
                time_sent.insert(task.schedule_id);
            }
            ready
        }
    }
}

fn cron_ready(expr: &str, now: DateTime<Utc>, last_run: Option<DateTime<Utc>>) -> bool {
    let Ok(schedule) = cron::Schedule::from_str(expr) else {
        tracing::warn!(cron = %expr, "invalid cron expression");
        return false;
    };
    // First sight: look back one minute so a schedule due in the
    // current minute still fires. After firing, `last_run` is the
    // fire time, so the next occurrence is strictly after it.
    let base = last_run.unwrap_or_else(|| now - chrono::Duration::minutes(1));
    schedule.after(&base).next().is_some_and(|next| next <= now)
}

fn interval_ready(
    interval: chrono::Duration,
    now: DateTime<Utc>,
    last_run: Option<DateTime<Utc>>,
) -> bool {
    last_run.is_none_or(|last| now - last >= interval)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Trigger;

    fn cron_task(expr: &str) -> ScheduledTask {
        ScheduledTask {
            schedule_id: uuid::Uuid::new_v4(),
            task_name: "test.task".to_owned(),
            trigger: Trigger::Cron(expr.to_owned()),
            payload: serde_json::json!({}),
        }
    }

    #[test]
    fn cron_fires_once_per_minute_boundary() {
        let task = cron_task("0 * * * * *");
        let mut cron_last_run = HashMap::new();
        let mut interval_last_run = HashMap::new();
        let mut time_sent: HashSet<uuid::Uuid> = HashSet::new();

        let first = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 30).unwrap();
        assert!(is_ready(
            &task,
            first,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        // Same minute: not again.
        let second = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 45).unwrap();
        assert!(!is_ready(
            &task,
            second,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        // Next minute: fires again.
        let third = Utc.with_ymd_and_hms(2026, 1, 1, 12, 1, 5).unwrap();
        assert!(is_ready(
            &task,
            third,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
    }

    #[test]
    fn cron_invalid_expression_is_never_ready() {
        let task = cron_task("not a cron");
        let mut cron_last_run = HashMap::new();
        let mut interval_last_run = HashMap::new();
        let mut time_sent: HashSet<uuid::Uuid> = HashSet::new();
        let now = Utc::now();
        assert!(!is_ready(
            &task,
            now,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
    }

    #[test]
    fn interval_fires_first_then_after_elapsed() {
        let task = ScheduledTask {
            schedule_id: uuid::Uuid::new_v4(),
            task_name: "test.task".to_owned(),
            trigger: Trigger::Interval(chrono::Duration::seconds(60)),
            payload: serde_json::json!({}),
        };
        let mut cron_last_run = HashMap::new();
        let mut interval_last_run = HashMap::new();
        let mut time_sent: HashSet<uuid::Uuid> = HashSet::new();

        let first = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
        assert!(is_ready(
            &task,
            first,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        assert!(!is_ready(
            &task,
            first + chrono::Duration::seconds(30),
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        assert!(is_ready(
            &task,
            first + chrono::Duration::seconds(61),
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
    }

    #[test]
    fn time_fires_once() {
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
        let task = ScheduledTask {
            schedule_id: uuid::Uuid::new_v4(),
            task_name: "test.task".to_owned(),
            trigger: Trigger::At(at),
            payload: serde_json::json!({}),
        };
        let mut cron_last_run = HashMap::new();
        let mut interval_last_run = HashMap::new();
        let mut time_sent: HashSet<uuid::Uuid> = HashSet::new();

        assert!(!is_ready(
            &task,
            at - chrono::Duration::seconds(1),
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        assert!(is_ready(
            &task,
            at,
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
        assert!(!is_ready(
            &task,
            at + chrono::Duration::seconds(5),
            &mut cron_last_run,
            &mut interval_last_run,
            &mut time_sent
        ));
    }
}
