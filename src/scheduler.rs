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
            // A timeout is a dispatch failure like any other: fall
            // through so the `At` unmark below still runs.
            .unwrap_or(Err(TaskrsError::SendTimeout(timeout))),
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
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;
    use crate::{JsonSerializer, ScheduleSource, TaskEngine, Trigger, message::TaskrsMessage};

    type Events = Arc<Mutex<Vec<String>>>;

    fn events() -> Events {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn record(events: &Events, event: impl Into<String>) {
        events.lock().unwrap().push(event.into());
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PreSendBehavior {
        Ok,
        Cancelled,
        Error,
    }

    #[derive(Clone)]
    struct FakeSource {
        name: &'static str,
        schedules: Arc<Mutex<Vec<ScheduledTask>>>,
        get_error: Arc<AtomicBool>,
        startup_error: bool,
        shutdown_error: bool,
        pre_send: PreSendBehavior,
        post_send_error: bool,
        events: Events,
    }

    impl Default for FakeSource {
        fn default() -> Self {
            Self {
                name: "source",
                schedules: Arc::new(Mutex::new(Vec::new())),
                get_error: Arc::new(AtomicBool::new(false)),
                startup_error: false,
                shutdown_error: false,
                pre_send: PreSendBehavior::Ok,
                post_send_error: false,
                events: events(),
            }
        }
    }

    impl FakeSource {
        fn with_schedules(mut self, schedules: Vec<ScheduledTask>) -> Self {
            self.schedules = Arc::new(Mutex::new(schedules));
            self
        }

        fn with_pre_send_cancelled(mut self) -> Self {
            self.pre_send = PreSendBehavior::Cancelled;
            self
        }

        fn with_pre_send_error(mut self) -> Self {
            self.pre_send = PreSendBehavior::Error;
            self
        }

        fn with_post_send_error(mut self) -> Self {
            self.post_send_error = true;
            self
        }
    }

    impl ScheduleSource for FakeSource {
        fn startup(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>>
        {
            let events = self.events.clone();
            let name = self.name;
            let error = self.startup_error;
            Box::pin(async move {
                record(&events, format!("{name}:startup"));
                if error {
                    Err(TaskrsError::Channel(format!("{name} startup failed")))
                } else {
                    Ok(())
                }
            })
        }

        fn shutdown(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>>
        {
            let events = self.events.clone();
            let name = self.name;
            let error = self.shutdown_error;
            Box::pin(async move {
                record(&events, format!("{name}:shutdown"));
                if error {
                    Err(TaskrsError::Channel(format!("{name} shutdown failed")))
                } else {
                    Ok(())
                }
            })
        }

        fn get_schedules(
            &self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>,
        > {
            let schedules = self.schedules.clone();
            let get_error = self.get_error.clone();
            Box::pin(async move {
                if get_error.load(Ordering::SeqCst) {
                    return Err(TaskrsError::Channel("fake source down".to_owned()));
                }
                Ok(schedules.lock().unwrap().clone())
            })
        }

        fn pre_send(
            &self,
            task: &ScheduledTask,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>>
        {
            let _ = task;
            let events = self.events.clone();
            let name = self.name;
            let behavior = self.pre_send;
            Box::pin(async move {
                record(&events, format!("{name}:pre_send"));
                match behavior {
                    PreSendBehavior::Ok => Ok(()),
                    PreSendBehavior::Cancelled => Err(TaskrsError::ScheduleCancelled),
                    PreSendBehavior::Error => {
                        Err(TaskrsError::InvalidSchedule("pre_send refused".to_owned()))
                    }
                }
            })
        }

        fn post_send(
            &self,
            task: &ScheduledTask,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>>
        {
            let _ = task;
            let events = self.events.clone();
            let name = self.name;
            let error = self.post_send_error;
            Box::pin(async move {
                record(&events, format!("{name}:post_send"));
                if error {
                    Err(TaskrsError::Channel("post_send failed".to_owned()))
                } else {
                    Ok(())
                }
            })
        }
    }

    #[derive(Clone, Default)]
    struct FakeEngine {
        sent: Arc<Mutex<Vec<TaskrsMessage<serde_json::Value>>>>,
        attempts: Arc<Mutex<usize>>,
        fail_first: usize,
        delay: Duration,
        events: Events,
    }

    impl FakeEngine {
        fn attempt_count(&self) -> usize {
            *self.attempts.lock().unwrap()
        }
    }

    impl TaskEngine for FakeEngine {
        type Serializer = JsonSerializer;

        fn startup(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
            let events = self.events.clone();
            async move {
                record(&events, "engine:startup");
                Ok(())
            }
        }

        fn shutdown(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
            let events = self.events.clone();
            async move {
                record(&events, "engine:shutdown");
                Ok(())
            }
        }

        async fn send_inner<Payload: serde::Serialize>(
            &self,
            msg: TaskrsMessage<Payload>,
        ) -> TaskrsResult<()> {
            {
                let mut attempts = self.attempts.lock().unwrap();
                *attempts += 1;
                if *attempts <= self.fail_first {
                    return Err(TaskrsError::Channel("fake send failed".to_owned()));
                }
            }
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.sent.lock().unwrap().push(TaskrsMessage {
                task_id: msg.task_id,
                task_name: msg.task_name,
                payload: serde_json::to_value(msg.payload)?,
            });
            Ok(())
        }

        async fn listen<C, S>(
            self,
            _registry: crate::TaskRegistry<C>,
            _store: S,
        ) -> TaskrsResult<()>
        where
            C: Clone + Send + Sync + 'static,
            S: crate::ResultStore + Clone + Send + Sync + 'static,
        {
            std::future::pending::<TaskrsResult<()>>().await
        }
    }

    fn at_past_schedule() -> ScheduledTask {
        ScheduledTask {
            schedule_id: uuid::Uuid::new_v4(),
            task_name: "test.task".to_owned(),
            trigger: Trigger::At(Utc::now() - chrono::Duration::seconds(1)),
            payload: serde_json::json!({"value": 42}),
        }
    }

    fn scheduler_with(engine: FakeEngine, sources: Vec<FakeSource>) -> Scheduler<FakeEngine> {
        Scheduler::new(
            engine,
            sources
                .into_iter()
                .map(|s| Arc::new(s) as Arc<dyn ScheduleSource>)
                .collect(),
        )
    }

    /// Spawn `run`, wait until `cond` holds or `timeout` elapses,
    /// then abort. Returns whether the condition was met.
    async fn run_until<F>(
        scheduler: Scheduler<FakeEngine>,
        update_interval: Option<Duration>,
        loop_interval: Option<Duration>,
        skip_first_run: bool,
        send_timeout: Option<Duration>,
        timeout: Duration,
        mut cond: F,
    ) -> bool
    where
        F: FnMut() -> bool,
    {
        // tracing macros only evaluate their field expressions when
        // a subscriber is installed; without one, the log branches
        // (pre_send cancelled, post_send error, ...) look uncovered.
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_writer(std::io::sink)
                .try_init();
        });
        let handle = tokio::spawn(async move {
            let _ = scheduler
                .run(update_interval, loop_interval, skip_first_run, send_timeout)
                .await;
        });
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if cond() {
                handle.abort();
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        handle.abort();
        false
    }

    #[tokio::test]
    async fn startup_rolls_back_started_sources_on_failure() {
        let events = events();
        let first = FakeSource {
            name: "first",
            events: events.clone(),
            ..Default::default()
        };
        let second = FakeSource {
            name: "second",
            startup_error: true,
            events: events.clone(),
            ..Default::default()
        };
        let mut scheduler = scheduler_with(FakeEngine::default(), vec![first, second]);
        assert!(scheduler.startup().await.is_err());
        assert_eq!(
            *events.lock().unwrap(),
            vec!["first:startup", "second:startup", "first:shutdown"]
        );
    }

    #[tokio::test]
    async fn startup_starts_sources_then_engine() {
        let events = events();
        let mut scheduler = scheduler_with(
            FakeEngine {
                events: events.clone(),
                ..Default::default()
            },
            vec![
                FakeSource {
                    name: "first",
                    events: events.clone(),
                    ..Default::default()
                },
                FakeSource {
                    name: "second",
                    events: events.clone(),
                    ..Default::default()
                },
            ],
        );
        scheduler.startup().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["first:startup", "second:startup", "engine:startup"]
        );
    }

    #[tokio::test]
    async fn shutdown_runs_engine_then_sources_in_reverse() {
        let events = events();
        let mut scheduler = scheduler_with(
            FakeEngine {
                events: events.clone(),
                ..Default::default()
            },
            vec![
                FakeSource {
                    name: "first",
                    events: events.clone(),
                    ..Default::default()
                },
                FakeSource {
                    name: "second",
                    events: events.clone(),
                    ..Default::default()
                },
            ],
        );
        scheduler.startup().await.unwrap();
        events.lock().unwrap().clear();
        scheduler.shutdown().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["engine:shutdown", "second:shutdown", "first:shutdown"]
        );
    }

    #[tokio::test]
    async fn shutdown_stops_at_first_source_failure() {
        let events = events();
        let mut scheduler = scheduler_with(
            FakeEngine {
                events: events.clone(),
                ..Default::default()
            },
            vec![
                FakeSource {
                    name: "first",
                    events: events.clone(),
                    ..Default::default()
                },
                FakeSource {
                    name: "second",
                    shutdown_error: true,
                    events: events.clone(),
                    ..Default::default()
                },
            ],
        );
        scheduler.startup().await.unwrap();
        events.lock().unwrap().clear();
        assert!(scheduler.shutdown().await.is_err());
        // Engine ran, reverse-order second source failed, first never shut down.
        assert_eq!(
            *events.lock().unwrap(),
            vec!["engine:shutdown", "second:shutdown"]
        );
    }

    #[tokio::test]
    async fn run_sends_interval_schedule_repeatedly() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![ScheduledTask {
                schedule_id: uuid::Uuid::new_v4(),
                task_name: "test.task".to_owned(),
                trigger: Trigger::Interval(chrono::Duration::seconds(1)),
                payload: serde_json::json!({}),
            }])],
        );
        assert!(
            run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(4),
                || probe.attempt_count() >= 2,
            )
            .await,
            "interval schedule should fire at least twice"
        );
    }

    #[tokio::test]
    async fn run_cron_fires_immediately_without_skip_first_run() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![cron_task("0 * * * * *")])],
        );
        assert!(
            run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(2),
                || probe.attempt_count() >= 1,
            )
            .await
        );
    }

    #[tokio::test]
    async fn run_skip_first_run_suppresses_cron_in_current_minute() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![cron_task("0 * * * * *")])],
        );
        assert!(
            !run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                true,
                None,
                Duration::from_millis(400),
                || probe.attempt_count() >= 1,
            )
            .await,
            "skip_first_run must suppress the current minute's firing"
        );
    }

    #[tokio::test]
    async fn run_refresh_picks_up_later_added_schedule() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let fake_source = FakeSource::default();
        let schedule_list = fake_source.schedules.clone();
        let scheduler = scheduler_with(engine, vec![fake_source]);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            schedule_list.lock().unwrap().push(at_past_schedule());
        });
        assert!(
            run_until(
                scheduler,
                Some(Duration::from_millis(50)),
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(3),
                || probe.attempt_count() >= 1,
            )
            .await,
            "schedule added after startup must be picked up on refresh"
        );
    }

    #[tokio::test]
    async fn run_survives_get_schedules_errors() {
        let fake_source = FakeSource::default();
        fake_source.get_error.store(true, Ordering::SeqCst);
        let schedule_list = fake_source.schedules.clone();
        let get_error = fake_source.get_error.clone();
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(engine, vec![fake_source]);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            get_error.store(false, Ordering::SeqCst);
            schedule_list.lock().unwrap().push(at_past_schedule());
        });
        assert!(
            run_until(
                scheduler,
                Some(Duration::from_millis(50)),
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(3),
                || probe.attempt_count() >= 1,
            )
            .await,
            "loop must keep running after get_schedules errors"
        );
    }

    #[tokio::test]
    async fn run_pre_send_cancelled_skips_the_send() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![
                FakeSource::default()
                    .with_schedules(vec![at_past_schedule()])
                    .with_pre_send_cancelled(),
            ],
        );
        assert!(
            !run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_millis(300),
                || probe.attempt_count() >= 1,
            )
            .await
        );
    }

    #[tokio::test]
    async fn run_pre_send_error_skips_the_send() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![
                FakeSource::default()
                    .with_schedules(vec![at_past_schedule()])
                    .with_pre_send_error(),
            ],
        );
        assert!(
            !run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_millis(300),
                || probe.attempt_count() >= 1,
            )
            .await
        );
    }

    #[tokio::test]
    async fn run_post_send_error_does_not_resend_a_one_shot() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![
                FakeSource::default()
                    .with_schedules(vec![at_past_schedule()])
                    .with_post_send_error(),
            ],
        );
        assert!(
            run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(2),
                || probe.attempt_count() >= 1,
            )
            .await
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(probe.attempt_count(), 1, "one-shot must not be resent");
    }

    #[tokio::test]
    async fn run_send_timeout_retries_a_one_shot() {
        let engine = FakeEngine {
            delay: Duration::from_millis(200),
            ..Default::default()
        };
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![at_past_schedule()])],
        );
        assert!(
            run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                Some(Duration::from_millis(30)),
                Duration::from_secs(2),
                || probe.attempt_count() >= 3,
            )
            .await,
            "timed-out sends must unmark the one-shot so the next tick retries"
        );
        assert!(probe.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn run_failed_send_retries_a_one_shot_until_it_succeeds() {
        let engine = FakeEngine {
            fail_first: 2,
            ..Default::default()
        };
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![at_past_schedule()])],
        );
        assert!(
            run_until(
                scheduler,
                None,
                Some(Duration::from_millis(20)),
                false,
                None,
                Duration::from_secs(2),
                || probe.attempt_count() >= 3 && !probe.sent.lock().unwrap().is_empty(),
            )
            .await
        );
    }

    #[tokio::test]
    async fn run_with_default_intervals_sends_a_past_one_shot() {
        let engine = FakeEngine::default();
        let probe = engine.clone();
        let scheduler = scheduler_with(
            engine,
            vec![FakeSource::default().with_schedules(vec![at_past_schedule()])],
        );
        assert!(
            run_until(
                scheduler,
                None,
                None,
                false,
                None,
                Duration::from_secs(2),
                || probe.attempt_count() >= 1,
            )
            .await
        );
    }

    #[test]
    fn cron_ready_boundaries() {
        let at = |h: u32, m: u32, s: u32| Utc.with_ymd_and_hms(2026, 1, 1, h, m, s).unwrap();
        // Sec 0, min 30, every hour.
        assert!(!cron_ready("0 30 * * * *", at(12, 29, 59), None));
        assert!(cron_ready("0 30 * * * *", at(12, 30, 0), None));
        // Already fired at 12:30:00: next occurrence is 13:30.
        assert!(!cron_ready(
            "0 30 * * * *",
            at(12, 30, 30),
            Some(at(12, 30, 0))
        ));
        assert!(cron_ready(
            "0 30 * * * *",
            at(13, 30, 0),
            Some(at(12, 30, 0))
        ));
        assert!(!cron_ready("garbage", at(12, 30, 0), None));
    }

    #[test]
    fn interval_ready_boundaries() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 12, 0, 0).unwrap();
        let interval = chrono::Duration::seconds(60);
        assert!(interval_ready(interval, now, None));
        assert!(!interval_ready(
            interval,
            now,
            Some(now - chrono::Duration::seconds(59))
        ));
        assert!(interval_ready(
            interval,
            now,
            Some(now - chrono::Duration::seconds(60))
        ));
        assert!(!interval_ready(
            interval,
            now,
            Some(now + chrono::Duration::seconds(10))
        ));
    }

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
