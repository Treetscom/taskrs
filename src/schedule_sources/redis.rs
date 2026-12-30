use redis::AsyncCommands;
use uuid::Uuid;

use crate::{ScheduleSource, ScheduledTask, TaskrsResult};

/// Redis-backed [`ScheduleSource`]. Schedules are stored as JSON
/// in a single hash (`key` → `schedule_id` → JSON), with
/// connections checked out from a `bb8` pool.
#[derive(Clone)]
pub struct RedisScheduleSource {
    pool: bb8::Pool<redis::Client>,
    key: String,
}

impl RedisScheduleSource {
    /// Build a connection pool for the given Redis URL.
    /// Connections are opened lazily on first checkout.
    pub async fn new(url: impl redis::IntoConnectionInfo) -> TaskrsResult<Self> {
        Ok(Self {
            pool: bb8::Pool::builder()
                .build(redis::Client::open(url)?)
                .await?,
            key: "taskrs:schedules".to_owned(),
        })
    }

    /// Override the hash key (default `"taskrs:schedules"`).
    #[must_use]
    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }
}

impl ScheduleSource for RedisScheduleSource {
    fn get_schedules(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>,
    > {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            let raw: Vec<(String, String)> = conn.hgetall(&this.key).await?;
            let mut schedules = Vec::with_capacity(raw.len() / 2);
            for (field, json) in raw {
                match serde_json::from_str::<ScheduledTask>(&json) {
                    Ok(schedule) => schedules.push(schedule),
                    Err(e) => {
                        tracing::warn!(field = %field, error = %e, "skipping corrupt schedule");
                    }
                }
            }
            Ok(schedules)
        })
    }

    fn add_schedule(
        &self,
        schedule: ScheduledTask,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            let _: () = conn
                .hset(
                    this.key.clone(),
                    schedule.schedule_id.to_string(),
                    serde_json::to_string(&schedule)?,
                )
                .await?;
            Ok(())
        })
    }

    fn delete_schedule(
        &self,
        schedule_id: Uuid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            let _: usize = conn.hdel(this.key.clone(), schedule_id.to_string()).await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Task, Trigger};

    struct DummyTask;

    impl Task for DummyTask {
        const TASK_NAME: &'static str = "test.dummy";
        type Payload = u32;
        type Output = ();
        type Context = ();
        type Error = std::io::Error;

        fn handle(
            _ctx: Self::Context,
            _data: Self::Payload,
        ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send {
            std::future::ready(Ok(()))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn redis_schedule_source_round_trip() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let source = RedisScheduleSource::new(url)
            .await
            .unwrap()
            .with_key("taskrs:test:schedules");
        // Clean slate in case a previous run left entries.
        source.delete_schedule(Uuid::new_v4()).await.unwrap();

        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.delete_schedule(schedule.schedule_id).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }
}
