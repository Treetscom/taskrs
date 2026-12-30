use std::sync::Arc;

use uuid::Uuid;

use crate::{ScheduleSource, ScheduledTask, TaskrsResult};

/// In-process [`ScheduleSource`] backed by a list of schedules.
/// Supports adding and deleting schedules.
#[derive(Debug, Default, Clone)]
pub struct InMemoryScheduleSource {
    schedules: Arc<tokio::sync::RwLock<Vec<ScheduledTask>>>,
}

impl InMemoryScheduleSource {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_schedules(schedules: Vec<ScheduledTask>) -> Self {
        Self {
            schedules: Arc::new(tokio::sync::RwLock::new(schedules)),
        }
    }
}

impl ScheduleSource for InMemoryScheduleSource {
    fn get_schedules(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>,
    > {
        let this = self;
        Box::pin(async move { Ok(this.schedules.read().await.clone()) })
    }

    fn add_schedule(
        &self,
        schedule: ScheduledTask,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            let mut schedules = this.schedules.write().await;
            // Replace an existing schedule with the same id.
            schedules.retain(|s| s.schedule_id != schedule.schedule_id);
            schedules.push(schedule);
            drop(schedules);
            Ok(())
        })
    }

    fn delete_schedule(
        &self,
        schedule_id: Uuid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            this.schedules
                .write()
                .await
                .retain(|s| s.schedule_id != schedule_id);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Task, Trigger};

    struct DummyTask;

    #[allow(clippy::unused_async_trait_impl)]
    impl Task for DummyTask {
        const TASK_NAME: &'static str = "test.dummy";
        type Payload = u32;
        type Output = ();
        type Context = ();
        type Error = std::io::Error;

        async fn handle(
            _ctx: Self::Context,
            _data: Self::Payload,
        ) -> Result<Self::Output, Self::Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn add_get_and_delete_schedule() {
        let source = InMemoryScheduleSource::new();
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

    #[tokio::test]
    async fn with_schedules_starts_prepopulated() {
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Cron("0 * * * * *".to_owned()), 1).unwrap();
        let source = InMemoryScheduleSource::with_schedules(vec![schedule.clone()]);
        assert_eq!(source.get_schedules().await.unwrap(), vec![schedule]);
    }

    #[tokio::test]
    async fn empty_source_has_no_schedules_and_default_hooks_succeed() {
        let source = InMemoryScheduleSource::new();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
        source.startup().await.unwrap();
        source.shutdown().await.unwrap();
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.pre_send(&schedule).await.unwrap();
        source.post_send(&schedule).await.unwrap();
    }

    #[tokio::test]
    async fn re_adding_same_id_replaces_instead_of_duplicating() {
        let source = InMemoryScheduleSource::new();
        let id = uuid::Uuid::new_v4();
        let first = ScheduledTask::with_id::<DummyTask>(
            id,
            Trigger::Interval(chrono::Duration::seconds(60)),
            1,
        )
        .unwrap();
        let second = ScheduledTask::with_id::<DummyTask>(
            id,
            Trigger::Interval(chrono::Duration::seconds(30)),
            2,
        )
        .unwrap();
        source.add_schedule(first).await.unwrap();
        source.add_schedule(second.clone()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), vec![second]);
    }

    #[tokio::test]
    async fn deleting_an_unknown_id_is_a_noop() {
        let source = InMemoryScheduleSource::new();
        source.delete_schedule(uuid::Uuid::new_v4()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test]
    async fn clones_share_the_same_schedule_list() {
        let source = InMemoryScheduleSource::new();
        let clone = source.clone();
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(clone.get_schedules().await.unwrap(), vec![schedule]);
    }
}
