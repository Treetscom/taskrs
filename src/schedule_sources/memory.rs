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
}
