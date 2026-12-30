use std::pin::Pin;

use uuid::Uuid;

use crate::{ScheduledTask, TaskrsError, TaskrsResult};

/// A source of schedules. The scheduler queries every source on
/// each refresh and dispatches whatever becomes ready.
///
/// Implementations must be safe to share across the scheduler's
/// send tasks.
pub trait ScheduleSource: Send + Sync {
    fn startup(&self) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn shutdown(&self) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn get_schedules(
        &self,
    ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>>;

    /// Add a schedule to this source. Default: unsupported.
    fn add_schedule(
        &self,
        _schedule: ScheduledTask,
    ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        Box::pin(async move {
            Err(TaskrsError::NotSupported(format!(
                "{} does not support adding schedules",
                std::any::type_name::<Self>()
            )))
        })
    }

    /// Delete a schedule by id. Default: unsupported.
    fn delete_schedule(
        &self,
        _schedule_id: Uuid,
    ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        Box::pin(async move {
            Err(TaskrsError::NotSupported(format!(
                "{} does not support deleting schedules",
                std::any::type_name::<Self>()
            )))
        })
    }

    /// Called before a task is sent. Return
    /// [`TaskrsError::ScheduleCancelled`] to skip this send.
    fn pre_send(
        &self,
        task: &ScheduledTask,
    ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let _ = task;
        Box::pin(async { Ok(()) })
    }

    /// Called after a task was sent.
    fn post_send(
        &self,
        task: &ScheduledTask,
    ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let _ = task;
        Box::pin(async { Ok(()) })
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

    /// Implements only the one required method; every other behavior
    /// comes from the trait defaults.
    struct MinimalSource;

    impl ScheduleSource for MinimalSource {
        fn get_schedules(
            &self,
        ) -> Pin<Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>>
        {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    fn sample_schedule() -> ScheduledTask {
        ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
            .unwrap()
    }

    #[tokio::test]
    async fn default_startup_and_shutdown_succeed() {
        let source = MinimalSource;
        source.startup().await.unwrap();
        source.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn default_add_and_delete_are_not_supported() {
        let source = MinimalSource;
        let err = source.add_schedule(sample_schedule()).await.unwrap_err();
        assert!(matches!(err, TaskrsError::NotSupported(_)), "{err}");
        assert!(err.to_string().contains("MinimalSource"), "{err}");

        let err = source
            .delete_schedule(uuid::Uuid::new_v4())
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::NotSupported(_)), "{err}");
    }

    #[tokio::test]
    async fn default_pre_and_post_send_succeed() {
        let source = MinimalSource;
        let schedule = sample_schedule();
        source.pre_send(&schedule).await.unwrap();
        source.post_send(&schedule).await.unwrap();
    }
}
