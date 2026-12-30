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
