use uuid::Uuid;

use crate::{Task, TaskRegistry, TaskrsResult, message::TaskrsMessage};

pub trait TaskEngine {
    fn startup(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    /// Use engine to send a task. Builds the shared envelope
    /// (generating the task id) and hands it to [`TaskEngine::send_inner`].
    #[tracing::instrument(skip(self, payload), fields(task = T::TASK_NAME))]
    fn send<T>(&self, payload: T::Payload) -> impl Future<Output = TaskrsResult<()>>
    where
        T: Task,
    {
        self.send_inner(TaskrsMessage {
            task_id: Uuid::new_v4(),
            task_name: T::TASK_NAME.to_string(),
            payload,
        })
    }

    /// Transport hook used by [`TaskEngine::send`]. Prefer `send`, which
    /// generates the task id; calling this directly bypasses it.
    fn send_inner<Payload: serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> impl Future<Output = TaskrsResult<()>>;

    /// Full listening/execute loop.
    fn listen<C: Clone + Send + Sync + 'static>(
        self,
        registry: TaskRegistry<C>,
    ) -> impl Future<Output = TaskrsResult<()>>;
}
