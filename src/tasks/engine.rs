use crate::{
    error::TaskrsResult,
    tasks::{Task, TaskRegistry},
};

pub trait TaskEngine {
    fn startup(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    /// Use engine to send a task.
    fn send<T>(&self, payload: &T::Payload) -> impl Future<Output = TaskrsResult<()>>
    where
        T: Task;

    /// Full listening/execute loop.
    fn listen<C: Clone + Send + Sync + 'static>(
        self,
        registry: TaskRegistry<C>,
    ) -> impl Future<Output = TaskrsResult<()>>;
}
