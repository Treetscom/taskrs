use crate::{
    ResultStore, TaskRegistry, TaskrsResult, message::TaskrsMessage, serializer::TaskrsSerializer,
    task::TaskMeta,
};

pub trait TaskEngine {
    /// Wire format this engine sends and receives with. Concrete
    /// engines are generic over it (defaulting to JSON); the
    /// registry is not involved in serialization at all.
    type Serializer: TaskrsSerializer;
    fn startup(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = TaskrsResult<()>> + Send {
        async { Ok(()) }
    }

    /// Use engine to send a task. Builds the shared envelope
    /// (generating the task id) and hands it to [`TaskEngine::send_inner`].
    #[tracing::instrument(skip(self, payload), fields(task = T::TASK_NAME))]
    fn send<T>(&self, payload: T::Payload) -> impl Future<Output = TaskrsResult<uuid::Uuid>>
    where
        T: TaskMeta,
    {
        let task_id = uuid::Uuid::new_v4();
        async move {
            self.send_inner(TaskrsMessage {
                task_id,
                task_name: T::TASK_NAME.to_string(),
                payload,
            })
            .await?;
            Ok(task_id)
        }
    }

    /// Transport hook used by [`TaskEngine::send`]. Prefer `send`, which
    /// generates the task id; calling this directly bypasses it.
    /// Implementations serialize `msg` with [`Self::Serializer`].
    fn send_inner<Payload: serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> impl Future<Output = TaskrsResult<()>>;

    /// Full listening/execute loop. Incoming bytes are decoded with
    /// [`Self::Serializer`] into `TaskrsMessage<serde_json::Value>`
    /// before dispatch. Completed tasks (successes and terminal
    /// errors) are stored in `store` under their `task_id`.
    fn listen<C, S>(
        self,
        registry: TaskRegistry<C>,
        store: S,
    ) -> impl Future<Output = TaskrsResult<()>>
    where
        C: Clone + Send + Sync + 'static,
        S: ResultStore + Clone + Send + Sync + 'static;
}
