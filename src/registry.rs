use std::{collections::HashMap, pin::Pin, sync::Arc};

use tracing::{Instrument, info_span};

use crate::{
    Task, TaskMeta, TaskrsError, TaskrsResult, message::TaskrsMessage, result_store::TaskResult,
};

/// A boxed, `Send` future produced by a task handler function.
type TaskFuture = Pin<Box<dyn Future<Output = TaskrsResult<TaskResult>> + Send + 'static>>;

/// Type-erased handler: converts the envelope's `serde_json::Value`
/// payload into the task's typed payload, then runs the user's
/// function. It takes a decoded envelope (no wire bytes, no
/// `JetStream` `Message`), so dispatch is decoupled from both the
/// wire format and NATS acking, and handlers are unit-testable.
type TaskHandler = dyn Fn(TaskrsMessage<serde_json::Value>) -> TaskFuture + Send + Sync;

#[derive(Clone)]
pub struct TaskRegistry<C: Clone> {
    handlers: HashMap<String, Arc<TaskHandler>>,
    context: C,
}

impl<C: Clone + Send + Sync + 'static> TaskRegistry<C> {
    pub fn new(context: C) -> Self {
        Self {
            handlers: HashMap::new(),
            context,
        }
    }

    pub fn task_names(&self) -> Vec<String> {
        let mut names = self.handlers.keys().cloned().collect::<Vec<_>>();
        names.sort_unstable();
        names
    }

    #[tracing::instrument(skip(self), fields(task = T::Meta::TASK_NAME))]
    pub fn register<T>(&mut self) -> TaskrsResult<()>
    where
        T: Task,
        T::Meta: TaskMeta,
        T::Context: From<C>,
    {
        // Context is captured at registration; `T::Context::from` runs
        // per dispatch and should be cheap (field extraction / Arc clone).
        let context = self.context.clone();
        if self.handlers.contains_key(T::Meta::TASK_NAME) {
            tracing::warn!(task = T::Meta::TASK_NAME, "task already registered");
            return Err(TaskrsError::TaskAlreadyRegistered(
                T::Meta::TASK_NAME.to_string(),
            ));
        }
        self.handlers.insert(
            T::Meta::TASK_NAME.to_string(),
            Arc::new(move |msg: TaskrsMessage<serde_json::Value>| {
                let context = context.clone();
                let span = info_span!(
                    "task.handle",
                    task = T::Meta::TASK_NAME,
                    task_id = tracing::field::Empty
                );
                let record_span = span.clone();
                Box::pin(
                    async move {
                        let payload: <T::Meta as TaskMeta>::Payload =
                            serde_json::from_value(msg.payload)?;
                        record_span.record("task_id", tracing::field::display(msg.task_id));
                        match T::handle(T::Context::from(context), payload).await {
                            Ok(output) => Ok(TaskResult::Success {
                                task_id: msg.task_id,
                                output: serde_json::to_value(output)?,
                            }),
                            Err(err) => {
                                let decision = T::on_error(&err);
                                tracing::error!(error = %err, decision = ?decision, "Got error when processing message.");
                                Ok(TaskResult::Error {
                                    task_id: msg.task_id,
                                    message: err.to_string(),
                                    decision,
                                })
                            }
                        }
                    }
                    .instrument(span),
                )
            }),
        );
        tracing::debug!(task = T::Meta::TASK_NAME, "task registered");
        Ok(())
    }

    #[tracing::instrument(skip(self, msg))]
    /// Pure dispatch: no ack/nak/term side effects and no result
    /// storage. The envelope is already decoded by the engine's
    /// serializer; the handler converts its `serde_json::Value`
    /// payload into the task's typed payload. Handler failures are
    /// returned as `TaskResult::Error` (not `Err`); `Err` is only for
    /// payloads that don't match the task's payload type and for
    /// unknown task names.
    pub async fn execute(&self, msg: TaskrsMessage<serde_json::Value>) -> TaskrsResult<TaskResult> {
        let Some(handler) = self.handlers.get(&msg.task_name) else {
            return Err(TaskrsError::TaskNotFound(msg.task_name));
        };
        handler(msg).await
    }
}
