use std::{collections::HashMap, pin::Pin, sync::Arc};

use tracing::{Instrument, info_span};

use crate::{
    Task, TaskMeta, TaskrsError, TaskrsResult, message::TaskrsMessage, result_store::TaskResult,
};

/// A boxed, `Send` future produced by a task handler function.
type TaskFuture = Pin<Box<dyn Future<Output = TaskrsResult<TaskResult>> + Send + 'static>>;

/// Type-erased handler: deserializes the payload, then runs the user's
/// function. It takes only raw bytes (no `JetStream` `Message`), so dispatch
/// is decoupled from NATS acking and handlers are unit-testable.
type TaskHandler = dyn Fn(&[u8]) -> TaskFuture + Send + Sync;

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
            Arc::new(move |payload: &[u8]| {
                let context = context.clone();
                let payload = payload.to_vec();
                let span = info_span!(
                    "task.handle",
                    task = T::Meta::TASK_NAME,
                    payload_len = payload.len(),
                    task_id = tracing::field::Empty
                );
                let record_span = span.clone();
                Box::pin(
                    async move {
                        let input: TaskrsMessage<<T::Meta as TaskMeta>::Payload> = serde_json::from_slice(&payload)?;
                        record_span.record("task_id", tracing::field::display(input.task_id));
                        match T::handle(T::Context::from(context), input.payload).await {
                            Ok(output) => Ok(TaskResult::Success {
                                task_id: input.task_id,
                                output: serde_json::to_value(output)?,
                            }),
                            Err(err) => {
                                let decision = T::on_error(&err);
                                tracing::error!(error = %err, decision = ?decision, "Got error when processing message.");
                                Ok(TaskResult::Error {
                                    task_id: input.task_id,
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

    #[tracing::instrument(
        skip(self, payload),
        fields(subject = %subject, payload_len = payload.len())
    )]
    /// Pure dispatch: no ack/nak/term side effects and no result
    /// storage. Handler failures are returned as `TaskResult::Error`
    /// (not `Err`); `Err` is only for unparsable envelopes and
    /// unknown subjects, where no `task_id` is available.
    pub async fn execute(&self, subject: &str, payload: &[u8]) -> TaskrsResult<TaskResult> {
        let Some(handler) = self.handlers.get(subject) else {
            return Err(TaskrsError::TaskNotFound(subject.to_owned()));
        };
        handler(payload).await
    }
}
