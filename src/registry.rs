use std::{collections::HashMap, pin::Pin, sync::Arc};

use tracing::{Instrument, info_span};

use crate::{Task, TaskrsError, TaskrsResult, message::TaskrsMessage};

/// A boxed, `Send` future produced by a task handler function.
type TaskFuture = Pin<Box<dyn Future<Output = TaskrsResult<()>> + Send + 'static>>;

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
        self.handlers.keys().cloned().collect()
    }

    #[tracing::instrument(skip(self), fields(task = T::TASK_NAME))]
    pub fn register<T>(&mut self) -> TaskrsResult<()>
    where
        T: Task,
        T::Context: From<C>,
        T::Payload: Send,
    {
        let context = self.context.clone();
        if self.handlers.contains_key(T::TASK_NAME) {
            tracing::warn!(task = T::TASK_NAME, "task already registered");
            return Err(TaskrsError::TaskAlreadyRegistered(T::TASK_NAME.to_string()));
        }
        self.handlers.insert(
            T::TASK_NAME.to_string(),
            Arc::new(move |payload: &[u8]| {
                let context = context.clone();
                let payload = payload.to_vec();
                let span = info_span!(
                    "task.handle",
                    task = T::TASK_NAME,
                    payload_len = payload.len(),
                    task_id = tracing::field::Empty
                );
                let record_span = span.clone();
                Box::pin(
                    async move {
                        let input: TaskrsMessage<T::Payload> = serde_json::from_slice(&payload)?;
                        record_span.record("task_id", tracing::field::display(input.task_id));
                        let result = T::handle(T::Context::from(context), input.payload).await;
                        match result {
                            Ok(_) => {}
                            Err(err) => {
                                let decision = T::on_error(&err);
                                tracing::error!(error = %err, decision = ?decision, "Got error when processing message.");
                                return Err(TaskrsError::UserTask(decision));
                            }
                        }
                        Ok(())
                    }
                    .instrument(span),
                )
            }),
        );
        tracing::debug!(task = T::TASK_NAME, "task registered");
        Ok(())
    }

    /// Look up the handler for `subject` and run it on `payload`.
    ///
    /// Pure dispatch: no ack/nak/term side effects. The caller owns the
    /// `JetStream` message lifecycle based on the returned `Result`
    /// (see [`TaskrsError::is_permanent`]).
    #[tracing::instrument(
        skip(self, payload),
        fields(subject = %subject, payload_len = payload.len())
    )]
    pub async fn execute(&self, subject: &str, payload: &[u8]) -> TaskrsResult<()> {
        let Some(handler) = self.handlers.get(subject) else {
            return Err(TaskrsError::TaskNotFound(subject.to_owned()));
        };
        handler(payload).await
    }
}
