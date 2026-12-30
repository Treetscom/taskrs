use crate::{TaskEngine, TaskrsError};

#[derive(Debug, Clone)]
pub struct Message {
    task_name: String,
    payload: String,
}

#[derive(Debug)]
pub struct InMemoryEngine {
    tx: tokio::sync::mpsc::UnboundedSender<Message>,
    rx: Option<tokio::sync::mpsc::UnboundedReceiver<Message>>,
}

impl Clone for InMemoryEngine {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            rx: None,
        }
    }
}

impl InMemoryEngine {
    pub fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self { tx, rx: Some(rx) }
    }
}

impl TaskEngine for InMemoryEngine {
    #[tracing::instrument(skip(self, payload), fields(task = T::TASK_NAME))]
    async fn send<T>(&self, payload: &T::Payload) -> crate::error::TaskrsResult<()>
    where
        T: crate::Task,
    {
        self.tx
            .send(Message {
                task_name: T::TASK_NAME.to_string(),
                payload: serde_json::to_string(payload)?,
            })
            .map_err(|err| TaskrsError::Channel(format!("{err}")))?;
        Ok(())
    }

    #[tracing::instrument(skip(self, registry))]
    async fn listen<C: Clone + Send + Sync + 'static>(
        mut self,
        registry: crate::TaskRegistry<C>,
    ) -> crate::error::TaskrsResult<()> {
        let Some(mut rx) = self.rx.take() else {
            return Err(TaskrsError::InMemoryClonedListen);
        };
        while let Some(msg) = rx.recv().await {
            match registry
                .execute(&msg.task_name, msg.payload.as_bytes())
                .await
            {
                Ok(_) => {
                    tracing::debug!(task = %msg.task_name, "task executed");
                }
                Err(err) => {
                    tracing::error!(
                        task = %msg.task_name,
                        error = %err,
                        "task execution failed"
                    );
                }
            }
        }
        Ok(())
    }
}
