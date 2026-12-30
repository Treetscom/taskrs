use crate::{
    ResultStore, TaskEngine, TaskrsError, TaskrsResult, message::TaskrsMessage,
    result_store::record_result, task::OnErrorDecision,
};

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
    #[must_use]
    pub fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self { tx, rx: Some(rx) }
    }
}

impl Default for InMemoryEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl TaskEngine for InMemoryEngine {
    async fn send_inner<Payload: serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> TaskrsResult<()> {
        std::future::ready(
            self.tx
                .send(Message {
                    task_name: msg.task_name.clone(),
                    payload: serde_json::to_string(&msg)?,
                })
                .map_err(|err| TaskrsError::Channel(format!("{err}"))),
        )
        .await?;
        tracing::debug!(task = msg.task_name, "message stored");
        Ok(())
    }

    #[tracing::instrument(skip(self, registry, store))]
    async fn listen<C, S>(
        mut self,
        registry: crate::TaskRegistry<C>,
        store: S,
    ) -> crate::error::TaskrsResult<()>
    where
        C: Clone + Send + Sync + 'static,
        S: ResultStore + Clone + Send + Sync + 'static,
    {
        let Some(mut rx) = self.rx.take() else {
            return Err(TaskrsError::InMemoryClonedListen);
        };
        while let Some(msg) = rx.recv().await {
            match registry
                .execute(&msg.task_name, msg.payload.as_bytes())
                .await
            {
                Ok(result) => {
                    if record_result(&store, result).await == OnErrorDecision::Ack {
                        tracing::debug!(task = %msg.task_name, "task executed");
                    }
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
