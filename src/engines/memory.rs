use crate::{
    JsonSerializer, ResultStore, TaskEngine, TaskrsError, TaskrsResult, message::TaskrsMessage,
    result_store::record_result, serializer::TaskrsSerializer, task::OnErrorDecision,
};

#[derive(Debug, Clone)]
pub struct Message {
    task_name: String,
    payload: Vec<u8>,
}

#[derive(Debug)]
pub struct InMemoryEngine<S: TaskrsSerializer = JsonSerializer> {
    serializer: S,
    tx: tokio::sync::mpsc::UnboundedSender<Message>,
    rx: Option<tokio::sync::mpsc::UnboundedReceiver<Message>>,
}

impl<S: TaskrsSerializer + Clone> Clone for InMemoryEngine<S> {
    fn clone(&self) -> Self {
        Self {
            serializer: self.serializer.clone(),
            tx: self.tx.clone(),
            rx: None,
        }
    }
}

impl<S: TaskrsSerializer> InMemoryEngine<S> {
    #[must_use]
    pub fn new_with_serializer(serializer: S) -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            serializer,
            tx,
            rx: Some(rx),
        }
    }
}

impl InMemoryEngine<JsonSerializer> {
    #[must_use]
    pub fn new() -> Self {
        Self::new_with_serializer(JsonSerializer)
    }
}

impl Default for InMemoryEngine<JsonSerializer> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: TaskrsSerializer + Clone> TaskEngine for InMemoryEngine<S> {
    type Serializer = S;

    async fn send_inner<Payload: serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> TaskrsResult<()> {
        std::future::ready(
            self.tx
                .send(Message {
                    task_name: msg.task_name.clone(),
                    payload: self.serializer.serialize(&msg)?,
                })
                .map_err(|err| TaskrsError::Channel(format!("{err}"))),
        )
        .await?;
        tracing::debug!(task = msg.task_name, "message stored");
        Ok(())
    }

    #[tracing::instrument(skip(self, registry, store))]
    async fn listen<C, Store>(
        mut self,
        registry: crate::TaskRegistry<C>,
        store: Store,
    ) -> crate::error::TaskrsResult<()>
    where
        C: Clone + Send + Sync + 'static,
        Store: ResultStore + Clone + Send + Sync + 'static,
    {
        let Some(mut rx) = self.rx.take() else {
            return Err(TaskrsError::InMemoryClonedListen);
        };
        while let Some(raw) = rx.recv().await {
            let msg: TaskrsMessage<serde_json::Value> =
                match self.serializer.deserialize(&raw.payload) {
                    Ok(msg) => msg,
                    Err(err) => {
                        tracing::error!(
                            task = %raw.task_name,
                            error = %err,
                            "failed to deserialize message"
                        );
                        continue;
                    }
                };
            match registry.execute(msg).await {
                Ok(result) => {
                    if record_result(&store, result).await == OnErrorDecision::Ack {
                        tracing::debug!(task = %raw.task_name, "task executed");
                    }
                }
                Err(err) => {
                    tracing::error!(
                        task = %raw.task_name,
                        error = %err,
                        "task execution failed"
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ResultStore, TaskRegistry};

    #[tokio::test]
    async fn listen_on_a_clone_is_rejected() {
        let engine = InMemoryEngine::new();
        let registry = TaskRegistry::new(());
        let store = crate::result_stores::InMemoryResultStore::new();
        let err = engine.clone().listen(registry, store).await.unwrap_err();
        assert!(matches!(err, TaskrsError::InMemoryClonedListen), "{err}");
    }

    #[tokio::test]
    async fn send_inner_errors_once_the_receiver_is_gone() {
        let mut engine = InMemoryEngine::new();
        engine.rx = None; // Simulate listen having taken the receiver.
        let err = engine
            .send_inner(crate::message::TaskrsMessage {
                task_id: uuid::Uuid::new_v4(),
                task_name: "test.x".to_owned(),
                payload: serde_json::json!({}),
            })
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::Channel(_)), "{err}");
    }

    #[tokio::test]
    async fn default_engine_is_usable() {
        let engine = InMemoryEngine::default();
        let sender = engine.clone();
        let store = crate::result_stores::InMemoryResultStore::new();
        let listen_store = store.clone();
        let listen =
            tokio::spawn(async move { engine.listen(TaskRegistry::new(()), listen_store).await });

        let task_id = uuid::Uuid::new_v4();
        sender
            .send_inner(crate::message::TaskrsMessage {
                task_id,
                task_name: "test.unregistered".to_owned(),
                payload: serde_json::json!({}),
            })
            .await
            .unwrap();
        // Unregistered subject: logged, nothing stored, loop continues.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(store.get(task_id).await.unwrap(), None);

        // `listen` holds its own sender, so it only ends when the
        // task running it is aborted.
        drop(sender);
        listen.abort();
    }

    #[tokio::test]
    async fn default_startup_and_shutdown_are_noops() {
        let mut engine = InMemoryEngine::new();
        TaskEngine::startup(&mut engine).await.unwrap();
        TaskEngine::shutdown(&mut engine).await.unwrap();
    }
}
