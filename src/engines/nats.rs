use std::sync::Arc;

use async_nats::jetstream::{AckKind, consumer, stream};
use futures_util::StreamExt;
use tracing::{Instrument, info_span};

use crate::{
    JsonSerializer, ResultStore, TaskRegistry, TaskrsResult, engine::TaskEngine,
    message::TaskrsMessage, nats_error::NatsError, result_store::record_result,
    serializer::TaskrsSerializer, task::OnErrorDecision,
};

#[derive(Clone)]
pub struct NatsTaskEngine<S: TaskrsSerializer = JsonSerializer> {
    serializer: S,
    js: async_nats::jetstream::Context,
    stream_config: stream::Config,
    consumer_config: consumer::pull::Config,
    max_concurrent: usize,
}

impl<S: TaskrsSerializer> NatsTaskEngine<S> {
    /// Create an engine with an explicit wire format.
    /// `max_concurrent` bounds in-flight handlers; defaults to 128
    /// when `None`.
    #[must_use]
    pub fn new_with_serializer(
        js: async_nats::jetstream::Context,
        stream_config: stream::Config,
        consumer_config: consumer::pull::Config,
        max_concurrent: Option<usize>,
        serializer: S,
    ) -> Self {
        Self {
            serializer,
            js,
            stream_config,
            consumer_config,
            max_concurrent: max_concurrent.unwrap_or(128),
        }
    }
}

impl NatsTaskEngine<JsonSerializer> {
    /// Create an engine. `max_concurrent` bounds in-flight handlers;
    /// defaults to 128 when `None`.
    #[must_use]
    pub fn new(
        js: async_nats::jetstream::Context,
        stream_config: stream::Config,
        consumer_config: consumer::pull::Config,
        max_concurrent: Option<usize>,
    ) -> Self {
        Self::new_with_serializer(
            js,
            stream_config,
            consumer_config,
            max_concurrent,
            JsonSerializer,
        )
    }
}

impl From<OnErrorDecision> for AckKind {
    fn from(decision: OnErrorDecision) -> Self {
        match decision {
            OnErrorDecision::Retry => Self::Nak(None),
            OnErrorDecision::Drop => Self::Term,
            OnErrorDecision::Ack => Self::Ack,
            OnErrorDecision::RetryDelay(duration) => Self::Nak(Some(duration)),
        }
    }
}

impl<S: TaskrsSerializer + Clone + 'static> TaskEngine for NatsTaskEngine<S> {
    type Serializer = S;
    #[tracing::instrument(skip(self), fields(stream = %self.stream_config.name))]
    async fn startup(&mut self) -> crate::error::TaskrsResult<()> {
        self.js
            .create_or_update_stream(self.stream_config.clone())
            .await
            .map_err(NatsError::from)?;
        tracing::info!(stream = %self.stream_config.name, "jetstream stream ready");
        Ok(())
    }

    async fn send_inner<Payload: serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> TaskrsResult<()> {
        let bytes = self.serializer.serialize(&msg)?;
        self.js
            .publish(msg.task_name.clone(), bytes.into())
            .await
            .map_err(NatsError::from)?;
        tracing::debug!(task = msg.task_name, "message published");
        Ok(())
    }

    #[tracing::instrument(skip(self, registry, store), fields(max_concurrent = self.max_concurrent))]
    async fn listen<C, Store>(
        self,
        registry: TaskRegistry<C>,
        store: Store,
    ) -> crate::error::TaskrsResult<()>
    where
        C: Clone + Send + Sync + 'static,
        Store: ResultStore + Clone + Send + Sync + 'static,
    {
        let mut consumer_config = self.consumer_config.clone();
        consumer_config.filter_subjects = registry.task_names();
        let stream_name = self.stream_config.name.clone();
        let consumer = self
            .js
            .create_consumer_on_stream(consumer_config, self.stream_config.name)
            .await
            .map_err(NatsError::from)?;
        let mut messages = consumer.messages().await.map_err(NatsError::from)?;
        tracing::info!(stream = %stream_name, "listening for messages");
        let semaphore = Arc::new(tokio::sync::Semaphore::new(self.max_concurrent));
        let registry = Arc::new(registry);
        let serializer = Arc::new(self.serializer.clone());

        while let Some(message) = messages.next().await {
            // A stream error must not take the whole worker down.
            let message = match message {
                Ok(message) => message,
                Err(e) => {
                    tracing::error!(error = %e, "error receiving message");
                    continue;
                }
            };

            let Ok(permit) = Arc::clone(&semaphore).acquire_owned().await else {
                tracing::warn!("semaphore closed, stopping listen loop");
                break;
            };

            let registry = Arc::clone(&registry);
            let serializer = Arc::clone(&serializer);
            let store = store.clone();
            let span = info_span!("nats.message", subject = %message.subject);
            tokio::spawn(
                async move {
                    let _permit = permit;
                    let subject: &str = &message.subject;

                    // Dispatch only runs the handler; this task owns
                    // acking. Result storage is centralized in
                    // `record_result`.
                    let ack_kind: AckKind = match serializer
                        .deserialize::<TaskrsMessage<serde_json::Value>>(&message.payload)
                    {
                        Ok(msg) => match registry.execute(msg).await {
                            Ok(result) => record_result(&store, result).await.into(),
                            // Payload of the wrong type or unknown
                            // task: nothing to store.
                            Err(e) => OnErrorDecision::from(&e).into(),
                        },
                        // Unparsable envelope: no task_id, so
                        // nothing to store.
                        Err(e) => OnErrorDecision::from(&e).into(),
                    };
                    if let Err(term_err) = message.ack_with(ack_kind).await {
                        tracing::error!(
                            subject = %subject,
                            error = %term_err,
                            ack_kind = ?ack_kind,
                            "failed to ack message"
                        );
                    }
                }
                .instrument(span),
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn ack_kind_mapping() {
        assert!(matches!(
            AckKind::from(OnErrorDecision::Retry),
            AckKind::Nak(None)
        ));
        assert!(matches!(
            AckKind::from(OnErrorDecision::Drop),
            AckKind::Term
        ));
        assert!(matches!(AckKind::from(OnErrorDecision::Ack), AckKind::Ack));
        match AckKind::from(OnErrorDecision::RetryDelay(Duration::from_secs(7))) {
            AckKind::Nak(Some(delay)) => assert_eq!(delay, Duration::from_secs(7)),
            other => panic!("expected Nak with delay, got {other:?}"),
        }
    }
}
