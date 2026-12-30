use std::sync::Arc;

use async_nats::jetstream::{AckKind, consumer, stream};
use futures_util::StreamExt;
use tracing::{Instrument, info_span};

use crate::{
    TaskRegistry, TaskrsResult, engine::TaskEngine, message::TaskrsMessage, nats_error::NatsError,
};

#[derive(Clone)]
pub struct NatsTaskEngine {
    pub js: async_nats::jetstream::Context,
    stream_config: stream::Config,
    consumer_config: consumer::pull::Config,
    max_concurrent: usize,
}

impl NatsTaskEngine {
    pub fn new(
        js: async_nats::jetstream::Context,
        stream_config: stream::Config,
        consumer_config: consumer::pull::Config,
        max_concurrent: Option<usize>,
    ) -> Self {
        Self {
            js,
            stream_config,
            consumer_config,
            max_concurrent: max_concurrent.unwrap_or(128),
        }
    }
}

impl TaskEngine for NatsTaskEngine {
    #[tracing::instrument(skip(self), fields(stream = %self.stream_config.name))]
    async fn startup(&mut self) -> crate::error::TaskrsResult<()> {
        self.js
            .create_or_update_stream(self.stream_config.clone())
            .await
            .map_err(NatsError::from)?;
        tracing::info!(stream = %self.stream_config.name, "jetstream stream ready");
        Ok(())
    }

    async fn send_inner<Payload: Clone + serde::Serialize>(
        &self,
        msg: TaskrsMessage<Payload>,
    ) -> TaskrsResult<()> {
        self.js
            .publish(msg.task_name.clone(), serde_json::to_string(&msg)?.into())
            .await
            .map_err(NatsError::from)?;
        tracing::debug!(task = msg.task_name, "message published");
        Ok(())
    }

    #[tracing::instrument(skip(self, registry), fields(max_concurrent = self.max_concurrent))]
    async fn listen<C: Clone + Send + Sync + 'static>(
        self,
        registry: TaskRegistry<C>,
    ) -> crate::error::TaskrsResult<()> {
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

        while let Some(message) = messages.next().await {
            // A stream error must not take the whole worker down.
            let message = match message {
                Ok(message) => message,
                Err(e) => {
                    tracing::error!(error = %e, "error receiving message");
                    continue;
                }
            };

            let permit = match Arc::clone(&semaphore).acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => {
                    tracing::warn!("semaphore closed, stopping listen loop");
                    break;
                }
            };

            let registry = Arc::clone(&registry);
            let span = info_span!("nats.message", subject = %message.subject);
            tokio::spawn(
                async move {
                    let _permit = permit;
                    let subject: &str = &message.subject;

                    // Dispatch only runs the handler; this task owns acking.
                    // Ack solely on success — previously the handler acked and
                    // the loop acked again, even on failure (dropping the work).
                    match registry.execute(subject, &message.payload).await {
                        Ok(()) => {
                            if let Err(e) = message.ack().await {
                                tracing::error!(
                                    subject = %subject,
                                    error = %e,
                                    "failed to ack message"
                                );
                            } else {
                                tracing::debug!(subject = %subject, "message acked");
                            }
                        }
                        Err(e) if e.is_permanent() => {
                            tracing::warn!(
                                subject = %subject,
                                error = %e,
                                "dropping poison message"
                            );
                            if let Err(term_err) = message.ack_with(AckKind::Term).await {
                                tracing::error!(
                                    subject = %subject,
                                    error = %term_err,
                                    "failed to term message"
                                );
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                subject = %subject,
                                error = %e,
                                "retrying message"
                            );
                            if let Err(nak_err) = message.ack_with(AckKind::Nak(None)).await {
                                tracing::error!(
                                    subject = %subject,
                                    error = %nak_err,
                                    "failed to nak message"
                                );
                            }
                        }
                    }
                }
                .instrument(span),
            );
        }

        Ok(())
    }
}
