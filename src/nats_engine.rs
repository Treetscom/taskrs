use std::{sync::Arc, time::Duration};

use async_nats::jetstream::{AckKind, consumer, stream};
use futures_util::StreamExt;

use crate::tasks::{TaskEngine, TaskRegistry};

#[derive(Clone)]
pub struct NatsTaskEngine {
    pub js: async_nats::jetstream::Context,
}

impl NatsTaskEngine {
    pub fn new(js: async_nats::jetstream::Context) -> Self {
        Self { js }
    }
}

impl TaskEngine for NatsTaskEngine {
    async fn startup(&mut self) -> crate::error::AppResult<()> {
        self.js
            .create_or_update_stream(stream::Config {
                // TODO: place stream name in config.
                name: "treets".to_string(),
                subjects: vec!["treets.>".to_owned()],
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    async fn send<T>(&self, payload: &T::Payload) -> crate::error::AppResult<()>
    where
        T: crate::tasks::Task,
    {
        self.js
            .publish(
                T::TASK_NAME.to_string(),
                serde_json::to_string(payload)?.into(),
            )
            .await?;
        Ok(())
    }

    async fn listen<C: Clone + Send + Sync + 'static>(
        &self,
        registry: TaskRegistry<C>,
    ) -> crate::error::AppResult<()> {
        let consumer = self
            .js
            .create_consumer_on_stream(
                consumer::pull::Config {
                    // TODO: Move what's needed in the config.
                    durable_name: Some("treets".to_owned()),
                    description: Some("Default treets consumer".to_string()),
                    ack_wait: Duration::from_secs(120),
                    // We only listen to tasks that we registered.
                    filter_subjects: registry.task_names(),
                    ..Default::default()
                },
                "treets",
            )
            .await?;
        let mut messages = consumer.messages().await?;
        const MAX_CONCURRENT_TASKS: usize = 16;
        let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_TASKS));
        let registry = Arc::new(registry);

        while let Some(message) = messages.next().await {
            // A stream error must not take the whole worker down.
            let message = match message {
                Ok(message) => message,
                Err(e) => {
                    eprintln!("Error receiving message: {e}");
                    continue;
                }
            };

            let permit = match Arc::clone(&semaphore).acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => break, // semaphore closed
            };

            let registry = Arc::clone(&registry);
            tokio::spawn(async move {
                let _permit = permit;
                let subject: &str = &message.subject;

                // Dispatch only runs the handler; this task owns acking.
                // Ack solely on success — previously the handler acked and
                // the loop acked again, even on failure (dropping the work).
                match registry.execute(subject, &message.payload).await {
                    Ok(()) => {
                        if let Err(e) = message.ack().await {
                            eprintln!("Failed to ack message for subject {subject}: {e}");
                        }
                    }
                    Err(e) if e.is_permanent() => {
                        eprintln!("Dropping poison message for subject {subject}: {e}");
                        if let Err(e) = message.ack_with(AckKind::Term).await {
                            eprintln!("Failed to term message for subject {subject}: {e}");
                        }
                    }
                    Err(e) => {
                        eprintln!("Retrying message for subject {subject}: {e}");
                        if let Err(e) = message.ack_with(AckKind::Nak(None)).await {
                            eprintln!("Failed to nak message for subject {subject}: {e}");
                        }
                    }
                }
            });
        }

        Ok(())
    }
}
