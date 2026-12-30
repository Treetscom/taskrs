use async_nats::jetstream::{
    consumer::{self, StreamError},
    context::{CreateStreamError, PublishError},
    stream::ConsumerError,
};
use thiserror::Error;

/// The single entry point for every NATS / `JetStream` failure.
///
/// All the distinct `async-nats` error types are collected here
/// instead of leaking into [`crate::TaskrsError`] as separate
/// variants. Every variant is `transparent`, so the original error's
/// `Display` text and source chain are preserved.
#[derive(Debug, Error)]
pub enum NatsError {
    #[error(transparent)]
    Connect(#[from] async_nats::ConnectError),

    #[error(transparent)]
    CreateStream(#[from] CreateStreamError),

    #[error(transparent)]
    Consumer(#[from] ConsumerError),

    #[error(transparent)]
    Stream(#[from] StreamError),

    #[error(transparent)]
    Messages(#[from] consumer::pull::MessagesError),

    #[error(transparent)]
    Publish(#[from] PublishError),

    /// Any other `async-nats` error (e.g. ack failures, which are
    /// `Box<dyn Error + Send + Sync>`).
    #[error(transparent)]
    Other(#[from] async_nats::Error),
}
