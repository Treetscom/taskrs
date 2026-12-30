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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn other_wraps_boxed_errors_transparently() {
        let err = NatsError::Other(Box::new(std::io::Error::other("ack failed")));
        assert!(err.to_string().contains("ack failed"), "{err}");
        // And converts into the public error type unchanged.
        let public: crate::TaskrsError = err.into();
        assert!(matches!(public, crate::TaskrsError::Nats(_)));
    }

    #[test]
    fn from_create_stream_error() {
        use async_nats::jetstream::context::CreateStreamErrorKind;
        let err = NatsError::from(CreateStreamError::new(
            CreateStreamErrorKind::InvalidStreamName,
        ));
        assert!(matches!(err, NatsError::CreateStream(_)));
        assert!(
            err.to_string().contains("stream name cannot contain"),
            "{err}"
        );
    }
}
