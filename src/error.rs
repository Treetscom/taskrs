use thiserror::Error;

pub type AppResult<T> = Result<T, AppError>;

impl AppError {
    /// Whether redelivering this message can ever succeed.
    ///
    /// Malformed payloads and unknown subjects are permanent: the
    /// dispatcher should `term()` them instead of `nak()`-ing forever.
    /// Everything else (handler/Redis/NATS failures) is transient and
    /// eligible for redelivery.
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::Json(_) | Self::TaskNotFound(_))
    }
}

/// Errors that can occur in the application.
#[derive(Debug, Error)]
pub enum AppError {
    /// Failed to open or build a connection to Redis.
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),

    /// Failed to check out a connection from the Redis pool.
    #[error("redis pool error: {0}")]
    RedisPool(#[from] bb8::RunError<redis::RedisError>),

    /// Failed to connect to NATS.
    #[error("nats error: {0}")]
    NatsConnection(#[from] async_nats::ConnectError),

    /// Failed to publish a message to NATS.
    #[error("nats publish error: {0}")]
    NatsPublish(#[from] async_nats::PublishError),

    /// Failed to create or update a JetStream stream.
    #[error("jetstream create stream error: {0}")]
    JetStreamCreateStream(#[from] async_nats::jetstream::context::CreateStreamError),

    /// Failed to create a JetStream consumer on a stream.
    #[error("jetstream consumer error: {0}")]
    JetStreamConsumer(#[from] async_nats::jetstream::stream::ConsumerError),

    /// Failed to open a JetStream message stream for a consumer.
    #[error("jetstream message stream error: {0}")]
    JetStreamMessageStream(#[from] async_nats::jetstream::consumer::StreamError),

    /// Failed to receive a message from a JetStream message stream.
    #[error("jetstream messages error: {0}")]
    JetStreamMessages(#[from] async_nats::jetstream::consumer::pull::MessagesError),

    /// Failed to serialize or deserialize JSON.
    #[error("serde json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("task `{0}` not found")]
    TaskNotFound(String),

    #[error("task `{0}` already registered")]
    TaskAlreadyRegistered(String),

    #[error("Cannot publish message to JetStream: {0}")]
    NatsPublishError(
        #[from] async_nats::error::Error<async_nats::jetstream::context::PublishErrorKind>,
    ),

    #[error("Engine hasn't been started. Call startup first.")]
    NatsEngineNotStarted,

    #[error("generic error: {0}")]
    GenericError(#[from] Box<dyn std::error::Error + Send + Sync + 'static>),
}

#[cfg(test)]
mod tests {
    use super::AppError;
    use async_nats::jetstream::{
        consumer::{StreamError, pull::MessagesError},
        context::CreateStreamError,
        stream::ConsumerError,
    };

    #[test]
    fn jetstream_errors_convert_into_app_error() {
        let err = AppError::from(CreateStreamError::new(
            async_nats::jetstream::context::CreateStreamErrorKind::NotFound,
        ));
        assert!(matches!(err, AppError::JetStreamCreateStream(_)));
        assert!(
            err.to_string()
                .starts_with("jetstream create stream error:")
        );

        let err = AppError::from(ConsumerError::new(
            async_nats::jetstream::stream::ConsumerErrorKind::InvalidName,
        ));
        assert!(matches!(err, AppError::JetStreamConsumer(_)));
        assert!(err.to_string().starts_with("jetstream consumer error:"));

        let err = AppError::from(StreamError::new(
            async_nats::jetstream::consumer::StreamErrorKind::TimedOut,
        ));
        assert!(matches!(err, AppError::JetStreamMessageStream(_)));
        assert!(
            err.to_string()
                .starts_with("jetstream message stream error:")
        );

        let err = AppError::from(MessagesError::new(
            async_nats::jetstream::consumer::pull::MessagesErrorKind::MissingHeartbeat,
        ));
        assert!(matches!(err, AppError::JetStreamMessages(_)));
        assert!(err.to_string().starts_with("jetstream messages error:"));
    }
}
