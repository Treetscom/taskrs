use thiserror::Error;

use crate::nats_error::NatsError;

pub type TaskrsResult<T> = Result<T, TaskrsError>;

impl TaskrsError {
    /// Whether redelivering this message can ever succeed.
    ///
    /// Malformed payloads and unknown subjects are permanent: the
    /// dispatcher should `term()` them instead of `nak()`-ing forever.
    /// Everything else (handler, NATS, channel failures) is transient
    /// and eligible for redelivery.
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::Json(_) | Self::TaskNotFound(_))
    }
}

impl From<String> for TaskrsError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<&str> for TaskrsError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

/// The only error type returned by `taskrs`.
///
/// NATS/JetStream failures are collapsed into the single [`Nats`]
/// variant (see [`NatsError`]); the remaining variants are the ones
/// callers actually need to branch on.
#[derive(Debug, Error)]
pub enum TaskrsError {
    /// Any NATS or JetStream failure.
    #[error(transparent)]
    Nats(#[from] NatsError),

    /// Failed to serialize or deserialize JSON.
    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error("task `{0}` not found")]
    TaskNotFound(String),

    #[error("task `{0}` already registered")]
    TaskAlreadyRegistered(String),

    #[error("channel closed: {0}")]
    Channel(String),

    #[error(
        "listen method invoked on a cloned instance. Listen should only be called from the first instance only"
    )]
    InMemoryClonedListen,

    /// Any other, handler-defined failure. Construct it directly
    /// (`TaskrsError::Other(..)`) or via `Err("...".into())`.
    #[error("{0}")]
    Other(String),
}

#[cfg(test)]
mod tests {
    use super::{NatsError, TaskrsError};
    use std::error::Error as _;

    #[test]
    fn all_nats_errors_collapse_into_single_entry() {
        use async_nats::jetstream::{
            consumer::{StreamError, pull::MessagesError},
            context::{CreateStreamError, PublishError},
            stream::ConsumerError,
        };

        let errors: Vec<TaskrsError> = vec![
            NatsError::from(CreateStreamError::new(
                async_nats::jetstream::context::CreateStreamErrorKind::NotFound,
            ))
            .into(),
            NatsError::from(ConsumerError::new(
                async_nats::jetstream::stream::ConsumerErrorKind::InvalidName,
            ))
            .into(),
            NatsError::from(StreamError::new(
                async_nats::jetstream::consumer::StreamErrorKind::TimedOut,
            ))
            .into(),
            NatsError::from(MessagesError::new(
                async_nats::jetstream::consumer::pull::MessagesErrorKind::MissingHeartbeat,
            ))
            .into(),
            NatsError::from(PublishError::from(
                async_nats::jetstream::context::PublishErrorKind::StreamNotFound,
            ))
            .into(),
        ];

        for err in &errors {
            assert!(matches!(err, TaskrsError::Nats(_)), "got {err:?}");
        }
        assert_eq!(errors[0].to_string(), "stream not found");
        assert_eq!(errors[1].to_string(), "invalid consumer name");
    }

    #[test]
    fn nats_error_preserves_source() {
        let err = NatsError::from(
            async_nats::jetstream::context::CreateStreamError::with_source(
                async_nats::jetstream::context::CreateStreamErrorKind::NotFound,
                std::io::Error::other("boom"),
            ),
        );
        assert!(matches!(err, NatsError::CreateStream(_)));
        assert_eq!(err.to_string(), "stream not found: boom");
        assert!(err.source().is_some());
    }

    #[test]
    fn permanence_only_for_bad_payload_and_unknown_task() {
        let json: TaskrsError = serde_json::from_str::<serde_json::Value>("{")
            .unwrap_err()
            .into();
        assert!(matches!(json, TaskrsError::Json(_)));
        assert!(json.is_permanent());

        assert!(TaskrsError::TaskNotFound("nope".into()).is_permanent());
        assert!(!TaskrsError::Other("handler failed".into()).is_permanent());
        assert!(!TaskrsError::Channel("closed".into()).is_permanent());
        assert!(
            !TaskrsError::Nats(NatsError::from(
                async_nats::jetstream::context::CreateStreamError::new(
                    async_nats::jetstream::context::CreateStreamErrorKind::NotFound,
                )
            ))
            .is_permanent()
        );
    }

    #[test]
    fn string_errors_become_other() {
        assert!(matches!(TaskrsError::from("boom"), TaskrsError::Other(_)));
        assert!(matches!(
            TaskrsError::from(String::from("boom")),
            TaskrsError::Other(_)
        ));
    }
}
