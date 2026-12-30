use thiserror::Error;

use crate::{nats_error::NatsError, task::OnErrorDecision};

pub type TaskrsResult<T> = Result<T, TaskrsError>;

/// The only error type returned by `taskrs`.
///
/// NATS/JetStream failures are collapsed into the single [`Nats`]
/// variant (see [`NatsError`]); the remaining variants are the ones
/// callers actually need to branch on.
#[derive(Debug, Error)]
pub enum TaskrsError {
    /// Any NATS or `JetStream` failure.
    #[error(transparent)]
    Nats(#[from] NatsError),

    /// Any Redis failure (result store).
    #[error(transparent)]
    Redis(#[from] redis::RedisError),

    /// Failed to check out a connection from the Redis pool.
    #[error(transparent)]
    RedisPool(#[from] bb8::RunError<redis::RedisError>),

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

    #[error("timed out waiting for result of task `{0}`")]
    ResultTimeout(uuid::Uuid),

    #[error("invalid schedule: {0}")]
    InvalidSchedule(String),

    #[error("scheduled task cancelled")]
    ScheduleCancelled,

    #[error("schedule source does not support this operation: {0}")]
    NotSupported(String),

    #[error("send timed out after {0:?}")]
    SendTimeout(std::time::Duration),
}

impl From<&TaskrsError> for OnErrorDecision {
    fn from(value: &TaskrsError) -> Self {
        match value {
            TaskrsError::Json(_) | TaskrsError::TaskNotFound(_) => Self::Drop,
            _ => Self::Retry,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn json_error() -> serde_json::Error {
        serde_json::from_str::<serde_json::Value>("{not json").unwrap_err()
    }

    fn redis_error() -> redis::RedisError {
        redis::RedisError::from((redis::ErrorKind::Io, "redis boom"))
    }

    #[test]
    fn display_messages() {
        assert_eq!(
            TaskrsError::TaskNotFound("t.x".to_owned()).to_string(),
            "task `t.x` not found"
        );
        assert_eq!(
            TaskrsError::TaskAlreadyRegistered("t.x".to_owned()).to_string(),
            "task `t.x` already registered"
        );
        assert_eq!(
            TaskrsError::Channel("closed".to_owned()).to_string(),
            "channel closed: closed"
        );
        assert!(
            TaskrsError::InMemoryClonedListen
                .to_string()
                .contains("cloned")
        );
        let id = uuid::Uuid::new_v4();
        assert_eq!(
            TaskrsError::ResultTimeout(id).to_string(),
            format!("timed out waiting for result of task `{id}`")
        );
        assert_eq!(
            TaskrsError::InvalidSchedule("bad cron".to_owned()).to_string(),
            "invalid schedule: bad cron"
        );
        assert_eq!(
            TaskrsError::ScheduleCancelled.to_string(),
            "scheduled task cancelled"
        );
        assert_eq!(
            TaskrsError::NotSupported("nope".to_owned()).to_string(),
            "schedule source does not support this operation: nope"
        );
        assert_eq!(
            TaskrsError::SendTimeout(Duration::from_millis(42)).to_string(),
            "send timed out after 42ms"
        );
    }

    #[test]
    fn from_conversions_preserve_error() {
        // transparent variants: Display delegates to the source error.
        assert!(
            TaskrsError::from(json_error())
                .to_string()
                .contains("key must be a string")
        );
        let err = TaskrsError::from(redis_error());
        assert!(err.to_string().contains("redis boom"), "{err}");
        assert!(matches!(err, TaskrsError::Redis(_)));
        let err = TaskrsError::from(NatsError::Other(Box::new(std::io::Error::other(
            "nats boom",
        ))));
        assert!(err.to_string().contains("nats boom"), "{err}");
        assert!(matches!(err, TaskrsError::Nats(_)));
    }

    #[test]
    fn nats_error_from_create_stream() {
        use async_nats::jetstream::context::CreateStreamErrorKind;
        let source = async_nats::jetstream::context::CreateStreamError::new(
            CreateStreamErrorKind::EmptyStreamName,
        );
        let err = NatsError::from(source);
        assert!(
            err.to_string().contains("stream name cannot be empty"),
            "{err}"
        );
        assert!(matches!(err, NatsError::CreateStream(_)));
    }

    #[test]
    fn on_error_decision_drops_unparsable_and_unknown() {
        assert_eq!(
            OnErrorDecision::from(&TaskrsError::from(json_error())),
            OnErrorDecision::Drop
        );
        assert_eq!(
            OnErrorDecision::from(&TaskrsError::TaskNotFound("t.x".to_owned())),
            OnErrorDecision::Drop
        );
    }

    #[test]
    fn on_error_decision_retries_everything_else() {
        let cases: Vec<TaskrsError> = vec![
            TaskrsError::from(redis_error()),
            TaskrsError::from(NatsError::Other(Box::new(std::io::Error::other("x")))),
            TaskrsError::TaskAlreadyRegistered("t.x".to_owned()),
            TaskrsError::Channel("closed".to_owned()),
            TaskrsError::InMemoryClonedListen,
            TaskrsError::ResultTimeout(uuid::Uuid::new_v4()),
            TaskrsError::InvalidSchedule("bad".to_owned()),
            TaskrsError::ScheduleCancelled,
            TaskrsError::NotSupported("nope".to_owned()),
            TaskrsError::SendTimeout(Duration::from_secs(1)),
        ];
        for err in cases {
            assert_eq!(
                OnErrorDecision::from(&err),
                OnErrorDecision::Retry,
                "expected Retry for {err}"
            );
        }
    }
}
