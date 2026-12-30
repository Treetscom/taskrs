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
