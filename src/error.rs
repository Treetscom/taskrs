use thiserror::Error;

use crate::{nats_error::NatsError, task::OnErrorDecision};

pub type TaskrsResult<T> = Result<T, TaskrsError>;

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
    /// Any NATS or `JetStream` failure.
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

    #[error("Error when executing a task: {0:?}")]
    UserTask(OnErrorDecision),

    /// Any other, handler-defined failure. Construct it directly
    /// (`TaskrsError::Other(..)`) or via `Err("...".into())`.
    #[error("{0}")]
    Other(String),
}

impl From<&TaskrsError> for OnErrorDecision {
    fn from(value: &TaskrsError) -> Self {
        match value {
            TaskrsError::Json(_) | TaskrsError::TaskNotFound(_) => Self::Drop,
            TaskrsError::UserTask(decision) => *decision,
            _ => Self::Retry,
        }
    }
}
