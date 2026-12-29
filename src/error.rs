use thiserror::Error;

/// Errors that can occur while setting up application state.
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
    Nats(#[from] async_nats::ConnectError),

    /// NATS connection was not established.
    #[error("nats connection is not connected")]
    NatsNotConnected,
}
