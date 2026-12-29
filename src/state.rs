use std::sync::Arc;

use crate::{config::Config, error::AppError};

#[derive(Debug, Clone)]
pub struct AppState {
    pub redis: bb8::Pool<redis::Client>,
    pub nats: async_nats::Client,
}

/// `Arc`-wrapped [`AppState`] for sharing across tasks.
pub type SharedState = Arc<AppState>;

impl AppState {
    /// Build the Redis pool and the NATS connection from `config`.
    pub async fn connect(config: &Config) -> Result<Self, AppError> {
        let redis_client = redis::Client::open(config.redis_url.as_str())?;
        let redis = bb8::Pool::builder().build(redis_client).await?;
        let nats = async_nats::connect(&config.nats_url).await?;

        Ok(Self { redis, nats })
    }
}
