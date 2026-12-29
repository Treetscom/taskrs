use crate::{config::Config, error::AppError};

pub type RedisPool = bb8::Pool<redis::Client>;

/// SHOULD BE CHEAP TO COPY!
/// So only Arc, Box or other smart
/// pointers are allowed in here.
#[derive(Debug, Clone)]
pub struct AppState {
    pub redis: RedisPool,
    pub nats: async_nats::Client,
}

impl AppState {
    /// Build the Redis pool and the NATS connection from `config`.
    pub async fn connect(config: &Config) -> Result<Self, AppError> {
        let redis_client = redis::Client::open(config.redis_url.as_str())?;
        let redis = bb8::Pool::builder().build(redis_client).await?;
        let nats = async_nats::connect(&config.nats_url).await?;

        Ok(Self { redis, nats })
    }
}

impl From<AppState> for () {
    fn from(_: AppState) -> Self {
        ()
    }
}

impl From<AppState> for RedisPool {
    fn from(state: AppState) -> Self {
        state.redis
    }
}
