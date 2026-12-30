//! Redis-backed result store example.
//!
//! There is no Redis `TaskEngine`: Redis is not a transport in
//! this crate. What Redis provides is a [`ResultStore`] (and a
//! [`ScheduleSource`]). This example therefore keeps the transport
//! in-memory and swaps only the store for `RedisResultStore` —
//! replacing `InMemoryEngine` with `NatsTaskEngine` (see
//! `examples/nats.rs`) changes nothing else.
//!
//! ```sh
//! docker compose up -d redis
//! cargo run --example redis
//! ```
//!
//! `REDIS_URL` defaults to `redis://127.0.0.1:6379`. Results are
//! stored as JSON under `taskrs:result:{task_id}` and expire after
//! the TTL set below.

use std::time::Duration;

use taskrs::{InMemoryEngine, RedisResultStore, Task, TaskEngine, TaskRegistry};

#[derive(Clone, Copy)]
pub struct DoubleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct DoubleTaskInput {
    pub value: u32,
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for DoubleTask {
    const TASK_NAME: &'static str = "example.redis.double";
    type Payload = DoubleTaskInput;
    type Output = u32;
    type Context = ();
    type Error = std::io::Error;

    async fn handle(_ctx: Self::Context, data: Self::Payload) -> Result<Self::Output, Self::Error> {
        tracing::info!(value = data.value, "doubling");
        Ok(data.value * 2)
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    // Connections are opened lazily on first checkout from the pool.
    let store = RedisResultStore::new(url)
        .await
        .unwrap()
        .with_ttl(Duration::from_secs(60));

    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();
    let engine = InMemoryEngine::new();

    // Queued in the channel; `listen` picks it up below, and the
    // result lands in Redis.
    let task_id = engine
        .send::<DoubleTask>(DoubleTaskInput { value: 21 })
        .await
        .unwrap();
    tracing::info!(task_id = %task_id, "sent task");

    tracing::info!("listening");
    engine.listen(registry, store).await.unwrap();
}
