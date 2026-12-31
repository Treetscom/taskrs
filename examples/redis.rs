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

use taskrs::{
    InMemoryEngine, RedisResultStore, ResultStore, Task, TaskEngine, TaskMeta, TaskRegistry,
};

#[derive(Clone, Copy)]
pub struct DoubleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct DoubleTaskInput {
    pub value: u32,
}

pub struct DoubleTaskMeta;

impl TaskMeta for DoubleTaskMeta {
    const TASK_NAME: &'static str = "example.redis.double";
    type Payload = DoubleTaskInput;
    type Output = u32;
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for DoubleTask {
    type Meta = DoubleTaskMeta;
    type Context = ();
    async fn handle(
        _ctx: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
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
        .send::<DoubleTaskMeta>(DoubleTaskInput { value: 21 })
        .await
        .unwrap();
    tracing::info!(task_id = %task_id, "sent task");

    // `listen` runs until the process exits, so run it in the
    // background and exit once the first (only) task has a result,
    // like `examples/custom_serializer.rs`.
    let listen_store = store.clone();
    let engine_task = tokio::spawn(async move {
        tracing::info!("listening");
        engine.listen(registry, listen_store).await.unwrap();
    });

    let wait_task = store.wait_result_typed::<DoubleTaskMeta>(task_id, None, None);

    tokio::select! {
        waited = wait_task => {
            tracing::info!("Task completed with: {waited:?}");
        },
        engine = engine_task => {
            tracing::info!("Engine stopped: {engine:?}");
        }
    }
}
