//! NATS / `JetStream` engine example.
//!
//! ```sh
//! docker compose up -d nats
//! cargo run --example nats
//! ```
//!
//! `NATS_URL` defaults to `nats://127.0.0.1:4222`. The result store
//! is in-memory here on purpose: this example only shows the
//! transport. Swap `InMemoryResultStore` for `RedisResultStore`
//! (see `examples/redis.rs`) without touching the task or the
//! engine wiring.

use async_nats::jetstream::{self, consumer, stream};
use taskrs::{
    InMemoryResultStore, NatsTaskEngine, ResultStore, Task, TaskEngine, TaskMeta, TaskRegistry,
};

#[derive(Clone, Copy)]
pub struct GreetTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct GreetTaskInput {
    pub name: String,
}

pub struct GreetTaskMeta;

impl TaskMeta for GreetTaskMeta {
    const TASK_NAME: &'static str = "example.nats.greet";
    type Payload = GreetTaskInput;
    type Output = String;
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for GreetTask {
    type Meta = GreetTaskMeta;
    type Context = ();
    async fn handle(
        _ctx: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        tracing::info!(name = %data.name, "greeting");
        Ok(format!("hello, {}", data.name))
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

    let url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned());
    let client = async_nats::connect(&url).await.unwrap();
    let js = jetstream::ContextBuilder::new().build(client);

    // The stream must capture every subject the registry serves:
    // `listen` sets the consumer's `filter_subjects` from the
    // registered task names, and messages on other subjects are
    // never stored in the stream.
    let stream_config = stream::Config {
        name: "example-greet".to_owned(),
        subjects: vec![GreetTaskMeta::TASK_NAME.to_owned()],
        ..Default::default()
    };
    let consumer_config = consumer::pull::Config {
        durable_name: Some("example-greet-worker".to_owned()),
        ..Default::default()
    };

    let mut engine = NatsTaskEngine::new(js, stream_config, consumer_config, Some(16));
    // Creates or updates the stream. `listen` only creates the
    // consumer, so call this first.
    engine.startup().await.unwrap();

    let mut registry = TaskRegistry::new(());
    registry.register::<GreetTask>().unwrap();
    let store = InMemoryResultStore::new();

    // Queued in the stream; `listen` picks it up below.
    let task_id = engine
        .send::<GreetTaskMeta>(GreetTaskInput {
            name: "user-1".to_owned(),
        })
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

    let wait_task = store.wait_result_typed::<GreetTaskMeta>(task_id, None, None);

    tokio::select! {
        waited = wait_task => {
            tracing::info!("Task completed with: {waited:?}");
        },
        engine = engine_task => {
            tracing::info!("Engine stopped: {engine:?}");
        }
    }
}
