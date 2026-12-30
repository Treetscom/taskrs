use taskrs::{InMemoryEngine, InMemoryResultStore, Task, TaskEngine, TaskRegistry};

#[derive(Clone, Copy)]
pub struct SimpleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SimpleTaskInput {
    pub one: String,
    pub two: String,
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for SimpleTask {
    const TASK_NAME: &'static str = "treets.intree_api.simple";
    type Payload = SimpleTaskInput;
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    #[tracing::instrument(skip(data), fields(task = Self::TASK_NAME))]
    async fn handle((): Self::Context, data: Self::Payload) -> Result<Self::Output, Self::Error> {
        tracing::info!(?data, "got data");
        Ok(())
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

    let mut registry = TaskRegistry::new(());
    let engine = InMemoryEngine::new();
    let store = InMemoryResultStore::new();
    registry.register::<SimpleTask>().unwrap();

    // Queued in the channel; `listen` picks it up below.
    let task_id = engine
        .send::<SimpleTask>(SimpleTaskInput {
            one: "one".to_string(),
            two: "two".to_string(),
        })
        .await
        .unwrap();
    tracing::info!(task_id = %task_id, "sent task");

    tracing::info!("listening");
    engine.listen(registry, store).await.unwrap();
}
