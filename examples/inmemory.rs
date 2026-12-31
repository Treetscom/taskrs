use taskrs::{
    InMemoryEngine, InMemoryResultStore, ResultStore, Task, TaskEngine, TaskMeta, TaskRegistry,
};

#[derive(Clone, Copy)]
pub struct SimpleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SimpleTaskInput {
    pub one: String,
    pub two: String,
}

pub struct SimpleTaskMeta;

impl TaskMeta for SimpleTaskMeta {
    const TASK_NAME: &'static str = "treets.intree_api.simple";
    type Payload = SimpleTaskInput;
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for SimpleTask {
    type Meta = SimpleTaskMeta;
    type Context = ();
    #[tracing::instrument(skip(data), fields(task = SimpleTaskMeta::TASK_NAME))]
    async fn handle(
        (): Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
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
        .send::<SimpleTaskMeta>(SimpleTaskInput {
            one: "one".to_string(),
            two: "two".to_string(),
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

    let wait_task = store.wait_result_typed::<SimpleTaskMeta>(task_id, None, None);

    tokio::select! {
        waited = wait_task => {
            tracing::info!("Task completed with: {waited:?}");
        },
        engine = engine_task => {
            tracing::info!("Engine stopped: {engine:?}");
        }
    }
}
