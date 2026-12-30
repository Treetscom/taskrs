use std::time::Duration;

use taskrs::{InMemoryEngine, InMemoryResultStore, ResultStore, Task, TaskEngine, TaskRegistry};

#[derive(Clone, Copy)]
pub struct SimpleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SimpleTaskInput {
    pub one: String,
    pub two: String,
}

impl Task for SimpleTask {
    const TASK_NAME: &'static str = "treets.intree_api.simple";
    type Payload = SimpleTaskInput;
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    #[tracing::instrument(skip(data), fields(task = Self::TASK_NAME))]
    async fn handle(_ctx: Self::Context, data: Self::Payload) -> Result<Self::Output, Self::Error> {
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

    let task_engine = engine.clone();
    let task_store = store.clone();
    tokio::task::spawn(async move {
        let mut sent: usize = 0;
        loop {
            sent += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            tracing::debug!(sent, "sending task");
            let task_id = task_engine
                .send::<SimpleTask>(SimpleTaskInput {
                    one: "one".to_string(),
                    two: sent.to_string(),
                })
                .await
                .unwrap();
            tracing::info!(task_id = %task_id, "sent task");
            let result = task_store
                .wait_result_typed::<SimpleTask>(task_id, None, Some(Duration::from_secs(5)))
                .await
                .unwrap();
            tracing::info!(result = ?result, "received result");
        }
    });

    tracing::info!("listening");
    engine.listen(registry, store).await.unwrap();
}
