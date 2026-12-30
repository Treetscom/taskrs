use std::time::Duration;

use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryEngine, InMemoryResultStore, OnErrorDecision, ResultStore, Task, TaskEngine,
    TaskRegistry, TaskResult,
};

#[derive(Clone, Copy)]
struct DoubleTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DoubleInput {
    value: u32,
}

impl Task for DoubleTask {
    const TASK_NAME: &'static str = "test.double";
    type Payload = DoubleInput;
    type Output = u32;
    type Context = ();
    type Error = std::io::Error;

    fn handle(
        _ctx: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send {
        std::future::ready(Ok(data.value * 2))
    }
}

#[derive(Clone, Copy)]
struct FailingTask;

impl Task for FailingTask {
    const TASK_NAME: &'static str = "test.failing";
    type Payload = ();
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::Drop
    }

    fn handle(
        _ctx: Self::Context,
        _data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send {
        std::future::ready(Err(std::io::Error::other("boom")))
    }
}

async fn poll_result(
    store: &InMemoryResultStore,
    task_id: uuid::Uuid,
) -> Option<TaskResult> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(result) = store.get(task_id).await.unwrap() {
            return Some(result);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for result {task_id}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn successful_task_stores_output_by_task_id() {
    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    tokio::spawn({
        let listen_store = store.clone();
        async move {
            engine.listen(registry, listen_store).await.unwrap();
        }
    });

    let task_id = sender
        .send::<DoubleTask>(DoubleInput { value: 21 })
        .await
        .unwrap();

    match poll_result(&store, task_id).await {
        Some(TaskResult::Success { output, .. }) => {
            assert_eq!(output, serde_json::json!(42));
        }
        other => panic!("expected Success, got {other:?}"),
    }
}

#[tokio::test]
async fn terminal_error_is_stored_with_decision() {
    let mut registry = TaskRegistry::new(());
    registry.register::<FailingTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    tokio::spawn({
        let listen_store = store.clone();
        async move {
            engine.listen(registry, listen_store).await.unwrap();
        }
    });

    let task_id = sender.send::<FailingTask>(()).await.unwrap();

    match poll_result(&store, task_id).await {
        Some(TaskResult::Error {
            decision, message, ..
        }) => {
            assert_eq!(decision, OnErrorDecision::Drop);
            assert!(message.contains("boom"), "unexpected message: {message}");
        }
        other => panic!("expected terminal Error, got {other:?}"),
    }
}
