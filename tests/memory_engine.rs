use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryEngine, InMemoryResultStore, JsonSerializer, ResultStore, Task, TaskEngine, TaskMeta,
    TaskRegistry, TaskResult, TaskrsError, TaskrsMessage,
};

#[derive(Clone, Copy)]
struct RecordTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RecordInput {
    value: u32,
}

struct RecordTaskMeta;

impl TaskMeta for RecordTaskMeta {
    const TASK_NAME: &'static str = "test.record";
    type Payload = RecordInput;
    type Output = u32;
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for RecordTask {
    type Meta = RecordTaskMeta;
    type Context = Arc<Mutex<Vec<u32>>>;
    async fn handle(
        ctx: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        ctx.lock().unwrap().push(data.value);
        Ok(data.value)
    }
}

#[derive(Clone, Copy)]
struct RetryingTask;

struct RetryingTaskMeta;

impl TaskMeta for RetryingTaskMeta {
    const TASK_NAME: &'static str = "test.retrying";
    type Payload = ();
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for RetryingTask {
    type Meta = RetryingTaskMeta;
    type Context = Arc<Mutex<usize>>;
    // Default `on_error` is Retry: nothing terminal is stored.
    async fn handle(
        ctx: Self::Context,
        _data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        *ctx.lock().unwrap() += 1;
        Err(std::io::Error::other("always fails"))
    }
}

/// Spawn `listen` in the background; returns the handle so tests can
/// drop all senders and observe a clean `Ok(())` return.
fn listen_background(
    engine: InMemoryEngine,
    registry: TaskRegistry<Arc<Mutex<Vec<u32>>>>,
    store: InMemoryResultStore,
) -> tokio::task::JoinHandle<taskrs::TaskrsResult<()>> {
    tokio::spawn(async move { engine.listen(registry, store).await })
}

#[tokio::test]
async fn engine_with_explicit_serializer_round_trips() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let engine = InMemoryEngine::new_with_serializer(JsonSerializer);
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    let task_id = sender
        .send::<RecordTaskMeta>(RecordInput { value: 5 })
        .await
        .unwrap();
    assert_eq!(
        wait_for_result(&store, task_id).await,
        TaskResult::Success {
            task_id,
            output: serde_json::json!(5),
        }
    );
    assert_eq!(*seen.lock().unwrap(), vec![5]);

    drop(sender);
    listen.abort();
}

async fn wait_for_result(store: &InMemoryResultStore, task_id: uuid::Uuid) -> TaskResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(result) = store.get(task_id).await.unwrap() {
            return result;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for result {task_id}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn send_inner_honours_a_caller_chosen_task_id() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen = listen_background(engine, registry, store.clone());

    let task_id = uuid::Uuid::new_v4();
    sender
        .send_inner(TaskrsMessage {
            task_id,
            task_name: RecordTaskMeta::TASK_NAME.to_owned(),
            payload: RecordInput { value: 5 },
        })
        .await
        .unwrap();

    assert_eq!(
        wait_for_result(&store, task_id).await,
        TaskResult::Success {
            task_id,
            output: serde_json::json!(5),
        }
    );
    assert_eq!(*seen.lock().unwrap(), vec![5]);

    drop(sender);
    listen.abort();
}

#[tokio::test]
async fn unknown_subject_and_malformed_payload_do_not_kill_the_loop() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen = listen_background(engine, registry, store.clone());

    // Unknown subject: logged, dropped.
    sender
        .send_inner(TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.unknown".to_owned(),
            payload: serde_json::json!({}),
        })
        .await
        .unwrap();

    // Envelope for a registered task whose payload has the wrong
    // shape: deserialization fails, logged, dropped.
    sender
        .send_inner(TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: RecordTaskMeta::TASK_NAME.to_owned(),
            payload: serde_json::json!({ "value": "not a number" }),
        })
        .await
        .unwrap();

    // A well-formed task after the bad ones still runs.
    let task_id = sender
        .send::<RecordTaskMeta>(RecordInput { value: 9 })
        .await
        .unwrap();
    assert_eq!(
        wait_for_result(&store, task_id).await,
        TaskResult::Success {
            task_id,
            output: serde_json::json!(9),
        }
    );
    assert_eq!(*seen.lock().unwrap(), vec![9]);

    drop(sender);
    listen.abort();
}

#[tokio::test]
async fn retrying_task_stores_nothing_until_it_succeeds() {
    let calls: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let mut registry = TaskRegistry::new(calls.clone());
    registry.register::<RetryingTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    let task_id = sender.send::<RetryingTaskMeta>(()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        *calls.lock().unwrap() >= 1,
        "handler should have run at least once"
    );
    assert_eq!(store.get(task_id).await.unwrap(), None);

    drop(sender);
    listen.abort();
}

#[tokio::test]
async fn two_sends_get_distinct_task_ids() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen = listen_background(engine, registry, store.clone());

    let first = sender
        .send::<RecordTaskMeta>(RecordInput { value: 1 })
        .await
        .unwrap();
    let second = sender
        .send::<RecordTaskMeta>(RecordInput { value: 2 })
        .await
        .unwrap();
    assert_ne!(first, second);
    assert_eq!(wait_for_result(&store, first).await.task_id(), first);
    assert_eq!(wait_for_result(&store, second).await.task_id(), second);

    drop(sender);
    listen.abort();
}

#[tokio::test]
async fn sending_after_listen_abort_fails_with_a_channel_error() {
    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let listen = tokio::spawn(async move {
        engine
            .listen(TaskRegistry::new(()), InMemoryResultStore::new())
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    listen.abort();

    // The receiver is dropped with the aborted task; sending then
    // fails instead of silently queueing.
    let mut last = None;
    for _ in 0..50 {
        match sender
            .send_inner(TaskrsMessage {
                task_id: uuid::Uuid::new_v4(),
                task_name: "test.anything".to_owned(),
                payload: serde_json::json!({}),
            })
            .await
        {
            Err(err) => {
                last = Some(err);
                break;
            }
            Ok(()) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    assert!(
        matches!(last, Some(TaskrsError::Channel(_))),
        "expected Channel error, got {last:?}"
    );
}
