//! NATS/JetStream engine tests. Ignored by default; CI runs them
//! with `--run-ignored all` against a real server (`NATS_URL`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::{self, consumer, stream};
use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryResultStore, NatsTaskEngine, OnErrorDecision, ResultStore, Task, TaskEngine,
    TaskRegistry, TaskResult,
};

fn nats_url() -> String {
    std::env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned())
}

async fn connect() -> jetstream::Context {
    let client = async_nats::connect(nats_url()).await.unwrap();
    jetstream::ContextBuilder::new().build(client)
}

/// Unique stream/consumer names per test so parallel tests never
/// share a durable consumer.
fn unique_names() -> (String, String) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    (format!("taskrs-test-{suffix}"), format!("worker-{suffix}"))
}

fn engine_for(
    js: &jetstream::Context,
    stream_name: &str,
    consumer_name: &str,
    subjects: &[&str],
) -> NatsTaskEngine {
    let stream_config = stream::Config {
        name: stream_name.to_owned(),
        subjects: subjects.iter().map(ToString::to_string).collect(),
        ..Default::default()
    };
    let consumer_config = consumer::pull::Config {
        durable_name: Some(consumer_name.to_owned()),
        ..Default::default()
    };
    NatsTaskEngine::new(js.clone(), stream_config, consumer_config, Some(16))
}

async fn cleanup(js: &jetstream::Context, stream_name: &str) {
    let _ = js.delete_stream(stream_name).await;
}

// --- Tasks under test -------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DoubleInput {
    value: u32,
}

// JetStream forbids overlapping subjects across streams, so each
// test that uses a doubling task gets its own subject.
macro_rules! double_task {
    ($name:ident, $subject:literal) => {
        #[derive(Clone, Copy)]
        struct $name;

        #[allow(clippy::unused_async_trait_impl)]
        impl Task for $name {
            const TASK_NAME: &'static str = $subject;
            type Payload = DoubleInput;
            type Output = u32;
            type Context = ();
            type Error = std::io::Error;

            async fn handle(
                _ctx: Self::Context,
                data: Self::Payload,
            ) -> Result<Self::Output, Self::Error> {
                Ok(data.value * 2)
            }
        }
    };
}

double_task!(DoubleTaskA, "test.nats.double.a");
double_task!(DoubleTaskB, "test.nats.double.b");

#[derive(Clone, Copy)]
struct DropTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for DropTask {
    const TASK_NAME: &'static str = "test.nats.drop";
    type Payload = ();
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::Drop
    }

    async fn handle(
        _ctx: Self::Context,
        _data: Self::Payload,
    ) -> Result<Self::Output, Self::Error> {
        Err(std::io::Error::other("drop me"))
    }
}

#[derive(Clone, Copy)]
struct RetryTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for RetryTask {
    const TASK_NAME: &'static str = "test.nats.retry";
    type Payload = ();
    type Output = ();
    type Context = Arc<Mutex<usize>>;
    type Error = std::io::Error;

    // Default on_error: Retry. Nothing is stored while retrying.

    async fn handle(ctx: Self::Context, _data: Self::Payload) -> Result<Self::Output, Self::Error> {
        *ctx.lock().unwrap() += 1;
        Err(std::io::Error::other("retry me"))
    }
}

#[derive(Clone, Copy)]
struct RetryDelayTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for RetryDelayTask {
    const TASK_NAME: &'static str = "test.nats.retry_delay";
    type Payload = ();
    type Output = ();
    type Context = Arc<Mutex<usize>>;
    type Error = std::io::Error;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::RetryDelay(Duration::from_secs(30))
    }

    async fn handle(ctx: Self::Context, _data: Self::Payload) -> Result<Self::Output, Self::Error> {
        *ctx.lock().unwrap() += 1;
        Err(std::io::Error::other("retry me later"))
    }
}

// --- Tests --------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a running NATS with JetStream (NATS_URL)"]
async fn startup_is_idempotent_and_send_round_trips_through_jetstream() {
    let js = connect().await;
    let (stream_name, consumer_name) = unique_names();
    let mut engine = engine_for(&js, &stream_name, &consumer_name, &[DoubleTaskA::TASK_NAME]);
    engine.startup().await.unwrap();
    // create_or_update_stream: calling startup again is fine.
    engine.startup().await.unwrap();
    TaskEngine::shutdown(&mut engine).await.unwrap();

    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTaskA>().unwrap();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    // Send via a fresh engine handle (send only needs the context).
    let sender = engine_for(&js, &stream_name, &consumer_name, &[DoubleTaskA::TASK_NAME]);
    let task_id = sender
        .send::<DoubleTaskA>(DoubleInput { value: 21 })
        .await
        .unwrap();

    let result = store
        .wait_result(task_id, None, Some(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(
        result,
        TaskResult::Success {
            task_id,
            output: serde_json::json!(42),
        }
    );

    listen.abort();
    cleanup(&js, &stream_name).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a running NATS with JetStream (NATS_URL)"]
async fn terminal_error_is_stored_with_its_decision() {
    let js = connect().await;
    let (stream_name, consumer_name) = unique_names();
    let mut engine = engine_for(&js, &stream_name, &consumer_name, &[DropTask::TASK_NAME]);
    engine.startup().await.unwrap();

    let mut registry = TaskRegistry::new(());
    registry.register::<DropTask>().unwrap();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    let sender = engine_for(&js, &stream_name, &consumer_name, &[DropTask::TASK_NAME]);
    let task_id = sender.send::<DropTask>(()).await.unwrap();

    let TaskResult::Error {
        decision, message, ..
    } = store
        .wait_result(task_id, None, Some(Duration::from_secs(10)))
        .await
        .unwrap()
    else {
        panic!("expected terminal Error");
    };
    assert_eq!(decision, OnErrorDecision::Drop);
    assert!(message.contains("drop me"), "{message}");

    listen.abort();
    cleanup(&js, &stream_name).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a running NATS with JetStream (NATS_URL)"]
async fn retrying_task_stores_nothing_while_it_retries() {
    let js = connect().await;
    let (stream_name, consumer_name) = unique_names();
    let mut engine = engine_for(&js, &stream_name, &consumer_name, &[RetryTask::TASK_NAME]);
    engine.startup().await.unwrap();

    let calls: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let mut registry = TaskRegistry::new(calls.clone());
    registry.register::<RetryTask>().unwrap();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    let sender = engine_for(&js, &stream_name, &consumer_name, &[RetryTask::TASK_NAME]);
    let task_id = sender.send::<RetryTask>(()).await.unwrap();

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(*calls.lock().unwrap() >= 1, "handler should have run");
    assert_eq!(store.get(task_id).await.unwrap(), None);

    listen.abort();
    cleanup(&js, &stream_name).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a running NATS with JetStream (NATS_URL)"]
async fn retry_delay_task_stores_nothing_and_is_not_redelivered_immediately() {
    let js = connect().await;
    let (stream_name, consumer_name) = unique_names();
    let mut engine = engine_for(
        &js,
        &stream_name,
        &consumer_name,
        &[RetryDelayTask::TASK_NAME],
    );
    engine.startup().await.unwrap();

    let calls: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
    let mut registry = TaskRegistry::new(calls.clone());
    registry.register::<RetryDelayTask>().unwrap();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    let sender = engine_for(
        &js,
        &stream_name,
        &consumer_name,
        &[RetryDelayTask::TASK_NAME],
    );
    let task_id = sender.send::<RetryDelayTask>(()).await.unwrap();

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        *calls.lock().unwrap(),
        1,
        "delayed redelivery must not fire yet"
    );
    assert_eq!(store.get(task_id).await.unwrap(), None);

    listen.abort();
    cleanup(&js, &stream_name).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a running NATS with JetStream (NATS_URL)"]
async fn malformed_message_is_terminated_and_loop_continues() {
    let js = connect().await;
    let (stream_name, consumer_name) = unique_names();
    let mut engine = engine_for(&js, &stream_name, &consumer_name, &[DoubleTaskB::TASK_NAME]);
    engine.startup().await.unwrap();

    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTaskB>().unwrap();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    let listen = tokio::spawn(async move { engine.listen(registry, listen_store).await });

    // Raw garbage on a registered subject: no task_id, so nothing can
    // be stored; the message must be terminated, not wedged.
    js.publish(DoubleTaskB::TASK_NAME, "garbage".into())
        .await
        .unwrap();

    let sender = engine_for(&js, &stream_name, &consumer_name, &[DoubleTaskB::TASK_NAME]);
    let task_id = sender
        .send::<DoubleTaskB>(DoubleInput { value: 4 })
        .await
        .unwrap();
    let result = store
        .wait_result(task_id, None, Some(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(
        result,
        TaskResult::Success {
            task_id,
            output: serde_json::json!(8),
        }
    );

    listen.abort();
    cleanup(&js, &stream_name).await;
}
