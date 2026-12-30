//! How to test tasks: three levels, no broker required.
//!
//! 1. Call `Task::handle` directly with a hand-built context.
//!    Fastest; use it when the handler logic is the thing under test.
//! 2. Dispatch through `TaskRegistry::execute` with an envelope.
//!    Verifies registration, payload conversion and the
//!    `From<AppContext>` conversion.
//! 3. End-to-end through `InMemoryEngine` + `InMemoryResultStore`.
//!    Verifies `send` / `listen` / result storage.
//!
//! The context task depends on the [`RedisSet`] trait through
//! `Arc<dyn RedisSet>`, exactly like `examples/context.rs`, so the
//! tests inject [`FakeRedisSet`] instead of a Redis pool. None of
//! these tests need NATS or Redis running.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryEngine, InMemoryResultStore, OnErrorDecision, ResultStore, Task, TaskEngine, TaskMeta,
    TaskRegistry, TaskResult, TaskrsError, TaskrsMessage,
};

// --- Tasks under test -------------------------------------------------

#[derive(Clone, Copy)]
struct DoubleTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DoubleInput {
    value: u32,
}

struct DoubleTaskMeta;

impl TaskMeta for DoubleTaskMeta {
    const TASK_NAME: &'static str = "test.double";
    type Payload = DoubleInput;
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
        Ok(data.value * 2)
    }
}

#[derive(Clone, Copy)]
struct FailingTask;

struct FailingTaskMeta;

impl TaskMeta for FailingTaskMeta {
    const TASK_NAME: &'static str = "test.failing";
    type Payload = ();
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for FailingTask {
    type Meta = FailingTaskMeta;
    type Context = ();
    fn on_error(_error: &<Self::Meta as TaskMeta>::Error) -> OnErrorDecision {
        OnErrorDecision::Drop
    }

    async fn handle(
        _ctx: Self::Context,
        _data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        Err(std::io::Error::other("boom"))
    }
}

// --- Context task with a replaceable RedisSet -------------------------

// Boxed futures, not `async fn`: `async fn` in a trait is not
// object-safe, and this trait is used through `dyn RedisSet`.
trait RedisSet: Send + Sync {
    fn sadd<'a>(
        &'a self,
        key: &'a str,
        member: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), std::io::Error>> + Send + 'a>>;
    fn smembers<'a>(
        &'a self,
        key: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<BTreeSet<String>, std::io::Error>> + Send + 'a>,
    >;
}

#[derive(Default)]
struct FakeRedisSet {
    sets: Mutex<HashMap<String, HashSet<String>>>,
}

impl RedisSet for FakeRedisSet {
    fn sadd<'a>(
        &'a self,
        key: &'a str,
        member: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), std::io::Error>> + Send + 'a>>
    {
        Box::pin(async move {
            self.sets
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default()
                .insert(member.to_owned());
            Ok(())
        })
    }

    fn smembers<'a>(
        &'a self,
        key: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<BTreeSet<String>, std::io::Error>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(self
                .sets
                .lock()
                .unwrap()
                .get(key)
                .map_or_default(|members| members.iter().cloned().collect::<BTreeSet<String>>()))
        })
    }
}

#[derive(Clone)]
struct AppContext {
    redis: Arc<dyn RedisSet>,
}

impl From<AppContext> for Arc<dyn RedisSet> {
    fn from(ctx: AppContext) -> Self {
        ctx.redis
    }
}

impl From<AppContext> for () {
    fn from(_ctx: AppContext) {}
}

#[derive(Clone, Copy)]
struct AddMemberTask;

#[derive(Debug, Serialize, Deserialize)]
struct AddMemberInput {
    key: String,
    member: String,
}

struct AddMemberTaskMeta;

impl TaskMeta for AddMemberTaskMeta {
    const TASK_NAME: &'static str = "test.add_member";
    type Payload = AddMemberInput;
    type Output = BTreeSet<String>;
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for AddMemberTask {
    type Meta = AddMemberTaskMeta;
    type Context = Arc<dyn RedisSet>;
    async fn handle(
        ctx: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        ctx.sadd(&data.key, &data.member).await?;
        ctx.smembers(&data.key).await
    }
}

fn envelope<T: TaskMeta>(payload: T::Payload) -> TaskrsMessage<serde_json::Value> {
    TaskrsMessage {
        task_id: uuid::Uuid::new_v4(),
        task_name: T::TASK_NAME.to_owned(),
        payload: serde_json::to_value(payload).unwrap(),
    }
}

// --- 1. Direct handle -------------------------------------------------

#[tokio::test]
async fn handle_directly_with_fake_context() {
    let ctx: Arc<dyn RedisSet> = Arc::new(FakeRedisSet::default());

    let first = AddMemberTask::handle(
        ctx.clone(),
        AddMemberInput {
            key: "members".to_owned(),
            member: "alice".to_owned(),
        },
    )
    .await
    .unwrap();
    assert_eq!(first, BTreeSet::from(["alice".to_owned()]));

    let second = AddMemberTask::handle(
        ctx,
        AddMemberInput {
            key: "members".to_owned(),
            member: "bob".to_owned(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        second,
        BTreeSet::from(["alice".to_owned(), "bob".to_owned()])
    );
}

#[tokio::test]
async fn pure_task_handle_needs_no_registry() {
    let output = DoubleTask::handle((), DoubleInput { value: 21 })
        .await
        .unwrap();
    assert_eq!(output, 42);
}

// --- 2. Registry dispatch ----------------------------------------------

#[tokio::test]
async fn registry_dispatch_converts_app_context_and_deserializes() {
    let mut registry = TaskRegistry::new(AppContext {
        redis: Arc::new(FakeRedisSet::default()),
    });
    registry.register::<AddMemberTask>().unwrap();

    let result = registry
        .execute(envelope::<AddMemberTaskMeta>(AddMemberInput {
            key: "members".to_owned(),
            member: "alice".to_owned(),
        }))
        .await
        .unwrap();

    match result {
        TaskResult::Success { output, .. } => {
            assert_eq!(output, serde_json::json!(["alice"]));
        }
        TaskResult::Error { message, .. } => panic!("expected Success, got error: {message}"),
    }
}

#[tokio::test]
async fn registry_rejects_unknown_subject_and_double_registration() {
    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();

    assert!(matches!(
        registry
            .execute(TaskrsMessage {
                task_id: uuid::Uuid::new_v4(),
                task_name: "test.missing".to_owned(),
                payload: serde_json::json!({}),
            })
            .await,
        Err(TaskrsError::TaskNotFound(_))
    ));
    assert!(matches!(
        registry.register::<DoubleTask>(),
        Err(TaskrsError::TaskAlreadyRegistered(_))
    ));
}

// --- 3. End-to-end through the in-memory engine ------------------------

#[tokio::test]
async fn engine_round_trip_uses_fake_context() {
    let fake: Arc<dyn RedisSet> = Arc::new(FakeRedisSet::default());
    let mut registry = TaskRegistry::new(AppContext {
        redis: fake.clone(),
    });
    registry.register::<AddMemberTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    tokio::spawn(async move {
        engine.listen(registry, listen_store).await.unwrap();
    });

    let task_id = sender
        .send::<AddMemberTaskMeta>(AddMemberInput {
            key: "members".to_owned(),
            member: "alice".to_owned(),
        })
        .await
        .unwrap();

    let result = store
        .wait_result_typed::<AddMemberTaskMeta>(
            task_id,
            None,
            Some(std::time::Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        TaskResult::Success {
            task_id,
            output: BTreeSet::from(["alice".to_owned()]),
        }
    );
    // The fake, not a server, recorded the write.
    assert_eq!(
        fake.smembers("members").await.unwrap(),
        BTreeSet::from(["alice".to_owned()])
    );
}

#[tokio::test]
async fn engine_stores_terminal_error_with_on_error_decision() {
    let mut registry = TaskRegistry::new(());
    registry.register::<FailingTask>().unwrap();

    let engine = InMemoryEngine::new();
    let sender = engine.clone();
    let store = InMemoryResultStore::new();
    let listen_store = store.clone();
    tokio::spawn(async move {
        engine.listen(registry, listen_store).await.unwrap();
    });

    let task_id = sender.send::<FailingTaskMeta>(()).await.unwrap();
    let result = store
        .wait_result(task_id, None, Some(std::time::Duration::from_secs(5)))
        .await
        .unwrap();
    match result {
        TaskResult::Error {
            decision, message, ..
        } => {
            assert_eq!(decision, OnErrorDecision::Drop);
            assert!(message.contains("boom"), "unexpected message: {message}");
        }
        TaskResult::Success { output, .. } => {
            panic!("expected terminal Error, got Success: {output:?}")
        }
    }
}
