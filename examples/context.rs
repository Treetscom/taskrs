//! Task context example: an app-wide context converted into a
//! task-specific one.
//!
//! `TaskRegistry::new(AppContext)` holds one app-level context.
//! Each registered task picks its own `type Context`, and the
//! registry converts with `T::Context: From<AppContext>` on every
//! dispatch, so `handle` only ever sees what it needs.
//!
//! The task below does not depend on Redis directly. It depends on
//! the [`RedisSet`] trait through `Arc<dyn RedisSet>`, and the
//! production implementation is backed by a `bb8` pool of Redis
//! connections. A test replaces that one `Arc` with an in-memory
//! fake — see `tests/task_testing.rs`. The raw `dyn RedisSet`
//! cannot be the context itself: `Task::Context` must be
//! `Clone + Send + Sync`, and a trait object is not `Clone`.
//! `Arc<dyn RedisSet>` is.
//!
//! Run it:
//!
//! ```sh
//! docker compose up -d redis
//! cargo run --example context
//! ```
//!
//! `REDIS_URL` defaults to `redis://127.0.0.1:6379`. Transport is
//! in-memory; the point of this example is the context, not the
//! engine.

use std::{
    collections::{BTreeSet, HashSet},
    future::Future,
    pin::Pin,
    sync::Arc,
};

use redis::AsyncCommands;
use taskrs::{
    InMemoryEngine, InMemoryResultStore, ResultStore, Task, TaskEngine, TaskMeta, TaskRegistry,
};

/// The only Redis operations this task needs. Keeping the trait
/// narrow is what makes the fake in the tests a few lines.
///
/// Methods return boxed futures instead of using `async fn`:
/// `async fn` in a trait is not object-safe, and this trait is
/// used through `dyn RedisSet`.
pub trait RedisSet: Send + Sync {
    fn sadd<'a>(
        &'a self,
        key: &'a str,
        member: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), RedisSetError>> + Send + 'a>>;
    fn smembers<'a>(
        &'a self,
        key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BTreeSet<String>, RedisSetError>> + Send + 'a>>;
}

#[derive(Debug, thiserror::Error)]
pub enum RedisSetError {
    #[error(transparent)]
    Redis(#[from] redis::RedisError),
    #[error(transparent)]
    Pool(#[from] bb8::RunError<redis::RedisError>),
}

/// Production [`RedisSet`]: a `bb8` pool of Redis connections.
#[derive(Clone)]
pub struct RedisPoolSet {
    pool: bb8::Pool<redis::Client>,
}

impl RedisSet for RedisPoolSet {
    fn sadd<'a>(
        &'a self,
        key: &'a str,
        member: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), RedisSetError>> + Send + 'a>> {
        Box::pin(async move {
            let mut conn = self.pool.get().await?;
            let _: usize = conn.sadd(key, member).await?;
            Ok(())
        })
    }

    fn smembers<'a>(
        &'a self,
        key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BTreeSet<String>, RedisSetError>> + Send + 'a>> {
        Box::pin(async move {
            let mut conn = self.pool.get().await?;
            let members: HashSet<String> = conn.smembers(key).await?;
            Ok(members.into_iter().collect())
        })
    }
}

/// Everything the application has at startup: a Redis connection
/// pool. Tasks never see this type directly; they get the slice
/// they need via `From`.
#[derive(Clone)]
pub struct AppContext {
    pool: bb8::Pool<redis::Client>,
}

impl From<AppContext> for Arc<dyn RedisSet> {
    fn from(ctx: AppContext) -> Self {
        Arc::new(RedisPoolSet { pool: ctx.pool })
    }
}

// Tasks that need no context still register in the same registry.
impl From<AppContext> for () {
    fn from(_ctx: AppContext) {}
}

#[derive(Clone, Copy)]
pub struct AddMemberTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct AddMemberInput {
    pub key: String,
    pub member: String,
}

pub struct AddMemberTaskMeta;

impl TaskMeta for AddMemberTaskMeta {
    const TASK_NAME: &'static str = "example.context.add_member";
    type Payload = AddMemberInput;
    type Output = BTreeSet<String>;
    type Error = RedisSetError;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for AddMemberTask {
    type Meta = AddMemberTaskMeta;
    type Context = Arc<dyn RedisSet>;
    // All members of the set after the add, sorted for stable output.
    async fn handle(
        ctx: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        ctx.sadd(&data.key, &data.member).await?;
        let members = ctx.smembers(&data.key).await?;
        tracing::info!(key = %data.key, members = ?members, "set updated");
        Ok(members)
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
    let pool = bb8::Pool::builder()
        .build(redis::Client::open(url).unwrap())
        .await
        .unwrap();

    let mut registry = TaskRegistry::new(AppContext { pool });
    registry.register::<AddMemberTask>().unwrap();

    let engine = InMemoryEngine::new();
    let store = InMemoryResultStore::new();

    // Queued in the channel; `listen` picks it up below.
    let task_id = engine
        .send::<AddMemberTaskMeta>(AddMemberInput {
            key: "example:members".to_owned(),
            member: "member-1".to_owned(),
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

    let wait_task = store.wait_result_typed::<AddMemberTaskMeta>(task_id, None, None);

    tokio::select! {
        waited = wait_task => {
            tracing::info!("Task completed with: {waited:?}");
        },
        engine = engine_task => {
            tracing::info!("Engine stopped: {engine:?}");
        }
    }
}
