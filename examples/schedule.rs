//! Scheduling example: a [`Scheduler`] dispatching tasks from an
//! in-memory schedule source.
//!
//! ```sh
//! cargo run --example schedule
//! ```
//!
//! The worker (`listen`) and the scheduler loop run in the
//! background; `main` exits after the first scheduled message is
//! handled, like the other examples. Schedules are added once at
//! startup; the scheduler re-queries the source every
//! `update_interval` and sends whatever is due. The three triggers
//! below (cron every second, interval every two seconds, and a
//! one-shot three seconds from startup) all become due quickly, so
//! only the earliest firing is observed before the exit.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use taskrs::{
    InMemoryEngine, InMemoryResultStore, InMemoryScheduleSource, ScheduleSource, ScheduledTask,
    Scheduler, Task, TaskEngine, TaskMeta, TaskRegistry, Trigger,
};

#[derive(Clone, Copy)]
pub struct PingTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct PingInput {
    pub message: String,
}

pub struct PingTaskMeta;

impl TaskMeta for PingTaskMeta {
    const TASK_NAME: &'static str = "example.schedule.ping";
    type Payload = PingInput;
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for PingTask {
    type Meta = PingTaskMeta;
    // The scheduler generates task ids internally, so `main` cannot
    // wait on a known `task_id` like the other examples. Instead the
    // first handled message wakes `main` through this shared flag.
    type Context = Arc<tokio::sync::Notify>;
    async fn handle(
        first_handled: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        tracing::info!(message = %data.message, "ping");
        first_handled.notify_one();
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

    let source = InMemoryScheduleSource::new();
    source
        .add_schedule(
            ScheduledTask::new::<PingTaskMeta>(
                // Six-field cron: sec min hour dom month dow.
                Trigger::Cron("0 * * * * *".to_owned()),
                PingInput {
                    message: "cron".to_owned(),
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    source
        .add_schedule(
            ScheduledTask::new::<PingTaskMeta>(
                Trigger::Interval(chrono::Duration::seconds(2)),
                PingInput {
                    message: "interval".to_owned(),
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    source
        .add_schedule(
            ScheduledTask::new::<PingTaskMeta>(
                Trigger::At(Utc::now() + chrono::Duration::seconds(3)),
                PingInput {
                    message: "once".to_owned(),
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let first_handled = Arc::new(tokio::sync::Notify::new());
    let mut registry = TaskRegistry::new(first_handled.clone());
    registry.register::<PingTask>().unwrap();
    let engine = InMemoryEngine::new();
    let store = InMemoryResultStore::new();

    // Worker: handles tasks the scheduler sends.
    let scheduler_engine = engine.clone();
    let listen_task = tokio::spawn(async move {
        engine.listen(registry, store).await.unwrap();
    });

    let mut scheduler = Scheduler::new(
        scheduler_engine,
        vec![Arc::new(source) as Arc<dyn ScheduleSource>],
    );
    scheduler.startup().await.unwrap();
    // Refresh every minute (default), check readiness every 200ms.
    let scheduler_task = tokio::spawn(async move {
        scheduler
            .run(None, Some(Duration::from_millis(200)), false, None)
            .await
            .unwrap();
    });

    tokio::select! {
        () = first_handled.notified() => {
            tracing::info!("first scheduled message handled, exiting");
        },
        listen = listen_task => {
            tracing::info!("Worker stopped: {listen:?}");
        },
        scheduler = scheduler_task => {
            tracing::info!("Scheduler stopped: {scheduler:?}");
        }
    }
}
