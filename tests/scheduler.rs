use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryEngine, InMemoryScheduleSource, ScheduleSource, ScheduledTask, Scheduler, Task,
    TaskEngine, TaskMeta, TaskRegistry, Trigger,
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
    type Output = ();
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
        Ok(())
    }
}

#[tokio::test]
async fn at_schedule_is_sent_once() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let source = InMemoryScheduleSource::new();
    source
        .add_schedule(
            ScheduledTask::new::<RecordTaskMeta>(
                Trigger::At(Utc::now() - chrono::Duration::seconds(1)),
                RecordInput { value: 42 },
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let engine = InMemoryEngine::new();
    let scheduler_engine = engine.clone();
    let store = taskrs::InMemoryResultStore::new();
    tokio::spawn(async move {
        engine.listen(registry, store).await.unwrap();
    });

    let mut scheduler = Scheduler::new(
        scheduler_engine,
        vec![Arc::new(source) as Arc<dyn ScheduleSource>],
    );
    scheduler.startup().await.unwrap();
    let run = tokio::spawn(async move {
        scheduler
            .run(None, Some(Duration::from_millis(100)), false, None)
            .await
            .unwrap();
    });

    // Poll until the one-shot schedule fires.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if seen.lock().unwrap().contains(&42) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduled task was not sent"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Give it a few more ticks to prove it does not refire.
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(seen.lock().unwrap().clone(), vec![42]);

    run.abort();
}

#[tokio::test]
async fn interval_schedule_fires_repeatedly() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let source = InMemoryScheduleSource::new();
    source
        .add_schedule(
            ScheduledTask::new::<RecordTaskMeta>(
                Trigger::Interval(chrono::Duration::seconds(1)),
                RecordInput { value: 7 },
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let engine = InMemoryEngine::new();
    let scheduler_engine = engine.clone();
    tokio::spawn(async move {
        engine
            .listen(registry, taskrs::InMemoryResultStore::new())
            .await
            .unwrap();
    });

    let mut scheduler = Scheduler::new(
        scheduler_engine,
        vec![Arc::new(source) as Arc<dyn ScheduleSource>],
    );
    scheduler.startup().await.unwrap();
    let run = tokio::spawn(async move {
        scheduler
            .run(None, Some(Duration::from_millis(50)), false, None)
            .await
            .unwrap();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if seen.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "interval schedule should fire at least twice, got {:?}",
            seen.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    run.abort();
}

#[tokio::test]
async fn cron_schedule_fires_every_second() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let source = InMemoryScheduleSource::new();
    source
        .add_schedule(
            ScheduledTask::new::<RecordTaskMeta>(
                // Six-field cron: every second.
                Trigger::Cron("* * * * * *".to_owned()),
                RecordInput { value: 3 },
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let engine = InMemoryEngine::new();
    let scheduler_engine = engine.clone();
    tokio::spawn(async move {
        engine
            .listen(registry, taskrs::InMemoryResultStore::new())
            .await
            .unwrap();
    });

    let mut scheduler = Scheduler::new(
        scheduler_engine,
        vec![Arc::new(source) as Arc<dyn ScheduleSource>],
    );
    scheduler.startup().await.unwrap();
    let run = tokio::spawn(async move {
        scheduler
            .run(None, Some(Duration::from_millis(50)), false, None)
            .await
            .unwrap();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if seen.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cron schedule should fire at least twice, got {:?}",
            seen.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    run.abort();
}

#[tokio::test]
async fn schedule_added_after_startup_is_picked_up_on_refresh() {
    let seen: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let mut registry = TaskRegistry::new(seen.clone());
    registry.register::<RecordTask>().unwrap();

    let source = Arc::new(InMemoryScheduleSource::new());
    let adding_source = source.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        adding_source
            .add_schedule(
                ScheduledTask::new::<RecordTaskMeta>(
                    Trigger::At(Utc::now() - chrono::Duration::seconds(1)),
                    RecordInput { value: 99 },
                )
                .unwrap(),
            )
            .await
            .unwrap();
    });

    let engine = InMemoryEngine::new();
    let scheduler_engine = engine.clone();
    tokio::spawn(async move {
        engine
            .listen(registry, taskrs::InMemoryResultStore::new())
            .await
            .unwrap();
    });

    let mut scheduler = Scheduler::new(scheduler_engine, vec![source as Arc<dyn ScheduleSource>]);
    scheduler.startup().await.unwrap();
    let run = tokio::spawn(async move {
        scheduler
            .run(
                Some(Duration::from_millis(100)),
                Some(Duration::from_millis(50)),
                false,
                None,
            )
            .await
            .unwrap();
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if seen.lock().unwrap().contains(&99) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "late-added schedule was not picked up"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    run.abort();
}
