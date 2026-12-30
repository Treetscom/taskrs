use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use taskrs::{
    InMemoryEngine, InMemoryScheduleSource, ScheduleSource, Scheduler, ScheduledTask, Task,
    TaskEngine, TaskRegistry, Trigger,
};

#[derive(Clone, Copy)]
struct RecordTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RecordInput {
    value: u32,
}

impl Task for RecordTask {
    const TASK_NAME: &'static str = "test.record";
    type Payload = RecordInput;
    type Output = ();
    type Context = Arc<Mutex<Vec<u32>>>;
    type Error = std::io::Error;

    fn handle(
        ctx: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + Send {
        ctx.lock().unwrap().push(data.value);
        std::future::ready(Ok(()))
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
            ScheduledTask::new::<RecordTask>(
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
        engine
            .listen(registry, store)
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
