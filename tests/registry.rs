use std::time::Duration;

use serde::{Deserialize, Serialize};
use taskrs::{
    OnErrorDecision, Task, TaskMeta, TaskRegistry, TaskResult, TaskrsError, TaskrsMessage,
};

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
struct ZebraTask;

struct ZebraTaskMeta;

impl TaskMeta for ZebraTaskMeta {
    const TASK_NAME: &'static str = "test.zebra";
    type Payload = ();
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for ZebraTask {
    type Meta = ZebraTaskMeta;
    type Context = ();
    async fn handle(
        _ctx: Self::Context,
        _data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct AlphaTask;

struct AlphaTaskMeta;

impl TaskMeta for AlphaTaskMeta {
    const TASK_NAME: &'static str = "test.alpha";
    type Payload = ();
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for AlphaTask {
    type Meta = AlphaTaskMeta;
    type Context = ();
    async fn handle(
        _ctx: Self::Context,
        _data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct RetryDelayTask;

struct RetryDelayTaskMeta;

impl TaskMeta for RetryDelayTaskMeta {
    const TASK_NAME: &'static str = "test.retry_delay";
    type Payload = ();
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for RetryDelayTask {
    type Meta = RetryDelayTaskMeta;
    type Context = ();
    fn on_error(_error: &<Self::Meta as TaskMeta>::Error) -> OnErrorDecision {
        OnErrorDecision::RetryDelay(Duration::from_secs(9))
    }

    async fn handle(
        _ctx: Self::Context,
        _data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        Err(std::io::Error::other("try again later"))
    }
}

/// tracing macros only evaluate their field expressions when a
/// subscriber is installed, which is what covers the registry's
/// span-recording lines.
fn init_tracing() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(std::io::sink)
            .try_init();
    });
}

fn envelope<T: TaskMeta>(payload: T::Payload) -> Vec<u8> {
    serde_json::to_vec(&TaskrsMessage {
        task_id: uuid::Uuid::new_v4(),
        task_name: T::TASK_NAME.to_owned(),
        payload,
    })
    .unwrap()
}

#[test]
fn task_names_are_sorted_and_empty_when_nothing_registered() {
    let mut registry = TaskRegistry::new(());
    assert_eq!(registry.task_names(), Vec::<String>::new());

    registry.register::<ZebraTask>().unwrap();
    registry.register::<AlphaTask>().unwrap();
    registry.register::<DoubleTask>().unwrap();
    assert_eq!(
        registry.task_names(),
        vec!["test.alpha", "test.double", "test.zebra"]
    );
}

#[tokio::test]
async fn execute_rejects_malformed_envelopes_as_json_errors() {
    init_tracing();
    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();

    for payload in [b"not json".as_slice(), b"{}".as_slice()] {
        let err = registry
            .execute(DoubleTaskMeta::TASK_NAME, payload)
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::Json(_)), "{err}");
    }
}

#[tokio::test]
async fn execute_rejects_payload_of_the_wrong_type() {
    init_tracing();
    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();

    let message = TaskrsMessage {
        task_id: uuid::Uuid::new_v4(),
        task_name: DoubleTaskMeta::TASK_NAME.to_owned(),
        payload: serde_json::json!({ "value": "not a number" }),
    };
    let err = registry
        .execute(
            DoubleTaskMeta::TASK_NAME,
            &serde_json::to_vec(&message).unwrap(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, TaskrsError::Json(_)), "{err}");
}

#[tokio::test]
async fn handler_error_is_a_result_not_an_err_with_the_on_error_decision() {
    init_tracing();
    let mut registry = TaskRegistry::new(());
    registry.register::<RetryDelayTask>().unwrap();

    let result = registry
        .execute(
            RetryDelayTaskMeta::TASK_NAME,
            &envelope::<RetryDelayTaskMeta>(()),
        )
        .await
        .unwrap();
    let TaskResult::Error {
        message, decision, ..
    } = result
    else {
        panic!("expected TaskResult::Error, got {result:?}");
    };
    assert_eq!(
        decision,
        OnErrorDecision::RetryDelay(Duration::from_secs(9))
    );
    assert!(message.contains("try again later"), "{message}");
}

#[tokio::test]
async fn failed_duplicate_registration_keeps_the_original_handler() {
    init_tracing();
    let mut registry = TaskRegistry::new(());
    registry.register::<DoubleTask>().unwrap();
    assert!(matches!(
        registry.register::<DoubleTask>(),
        Err(TaskrsError::TaskAlreadyRegistered(_))
    ));

    let result = registry
        .execute(
            DoubleTaskMeta::TASK_NAME,
            &envelope::<DoubleTaskMeta>(DoubleInput { value: 3 }),
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        TaskResult::Success {
            task_id: result.task_id(),
            output: serde_json::json!(6),
        }
    );
}
