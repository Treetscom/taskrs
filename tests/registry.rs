use std::time::Duration;

use serde::{Deserialize, Serialize};
use taskrs::{OnErrorDecision, Task, TaskRegistry, TaskResult, TaskrsError, TaskrsMessage};

#[derive(Clone, Copy)]
struct DoubleTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DoubleInput {
    value: u32,
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for DoubleTask {
    const TASK_NAME: &'static str = "test.double";
    type Payload = DoubleInput;
    type Output = u32;
    type Context = ();
    type Error = std::io::Error;

    async fn handle(_ctx: Self::Context, data: Self::Payload) -> Result<Self::Output, Self::Error> {
        Ok(data.value * 2)
    }
}

#[derive(Clone, Copy)]
struct ZebraTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for ZebraTask {
    const TASK_NAME: &'static str = "test.zebra";
    type Payload = ();
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    async fn handle(
        _ctx: Self::Context,
        _data: Self::Payload,
    ) -> Result<Self::Output, Self::Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct AlphaTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for AlphaTask {
    const TASK_NAME: &'static str = "test.alpha";
    type Payload = ();
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    async fn handle(
        _ctx: Self::Context,
        _data: Self::Payload,
    ) -> Result<Self::Output, Self::Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct RetryDelayTask;

#[allow(clippy::unused_async_trait_impl)]
impl Task for RetryDelayTask {
    const TASK_NAME: &'static str = "test.retry_delay";
    type Payload = ();
    type Output = ();
    type Context = ();
    type Error = std::io::Error;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::RetryDelay(Duration::from_secs(9))
    }

    async fn handle(
        _ctx: Self::Context,
        _data: Self::Payload,
    ) -> Result<Self::Output, Self::Error> {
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

fn envelope<T: Task>(payload: T::Payload) -> Vec<u8> {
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
            .execute(DoubleTask::TASK_NAME, payload)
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
        task_name: DoubleTask::TASK_NAME.to_owned(),
        payload: serde_json::json!({ "value": "not a number" }),
    };
    let err = registry
        .execute(
            DoubleTask::TASK_NAME,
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
        .execute(RetryDelayTask::TASK_NAME, &envelope::<RetryDelayTask>(()))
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
            DoubleTask::TASK_NAME,
            &envelope::<DoubleTask>(DoubleInput { value: 3 }),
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
