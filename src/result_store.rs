use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{OnErrorDecision, Task, TaskrsError, TaskrsResult};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskResult<T = serde_json::Value> {
    Success {
        task_id: Uuid,
        output: T,
    },
    Error {
        task_id: Uuid,
        message: String,
        decision: OnErrorDecision,
    },
}

impl TaskResult {
    #[must_use]
    pub const fn task_id(&self) -> Uuid {
        match self {
            Self::Success { task_id, .. } | Self::Error { task_id, .. } => *task_id,
        }
    }

    #[must_use]
    pub const fn is_success(&self) -> bool {
        matches!(self, Self::Success { .. })
    }
}

pub trait ResultStore: Send + Sync {
    fn store(
        &self,
        result: TaskResult,
    ) -> impl std::future::Future<Output = TaskrsResult<()>> + Send;

    fn get(
        &self,
        task_id: Uuid,
    ) -> impl std::future::Future<Output = TaskrsResult<Option<TaskResult>>> + Send;

    /// Wait until a terminal result for `task_id` is available,
    /// then return it. Polls [`get`](Self::get) every
    /// `check_interval` (`None` means 10ms). If `timeout` is
    /// `Some` and the deadline passes first, returns
    /// [`TaskrsError::ResultTimeout`]; `None` waits forever.
    /// A result that is still being retried has not been stored yet,
    /// so waiting spans retries.
    fn wait_result(
        &self,
        task_id: Uuid,
        check_interval: Option<Duration>,
        timeout: Option<Duration>,
    ) -> impl std::future::Future<Output = TaskrsResult<TaskResult>> + Send {
        async move {
            let interval = check_interval.unwrap_or(Duration::from_millis(10));
            let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
            loop {
                if let Some(result) = self.get(task_id).await? {
                    return Ok(result);
                }
                if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                    return Err(TaskrsError::ResultTimeout(task_id));
                }
                tokio::time::sleep(interval).await;
            }
        }
    }

    /// Like [`wait_result`](Self::wait_result), but deserializes the
    /// stored output into `T::Output`, returning
    /// `TaskResult<T::Output>`. The error side stays untyped (message
    /// plus decision), since `T::Error` is not serializable in
    /// general.
    fn wait_result_typed<T: Task>(
        &self,
        task_id: Uuid,
        check_interval: Option<Duration>,
        timeout: Option<Duration>,
    ) -> impl std::future::Future<Output = TaskrsResult<TaskResult<T::Output>>> + Send {
        async move {
            let result = self.wait_result(task_id, check_interval, timeout).await?;
            match result {
                TaskResult::Success { task_id, output } => {
                    let output: T::Output = serde_json::from_value(output)?;
                    Ok(TaskResult::Success { task_id, output })
                }
                TaskResult::Error {
                    task_id,
                    message,
                    decision,
                } => Ok(TaskResult::Error {
                    task_id,
                    message,
                    decision,
                }),
            }
        }
    }
}

pub async fn record_result<S: ResultStore>(store: &S, result: TaskResult) -> OnErrorDecision {
    let decision = match &result {
        TaskResult::Success { .. } => OnErrorDecision::Ack,
        TaskResult::Error { decision, .. } => *decision,
    };
    if !matches!(
        decision,
        OnErrorDecision::Retry | OnErrorDecision::RetryDelay(_)
    ) {
        let task_id = result.task_id();
        if let Err(e) = store.store(result).await {
            tracing::error!(task_id = %task_id, error = %e, "failed to store task result");
        }
    }
    decision
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use super::*;
    use crate::{OnErrorDecision, Task};
    use uuid::Uuid;

    struct DoubleTask;

    #[allow(clippy::unused_async_trait_impl)]
    impl Task for DoubleTask {
        const TASK_NAME: &'static str = "test.double";
        type Payload = u32;
        type Output = u32;
        type Context = ();
        type Error = std::io::Error;

        async fn handle(
            _ctx: Self::Context,
            data: Self::Payload,
        ) -> Result<Self::Output, Self::Error> {
            Ok(data * 2)
        }
    }

    /// Records how many results were stored; can be told to fail.
    #[derive(Default)]
    struct RecordingStore {
        stored: AtomicUsize,
        fail_store: bool,
    }

    #[allow(clippy::unused_async_trait_impl)]
    impl ResultStore for RecordingStore {
        async fn store(&self, _result: TaskResult) -> TaskrsResult<()> {
            if self.fail_store {
                return Err(TaskrsError::Channel("store down".to_owned()));
            }
            self.stored.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn get(&self, _task_id: Uuid) -> TaskrsResult<Option<TaskResult>> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn record_result_stores_success_and_acks() {
        let store = RecordingStore::default();
        let decision = record_result(
            &store,
            TaskResult::Success {
                task_id: Uuid::new_v4(),
                output: serde_json::json!(42),
            },
        )
        .await;
        assert_eq!(decision, OnErrorDecision::Ack);
        assert_eq!(store.stored.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn record_result_stores_terminal_errors() {
        for decision in [OnErrorDecision::Drop, OnErrorDecision::Ack] {
            let store = RecordingStore::default();
            let returned = record_result(
                &store,
                TaskResult::Error {
                    task_id: Uuid::new_v4(),
                    message: "boom".to_owned(),
                    decision,
                },
            )
            .await;
            assert_eq!(returned, decision);
            assert_eq!(store.stored.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn record_result_never_stores_retries() {
        for decision in [
            OnErrorDecision::Retry,
            OnErrorDecision::RetryDelay(Duration::from_secs(5)),
        ] {
            let store = RecordingStore::default();
            let returned = record_result(
                &store,
                TaskResult::Error {
                    task_id: Uuid::new_v4(),
                    message: "boom".to_owned(),
                    decision,
                },
            )
            .await;
            assert_eq!(returned, decision);
            assert_eq!(
                store.stored.load(Ordering::SeqCst),
                0,
                "retries must stay unstored so wait_result spans them"
            );
        }
    }

    #[tokio::test]
    async fn record_result_survives_a_failing_store() {
        let store = RecordingStore {
            fail_store: true,
            ..Default::default()
        };
        // Decision is still returned; the failure is only logged.
        let decision = record_result(
            &store,
            TaskResult::Success {
                task_id: Uuid::new_v4(),
                output: serde_json::json!(1),
            },
        )
        .await;
        assert_eq!(decision, OnErrorDecision::Ack);
    }

    #[tokio::test]
    async fn wait_result_typed_rejects_output_of_the_wrong_shape() {
        use crate::result_stores::InMemoryResultStore;
        let store = InMemoryResultStore::new();
        let task_id = Uuid::new_v4();
        store
            .store(TaskResult::Success {
                task_id,
                output: serde_json::json!("not a number"),
            })
            .await
            .unwrap();
        let err = store
            .wait_result_typed::<DoubleTask>(task_id, None, Some(Duration::from_secs(1)))
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::Json(_)), "{err}");
    }

    #[test]
    fn task_id_and_is_success_cover_both_variants() {
        let id = Uuid::new_v4();
        let success = TaskResult::Success {
            task_id: id,
            output: serde_json::json!(1),
        };
        let error = TaskResult::Error {
            task_id: id,
            message: "x".to_owned(),
            decision: OnErrorDecision::Drop,
        };
        assert_eq!(success.task_id(), id);
        assert_eq!(error.task_id(), id);
        assert!(success.is_success());
        assert!(!error.is_success());
    }
}
