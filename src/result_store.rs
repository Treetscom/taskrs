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
