use std::{collections::HashMap, sync::Arc};

use uuid::Uuid;

use crate::{ResultStore, TaskResult, TaskrsResult};

/// Process-local [`ResultStore`] backed by an `Arc<RwLock<HashMap>>`.
/// Results are lost when the process exits.
#[derive(Debug, Default, Clone)]
pub struct InMemoryResultStore {
    inner: Arc<tokio::sync::RwLock<HashMap<Uuid, TaskResult>>>,
}

impl InMemoryResultStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl ResultStore for InMemoryResultStore {
    async fn store(&self, result: TaskResult) -> TaskrsResult<()> {
        self.inner.write().await.insert(result.task_id(), result);
        Ok(())
    }

    async fn get(&self, task_id: Uuid) -> TaskrsResult<Option<TaskResult>> {
        Ok(self.inner.read().await.get(&task_id).cloned())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use uuid::Uuid;

    use super::*;
    use crate::{OnErrorDecision, Task, TaskrsError};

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

    #[tokio::test]
    async fn wait_result_typed_deserializes_output() {
        let store = InMemoryResultStore::new();
        let task_id = Uuid::new_v4();
        store
            .store(TaskResult::Success {
                task_id,
                output: serde_json::json!(42),
            })
            .await
            .unwrap();

        let result = store
            .wait_result_typed::<DoubleTask>(task_id, None, Some(Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(
            result,
            TaskResult::Success {
                task_id,
                output: 42
            }
        );
    }

    #[tokio::test]
    async fn wait_result_typed_passes_errors_through_untyped() {
        let store = InMemoryResultStore::new();
        let task_id = Uuid::new_v4();
        store
            .store(TaskResult::Error {
                task_id,
                message: "boom".to_owned(),
                decision: OnErrorDecision::Drop,
            })
            .await
            .unwrap();

        let result = store
            .wait_result_typed::<DoubleTask>(task_id, None, Some(Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(
            result,
            TaskResult::Error {
                task_id,
                message: "boom".to_owned(),
                decision: OnErrorDecision::Drop,
            }
        );
    }

    #[tokio::test]
    async fn wait_result_returns_already_stored_result() {
        let store = InMemoryResultStore::new();
        let result = TaskResult::Success {
            task_id: Uuid::new_v4(),
            output: serde_json::json!(42),
        };
        store.store(result.clone()).await.unwrap();

        assert_eq!(
            store
                .wait_result(result.task_id(), None, Some(Duration::from_secs(1)))
                .await
                .unwrap(),
            result
        );
    }

    #[tokio::test]
    async fn wait_result_waits_for_late_store() {
        let store = InMemoryResultStore::new();
        let task_id = Uuid::new_v4();

        let writer = store.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            writer
                .store(TaskResult::Success {
                    task_id,
                    output: serde_json::json!("done"),
                })
                .await
                .unwrap();
        });

        let result = store
            .wait_result(
                task_id,
                Some(Duration::from_millis(5)),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(result.task_id(), task_id);
        assert!(result.is_success());
    }

    #[tokio::test]
    async fn wait_result_times_out_when_nothing_is_stored() {
        let store = InMemoryResultStore::new();
        let err = store
            .wait_result(Uuid::new_v4(), None, Some(Duration::from_millis(30)))
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::ResultTimeout(_)));
    }

    #[tokio::test]
    async fn get_returns_none_for_unknown_id() {
        let store = InMemoryResultStore::new();
        assert_eq!(store.get(Uuid::new_v4()).await.unwrap(), None);
        assert_eq!(
            InMemoryResultStore::default()
                .get(Uuid::new_v4())
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn storing_twice_under_one_id_overwrites() {
        let store = InMemoryResultStore::new();
        let task_id = Uuid::new_v4();
        store
            .store(TaskResult::Success {
                task_id,
                output: serde_json::json!(1),
            })
            .await
            .unwrap();
        store
            .store(TaskResult::Error {
                task_id,
                message: "boom".to_owned(),
                decision: OnErrorDecision::Drop,
            })
            .await
            .unwrap();
        assert_eq!(
            store.get(task_id).await.unwrap(),
            Some(TaskResult::Error {
                task_id,
                message: "boom".to_owned(),
                decision: OnErrorDecision::Drop,
            })
        );
    }

    #[tokio::test]
    async fn clones_share_the_same_results() {
        let store = InMemoryResultStore::new();
        let clone = store.clone();
        let result = TaskResult::Success {
            task_id: Uuid::new_v4(),
            output: serde_json::json!("shared"),
        };
        clone.store(result.clone()).await.unwrap();
        assert_eq!(store.get(result.task_id()).await.unwrap(), Some(result));
    }

    #[tokio::test]
    async fn wait_result_with_no_timeout_returns_immediately_when_stored() {
        let store = InMemoryResultStore::new();
        let result = TaskResult::Success {
            task_id: Uuid::new_v4(),
            output: serde_json::json!("ready"),
        };
        store.store(result.clone()).await.unwrap();

        assert_eq!(
            store
                .wait_result(result.task_id(), None, None)
                .await
                .unwrap(),
            result
        );
    }
}
