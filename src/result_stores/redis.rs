use std::time::Duration;

use redis::{AsyncCommands, SetExpiry, SetOptions};
use uuid::Uuid;

use crate::{ResultStore, TaskResult, TaskrsResult};

/// Redis-backed [`ResultStore`], pooled with `bb8`.
///
/// Results are stored as JSON under `"{key_prefix}{task_id}"`.
/// Use [`with_ttl`](Self::with_ttl) to expire entries; by default
/// they persist until evicted or flushed.
#[derive(Clone)]
pub struct RedisResultStore {
    pool: bb8::Pool<redis::Client>,
    key_prefix: String,
    ttl: Option<Duration>,
}

impl RedisResultStore {
    /// Build a connection pool for the given Redis URL. Connections
    /// are opened lazily on first checkout.
    pub async fn new(url: impl redis::IntoConnectionInfo) -> TaskrsResult<Self> {
        Ok(Self {
            pool: bb8::Pool::builder()
                .build(redis::Client::open(url)?)
                .await?,
            key_prefix: "taskrs:result:".to_owned(),
            ttl: None,
        })
    }

    /// Override the key prefix (default `"taskrs:result:"`).
    #[must_use]
    pub fn with_key_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.key_prefix = prefix.into();
        self
    }

    /// Expire stored results after `ttl` instead of persisting them.
    #[must_use]
    pub const fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    fn key(&self, task_id: Uuid) -> String {
        format!("{}{task_id}", self.key_prefix)
    }
}

impl ResultStore for RedisResultStore {
    async fn store(&self, result: TaskResult) -> TaskrsResult<()> {
        let mut conn = self.pool.get().await?;
        let mut options = SetOptions::default();
        if let Some(ttl) = self.ttl {
            options = options.with_expiration(SetExpiry::PX(
                u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX),
            ));
        }
        let _: Option<String> = conn
            .set_options(
                self.key(result.task_id()),
                serde_json::to_string(&result)?,
                options,
            )
            .await?;
        Ok(())
    }

    async fn get(&self, task_id: Uuid) -> TaskrsResult<Option<TaskResult>> {
        let mut conn = self.pool.get().await?;
        let raw: Option<String> = conn.get(self.key(task_id)).await?;
        match raw {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use uuid::Uuid;

    use super::*;
    use crate::{OnErrorDecision, TaskrsError};

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn redis_result_store_round_trip() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let store = RedisResultStore::new(url)
            .await
            .unwrap()
            .with_ttl(Duration::from_secs(60));
        let task_id = Uuid::new_v4();
        let result = TaskResult::Success {
            task_id,
            output: serde_json::json!(42),
        };

        store.store(result.clone()).await.unwrap();
        assert_eq!(store.get(task_id).await.unwrap(), Some(result.clone()));
        assert_eq!(
            store
                .wait_result(task_id, None, Some(Duration::from_secs(1)))
                .await
                .unwrap(),
            result
        );

        // A second store overwrites the first.
        let replacement = TaskResult::Error {
            task_id,
            message: "boom".to_owned(),
            decision: OnErrorDecision::Drop,
        };
        store.store(replacement.clone()).await.unwrap();
        assert_eq!(store.get(task_id).await.unwrap(), Some(replacement));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn redis_result_store_wait_result_times_out_when_absent() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let store = RedisResultStore::new(url).await.unwrap();

        let err = store
            .wait_result(Uuid::new_v4(), None, Some(Duration::from_millis(30)))
            .await
            .unwrap_err();
        assert!(matches!(err, TaskrsError::ResultTimeout(_)));
    }

    #[test]
    fn new_rejects_an_unparseable_url_without_connecting() {
        // Client::open parses eagerly; no server is needed to fail here.
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(RedisResultStore::new("not a redis url"));
        let Err(err) = result else {
            panic!("unparseable URL must fail");
        };
        assert!(matches!(err, TaskrsError::Redis(_)), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn redis_result_store_without_ttl_and_with_custom_prefix() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let prefix = format!("taskrs:test:{}", Uuid::new_v4());
        let store = RedisResultStore::new(url.clone())
            .await
            .unwrap()
            .with_key_prefix(format!("{prefix}:result:"));
        let task_id = Uuid::new_v4();

        assert_eq!(store.get(task_id).await.unwrap(), None);

        let result = TaskResult::Success {
            task_id,
            output: serde_json::json!("persisted"),
        };
        store.store(result.clone()).await.unwrap();
        assert_eq!(store.get(task_id).await.unwrap(), Some(result));

        // The custom prefix is observable through a raw client.
        let mut raw = redis::Client::open(url)
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let stored: Option<String> =
            redis::AsyncCommands::get(&mut raw, format!("{prefix}:result:{task_id}"))
                .await
                .unwrap();
        assert!(stored.is_some(), "expected result under the custom prefix");
        // No TTL was set, so the entry has no expiry.
        let ttl: i64 = redis::AsyncCommands::pttl(&mut raw, format!("{prefix}:result:{task_id}"))
            .await
            .unwrap();
        assert_eq!(ttl, -1);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn redis_result_store_get_rejects_corrupt_json() {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let store = RedisResultStore::new(url.clone()).await.unwrap();
        let task_id = Uuid::new_v4();
        let mut raw = redis::Client::open(url)
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: () =
            redis::AsyncCommands::set(&mut raw, format!("taskrs:result:{task_id}"), "{corrupt")
                .await
                .unwrap();

        let err = store.get(task_id).await.unwrap_err();
        assert!(matches!(err, TaskrsError::Json(_)), "{err}");
    }
}
