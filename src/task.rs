use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OnErrorDecision {
    Retry,
    RetryDelay(Duration),
    Drop,
    Ack,
}

pub trait Task {
    const TASK_NAME: &'static str;
    type Payload: serde::de::DeserializeOwned + serde::ser::Serialize + Send + 'static;
    type Output: serde::de::DeserializeOwned + serde::ser::Serialize + Send + 'static;
    type Context: Send + Sync + Clone + 'static;
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::Retry
    }

    // Declared as `impl Future` (not `async fn`) so the returned
    // future is guaranteed `Send`: the registry spawns handlers on
    // worker threads. Implementations should still write
    // `async fn handle(...)` — it desugars to exactly this shape.
    fn handle(
        context: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + std::marker::Send;
}
