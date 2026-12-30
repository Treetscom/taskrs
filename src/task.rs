#[derive(Debug, Clone, Copy)]
pub enum OnErrorDecision {
    Retry,
    Drop,
    Ack,
    DeadLetter,
}

pub trait Task {
    const TASK_NAME: &'static str;
    type Payload: serde::de::DeserializeOwned + serde::ser::Serialize + 'static;
    type Output: serde::de::DeserializeOwned + serde::ser::Serialize + 'static;
    type Context: Send + Sync + Clone + 'static;
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_error(_error: &Self::Error) -> OnErrorDecision {
        OnErrorDecision::Retry
    }

    fn handle(
        context: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + std::marker::Send;
}
