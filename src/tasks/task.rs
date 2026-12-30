use crate::error::TaskrsResult;

pub trait Task {
    const TASK_NAME: &'static str;
    type Payload: serde::de::DeserializeOwned + serde::ser::Serialize + 'static;
    type Output: serde::ser::Serialize + 'static;
    type Context: Send + Sync + Clone + 'static;

    fn handle(
        context: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = TaskrsResult<Self::Output>> + std::marker::Send;
}
