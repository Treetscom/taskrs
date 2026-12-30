pub trait Task {
    const TASK_NAME: &'static str;
    type Payload: serde::de::DeserializeOwned + serde::ser::Serialize + 'static;
    type Output: serde::de::DeserializeOwned + serde::ser::Serialize + 'static;
    type Context: Send + Sync + Clone + 'static;
    type Error: std::error::Error + Send + Sync + 'static;

    fn handle(
        context: Self::Context,
        data: Self::Payload,
    ) -> impl std::future::Future<Output = Result<Self::Output, Self::Error>> + std::marker::Send;
}
