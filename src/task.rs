use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum OnErrorDecision {
    Retry,
    RetryDelay(Duration),
    Drop,
    Ack,
}

pub trait TaskMeta {
    const TASK_NAME: &'static str;
    type Payload: serde::de::DeserializeOwned + serde::ser::Serialize + Send + 'static;
    type Output: serde::de::DeserializeOwned + serde::ser::Serialize + Send + 'static;
    type Error: std::error::Error + Send + Sync + 'static;
}

pub trait Task {
    type Meta: TaskMeta + 'static;
    type Context: Send + Sync + Clone + 'static;

    fn on_error(_error: &<Self::Meta as TaskMeta>::Error) -> OnErrorDecision {
        OnErrorDecision::Retry
    }

    // Declared as `impl Future` (not `async fn`) so the returned
    // future is guaranteed `Send`: the registry spawns handlers on
    // worker threads. Implementations should still write
    // `async fn handle(...)` — it desugars to exactly this shape.
    fn handle(
        context: Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> impl std::future::Future<
        Output = Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error>,
    > + std::marker::Send;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct DefaultDecisionTask;

    struct DefaultDecisionTaskMeta;

    impl TaskMeta for DefaultDecisionTaskMeta {
        const TASK_NAME: &'static str = "test.default_decision";
        type Payload = ();
        type Output = ();
        type Error = std::io::Error;
    }

    #[allow(clippy::unused_async_trait_impl)]
    impl Task for DefaultDecisionTask {
        type Meta = DefaultDecisionTaskMeta;
        type Context = ();
        async fn handle(
            _ctx: Self::Context,
            _data: <Self::Meta as TaskMeta>::Payload,
        ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
            Ok(())
        }
    }

    #[test]
    fn default_on_error_is_retry() {
        assert_eq!(
            DefaultDecisionTask::on_error(&std::io::Error::other("boom")),
            OnErrorDecision::Retry
        );
    }

    #[test]
    fn decision_is_copy_eq_and_serializes() {
        let decisions = [
            OnErrorDecision::Retry,
            OnErrorDecision::RetryDelay(Duration::from_secs(5)),
            OnErrorDecision::Drop,
            OnErrorDecision::Ack,
        ];
        for decision in decisions {
            let copied = decision; // Copy
            assert_eq!(copied, decision);
            let json = serde_json::to_string(&decision).unwrap();
            assert_eq!(
                serde_json::from_str::<OnErrorDecision>(&json).unwrap(),
                decision
            );
            assert_ne!(format!("{decision:?}"), "");
        }
        assert_ne!(OnErrorDecision::Retry, OnErrorDecision::Drop);
        assert_ne!(
            OnErrorDecision::RetryDelay(Duration::from_secs(1)),
            OnErrorDecision::RetryDelay(Duration::from_secs(2))
        );
    }
}
