use std::collections::HashMap;

use crate::{TaskrsResult, TaskrsSerializer, message::TaskrsMessage};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct TaskiqMessageFormat<'a, Payload> {
    task_id: &'a str,
    task_name: &'a str,
    labels: HashMap<String, String>,
    labels_types: Option<HashMap<String, String>>,
    args: Vec<String>,
    kwargs: Payload,
}

pub struct TaskiqSerializer;

impl TaskrsSerializer for TaskiqSerializer {
    fn serialize<Payload: serde::Serialize>(
        &self,
        msg: &TaskrsMessage<Payload>,
    ) -> TaskrsResult<Vec<u8>> {
        Ok(serde_json::to_vec(&TaskiqMessageFormat {
            task_id: &msg.task_id.to_string(),
            task_name: &msg.task_name,
            labels: HashMap::new(),
            labels_types: None,
            args: vec![],
            kwargs: &msg.payload,
        })?)
    }

    fn deserialize(&self, bytes: &[u8]) -> TaskrsResult<TaskrsMessage<serde_json::Value>> {
        let message: TaskiqMessageFormat<serde_json::Value> = serde_json::from_slice(bytes)?;
        Ok(TaskrsMessage {
            task_id: message.task_id.parse()?,
            task_name: message.task_name.to_owned(),
            payload: message.kwargs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_round_trips_through_taskiq_format() {
        let serializer = TaskiqSerializer;
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: serde_json::json!({"value": 42}),
        };
        let bytes = serializer.serialize(&message).unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["task_id"], message.task_id.to_string());
        assert_eq!(wire["task_name"], "test.echo");
        assert_eq!(wire["kwargs"], serde_json::json!({"value": 42}));

        let decoded = serializer.deserialize(&bytes).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn invalid_task_id_is_a_uuid_error() {
        let serializer = TaskiqSerializer;
        let bytes = br#"{"task_id":"not-a-uuid","task_name":"test.echo","labels":{},"labels_types":null,"args":[],"kwargs":{}}"#;
        let err = serializer.deserialize(bytes).unwrap_err();
        assert!(matches!(err, crate::TaskrsError::Uuid(_)), "{err}");
    }

    #[test]
    fn invalid_json_is_a_json_error() {
        let serializer = TaskiqSerializer;
        let err = serializer.deserialize(b"not json").unwrap_err();
        assert!(matches!(err, crate::TaskrsError::Json(_)), "{err}");
    }
}
