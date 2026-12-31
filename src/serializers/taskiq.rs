use std::collections::HashMap;

use crate::{TaskrsError, TaskrsResult, TaskrsSerializer, message::TaskrsMessage};

/// Wire shape of a taskiq `TaskiqMessage` (taskiq 0.13), as produced by
/// the default `ProxyFormatter` + a JSON-family serializer (intree-api
/// uses `ORJSONSerializer`).
///
/// Field types follow the Python side, not intuition:
///
/// - `labels` values are always strings: the kicker stringifies every
///   label with `prepare_label`.
/// - `labels_types` maps a label name to a `LabelType` int enum
///   (e.g. `{"retry_on_error": 4}` for a bool), and is `{}` when the
///   task has no labels.
/// - `args` are arbitrary JSON values (positional calls). taskrs tasks
///   are kwargs-only, so `args` is parsed for tolerance and ignored;
///   the payload is always `kwargs`.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct TaskiqMessageFormat {
    task_id: String,
    task_name: String,
    labels: HashMap<String, String>,
    #[serde(default)]
    labels_types: Option<HashMap<String, i64>>,
    args: Vec<serde_json::Value>,
    kwargs: HashMap<String, serde_json::Value>,
}

/// Serializes envelopes in taskiq's `TaskiqMessage` format, so a
/// taskiq broker (e.g. intree-api's NATS broker) and a taskrs engine
/// can read each other's messages.
///
/// Only kwargs are supported: the payload must serialize to a JSON
/// object, which becomes `kwargs`; positional `args` are always
/// emitted as `[]`. Serializing a non-object payload is an error.
#[derive(Debug, Default, Clone, Copy)]
pub struct TaskiqSerializer;

impl TaskrsSerializer for TaskiqSerializer {
    fn serialize<Payload: serde::Serialize>(
        &self,
        msg: &TaskrsMessage<Payload>,
    ) -> TaskrsResult<Vec<u8>> {
        let payload = serde_json::to_value(&msg.payload)?;
        let serde_json::Value::Object(kwargs) = payload else {
            return Err(TaskrsError::Serialization(Box::new(std::io::Error::other(
                "taskiq messages are kwargs-only: payload must serialize to a JSON object",
            ))));
        };
        Ok(serde_json::to_vec(&TaskiqMessageFormat {
            task_id: msg.task_id.to_string(),
            task_name: msg.task_name.clone(),
            labels: HashMap::new(),
            labels_types: Some(HashMap::new()),
            args: Vec::new(),
            kwargs: kwargs.into_iter().collect(),
        })?)
    }

    fn deserialize(&self, bytes: &[u8]) -> TaskrsResult<TaskrsMessage<serde_json::Value>> {
        let message: TaskiqMessageFormat = serde_json::from_slice(bytes)?;
        // `Uuid::parse_str` accepts both the hyphenated form taskrs
        // emits and taskiq's `uuid4().hex` (no hyphens).
        Ok(TaskrsMessage {
            task_id: message.task_id.parse()?,
            task_name: message.task_name,
            payload: serde_json::Value::Object(message.kwargs.into_iter().collect()),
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
        assert_eq!(wire["labels"], serde_json::json!({}));
        assert_eq!(wire["labels_types"], serde_json::json!({}));
        assert_eq!(wire["args"], serde_json::json!([]));
        assert_eq!(wire["kwargs"], serde_json::json!({"value": 42}));

        let decoded = serializer.deserialize(&bytes).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn deserializes_python_message_with_typed_labels() {
        // Python kicker output for `@broker.task(..., retry_on_error=False)`:
        // label values are stringified, `labels_types` holds the int enum.
        let serializer = TaskiqSerializer;
        let bytes = br#"{"task_id":"deadbeefdeadbeefdeadbeefdeadbeef","task_name":"test.echo","labels":{"retry_on_error":"False"},"labels_types":{"retry_on_error":4},"args":[],"kwargs":{"value":21}}"#;
        let decoded = serializer.deserialize(bytes).unwrap();
        assert_eq!(
            decoded.task_id.to_string(),
            "deadbeef-dead-beef-dead-beefdeadbeef"
        );
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 21}));
    }

    #[test]
    fn deserializes_python_hex_task_id() {
        let serializer = TaskiqSerializer;
        let bytes = br#"{"task_id":"0123456789abcdef0123456789abcdef","task_name":"test.echo","labels":{},"labels_types":{},"args":[],"kwargs":{}}"#;
        assert_eq!(
            serializer.deserialize(bytes).unwrap().task_id.to_string(),
            "01234567-89ab-cdef-0123-456789abcdef"
        );
    }

    #[test]
    fn positional_args_are_tolerated_but_ignored() {
        // kwargs-only contract: a Python `.kiq(123)` call parses (args
        // are arbitrary JSON), but the payload comes from kwargs only.
        let serializer = TaskiqSerializer;
        let bytes = br#"{"task_id":"deadbeefdeadbeefdeadbeefdeadbeef","task_name":"test.echo","labels":{},"labels_types":{},"args":[123,"x"],"kwargs":{"value":7}}"#;
        assert_eq!(
            serializer.deserialize(bytes).unwrap().payload,
            serde_json::json!({"value": 7})
        );
    }

    #[test]
    fn non_object_payload_is_rejected_on_serialize() {
        let serializer = TaskiqSerializer;
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: 21_u32,
        };
        assert!(matches!(
            serializer.serialize(&message),
            Err(TaskrsError::Serialization(_))
        ));
    }

    #[test]
    fn invalid_task_id_is_a_uuid_error() {
        let serializer = TaskiqSerializer;
        let bytes = br#"{"task_id":"not-a-uuid","task_name":"test.echo","labels":{},"labels_types":null,"args":[],"kwargs":{}}"#;
        let err = serializer.deserialize(bytes).unwrap_err();
        assert!(matches!(err, TaskrsError::Uuid(_)), "{err}");
    }

    #[test]
    fn invalid_json_is_a_json_error() {
        let serializer = TaskiqSerializer;
        let err = serializer.deserialize(b"not json").unwrap_err();
        assert!(matches!(err, TaskrsError::Json(_)), "{err}");
    }
}
