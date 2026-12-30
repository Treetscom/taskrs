use crate::{TaskrsResult, message::TaskrsMessage, serializer::TaskrsSerializer};

/// [`TaskrsSerializer`] backed by JSON. This is the default wire
/// format for every engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonSerializer;

impl TaskrsSerializer for JsonSerializer {
    fn serialize<Payload: serde::Serialize>(
        &self,
        msg: &TaskrsMessage<Payload>,
    ) -> TaskrsResult<Vec<u8>> {
        Ok(serde_json::to_vec(msg)?)
    }

    fn deserialize(&self, bytes: &[u8]) -> TaskrsResult<TaskrsMessage<serde_json::Value>> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::TaskrsMessage;

    #[test]
    fn envelope_round_trips_through_value() {
        let serializer = JsonSerializer;
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: serde_json::json!({"value": 42}),
        };
        let bytes = serializer.serialize(&message).unwrap();
        let decoded = serializer.deserialize(&bytes).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn typed_envelope_round_trips_through_value() {
        let serializer = JsonSerializer;
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.double".to_owned(),
            payload: 21_u32,
        };
        let decoded = serializer
            .deserialize(&serializer.serialize(&message).unwrap())
            .unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.double");
        assert_eq!(decoded.payload, serde_json::json!(21));
    }

    #[test]
    fn deserializing_invalid_bytes_is_a_json_error() {
        let serializer = JsonSerializer;
        let err = serializer.deserialize(b"not json").unwrap_err();
        assert!(matches!(err, crate::TaskrsError::Json(_)), "{err}");
    }
}
