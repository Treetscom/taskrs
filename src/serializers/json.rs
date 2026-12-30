use crate::{TaskrsResult, serializer::TaskrsSerializer};

/// [`TaskrsSerializer`] backed by JSON. This is the default wire
/// format for every engine.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonSerializer;

impl TaskrsSerializer for JsonSerializer {
    fn serialize<T: serde::Serialize>(&self, value: &T) -> TaskrsResult<Vec<u8>> {
        Ok(serde_json::to_vec(value)?)
    }

    fn deserialize<T: serde::de::DeserializeOwned>(&self, bytes: &[u8]) -> TaskrsResult<T> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::TaskrsMessage;

    #[test]
    fn round_trip_preserves_typed_value() {
        let serializer = JsonSerializer;
        let bytes = serializer.serialize(&21_u32).unwrap();
        assert_eq!(serializer.deserialize::<u32>(&bytes).unwrap(), 21);
    }

    #[test]
    fn envelope_round_trips_through_value() {
        let serializer = JsonSerializer;
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: serde_json::json!({"value": 42}),
        };
        let bytes = serializer.serialize(&message).unwrap();
        let decoded: TaskrsMessage<serde_json::Value> = serializer.deserialize(&bytes).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn deserializing_invalid_bytes_is_a_json_error() {
        let serializer = JsonSerializer;
        let err = serializer
            .deserialize::<TaskrsMessage<serde_json::Value>>(b"not json")
            .unwrap_err();
        assert!(matches!(err, crate::TaskrsError::Json(_)), "{err}");
    }
}
