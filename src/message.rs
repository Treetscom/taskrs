#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskrsMessage<T> {
    pub task_id: uuid::Uuid,
    pub task_name: String,
    pub payload: T,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serde_round_trip_preserves_fields() {
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: serde_json::json!({"value": 42}),
        };
        let json = serde_json::to_string(&message).unwrap();
        let decoded: TaskrsMessage<serde_json::Value> = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn typed_payload_round_trip() {
        let message = TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.double".to_owned(),
            payload: 21_u32,
        };
        let decoded: TaskrsMessage<u32> =
            serde_json::from_slice(&serde_json::to_vec(&message).unwrap()).unwrap();
        assert_eq!(decoded.payload, 21);
    }

    #[test]
    fn deserializing_invalid_json_fails() {
        assert!(serde_json::from_str::<TaskrsMessage<serde_json::Value>>("nope").is_err());
        // Wrong payload type for a typed envelope is a Json error too,
        // which is what registry dispatch surfaces.
        assert!(serde_json::from_str::<TaskrsMessage<u32>>(
            r#"{"task_id":"00000000-0000-0000-0000-000000000000","task_name":"t","payload":"x"}"#
        )
        .is_err());
    }
}
