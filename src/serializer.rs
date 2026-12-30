use crate::{TaskrsResult, message::TaskrsMessage};

/// Wire format used by a [`crate::TaskEngine`] to send and receive
/// [`crate::TaskrsMessage`]s.
///
/// Engines serialize typed envelopes on the send path and decode
/// incoming bytes into `TaskrsMessage<serde_json::Value>` on the
/// receive path; the registry then converts the `Value` payload into
/// the task's typed payload. Implementations therefore only need to
/// handle self-describing formats (JSON, `MessagePack`, CBOR, ...):
/// payloads that need a non-self-describing format (bincode,
/// postcard, ...) are encoded into an opaque `String` by the task
/// itself before sending.
///
/// `serialize` is generic over the payload type, so the trait is not
/// object-safe: engines are generic over a concrete `S` instead of
/// holding a `dyn TaskrsSerializer`.
pub trait TaskrsSerializer: Send + Sync {
    /// Serialize a typed envelope into wire bytes.
    fn serialize<Payload: serde::Serialize>(
        &self,
        msg: &TaskrsMessage<Payload>,
    ) -> TaskrsResult<Vec<u8>>;

    /// Deserialize wire bytes into an envelope with a
    /// `serde_json::Value` payload.
    fn deserialize(&self, bytes: &[u8]) -> TaskrsResult<TaskrsMessage<serde_json::Value>>;
}
