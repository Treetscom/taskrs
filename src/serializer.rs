use crate::TaskrsResult;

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
/// The methods are generic over the value, so the trait is not
/// object-safe: engines are generic over a concrete `S` instead of
/// holding a `dyn TaskrsSerializer`.
pub trait TaskrsSerializer: Send + Sync {
    /// Serialize `value` into wire bytes.
    fn serialize<T: serde::Serialize>(&self, value: &T) -> TaskrsResult<Vec<u8>>;

    /// Deserialize wire bytes back into `T`.
    fn deserialize<T: serde::de::DeserializeOwned>(&self, bytes: &[u8]) -> TaskrsResult<T>;
}
