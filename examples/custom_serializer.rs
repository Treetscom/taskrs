use aes_gcm::{
    Aes256Gcm,
    aead::{Aead, AeadCore, Generate, Key, KeyInit, array::typenum::Unsigned},
};
use taskrs::{
    InMemoryEngine, InMemoryResultStore, ResultStore, Task, TaskEngine, TaskMeta, TaskRegistry,
    TaskrsSerializer,
};

#[derive(Clone, Copy)]
pub struct SimpleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SimpleTaskInput {
    pub one: String,
    pub two: String,
}

pub struct SimpleTaskMeta;

impl TaskMeta for SimpleTaskMeta {
    const TASK_NAME: &'static str = "treets.intree_api.simple";
    type Payload = SimpleTaskInput;
    type Output = ();
    type Error = std::io::Error;
}

#[allow(clippy::unused_async_trait_impl)]
impl Task for SimpleTask {
    type Meta = SimpleTaskMeta;
    type Context = ();
    #[tracing::instrument(skip(data), fields(task = SimpleTaskMeta::TASK_NAME))]
    async fn handle(
        (): Self::Context,
        data: <Self::Meta as TaskMeta>::Payload,
    ) -> Result<<Self::Meta as TaskMeta>::Output, <Self::Meta as TaskMeta>::Error> {
        tracing::info!(?data, "got data");
        Ok(())
    }
}

/// Wire format that JSON-encodes the envelope and AES-256-GCM encrypts
/// it. The nonce is prepended to the ciphertext, so the layout is:
///
/// ```text
/// [12-byte nonce | ciphertext (+ 16-byte GCM tag)]
/// ```
///
/// `Aes256Gcm` is `AesGcm<Aes256, U12>`: a 96-bit (12-byte) nonce,
/// generated fresh for every message. The nonce is not secret, which
/// is why it can travel in the clear next to the ciphertext; the key
/// is the secret and must be shared between sender and receiver.
#[derive(Clone)]
pub struct EncodingSerializer {
    cipher: Aes256Gcm,
}

/// Length of an `Aes256Gcm` nonce in bytes, derived from the cipher
/// itself: `AeadCore::NonceSize` is the type-level nonce size (`U12`
/// for `Aes256Gcm`), and `Unsigned::USIZE` projects it to a number.
/// Swapping the cipher type updates this automatically.
const NONCE_LEN: usize = <Aes256Gcm as AeadCore>::NonceSize::USIZE;

impl EncodingSerializer {
    #[must_use]
    pub fn new(key: &Key<Aes256Gcm>) -> Self {
        Self {
            cipher: Aes256Gcm::new(key),
        }
    }
}

impl TaskrsSerializer for EncodingSerializer {
    fn serialize<Payload: serde::Serialize>(
        &self,
        msg: &taskrs::TaskrsMessage<Payload>,
    ) -> taskrs::TaskrsResult<Vec<u8>> {
        let data = serde_json::to_vec(msg)
            .map_err(|err| taskrs::TaskrsError::Serialization(Box::new(err)))?;
        // A fresh random nonce per message: reusing a nonce with the
        // same key breaks GCM's confidentiality and authenticity.
        let nonce = aes_gcm::aead::Nonce::<Aes256Gcm>::generate();
        let encrypted = self
            .cipher
            .encrypt(&nonce, data.as_slice())
            .map_err(|err| taskrs::TaskrsError::Serialization(Box::new(err)))?;

        let mut wire = nonce.to_vec();
        wire.extend_from_slice(&encrypted);
        Ok(wire)
    }

    fn deserialize(
        &self,
        bytes: &[u8],
    ) -> taskrs::TaskrsResult<taskrs::TaskrsMessage<serde_json::Value>> {
        let (nonce_bytes, ciphertext) = bytes.split_at_checked(NONCE_LEN).ok_or_else(|| {
            taskrs::TaskrsError::Serialization(Box::new(std::io::Error::other(format!(
                "ciphertext shorter than the {NONCE_LEN}-byte nonce prefix"
            ))))
        })?;
        let nonce: &aes_gcm::aead::Nonce<Aes256Gcm> = nonce_bytes
            .try_into()
            .map_err(|err| taskrs::TaskrsError::Serialization(Box::new(err)))?;
        let plaintext = self
            .cipher
            .decrypt(nonce, ciphertext)
            .map_err(|err| taskrs::TaskrsError::Serialization(Box::new(err)))?;
        Ok(serde_json::from_slice(&plaintext)?)
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    // Example only: generate a fresh key per run and share it between
    // the send and listen sides via this one engine. In production,
    // load the same key from a secret manager on both sides.
    let key = Key::<Aes256Gcm>::generate();
    let engine = InMemoryEngine::new_with_serializer(EncodingSerializer::new(&key));
    let store = InMemoryResultStore::new();

    let mut registry = TaskRegistry::new(());
    registry.register::<SimpleTask>().unwrap();

    // Queued in the channel; `listen` picks it up below.
    let task_id = engine
        .send::<SimpleTaskMeta>(SimpleTaskInput {
            one: "one".to_string(),
            two: "two".to_string(),
        })
        .await
        .unwrap();

    tracing::info!(task_id = %task_id, "sent task");

    let store_task = store.clone();
    let engine_task = tokio::spawn(async move {
        tracing::info!("listening");
        engine.listen(registry, store_task).await.unwrap();
    });

    let wait_task = store.wait_result_typed::<SimpleTaskMeta>(task_id, None, None);

    tokio::select! {
        waited = wait_task => {
            tracing::info!("Task completed with: {waited:?}");
        },
        engine = engine_task => {
            tracing::info!("Engine stopped: {engine:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_round_trips_through_encryption() {
        let key = Key::<Aes256Gcm>::generate();
        let serializer = EncodingSerializer::new(&key);
        let message = taskrs::TaskrsMessage {
            task_id: uuid::Uuid::new_v4(),
            task_name: "test.echo".to_owned(),
            payload: serde_json::json!({"value": 42}),
        };
        let wire = serializer.serialize(&message).unwrap();
        // The first 12 bytes are the nonce, not part of the ciphertext.
        assert!(wire.len() > NONCE_LEN);
        let decoded = serializer.deserialize(&wire).unwrap();
        assert_eq!(decoded.task_id, message.task_id);
        assert_eq!(decoded.task_name, "test.echo");
        assert_eq!(decoded.payload, serde_json::json!({"value": 42}));
    }

    #[test]
    fn truncated_wire_bytes_are_a_serialization_error() {
        let key = Key::<Aes256Gcm>::generate();
        let serializer = EncodingSerializer::new(&key);
        let err = serializer.deserialize(&[0u8; NONCE_LEN - 1]).unwrap_err();
        assert!(
            matches!(err, taskrs::TaskrsError::Serialization(_)),
            "{err}"
        );
    }
}
