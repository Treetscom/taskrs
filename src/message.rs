#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskrsMessage<T> {
    pub task_id: uuid::Uuid,
    pub task_name: String,
    pub payload: T,
}
