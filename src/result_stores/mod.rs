pub mod memory;
#[cfg(feature = "redis")]
pub mod redis;

pub use memory::InMemoryResultStore;
#[cfg(feature = "redis")]
pub use redis::RedisResultStore;
