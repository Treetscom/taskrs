mod config;
mod error;
mod state;

use std::time::Duration;

use clap::Parser;
use config::Config;
use error::{AppError, AppResult};
use redis::AsyncTypedCommands;
use state::AppState;

use crate::{
    nats_engine::NatsTaskEngine,
    state::RedisPool,
    tasks::{Task, TaskEngine, TaskRegistry},
};

pub mod nats_engine;
pub mod tasks;

#[derive(Clone, Copy)]
pub struct SimpleTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct TestPayload {
    pub one: String,
    pub two: String,
}

impl Task for SimpleTask {
    const TASK_NAME: &'static str = "treets.intree_api.simple";
    type Payload = TestPayload;
    type Output = ();
    type Context = ();

    async fn handle(_ctx: Self::Context, data: Self::Payload) -> AppResult<Self::Output> {
        println!("Got data: {data:?}");
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct RedisTask;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct RedisTaskInput {
    key: String,
    val: usize,
}

impl Task for RedisTask {
    const TASK_NAME: &'static str = "treets.intree_api.redis_task";
    type Payload = RedisTaskInput;
    type Output = ();
    type Context = RedisPool;

    async fn handle(context: Self::Context, data: Self::Payload) -> AppResult<Self::Output> {
        println!("Setting redis value to {}", data.val);
        let mut a = context.get().await?;
        a.set(data.key, data.val).await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), AppError> {
    dotenvy::dotenv().ok();
    let config = Config::parse();
    let state = AppState::connect(&config).await?;
    let mut registry = TaskRegistry::new(state.clone());
    let js = async_nats::jetstream::ContextBuilder::new()
        .ack_timeout(Duration::from_secs(30))
        .build(state.nats.clone());
    let engine = NatsTaskEngine::new(js);
    registry.register::<SimpleTask>()?;
    registry.register::<RedisTask>()?;

    let task_engine = engine.clone();
    tokio::task::spawn(async move {
        let mut sent: usize = 0;
        loop {
            sent += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            task_engine
                .send::<RedisTask>(&RedisTaskInput {
                    key: "one".to_owned(),
                    val: sent,
                })
                .await
                .unwrap();
        }
    });

    engine.listen(registry).await?;

    Ok(())
}
