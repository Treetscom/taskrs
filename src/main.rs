mod config;
mod error;
mod state;

use std::sync::Arc;

use clap::Parser;
use config::Config;
use error::AppError;
use state::{AppState, SharedState};

#[tokio::main]
async fn main() -> Result<(), AppError> {
    let config = Config::parse();
    let _state: SharedState = Arc::new(AppState::connect(&config).await?);

    Ok(())
}
