use clap::Parser;

/// Application configuration.
///
/// Both URLs are required, either as CLI flags or via the
/// `REDIS_URL` / `NATS_URL` environment variables.
#[derive(Debug, Clone, Parser)]
#[command(version, about)]
pub struct Config {
    /// Redis connection URL, e.g. `redis://127.0.0.1:6379/0`
    #[arg(long, env = "REDIS_URL", required = true)]
    pub redis_url: String,

    /// NATS connection URL, e.g. `nats://127.0.0.1:4222`
    #[arg(long, env = "NATS_URL", required = true)]
    pub nats_url: String,
}
