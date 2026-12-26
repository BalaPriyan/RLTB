//! Executable entrypoint for `mltb-bot`.

mod access_store;
mod admin;
mod bootstrap;
mod help_ui;
mod leech;
mod restart;
mod rss;
mod runtime;
mod settings_store;
mod shutdown;
mod speedtest;
mod status_ui;
mod transfer_opts;
mod upload_runner;
mod user_client;
mod web;
mod ytdl;

use tracing::error;

const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

fn main() {
    let _ = dotenvy::dotenv();
    let log_file = std::env::var("LOG_FILE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| mltb_config::loader::DEFAULT_LOG_FILE.to_owned());
    mltb_telemetry::init_logging(
        "mltb_bot=info,mltb_commands=info,mltb_telegram=info",
        Some(&log_file),
    );

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_STACK_BYTES)
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            error!(error = %err, "failed to initialize Tokio runtime");
            std::process::exit(1);
        }
    };

    if let Err(err) = runtime.block_on(run()) {
        error!(error = %err, "bot exited with error");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), mltb_core::BotError> {
    let bootstrapped = bootstrap::initialize().await?;
    runtime::run(bootstrapped).await
}
