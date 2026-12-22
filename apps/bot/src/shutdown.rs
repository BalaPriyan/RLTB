//! Graceful shutdown signal handling.

use tracing::warn;

/// Wait for `Ctrl+C` shutdown signal.
pub async fn wait_for_signal() {
    if let Err(err) = tokio::signal::ctrl_c().await {
        warn!(error = %err, "failed to listen for Ctrl+C signal");
    }
}
