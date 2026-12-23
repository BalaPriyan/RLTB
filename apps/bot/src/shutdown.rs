//! Graceful shutdown signal handling (`SIGINT` / `SIGTERM`) and bounded task draining.

use std::time::Duration;

use tokio::task::JoinSet;
use tracing::{info, warn};

/// Maximum time allowed for in-flight handler tasks to exit on shutdown or `/restart`.
pub const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Wait for `SIGINT` (Ctrl+C) or, on Unix, `SIGTERM`.
pub async fn wait_for_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => Some(s),
            Err(err) => {
                warn!(error = %err, "failed to listen for SIGTERM signal");
                None
            }
        };
        tokio::select! {
            res = tokio::signal::ctrl_c() => {
                if let Err(err) = res {
                    warn!(error = %err, "failed to listen for Ctrl+C signal");
                }
                "SIGINT"
            }
            () = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                "SIGTERM"
            }
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(err) = tokio::signal::ctrl_c().await {
            warn!(error = %err, "failed to listen for Ctrl+C signal");
        }
        "SIGINT"
    }
}

/// Wait for running handler tasks up to `deadline`, then abort any stragglers.
/// Returns the number of tasks that were still running when the deadline elapsed.
pub async fn drain_join_set(tasks: &mut JoinSet<()>, deadline: Duration) -> usize {
    if tasks.is_empty() {
        return 0;
    }
    let drain = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(deadline, drain).await.is_ok() {
        info!("All in-flight handler tasks exited cleanly.");
        return 0;
    }
    let remaining = tasks.len();
    warn!(
        remaining,
        timeout_secs = deadline.as_secs(),
        "Shutdown deadline reached; aborting remaining handler task(s)"
    );
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    remaining
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_join_set_aborts_hung_tasks_after_deadline() {
        let mut set = JoinSet::new();
        set.spawn(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
        });
        set.spawn(async {
            std::future::pending::<()>().await;
        });

        let aborted = drain_join_set(&mut set, Duration::from_millis(80)).await;
        assert_eq!(aborted, 1);
        assert!(set.is_empty());
    }
}
