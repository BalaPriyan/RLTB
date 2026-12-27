//! Shared multi-connection MTProto `SenderPool` utilities for parallel uploads and downloads.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use grammers_client::Client;
use grammers_mtsender::{SenderPool, SenderPoolFatHandle};
use grammers_session::storages::MemorySession;
use grammers_session::{Session, SessionData};
use tokio::task::JoinHandle;

use crate::flood_wait::parse_flood_wait_secs;

/// Snapshot of DC endpoints & auth keys needed to spin up dedicated MTProto transfer sockets
/// without mutating or subscribing to updates on the primary session.
pub struct MtprotoPoolConfig {
    pub api_id: i32,
    pub session_data: SessionData,
    pub connections: usize,
}

impl Clone for MtprotoPoolConfig {
    fn clone(&self) -> Self {
        Self {
            api_id: self.api_id,
            session_data: clone_session_data(&self.session_data),
            connections: self.connections,
        }
    }
}

impl std::fmt::Debug for MtprotoPoolConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MtprotoPoolConfig")
            .field("api_id", &self.api_id)
            .field("home_dc", &self.session_data.home_dc)
            .field("connections", &self.connections)
            .finish_non_exhaustive()
    }
}

/// Clone DC endpoint & auth-key metadata from [`SessionData`].
#[must_use]
pub fn clone_session_data(src: &SessionData) -> SessionData {
    SessionData {
        home_dc: src.home_dc,
        dc_options: src.dc_options.clone(),
        ..SessionData::default()
    }
}

/// Extract DC options (including auth keys) from an existing session into [`SessionData`]
/// suitable for spawning isolated transfer-only [`SenderPool`] sockets.
///
/// Returns `None` if `home_dc` has no valid 256-byte `auth_key` yet.
pub fn export_session_data<S: Session>(session: &S) -> Option<SessionData> {
    let home_dc = session.home_dc_id().ok()?;
    let mut dc_options = HashMap::new();
    for dc_id in 1..=5 {
        if let Ok(Some(dc)) = session.dc_option(dc_id) {
            dc_options.insert(dc_id, dc);
        }
    }
    let home_has_key = dc_options
        .get(&home_dc)
        .is_some_and(|dc| dc.auth_key.is_some());
    if !home_has_key {
        return None;
    }
    Some(SessionData {
        home_dc,
        dc_options,
        ..SessionData::default()
    })
}

/// Return `true` when a transfer chunk error warrants automatic per-part backoff & retry.
#[must_use]
pub fn is_retryable_transfer_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    parse_flood_wait_secs(msg).is_some()
        || lower.contains("os error 10051")
        || lower.contains("unreachable network")
        || lower.contains("senderpoolrunner was dropped")
        || lower.contains("connection reset")
        || lower.contains("connection aborted")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("timed out")
}

/// Cooperatively sleep for `dur`, returning `false` immediately if `cancelled` flips.
pub async fn sleep_or_cancel(dur: Duration, cancelled: &AtomicBool) -> bool {
    let deadline = tokio::time::Instant::now() + dur;
    let mut poll = tokio::time::interval(Duration::from_millis(200));
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return false;
        }
        if tokio::time::Instant::now() >= deadline {
            return true;
        }
        poll.tick().await;
    }
}

/// Reusable warm MTProto `SenderPool` socket pool held open across multi-part batch transfers
/// so split parts avoid repeating TCP + MTProto handshakes between parts.
pub struct PersistentMtprotoSockets {
    handles: Vec<SenderPoolFatHandle>,
    tasks: Vec<JoinHandle<()>>,
    clients: Vec<Client>,
}

impl PersistentMtprotoSockets {
    /// Open `pool_cfg.connections` (`1..=max_conns`) warm MTProto sockets sharing `pool_cfg.session_data`.
    #[must_use]
    pub fn open_with_max(pool_cfg: &MtprotoPoolConfig, max_conns: usize) -> Self {
        let conns = pool_cfg.connections.clamp(1, max_conns.max(1));
        let mut handles = Vec::with_capacity(conns);
        let mut tasks = Vec::with_capacity(conns);
        let mut clients = Vec::with_capacity(conns);
        for _ in 0..conns {
            let mem = std::sync::Arc::new(MemorySession::from(clone_session_data(
                &pool_cfg.session_data,
            )));
            let SenderPool {
                runner,
                updates: _updates,
                handle,
            } = SenderPool::new(mem, pool_cfg.api_id);
            clients.push(Client::new(handle.clone()));
            handles.push(handle);
            tasks.push(tokio::spawn(runner.run()));
        }
        Self {
            handles,
            tasks,
            clients,
        }
    }

    /// Borrow the active pooled `Client` handles.
    #[must_use]
    pub fn clients(&self) -> &[Client] {
        &self.clients
    }

    /// Gracefully close all pooled MTProto connections and await their runner tasks.
    pub async fn shutdown(self) {
        for h in self.handles {
            h.quit();
        }
        for t in self.tasks {
            let _ = t.await;
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use grammers_session::types::DcOption;

    use super::*;

    #[test]
    fn exports_session_data_only_with_auth_key() {
        let empty = MemorySession::default();
        assert!(export_session_data(&empty).is_none());

        let mut data = SessionData {
            home_dc: 5,
            ..SessionData::default()
        };
        let mut key = [0u8; 256];
        key[0] = 7;
        data.dc_options.insert(
            5,
            DcOption {
                id: 5,
                ipv4: "91.108.56.104:443".parse().unwrap(),
                ipv6: "[2001:b28:f23f:f005::a]:443".parse().unwrap(),
                auth_key: Some(key),
            },
        );
        let ready = MemorySession::from(data);
        let exported = export_session_data(&ready).unwrap();
        assert_eq!(exported.home_dc, 5);
        assert_eq!(exported.dc_options.get(&5).unwrap().auth_key, Some(key));
    }

    #[test]
    fn retryable_transfer_error_classification() {
        assert!(is_retryable_transfer_error("rpc 420 FLOOD_WAIT_15"));
        assert!(is_retryable_transfer_error("Connection reset by peer"));
        assert!(is_retryable_transfer_error("operation timed out"));
        assert!(!is_retryable_transfer_error("FILE_PARTS_INVALID"));
        assert!(!is_retryable_transfer_error("AUTH_KEY_UNREGISTERED"));
    }

    #[tokio::test]
    async fn persistent_sockets_open_expected_count_and_shutdown() {
        let mut data = SessionData {
            home_dc: 5,
            ..SessionData::default()
        };
        data.dc_options.insert(
            5,
            DcOption {
                id: 5,
                ipv4: "127.0.0.1:443".parse().unwrap(),
                ipv6: "[::1]:443".parse().unwrap(),
                auth_key: Some([1u8; 256]),
            },
        );
        let cfg = MtprotoPoolConfig {
            api_id: 12345,
            session_data: data,
            connections: 6,
        };
        let sockets = PersistentMtprotoSockets::open_with_max(&cfg, 12);
        assert_eq!(sockets.clients().len(), 6);
        sockets.shutdown().await;
    }
}
