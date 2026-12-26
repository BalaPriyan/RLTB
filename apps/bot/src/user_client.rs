//! Optional Telegram user MTProto client initialized from `USER_SESSION_STRING`.
//!
//! Used exclusively by the hybrid uploader for files between `2000 MiB` and `4000 MiB`
//! (when the account has Telegram Premium), uploading into `LEECH_DUMP_CHAT` so the bot
//! can copy the media to the user's DM with zero re-upload bandwidth.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use grammers_client::{Client, tl};
use grammers_mtsender::{SenderPool, SenderPoolFatHandle};
use grammers_session::types::PeerRef;
use mltb_config::Config;
use mltb_security::redact_error;
use mltb_telegram::build_user_memory_session;
use mltb_uploader::parallel_mtproto::{
    MAX_UPLOAD_CONNECTIONS, UploadPoolConfig, export_upload_session_data,
};
use tokio::sync::{Mutex, RwLock};
use tokio::task::JoinHandle;
use tracing::{info, warn};

const DIALOG_SCAN_LIMIT: usize = 500;
const RPC_TIMEOUT: Duration = Duration::from_secs(20);

/// Live runtime handle for the optional `USER_SESSION_STRING` MTProto user account.
pub struct UserSessionHandle {
    pub client: Client,
    upload_pool: RwLock<Option<UploadPoolConfig>>,
    pool_handle: SenderPoolFatHandle,
    pool_task: Mutex<Option<JoinHandle<()>>>,
    pub is_premium: bool,
    dump_peers: RwLock<HashMap<i64, PeerRef>>,
}

impl UserSessionHandle {
    /// Snapshot the parallel MTProto upload pool config (live-updatable via `/bsetting`).
    pub async fn upload_pool(&self) -> Option<UploadPoolConfig> {
        self.upload_pool.read().await.clone()
    }

    /// Update the parallel MTProto socket count live when `UPLOAD_CONNECTIONS` changes.
    pub async fn set_upload_connections(&self, conns: usize) {
        if let Some(pool) = self.upload_pool.write().await.as_mut() {
            pool.connections = conns.clamp(1, MAX_UPLOAD_CONNECTIONS);
        }
    }
    /// Resolve `dump_chat_id` using the user account's own dialogs (account-specific `PeerAuth`).
    pub async fn resolve_dump_peer(&self, dump_chat_id: i64) -> Option<PeerRef> {
        if dump_chat_id == 0 {
            return None;
        }
        if let Some(cached) = self.dump_peers.read().await.get(&dump_chat_id).copied() {
            return Some(cached);
        }

        let mut dialogs = self.client.iter_dialogs();
        for _ in 0..DIALOG_SCAN_LIMIT {
            let Ok(next) = tokio::time::timeout(RPC_TIMEOUT, dialogs.next()).await else {
                warn!(
                    dump_chat_id,
                    "timed out resolving LEECH_DUMP_CHAT on user session"
                );
                break;
            };
            let dialog = match next {
                Ok(Some(d)) => d,
                Ok(None) => break,
                Err(err) => {
                    warn!(
                        dump_chat_id,
                        error = %err,
                        "failed while scanning user dialogs for LEECH_DUMP_CHAT"
                    );
                    break;
                }
            };
            if dialog.peer().id().bot_api_dialog_id() == Some(dump_chat_id)
                && let Ok(Some(peer_ref)) = dialog.peer().to_ref().await
            {
                self.dump_peers.write().await.insert(dump_chat_id, peer_ref);
                return Some(peer_ref);
            }
        }
        None
    }

    /// Gracefully stop the user `SenderPool` runner and await its task.
    pub async fn shutdown(&self) {
        self.pool_handle.quit();
        if let Some(task) = self.pool_task.lock().await.take() {
            let _ = task.await;
        }
    }
}

/// Connect and verify the optional `USER_SESSION_STRING` client at startup.
///
/// Never echoes `USER_SESSION_STRING` in errors or logs, and falls back to `None`
/// (bot-only `2000 MiB` mode) if the session string is invalid, revoked, or belongs to a bot.
pub async fn connect_user_session(
    config: &Config,
    secrets: &[String],
) -> Option<Arc<UserSessionHandle>> {
    if !config.has_user_session() {
        return None;
    }

    let (session, format) = match build_user_memory_session(&config.user_session_string) {
        Ok(res) => res,
        Err(err) => {
            warn!(
                error = %redact_error(&err, secrets),
                "invalid USER_SESSION_STRING; continuing in bot-only 2000 MiB mode"
            );
            return None;
        }
    };

    let SenderPool {
        runner,
        updates: _updates,
        handle,
    } = SenderPool::new(Arc::clone(&session), config.telegram_api);
    let client = Client::new(handle.clone());
    let pool_task = tokio::spawn(runner.run());

    let authorized = match tokio::time::timeout(RPC_TIMEOUT, client.is_authorized()).await {
        Ok(Ok(ok)) => ok,
        Ok(Err(err)) => {
            warn!(
                error = %redact_error(&err, secrets),
                "USER_SESSION_STRING auth check failed; continuing in bot-only 2000 MiB mode"
            );
            false
        }
        Err(_) => {
            warn!("USER_SESSION_STRING auth check timed out; continuing in bot-only 2000 MiB mode");
            false
        }
    };
    if !authorized {
        handle.quit();
        let _ = pool_task.await;
        return None;
    }

    let me = match tokio::time::timeout(RPC_TIMEOUT, client.get_me()).await {
        Ok(Ok(u)) => u,
        Ok(Err(err)) => {
            warn!(
                error = %redact_error(&err, secrets),
                "failed to inspect user session account; continuing in bot-only 2000 MiB mode"
            );
            handle.quit();
            let _ = pool_task.await;
            return None;
        }
        Err(_) => {
            warn!(
                "timed out inspecting user session account; continuing in bot-only 2000 MiB mode"
            );
            handle.quit();
            let _ = pool_task.await;
            return None;
        }
    };

    if me.is_bot() {
        warn!(
            "USER_SESSION_STRING belongs to a bot account instead of a user; ignoring and staying in 2000 MiB mode"
        );
        handle.quit();
        let _ = pool_task.await;
        return None;
    }

    let is_premium = matches!(&me.raw, tl::enums::User::User(u) if u.premium);
    let user_id = me.id().bot_api_dialog_id().unwrap_or(0);
    let connections = config.upload_connections.clamp(1, MAX_UPLOAD_CONNECTIONS);
    let upload_pool = export_upload_session_data(&*session).map(|session_data| UploadPoolConfig {
        api_id: config.telegram_api,
        session_data,
        connections,
    });
    if is_premium {
        info!(
            user_id,
            format = ?format,
            upload_connections = connections,
            max_split_bytes = mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES,
            "Connected Telegram Premium user session (4000 MiB hybrid upload enabled via LEECH_DUMP_CHAT)."
        );
    } else {
        warn!(
            user_id,
            format = ?format,
            max_split_bytes = mltb_config::MAX_BOT_UPLOAD_BYTES,
            "Connected USER_SESSION_STRING account does NOT have Telegram Premium; uploads remain capped at 2000 MiB."
        );
    }

    Some(Arc::new(UserSessionHandle {
        client,
        upload_pool: RwLock::new(upload_pool),
        pool_handle: handle,
        pool_task: Mutex::new(Some(pool_task)),
        is_premium,
        dump_peers: RwLock::new(HashMap::new()),
    }))
}
