//! Runtime access-control store (`/auth`, `/unauth`, `/addsudo`, `/rmsudo`)
//! backed by MongoDB (`users` collection when `DATABASE_URL` is configured)
//! and `<data_dir>/access.json` as local fallback.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use grammers_client::message::Message as GrMessage;
use mltb_core::{BotError, escape_html, ui};
use mltb_database::MongoDatabase;
use mltb_security::AccessPolicy;
use mltb_telegram::html_message;
use serde_json::json;
use tokio::sync::RwLock;
use tracing::warn;

use crate::help_ui;

/// Thread-safe runtime access policy overlaid with MongoDB / JSON persistence.
pub struct AccessStore {
    path: PathBuf,
    db: Option<Arc<MongoDatabase>>,
    /// Dynamic entries loaded from MongoDB and/or `access.json`.
    state: RwLock<DynamicAccess>,
    /// Merged policy (`env` baseline + dynamic entries).
    policy: RwLock<AccessPolicy>,
    /// Immutable baseline policy loaded from `.env`.
    baseline: AccessPolicy,
}

#[derive(Debug, Default, Clone)]
struct DynamicAccess {
    authorized_chats: HashSet<i64>,
    sudo_users: HashSet<i64>,
    thread_ids: HashMap<i64, Vec<i64>>,
}

impl AccessStore {
    /// Load persisted overrides from `path` (if present) and merge with `baseline`.
    pub fn load(baseline: AccessPolicy, path: PathBuf, db: Option<Arc<MongoDatabase>>) -> Self {
        let dynamic = load_dynamic_file(&path).unwrap_or_default();
        let merged = merge_policy(&baseline, &dynamic);
        Self {
            path,
            db,
            state: RwLock::new(dynamic),
            policy: RwLock::new(merged),
            baseline,
        }
    }

    /// Merge `AUTH`, `SUDO` (including explicit `false` revocations), and `thread_ids`
    /// loaded from MongoDB `users` collection on startup.
    pub async fn merge_from_db(&self) {
        let Some(db) = &self.db else {
            return;
        };
        match db.load_user_access().await {
            Ok(snap) => {
                let mut dyn_st = self.state.write().await;
                for id in snap.revoked_chats {
                    dyn_st.authorized_chats.remove(&id);
                }
                for id in snap.revoked_sudo_users {
                    dyn_st.sudo_users.remove(&id);
                }
                dyn_st.authorized_chats.extend(snap.authorized_chats);
                dyn_st.sudo_users.extend(snap.sudo_users);
                dyn_st.thread_ids.extend(snap.thread_ids);
                *self.policy.write().await = merge_policy(&self.baseline, &dyn_st);
            }
            Err(err) => {
                warn!(error = %err, "failed to load AUTH/SUDO from MongoDB; using local access.json");
            }
        }
    }

    /// Snapshot the current effective [`AccessPolicy`].
    pub async fn snapshot(&self) -> AccessPolicy {
        self.policy.read().await.clone()
    }

    /// Check whether `(user_id, chat_id)` is authorized.
    #[cfg(test)]
    pub async fn is_authorized(&self, user_id: Option<i64>, chat_id: i64) -> bool {
        self.policy.read().await.is_authorized(user_id, chat_id)
    }

    /// Check whether `user_id` is owner or sudo.
    #[cfg(test)]
    pub async fn is_sudo(&self, user_id: Option<i64>) -> bool {
        self.policy.read().await.is_sudo(user_id)
    }

    /// Check whether `user_id` is the configured owner.
    pub async fn is_owner(&self, user_id: Option<i64>) -> bool {
        self.policy.read().await.is_owner(user_id)
    }

    async fn sync_flag_to_db(&self, id: i64, key: &str, value: bool) {
        if let Some(db) = &self.db
            && let Err(err) = db.set_user_flag(id, key, value).await
        {
            warn!(id, key, value, error = %err, "failed to sync user flag to MongoDB");
        }
    }

    /// Add a chat/user ID (and optional topic `thread_id`) to dynamic `authorized_chats`.
    pub async fn authorize_with_thread(
        &self,
        id: i64,
        thread_id: Option<i64>,
    ) -> Result<bool, BotError> {
        let mut dyn_st = self.state.write().await;
        let mut changed = false;
        if !self.baseline.authorized_chats.contains(&id) && dyn_st.authorized_chats.insert(id) {
            changed = true;
        }
        let tids_snapshot = if let Some(tid) = thread_id {
            let entry = dyn_st.thread_ids.entry(id).or_default();
            if !entry.contains(&tid) {
                entry.push(tid);
                changed = true;
            }
            Some(entry.clone())
        } else {
            None
        };
        if !changed {
            return Ok(false);
        }
        save_dynamic_file(&self.path, &dyn_st).await?;
        *self.policy.write().await = merge_policy(&self.baseline, &dyn_st);
        drop(dyn_st);
        if let Some(db) = &self.db
            && let Err(err) = db
                .set_auth_threads(id, true, tids_snapshot.as_deref())
                .await
        {
            warn!(id, error = %err, "failed to sync AUTH/thread_ids to MongoDB");
        }
        Ok(true)
    }

    /// Add a chat/user ID to dynamic `authorized_chats`.
    #[cfg(test)]
    pub async fn authorize(&self, id: i64) -> Result<bool, BotError> {
        self.authorize_with_thread(id, None).await
    }

    /// Remove a chat/user ID (or single topic `thread_id`) from dynamic `authorized_chats`.
    pub async fn unauthorize_with_thread(
        &self,
        id: i64,
        thread_id: Option<i64>,
    ) -> Result<UnauthResult, BotError> {
        let mut dyn_st = self.state.write().await;
        if let Some(tid) = thread_id
            && let Some(entry) = dyn_st.thread_ids.get_mut(&id)
            && let Some(pos) = entry.iter().position(|&x| x == tid)
        {
            entry.remove(pos);
            let remaining = entry.clone();
            let auth_still_true = dyn_st.authorized_chats.contains(&id);
            save_dynamic_file(&self.path, &dyn_st).await?;
            drop(dyn_st);
            if let Some(db) = &self.db
                && let Err(err) = db
                    .set_auth_threads(id, auth_still_true, Some(&remaining))
                    .await
            {
                warn!(id, error = %err, "failed to sync thread_ids removal to MongoDB");
            }
            return Ok(UnauthResult::Removed);
        }
        if dyn_st.authorized_chats.remove(&id) {
            dyn_st.thread_ids.remove(&id);
            save_dynamic_file(&self.path, &dyn_st).await?;
            *self.policy.write().await = merge_policy(&self.baseline, &dyn_st);
            drop(dyn_st);
            self.sync_flag_to_db(id, "AUTH", false).await;
            Ok(UnauthResult::Removed)
        } else if self.baseline.authorized_chats.contains(&id) {
            Ok(UnauthResult::FromEnv)
        } else {
            Ok(UnauthResult::NotPresent)
        }
    }

    /// Remove a chat/user ID from dynamic `authorized_chats`.
    #[cfg(test)]
    pub async fn unauthorize(&self, id: i64) -> Result<UnauthResult, BotError> {
        self.unauthorize_with_thread(id, None).await
    }

    /// Promote a user ID to dynamic `sudo_users`.
    pub async fn add_sudo(&self, id: i64) -> Result<bool, BotError> {
        let mut dyn_st = self.state.write().await;
        if self.baseline.sudo_users.contains(&id) || !dyn_st.sudo_users.insert(id) {
            return Ok(false);
        }
        save_dynamic_file(&self.path, &dyn_st).await?;
        *self.policy.write().await = merge_policy(&self.baseline, &dyn_st);
        drop(dyn_st);
        self.sync_flag_to_db(id, "SUDO", true).await;
        Ok(true)
    }

    /// Demote a user ID from dynamic `sudo_users`.
    pub async fn rm_sudo(&self, id: i64) -> Result<UnauthResult, BotError> {
        let mut dyn_st = self.state.write().await;
        if dyn_st.sudo_users.remove(&id) {
            save_dynamic_file(&self.path, &dyn_st).await?;
            *self.policy.write().await = merge_policy(&self.baseline, &dyn_st);
            drop(dyn_st);
            self.sync_flag_to_db(id, "SUDO", false).await;
            Ok(UnauthResult::Removed)
        } else if self.baseline.sudo_users.contains(&id) {
            Ok(UnauthResult::FromEnv)
        } else {
            Ok(UnauthResult::NotPresent)
        }
    }
}

/// Outcome of removing an ID from dynamic auth/sudo lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnauthResult {
    Removed,
    FromEnv,
    NotPresent,
}

fn merge_policy(baseline: &AccessPolicy, dynamic: &DynamicAccess) -> AccessPolicy {
    let mut authorized_chats = baseline.authorized_chats.clone();
    authorized_chats.extend(&dynamic.authorized_chats);
    let mut sudo_users = baseline.sudo_users.clone();
    sudo_users.extend(&dynamic.sudo_users);
    AccessPolicy {
        owner_id: baseline.owner_id,
        sudo_users,
        authorized_chats,
        allow_open_mode: baseline.allow_open_mode,
    }
}

fn load_dynamic_file(path: &Path) -> Option<DynamicAccess> {
    let raw = std::fs::read_to_string(path).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let read_ids = |key: &str| -> HashSet<i64> {
        val.get(key)
            .and_then(serde_json::Value::as_array)
            .map(|arr| arr.iter().filter_map(serde_json::Value::as_i64).collect())
            .unwrap_or_default()
    };
    let thread_ids = val
        .get("thread_ids")
        .and_then(serde_json::Value::as_object)
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| {
                    let cid = k.parse::<i64>().ok()?;
                    let tids: Vec<i64> = v
                        .as_array()?
                        .iter()
                        .filter_map(serde_json::Value::as_i64)
                        .collect();
                    Some((cid, tids))
                })
                .collect()
        })
        .unwrap_or_default();
    Some(DynamicAccess {
        authorized_chats: read_ids("authorized_chats"),
        sudo_users: read_ids("sudo_users"),
        thread_ids,
    })
}

async fn save_dynamic_file(path: &Path, state: &DynamicAccess) -> Result<(), BotError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| BotError::Config(format!("cannot create data dir: {e}")))?;
    }
    let mut auth: Vec<i64> = state.authorized_chats.iter().copied().collect();
    auth.sort_unstable();
    let mut sudo: Vec<i64> = state.sudo_users.iter().copied().collect();
    sudo.sort_unstable();
    let mut threads_map = serde_json::Map::new();
    for (cid, tids) in &state.thread_ids {
        threads_map.insert(cid.to_string(), json!(tids));
    }
    let body = json!({
        "authorized_chats": auth,
        "sudo_users": sudo,
        "thread_ids": threads_map,
    });
    let text = serde_json::to_string_pretty(&body)
        .map_err(|e| BotError::Config(format!("failed to encode access store: {e}")))?;
    tokio::fs::write(path, text)
        .await
        .map_err(|e| BotError::Config(format!("failed to write access store: {e}")))
}

async fn resolve_target_with_thread(
    message: &GrMessage,
    args: &str,
    allow_current_chat: bool,
) -> Option<(i64, Option<i64>)> {
    let token = args.split_whitespace().next().unwrap_or("").trim();
    if !token.is_empty() {
        let mut parts = token.split('|');
        let id = parts.next()?.trim().parse::<i64>().ok()?;
        let thread_id = parts.next().and_then(|s| s.trim().parse::<i64>().ok());
        return Some((id, thread_id));
    }
    if let Ok(Some(replied)) = message.get_reply().await
        && let Some(sender) = replied.sender_id().and_then(|id| id.bot_api_dialog_id())
    {
        return Some((sender, None));
    }
    if allow_current_chat {
        return message.peer_id().bot_api_dialog_id().map(|id| (id, None));
    }
    None
}

async fn resolve_target_id(
    message: &GrMessage,
    args: &str,
    allow_current_chat: bool,
) -> Option<i64> {
    resolve_target_with_thread(message, args, allow_current_chat)
        .await
        .map(|(id, _)| id)
}

/// Handle `/auth [id|thread_id]` (or reply / current chat) — sudo/owner only.
pub async fn handle_auth(message: &GrMessage, args: &str, store: &AccessStore, cmd_suffix: &str) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !store.snapshot().await.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    let Some((target_id, thread_id)) = resolve_target_with_thread(message, args, true).await else {
        help_ui::send_command_help(message, "auth", cmd_suffix).await;
        return;
    };
    let id_s = match thread_id {
        Some(tid) => format!("{target_id}|{tid}"),
        None => target_id.to_string(),
    };
    let text = match store.authorize_with_thread(target_id, thread_id).await {
        Ok(true) => tpl.render("auth.added", &[("id", &id_s)]),
        Ok(false) => tpl.render("auth.already", &[("id", &id_s)]),
        Err(err) => tpl.render(
            "common.error_prefix",
            &[("error", &escape_html(&err.to_string()))],
        ),
    };
    let _ = message.reply(html_message(&text)).await;
}

/// Handle `/unauth [id|thread_id]` (or reply / current chat) — sudo/owner only.
pub async fn handle_unauth(message: &GrMessage, args: &str, store: &AccessStore, cmd_suffix: &str) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !store.snapshot().await.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    let Some((target_id, thread_id)) = resolve_target_with_thread(message, args, true).await else {
        help_ui::send_command_help(message, "unauth", cmd_suffix).await;
        return;
    };
    let id_s = match thread_id {
        Some(tid) => format!("{target_id}|{tid}"),
        None => target_id.to_string(),
    };
    let text = match store.unauthorize_with_thread(target_id, thread_id).await {
        Ok(UnauthResult::Removed) => tpl.render("auth.removed", &[("id", &id_s)]),
        Ok(UnauthResult::FromEnv) => tpl.render("auth.from_env", &[("id", &id_s)]),
        Ok(UnauthResult::NotPresent) => tpl.render("auth.not_present", &[("id", &id_s)]),
        Err(err) => tpl.render(
            "common.error_prefix",
            &[("error", &escape_html(&err.to_string()))],
        ),
    };
    let _ = message.reply(html_message(&text)).await;
}

/// Handle `/addsudo <id>` (or reply) — strictly owner-only.
pub async fn handle_addsudo(
    message: &GrMessage,
    args: &str,
    store: &AccessStore,
    cmd_suffix: &str,
) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !store.is_owner(user_id).await {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    let Some(target_id) = resolve_target_id(message, args, false).await else {
        help_ui::send_command_help(message, "addsudo", cmd_suffix).await;
        return;
    };
    let id_s = target_id.to_string();
    let text = match store.add_sudo(target_id).await {
        Ok(true) => tpl.render("sudo.added", &[("id", &id_s)]),
        Ok(false) => tpl.render("sudo.already", &[("id", &id_s)]),
        Err(err) => tpl.render(
            "common.error_prefix",
            &[("error", &escape_html(&err.to_string()))],
        ),
    };
    let _ = message.reply(html_message(&text)).await;
}

/// Handle `/rmsudo <id>` (or reply) — strictly owner-only.
pub async fn handle_rmsudo(message: &GrMessage, args: &str, store: &AccessStore, cmd_suffix: &str) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !store.is_owner(user_id).await {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    let Some(target_id) = resolve_target_id(message, args, false).await else {
        help_ui::send_command_help(message, "rmsudo", cmd_suffix).await;
        return;
    };
    let id_s = target_id.to_string();
    let text = match store.rm_sudo(target_id).await {
        Ok(UnauthResult::Removed) => tpl.render("sudo.removed", &[("id", &id_s)]),
        Ok(UnauthResult::FromEnv) => tpl.render("sudo.from_env", &[("id", &id_s)]),
        Ok(UnauthResult::NotPresent) => tpl.render("sudo.not_present", &[("id", &id_s)]),
        Err(err) => tpl.render(
            "common.error_prefix",
            &[("error", &escape_html(&err.to_string()))],
        ),
    };
    let _ = message.reply(html_message(&text)).await;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn persists_auth_and_sudo_while_protecting_env_entries() {
        let path =
            std::env::temp_dir().join(format!("mltb_access_test_{}.json", std::process::id()));
        let _ = tokio::fs::remove_file(&path).await;

        let baseline = AccessPolicy {
            owner_id: 1,
            sudo_users: [2].into_iter().collect(),
            authorized_chats: [3].into_iter().collect(),
            allow_open_mode: false,
        };
        let store = AccessStore::load(baseline.clone(), path.clone(), None);
        assert!(store.authorize(100).await.unwrap());
        assert!(!store.authorize(100).await.unwrap());
        assert!(store.add_sudo(200).await.unwrap());
        assert_eq!(store.unauthorize(3).await.unwrap(), UnauthResult::FromEnv);
        assert_eq!(store.rm_sudo(2).await.unwrap(), UnauthResult::FromEnv);

        let reloaded = AccessStore::load(baseline, path.clone(), None);
        assert!(reloaded.is_authorized(Some(100), 100).await);
        assert!(reloaded.is_sudo(Some(200)).await);
        assert_eq!(
            reloaded.unauthorize(100).await.unwrap(),
            UnauthResult::Removed
        );
        assert_eq!(reloaded.rm_sudo(200).await.unwrap(), UnauthResult::Removed);

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[test]
    fn merge_policy_preserves_open_mode_flag_without_opening_admin() {
        let baseline = AccessPolicy {
            owner_id: 10,
            sudo_users: HashSet::new(),
            authorized_chats: HashSet::new(),
            allow_open_mode: true,
        };
        let merged = merge_policy(&baseline, &DynamicAccess::default());
        assert!(merged.is_authorized(Some(999), 999));
        assert!(!merged.can_admin(Some(999)));
        assert!(merged.can_admin(Some(10)));
    }
}
