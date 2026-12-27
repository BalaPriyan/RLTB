//! Live `/bsetting` (`/bs`), `/usetting` (`/us`), and `/users` backed by MongoDB
//! (`settings.config` and `users` via `$replaceRoot`) with in-memory fallback.
//!
//! Secrets (`BOT_TOKEN`, `TELEGRAM_HASH`, `DATABASE_URL`) are never exposed,
//! stored, or editable through `/bsetting`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_client::media::Media;
use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_client::update::CallbackQuery;
use mltb_config::environment::{NameSubRule, parse_extensions, parse_name_substitutions};
use mltb_core::escape_html;
use mltb_database::{
    MongoDatabase,
    bson::{Document, doc},
    repositories::settings::private_file_path_from_db_key,
};
use mltb_security::{AccessPolicy, redact_error};
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use tokio::sync::{Mutex, RwLock};
use tracing::warn;

use crate::access_store::AccessStore;
use crate::status_ui::StatusUi;
use crate::transfer_opts::TransferSettings;

const INPUT_TIMEOUT: Duration = Duration::from_secs(60);
const BOT_VARS_PER_PAGE: usize = 10;
const MAX_PRIVATE_FILE_BYTES: usize = 5 * 1024 * 1024;
const PRIVATE_FILES_DIR: &str = "private_files";

/// Ordered list of editable non-secret config keys matching Python's `bot_settings.py` pagination.
const BOT_VAR_KEYS: &[&str] = &[
    "STATUS_UPDATE_INTERVAL",
    "STATUS_LIMIT",
    "AS_DOCUMENT",
    "EQUAL_SPLITS",
    "SPLIT_EXT_SUFFIX",
    "INCOMPLETE_TASK_NOTIFIER",
    "LEECH_FILENAME_PREFIX",
    "LEECH_DUMP_CHAT",
    "LEECH_SPLIT_SIZE",
    "EXCLUDED_EXTENSIONS",
    "INCLUDED_EXTENSIONS",
    "NAME_SUBSTITUTE",
    "QUEUE_ALL",
    "QUEUE_DOWNLOAD",
    "QUEUE_UPLOAD",
    "BOT_MAX_TASKS",
    "USER_MAX_TASKS",
    "UPLOAD_CONNECTIONS",
    "DOWNLOAD_CONNECTIONS",
    "HTTP_CONNECTIONS",
    "TORRENT_METADATA_TIMEOUT",
    "TORRENT_STALL_TIMEOUT",
    "TORRENT_PEER_LIMIT",
    "TORRENT_REQUEST_WINDOW",
    "RSS_DELAY",
    "RSS_CHAT",
];

fn is_bool_bot_var(key: &str) -> bool {
    matches!(
        key,
        "AS_DOCUMENT" | "EQUAL_SPLITS" | "SPLIT_EXT_SUFFIX" | "INCOMPLETE_TASK_NOTIFIER"
    )
}

/// Ordered allowlist of user-editable `/usetting` keys (never includes `LEECH_DUMP_CHAT`).
const USER_VAR_KEYS: &[&str] = &[
    "AS_DOCUMENT",
    "EQUAL_SPLITS",
    "SPLIT_EXT_SUFFIX",
    "MEDIA_GROUP",
    "LEECH_FILENAME_PREFIX",
    "LEECH_CAPTION",
    "LEECH_SPLIT_SIZE",
    "EXCLUDED_EXTENSIONS",
    "INCLUDED_EXTENSIONS",
    "NAME_SUBSTITUTE",
];

/// Maximum allowed character count for free-text user setting fields.
const MAX_USER_SETTING_CHARS: usize = 512;

fn validate_user_text_len(label: &str, val: &str) -> Result<(), String> {
    if val != "-" && val.chars().count() > MAX_USER_SETTING_CHARS {
        return Err(format!(
            "{label} must be at most {MAX_USER_SETTING_CHARS} characters."
        ));
    }
    Ok(())
}

fn truncate_alert(s: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

/// Validate a private filename before saving locally or inside MongoDB `settings.files`.
#[must_use]
pub fn sanitize_private_filename(raw: &str) -> Option<String> {
    let name = raw.trim();
    if name.is_empty()
        || name.len() > 120
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
        || name.chars().any(char::is_control)
    {
        return None;
    }
    let lower = name.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        ".env" | "access.json" | ".restartmsg" | "log.txt"
    ) || lower.ends_with(".session")
        || lower.ends_with(".session-wal")
        || lower.ends_with(".session-shm")
    {
        return None;
    }
    Some(name.to_owned())
}

/// Non-secret bot-wide runtime settings editable via `/bsetting` (`/bs`).
#[derive(Debug, Clone)]
pub struct RuntimeSettings {
    pub status_update_interval: u64,
    pub status_limit: usize,
    pub as_document: bool,
    pub leech_filename_prefix: String,
    pub leech_dump_chat: i64,
    pub leech_split_size: u64,
    pub equal_splits: bool,
    pub split_ext_suffix: bool,
    pub excluded_extensions: String,
    pub included_extensions: String,
    pub name_substitute: String,
    pub queue_all: usize,
    pub queue_download: usize,
    pub queue_upload: usize,
    pub bot_max_tasks: usize,
    pub user_max_tasks: usize,
    pub upload_connections: usize,
    pub download_connections: usize,
    pub http_connections: usize,
    pub torrent_metadata_timeout: u64,
    pub torrent_stall_timeout: u64,
    pub torrent_peer_limit: usize,
    pub torrent_request_window: usize,
    pub incomplete_task_notifier: bool,
    pub rss_delay: u64,
    pub rss_chat: i64,
}

impl RuntimeSettings {
    /// Convert current bot-wide transfer settings into [`TransferSettings`]
    /// using the active session mode (`USER_SESSION_STRING` present or not).
    #[must_use]
    pub fn to_transfer_settings_for(&self, has_user_session: bool) -> TransferSettings {
        TransferSettings {
            as_document: self.as_document,
            media_group: false,
            leech_filename_prefix: self.leech_filename_prefix.clone(),
            leech_caption: String::new(),
            thumbnail_path: None,
            leech_dump_chat: self.leech_dump_chat,
            leech_split_size: mltb_config::resolve_leech_split_size_for(
                self.leech_split_size,
                has_user_session,
            ),
            equal_splits: self.equal_splits,
            split_ext_suffix: self.split_ext_suffix,
            excluded_extensions: parse_extensions(&self.excluded_extensions),
            included_extensions: parse_extensions(&self.included_extensions),
            name_substitute: parse_name_substitutions(&self.name_substitute),
        }
    }

    /// Convert current bot-wide transfer settings into [`TransferSettings`] (bot-only default).
    #[cfg(test)]
    #[must_use]
    pub fn to_transfer_settings(&self) -> TransferSettings {
        self.to_transfer_settings_for(false)
    }

    /// Encode all editable settings as a non-secret MongoDB `settings.config` document.
    #[must_use]
    pub fn to_doc(&self) -> Document {
        doc! {
            "STATUS_UPDATE_INTERVAL": i64::try_from(self.status_update_interval).unwrap_or(3),
            "STATUS_LIMIT": i64::try_from(self.status_limit).unwrap_or(4),
            "AS_DOCUMENT": self.as_document,
            "LEECH_FILENAME_PREFIX": &self.leech_filename_prefix,
            "LEECH_DUMP_CHAT": self.leech_dump_chat,
            "LEECH_SPLIT_SIZE": i64::try_from(self.leech_split_size).unwrap_or(0),
            "EQUAL_SPLITS": self.equal_splits,
            "SPLIT_EXT_SUFFIX": self.split_ext_suffix,
            "EXCLUDED_EXTENSIONS": &self.excluded_extensions,
            "INCLUDED_EXTENSIONS": &self.included_extensions,
            "NAME_SUBSTITUTE": &self.name_substitute,
            "QUEUE_ALL": i64::try_from(self.queue_all).unwrap_or(0),
            "QUEUE_DOWNLOAD": i64::try_from(self.queue_download).unwrap_or(0),
            "QUEUE_UPLOAD": i64::try_from(self.queue_upload).unwrap_or(0),
            "BOT_MAX_TASKS": i64::try_from(self.bot_max_tasks).unwrap_or(0),
            "USER_MAX_TASKS": i64::try_from(self.user_max_tasks).unwrap_or(0),
            "UPLOAD_CONNECTIONS": i64::try_from(self.upload_connections).unwrap_or(4),
            "DOWNLOAD_CONNECTIONS": i64::try_from(self.download_connections).unwrap_or(6),
            "HTTP_CONNECTIONS": i64::try_from(self.http_connections).unwrap_or(8),
            "TORRENT_METADATA_TIMEOUT": i64::try_from(self.torrent_metadata_timeout).unwrap_or(120),
            "TORRENT_STALL_TIMEOUT": i64::try_from(self.torrent_stall_timeout).unwrap_or(300),
            "TORRENT_PEER_LIMIT": i64::try_from(self.torrent_peer_limit).unwrap_or(200),
            "TORRENT_REQUEST_WINDOW": i64::try_from(self.torrent_request_window).unwrap_or(512),
            "INCOMPLETE_TASK_NOTIFIER": self.incomplete_task_notifier,
            "RSS_DELAY": i64::try_from(self.rss_delay).unwrap_or(600),
            "RSS_CHAT": self.rss_chat,
        }
    }
}

/// Per-user settings overrides stored in MongoDB `users` collection.
#[derive(Debug, Default, Clone)]
pub struct UserSettings {
    pub as_document: Option<bool>,
    pub equal_splits: Option<bool>,
    pub split_ext_suffix: Option<bool>,
    pub media_group: Option<bool>,
    pub leech_filename_prefix: Option<String>,
    pub leech_caption: Option<String>,
    pub leech_dump_chat: Option<i64>,
    pub leech_split_size: Option<u64>,
    pub name_substitute: Option<String>,
    pub excluded_extensions: Option<String>,
    pub included_extensions: Option<String>,
}

impl UserSettings {
    /// Parse overrides from a MongoDB `users` document.
    #[must_use]
    pub fn from_doc(doc: &Document) -> Self {
        Self {
            as_document: doc.get_bool("AS_DOCUMENT").ok(),
            equal_splits: doc.get_bool("EQUAL_SPLITS").ok(),
            split_ext_suffix: doc.get_bool("SPLIT_EXT_SUFFIX").ok(),
            media_group: doc.get_bool("MEDIA_GROUP").ok(),
            leech_filename_prefix: doc.get_str("LEECH_FILENAME_PREFIX").ok().map(str::to_owned),
            leech_caption: doc.get_str("LEECH_CAPTION").ok().map(str::to_owned),
            leech_dump_chat: doc.get_i64("LEECH_DUMP_CHAT").ok(),
            leech_split_size: doc
                .get_i64("LEECH_SPLIT_SIZE")
                .ok()
                .and_then(|v| u64::try_from(v).ok()),
            name_substitute: doc.get_str("NAME_SUBSTITUTE").ok().map(str::to_owned),
            excluded_extensions: doc.get_str("EXCLUDED_EXTENSIONS").ok().map(str::to_owned),
            included_extensions: doc.get_str("INCLUDED_EXTENSIONS").ok().map(str::to_owned),
        }
    }

    /// Build a MongoDB `users` document for `$replaceRoot`, preserving `AUTH`/`SUDO`/`thread_ids`.
    #[must_use]
    pub fn to_doc(
        &self,
        auth: Option<bool>,
        sudo: Option<bool>,
        thread_ids: Option<&[i64]>,
    ) -> Document {
        let mut d = Document::new();
        if let Some(v) = auth {
            d.insert("AUTH", v);
        }
        if let Some(v) = sudo {
            d.insert("SUDO", v);
        }
        if let Some(tids) = thread_ids {
            d.insert(
                "thread_ids",
                tids.iter()
                    .copied()
                    .map(mltb_database::bson::Bson::Int64)
                    .collect::<Vec<_>>(),
            );
        }
        if let Some(v) = self.as_document {
            d.insert("AS_DOCUMENT", v);
        }
        if let Some(v) = self.equal_splits {
            d.insert("EQUAL_SPLITS", v);
        }
        if let Some(v) = self.split_ext_suffix {
            d.insert("SPLIT_EXT_SUFFIX", v);
        }
        if let Some(v) = self.media_group {
            d.insert("MEDIA_GROUP", v);
        }
        if let Some(ref v) = self.leech_filename_prefix {
            d.insert("LEECH_FILENAME_PREFIX", v.as_str());
        }
        if let Some(ref v) = self.leech_caption {
            d.insert("LEECH_CAPTION", v.as_str());
        }
        if let Some(v) = self.leech_dump_chat {
            d.insert("LEECH_DUMP_CHAT", v);
        }
        if let Some(v) = self.leech_split_size {
            d.insert("LEECH_SPLIT_SIZE", i64::try_from(v).unwrap_or(0));
        }
        if let Some(ref v) = self.name_substitute {
            d.insert("NAME_SUBSTITUTE", v.as_str());
        }
        if let Some(ref v) = self.excluded_extensions {
            d.insert("EXCLUDED_EXTENSIONS", v.as_str());
        }
        if let Some(ref v) = self.included_extensions {
            d.insert("INCLUDED_EXTENSIONS", v.as_str());
        }
        d
    }

    /// Count how many user-level customization fields are set.
    #[must_use]
    pub fn override_count(&self) -> usize {
        usize::from(self.as_document.is_some())
            + usize::from(self.equal_splits.is_some())
            + usize::from(self.split_ext_suffix.is_some())
            + usize::from(self.media_group.is_some())
            + usize::from(self.leech_filename_prefix.is_some())
            + usize::from(self.leech_caption.is_some())
            + usize::from(self.leech_dump_chat.is_some())
            + usize::from(self.leech_split_size.is_some())
            + usize::from(self.name_substitute.is_some())
            + usize::from(self.excluded_extensions.is_some())
            + usize::from(self.included_extensions.is_some())
    }
}

/// Merge global `RuntimeSettings` with optional per-user overrides for the active session mode.
#[must_use]
pub fn merge_transfer_settings_for(
    global: &RuntimeSettings,
    user: Option<&UserSettings>,
    has_user_session: bool,
) -> TransferSettings {
    let mut base = global.to_transfer_settings_for(has_user_session);
    if let Some(u) = user {
        if let Some(v) = u.as_document {
            base.as_document = v;
        }
        if let Some(v) = u.media_group {
            base.media_group = v;
        }
        if let Some(v) = u.equal_splits {
            base.equal_splits = v;
        }
        if let Some(v) = u.split_ext_suffix {
            base.split_ext_suffix = v;
        }
        if let Some(ref v) = u.leech_filename_prefix {
            base.leech_filename_prefix = v.clone();
        }
        if let Some(ref v) = u.leech_caption {
            base.leech_caption = v.clone();
        }
        if let Some(v) = u.leech_dump_chat {
            base.leech_dump_chat = v;
        }
        if let Some(v) = u.leech_split_size {
            base.leech_split_size = mltb_config::resolve_leech_split_size_for(v, has_user_session);
        }
        if let Some(ref v) = u.excluded_extensions {
            base.excluded_extensions = parse_extensions(v);
        }
        if let Some(ref v) = u.included_extensions {
            base.included_extensions = parse_extensions(v);
        }
        if let Some(ref v) = u.name_substitute {
            base.name_substitute = parse_name_substitutions(v);
        }
    }
    base
}

/// Merge global `RuntimeSettings` with optional per-user overrides (bot-only default).
#[cfg(test)]
#[must_use]
pub fn merge_transfer_settings(
    global: &RuntimeSettings,
    user: Option<&UserSettings>,
) -> TransferSettings {
    merge_transfer_settings_for(global, user, false)
}

/// Format an extension set sorted as a space-separated string.
#[must_use]
pub fn join_sorted_extensions(exts: &HashSet<String>) -> String {
    let mut list: Vec<&str> = exts.iter().map(String::as_str).collect();
    list.sort_unstable();
    list.join(" ")
}

/// Format `NameSubRule` slice back into pipe-separated `find/replace[/s]` text.
#[must_use]
pub fn format_name_sub_rules(rules: &[NameSubRule]) -> String {
    rules
        .iter()
        .map(|r| {
            if r.case_sensitive {
                format!("{}/{}/s", r.find, r.replace)
            } else {
                format!("{}/{}", r.find, r.replace)
            }
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

/// Active interactive text prompt awaiting the user's next message.
#[derive(Debug, Clone)]
pub enum PendingKind {
    BotSetting {
        key: String,
        page: usize,
        menu_msg: Option<Box<GrMessage>>,
    },
    BotPrivateFile {
        menu_msg: Option<Box<GrMessage>>,
    },
    UserSetting {
        key: String,
        menu_msg: Option<Box<GrMessage>>,
        prompt_msg: Option<Box<GrMessage>>,
    },
    UserThumbnail {
        menu_msg: Option<Box<GrMessage>>,
        prompt_msg: Option<Box<GrMessage>>,
    },
    RssSubscribe,
}

struct PendingPrompt {
    kind: PendingKind,
    expires_at: Instant,
}

/// Shared live settings controller for `/bsetting`, `/usetting`, and `/users`.
pub struct SettingsStore {
    baseline: RuntimeSettings,
    global: RwLock<RuntimeSettings>,
    users: RwLock<HashMap<i64, UserSettings>>,
    dm_started: RwLock<HashSet<i64>>,
    dm_peers: RwLock<HashMap<i64, grammers_session::types::PeerRef>>,
    bot_username: RwLock<String>,
    telegram_api: std::sync::atomic::AtomicI32,
    session: RwLock<Option<Arc<mltb_telegram::MongoSession>>>,
    bot_upload_pool: RwLock<Option<mltb_uploader::parallel_mtproto::UploadPoolConfig>>,
    user_session: RwLock<Option<Arc<crate::user_client::UserSessionHandle>>>,
    torrent_engine: RwLock<Option<Arc<mltb_downloader::torrent::TorrentEngine>>>,
    queues: RwLock<Option<crate::transfer_opts::QueueLimits>>,
    task_limits: RwLock<(usize, usize)>,
    rss_notify: Arc<tokio::sync::Notify>,
    has_user_session: std::sync::atomic::AtomicBool,
    db: Option<Arc<MongoDatabase>>,
    status_ui: Arc<StatusUi>,
    prompts: Mutex<HashMap<(i64, i64), PendingPrompt>>,
    secrets: Arc<[String]>,
}

impl SettingsStore {
    /// Construct a new store seeded from startup `RuntimeSettings`.
    pub fn new(
        initial: RuntimeSettings,
        db: Option<Arc<MongoDatabase>>,
        status_ui: Arc<StatusUi>,
        secrets: Arc<[String]>,
    ) -> Self {
        Self {
            baseline: initial.clone(),
            task_limits: RwLock::new((initial.user_max_tasks, initial.bot_max_tasks)),
            global: RwLock::new(initial),
            users: RwLock::new(HashMap::new()),
            dm_started: RwLock::new(HashSet::new()),
            dm_peers: RwLock::new(HashMap::new()),
            bot_username: RwLock::new(String::new()),
            telegram_api: std::sync::atomic::AtomicI32::new(0),
            session: RwLock::new(None),
            bot_upload_pool: RwLock::new(None),
            user_session: RwLock::new(None),
            torrent_engine: RwLock::new(None),
            queues: RwLock::new(None),
            rss_notify: Arc::new(tokio::sync::Notify::new()),
            has_user_session: std::sync::atomic::AtomicBool::new(false),
            db,
            status_ui,
            prompts: Mutex::new(HashMap::new()),
            secrets,
        }
    }

    /// Store whether `USER_SESSION_STRING` is configured (switches default split 2000 MiB -> 4000 MiB).
    pub fn set_has_user_session(&self, has_user_session: bool) {
        self.has_user_session
            .store(has_user_session, std::sync::atomic::Ordering::Relaxed);
    }

    /// Return `true` when `USER_SESSION_STRING` is configured.
    #[must_use]
    pub fn has_user_session(&self) -> bool {
        self.has_user_session
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Store the bot username used to build `Start Bot in DM` deep links.
    pub async fn set_bot_username(&self, username: String) {
        *self.bot_username.write().await = username;
    }

    /// Current bot username (empty if unknown).
    pub async fn bot_username(&self) -> String {
        self.bot_username.read().await.clone()
    }

    /// Attach the persistent `MongoSession` and Telegram API ID for multi-DC parallel transfers.
    pub async fn set_session(&self, api_id: i32, session: Arc<mltb_telegram::MongoSession>) {
        self.telegram_api
            .store(api_id, std::sync::atomic::Ordering::Relaxed);
        *self.session.write().await = Some(session);
    }

    /// Snapshot `(telegram_api, session)` for parallel MTProto downloads.
    pub async fn session_with_api(&self) -> Option<(i32, Arc<mltb_telegram::MongoSession>)> {
        let api = self.telegram_api.load(std::sync::atomic::Ordering::Relaxed);
        let sess = self.session.read().await.clone()?;
        Some((api, sess))
    }

    /// Store the multi-connection MTProto upload pool config for bot uploads.
    pub async fn set_bot_upload_pool(
        &self,
        pool: Option<mltb_uploader::parallel_mtproto::UploadPoolConfig>,
    ) {
        *self.bot_upload_pool.write().await = pool;
    }

    /// Return the configured multi-connection MTProto upload pool for bot uploads, if any.
    pub async fn bot_upload_pool(
        &self,
    ) -> Option<mltb_uploader::parallel_mtproto::UploadPoolConfig> {
        self.bot_upload_pool.read().await.clone()
    }

    /// Attach the live `UserSessionHandle` so `UPLOAD_CONNECTIONS` updates take effect immediately.
    pub async fn set_user_session(
        &self,
        user_session: Option<Arc<crate::user_client::UserSessionHandle>>,
    ) {
        *self.user_session.write().await = user_session;
    }

    /// Attach the shared `TorrentEngine` so timeout & swarm tuning changes take effect immediately.
    pub async fn set_torrent_engine(
        &self,
        torrent_engine: Arc<mltb_downloader::torrent::TorrentEngine>,
    ) {
        let g = self.global.read().await;
        torrent_engine.set_timeouts(g.torrent_metadata_timeout, g.torrent_stall_timeout);
        torrent_engine.set_tuning(g.torrent_peer_limit, g.torrent_request_window);
        drop(g);
        *self.torrent_engine.write().await = Some(torrent_engine);
    }

    /// Current default HTTP download connection count (`HTTP_CONNECTIONS`, 1..=16).
    pub async fn http_connections(&self) -> usize {
        self.global.read().await.http_connections.clamp(1, 16)
    }

    /// Current parallel MTProto Telegram media download connection count (`DOWNLOAD_CONNECTIONS`, 1..=12).
    pub async fn download_connections(&self) -> usize {
        self.global
            .read()
            .await
            .download_connections
            .clamp(1, mltb_telegram::MAX_DOWNLOAD_CONNECTIONS)
    }

    /// Attach live [`crate::transfer_opts::QueueLimits`] so `/bsetting` updates take effect immediately.
    pub async fn set_queues(&self, queues: crate::transfer_opts::QueueLimits) {
        *self.queues.write().await = Some(queues);
    }

    /// Configure `(USER_MAX_TASKS, BOT_MAX_TASKS)` (`0` = unlimited).
    pub async fn set_task_limits(&self, user_max: usize, bot_max: usize) {
        *self.task_limits.write().await = (user_max, bot_max);
    }

    /// Return configured `(USER_MAX_TASKS, BOT_MAX_TASKS)` (`0` = unlimited).
    pub async fn task_limits(&self) -> (usize, usize) {
        *self.task_limits.read().await
    }

    /// Record that `user_id` has started/messaged the bot in DM (persisted in MongoDB `users`).
    pub async fn mark_dm_started(&self, user_id: i64, peer_ref: grammers_session::types::PeerRef) {
        if user_id <= 0 {
            return;
        }
        self.dm_peers.write().await.insert(user_id, peer_ref);
        let inserted = self.dm_started.write().await.insert(user_id);
        if inserted
            && let Some(db) = &self.db
            && let Err(err) = db.set_user_flag(user_id, "DM_STARTED", true).await
        {
            warn!(user_id, error = %err, "failed to persist DM_STARTED to MongoDB");
        }
    }

    /// Mark `user_id`'s DM unreachable (e.g. blocked) so the next command re-prompts them.
    pub async fn mark_dm_unstarted(&self, user_id: i64) {
        if user_id <= 0 {
            return;
        }
        let removed = self.dm_started.write().await.remove(&user_id);
        self.dm_peers.write().await.remove(&user_id);
        if removed
            && let Some(db) = &self.db
            && let Err(err) = db.set_user_flag(user_id, "DM_STARTED", false).await
        {
            warn!(user_id, error = %err, "failed to clear DM_STARTED in MongoDB");
        }
    }

    /// Return whether `user_id` has started the bot in DM.
    pub async fn is_dm_started(&self, user_id: i64) -> bool {
        self.dm_started.read().await.contains(&user_id)
    }

    /// Resolve a `PeerRef` for `user_id`'s DM (memory cache → MongoSession → ambient ref).
    pub async fn dm_peer(&self, user_id: i64) -> Option<grammers_session::types::PeerRef> {
        if let Some(p) = self.dm_peers.read().await.get(&user_id).copied() {
            return Some(p);
        }
        let pid = grammers_session::types::PeerId::user(user_id)?;
        if let Some(sess) = self.session.read().await.clone()
            && let Ok(Some(pr)) = grammers_session::Session::peer_ref(sess.as_ref(), pid).await
        {
            return Some(pr);
        }
        Some(pid.to_ambient_ref())
    }

    /// Resolve a chat `PeerRef` from persistent `MongoSession` (falls back to `None` if unknown).
    pub async fn resolve_session_peer(
        &self,
        chat_id: i64,
    ) -> Option<grammers_session::types::PeerRef> {
        let pid = grammers_session::types::PeerId::from_bot_api_dialog_id(chat_id)?;
        let sess = self.session.read().await.clone()?;
        grammers_session::Session::peer_ref(sess.as_ref(), pid)
            .await
            .ok()
            .flatten()
    }

    /// Resolve a dump chat `PeerRef` from in-memory `known_peers` or persistent `MongoSession`.
    pub async fn resolve_dump_peer(
        &self,
        dump_chat_id: i64,
        known_peers: &RwLock<HashMap<i64, grammers_session::types::PeerRef>>,
    ) -> Option<grammers_session::types::PeerRef> {
        if dump_chat_id == 0 {
            return None;
        }
        if let Some(p) = known_peers.read().await.get(&dump_chat_id).copied() {
            return Some(p);
        }
        let pid = grammers_session::types::PeerId::from_bot_api_dialog_id(dump_chat_id)?;
        if let Some(sess) = self.session.read().await.clone()
            && let Ok(Some(pr)) = grammers_session::Session::peer_ref(sess.as_ref(), pid).await
        {
            return Some(pr);
        }
        None
    }

    /// Load existing per-user overrides and `DM_STARTED` flags from MongoDB `users` on startup.
    pub async fn load_users_from_db(&self) {
        let Some(db) = &self.db else {
            return;
        };
        match db.list_users().await {
            Ok(docs) => {
                let mut map = self.users.write().await;
                let mut dm = self.dm_started.write().await;
                for d in docs {
                    let Some(uid) = d
                        .get_i64("_id")
                        .ok()
                        .or_else(|| d.get_i32("_id").ok().map(i64::from))
                    else {
                        continue;
                    };
                    if d.get_bool("DM_STARTED").unwrap_or(false) {
                        dm.insert(uid);
                    }
                    let us = UserSettings::from_doc(&d);
                    if us.override_count() > 0 {
                        map.insert(uid, us);
                    }
                }
            }
            Err(err) => warn!(error = %err, "failed to load user settings from MongoDB"),
        }
    }

    /// Effective [`TransferSettings`] for `user_id` (global merged with user overrides).
    pub async fn effective_for_user(&self, user_id: Option<i64>) -> TransferSettings {
        let g = self.global.read().await;
        let users = self.users.read().await;
        let u = user_id.and_then(|id| users.get(&id));
        let mut eff = merge_transfer_settings_for(&g, u, self.has_user_session());
        if let Some(uid) = user_id {
            let thumb = crate::transfer_opts::user_thumbnail_path(uid);
            if thumb.is_file() {
                eff.thumbnail_path = Some(thumb);
            }
        }
        eff
    }

    /// Current `INCOMPLETE_TASK_NOTIFIER` boolean flag.
    pub async fn incomplete_notifier(&self) -> bool {
        self.global.read().await.incomplete_task_notifier
    }

    /// Current `(rss_delay_secs, rss_chat_id)` tuple.
    pub async fn rss_config(&self) -> (u64, i64) {
        let g = self.global.read().await;
        (g.rss_delay, g.rss_chat)
    }

    /// Notify handle signalled when `RSS_DELAY` changes or settings reset so monitor wakes promptly.
    #[must_use]
    pub fn rss_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.rss_notify)
    }

    /// Register a 60-second input prompt for `(chat_id, user_id)`.
    pub async fn set_prompt(&self, chat_id: i64, user_id: i64, kind: PendingKind) {
        self.prompts.lock().await.insert(
            (chat_id, user_id),
            PendingPrompt {
                kind,
                expires_at: Instant::now() + INPUT_TIMEOUT,
            },
        );
    }

    /// Pop and return a non-expired prompt for `(chat_id, user_id)`.
    pub async fn take_prompt(&self, chat_id: i64, user_id: i64) -> Option<PendingKind> {
        let mut map = self.prompts.lock().await;
        let p = map.remove(&(chat_id, user_id))?;
        if Instant::now() <= p.expires_at {
            Some(p.kind)
        } else {
            None
        }
    }

    /// Cancel an active prompt for `(chat_id, user_id)`.
    pub async fn clear_prompt(&self, chat_id: i64, user_id: i64) {
        self.prompts.lock().await.remove(&(chat_id, user_id));
    }

    /// Apply one global setting edit, persist to MongoDB `settings.config`, and notify live components.
    pub async fn apply_bot_setting(&self, key: &str, raw: &str) -> Result<String, String> {
        let val = raw.trim();
        let mut g = self.global.write().await;
        let summary = match key {
            "STATUS_UPDATE_INTERVAL" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_STATUS_UPDATE_INTERVAL
                } else {
                    val.parse::<u64>()
                        .map_err(|_| "Enter seconds (1..=60) or - for default".to_owned())?
                }
                .clamp(1, 60);
                g.status_update_interval = n;
                self.status_ui.set_refresh_interval(n);
                n.to_string()
            }
            "STATUS_LIMIT" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_STATUS_LIMIT
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter count (1..=20) or - for default".to_owned())?
                }
                .clamp(1, 20);
                g.status_limit = n;
                self.status_ui.set_status_limit(n);
                n.to_string()
            }
            "AS_DOCUMENT" => {
                let b = parse_toggle_bool(val)?;
                g.as_document = b;
                b.to_string()
            }
            "EQUAL_SPLITS" => {
                let b = parse_toggle_bool(val)?;
                g.equal_splits = b;
                b.to_string()
            }
            "SPLIT_EXT_SUFFIX" => {
                let b = parse_toggle_bool(val)?;
                g.split_ext_suffix = b;
                b.to_string()
            }
            "INCOMPLETE_TASK_NOTIFIER" => {
                let b = parse_toggle_bool(val)?;
                g.incomplete_task_notifier = b;
                b.to_string()
            }
            "LEECH_FILENAME_PREFIX" => {
                g.leech_filename_prefix = clear_if_dash(val);
                g.leech_filename_prefix.clone()
            }
            "LEECH_DUMP_CHAT" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<i64>()
                        .map_err(|_| "Enter numeric chat ID or - to clear".to_owned())?
                };
                g.leech_dump_chat = n;
                n.to_string()
            }
            "LEECH_SPLIT_SIZE" => {
                let has_sess = self.has_user_session();
                let max = mltb_config::max_split_bytes(has_sess);
                let raw_n = if val == "-" {
                    0
                } else {
                    mltb_config::environment::parse_size_bytes(val).ok_or_else(|| {
                        format!(
                            "Enter bytes or size like 500MB / 1.5GB / 2GB (0 or - for auto, max {})",
                            mltb_downloader::common::format_bytes(max)
                        )
                    })?
                };
                if raw_n == 0 {
                    g.leech_split_size = 0;
                    format!(
                        "auto ({} / {max} bytes)",
                        mltb_downloader::common::format_bytes(max)
                    )
                } else if raw_n > max {
                    g.leech_split_size = max;
                    format!(
                        "{} ({max} bytes, clamped to max)",
                        mltb_downloader::common::format_bytes(max)
                    )
                } else {
                    g.leech_split_size = raw_n;
                    format!(
                        "{} ({raw_n} bytes)",
                        mltb_downloader::common::format_bytes(raw_n)
                    )
                }
            }
            "EXCLUDED_EXTENSIONS" => {
                g.excluded_extensions = clear_if_dash(val);
                g.excluded_extensions.clone()
            }
            "INCLUDED_EXTENSIONS" => {
                g.included_extensions = clear_if_dash(val);
                g.included_extensions.clone()
            }
            "NAME_SUBSTITUTE" => {
                g.name_substitute = clear_if_dash(val);
                g.name_substitute.clone()
            }
            "QUEUE_ALL" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer >= 0 (0 or - = unlimited)".to_owned())?
                };
                g.queue_all = n;
                n.to_string()
            }
            "QUEUE_DOWNLOAD" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer >= 0 (0 or - = unlimited)".to_owned())?
                };
                g.queue_download = n;
                n.to_string()
            }
            "QUEUE_UPLOAD" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer >= 0 (0 or - = unlimited)".to_owned())?
                };
                g.queue_upload = n;
                n.to_string()
            }
            "BOT_MAX_TASKS" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer >= 0 (0 or - = unlimited)".to_owned())?
                };
                g.bot_max_tasks = n;
                n.to_string()
            }
            "USER_MAX_TASKS" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer >= 0 (0 or - = unlimited)".to_owned())?
                };
                g.user_max_tasks = n;
                n.to_string()
            }
            "UPLOAD_CONNECTIONS" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_UPLOAD_CONNECTIONS
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer (1..=12)".to_owned())?
                }
                .clamp(1, mltb_uploader::parallel_mtproto::MAX_UPLOAD_CONNECTIONS);
                g.upload_connections = n;
                n.to_string()
            }
            "DOWNLOAD_CONNECTIONS" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_DOWNLOAD_CONNECTIONS
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer (1..=12)".to_owned())?
                }
                .clamp(1, mltb_telegram::MAX_DOWNLOAD_CONNECTIONS);
                g.download_connections = n;
                n.to_string()
            }
            "HTTP_CONNECTIONS" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_HTTP_CONNECTIONS
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter integer (1..=16)".to_owned())?
                }
                .clamp(1, 16);
                g.http_connections = n;
                n.to_string()
            }
            "TORRENT_METADATA_TIMEOUT" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_TORRENT_METADATA_TIMEOUT_SECS
                } else {
                    let parsed = val
                        .parse::<u64>()
                        .map_err(|_| "Enter 0 (disable) or seconds (30..=3600)".to_owned())?;
                    mltb_config::normalize_torrent_metadata_timeout(parsed)
                };
                g.torrent_metadata_timeout = n;
                n.to_string()
            }
            "TORRENT_STALL_TIMEOUT" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_TORRENT_STALL_TIMEOUT_SECS
                } else {
                    let parsed = val
                        .parse::<u64>()
                        .map_err(|_| "Enter 0 (disable) or seconds (60..=3600)".to_owned())?;
                    mltb_config::normalize_torrent_stall_timeout(parsed)
                };
                g.torrent_stall_timeout = n;
                n.to_string()
            }
            "TORRENT_PEER_LIMIT" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_TORRENT_PEER_LIMIT
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter peer count (20..=500) or - for default".to_owned())?
                }
                .clamp(20, 500);
                g.torrent_peer_limit = n;
                n.to_string()
            }
            "TORRENT_REQUEST_WINDOW" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_TORRENT_REQUEST_WINDOW
                } else {
                    val.parse::<usize>()
                        .map_err(|_| "Enter block window (64..=1024) or - for default".to_owned())?
                }
                .clamp(64, 1024);
                g.torrent_request_window = n;
                n.to_string()
            }
            "RSS_DELAY" => {
                let n = if val == "-" {
                    mltb_config::DEFAULT_RSS_DELAY
                } else {
                    val.parse::<u64>()
                        .map_err(|_| "Enter seconds (60..=86400) or - for default".to_owned())?
                }
                .clamp(60, 86_400);
                g.rss_delay = n;
                n.to_string()
            }
            "RSS_CHAT" => {
                let n = if val == "-" {
                    0
                } else {
                    val.parse::<i64>()
                        .map_err(|_| "Enter numeric chat ID or - to clear".to_owned())?
                };
                g.rss_chat = n;
                n.to_string()
            }
            _ => return Err(format!("Unknown setting: {key}")),
        };
        let doc = g.to_doc();
        let (qa, qd, qu) = (g.queue_all, g.queue_download, g.queue_upload);
        let (umax, bmax) = (g.user_max_tasks, g.bot_max_tasks);
        let upload_conns = g.upload_connections;
        let (t_meta, t_stall) = (g.torrent_metadata_timeout, g.torrent_stall_timeout);
        let (t_peers, t_win) = (g.torrent_peer_limit, g.torrent_request_window);
        let update_queues = matches!(key, "QUEUE_ALL" | "QUEUE_DOWNLOAD" | "QUEUE_UPLOAD");
        let update_limits = matches!(key, "BOT_MAX_TASKS" | "USER_MAX_TASKS");
        let update_upload_conns = key == "UPLOAD_CONNECTIONS";
        let update_torrent_timeouts =
            matches!(key, "TORRENT_METADATA_TIMEOUT" | "TORRENT_STALL_TIMEOUT");
        let update_torrent_tuning = matches!(key, "TORRENT_PEER_LIMIT" | "TORRENT_REQUEST_WINDOW");
        let truncate_tasks = key == "INCOMPLETE_TASK_NOTIFIER" && !g.incomplete_task_notifier;
        drop(g);

        if update_queues && let Some(q) = self.queues.read().await.as_ref() {
            q.set_limits(qa, qd, qu);
        }
        if update_limits {
            *self.task_limits.write().await = (umax, bmax);
        }
        if update_upload_conns {
            let clamped =
                upload_conns.clamp(1, mltb_uploader::parallel_mtproto::MAX_UPLOAD_CONNECTIONS);
            if let Some(pool) = self.bot_upload_pool.write().await.as_mut() {
                pool.connections = clamped;
            }
            if let Some(user_session) = self.user_session.read().await.as_ref() {
                user_session.set_upload_connections(clamped).await;
            }
        }
        if update_torrent_timeouts && let Some(engine) = self.torrent_engine.read().await.as_ref() {
            engine.set_timeouts(t_meta, t_stall);
        }
        if update_torrent_tuning && let Some(engine) = self.torrent_engine.read().await.as_ref() {
            engine.set_tuning(t_peers, t_win);
        }
        if key == "RSS_DELAY" {
            self.rss_notify.notify_waiters();
        }

        if let Some(db) = &self.db {
            if let Err(err) = db.update_config(doc).await {
                warn!(key, error = %err, "failed to persist bot setting to MongoDB");
            }
            if truncate_tasks && let Err(err) = db.trunc_table("tasks").await {
                warn!(error = %err, "failed to truncate tasks collection in MongoDB");
            }
        }
        Ok(summary)
    }

    /// Reset a single runtime bot setting back to its `.env` baseline value and persist.
    pub async fn reset_single_bot_setting(&self, key: &str) -> Result<String, String> {
        let base_val = Self::get_bot_var_value(&self.baseline, key)
            .ok_or_else(|| format!("Unknown setting: {key}"))?;
        let raw = if base_val.is_empty() {
            "-".to_owned()
        } else {
            base_val
        };
        self.apply_bot_setting(key, &raw).await
    }

    /// Return the current string value of a non-secret bot config variable.
    fn get_bot_var_value(g: &RuntimeSettings, key: &str) -> Option<String> {
        let val = match key {
            "STATUS_UPDATE_INTERVAL" => g.status_update_interval.to_string(),
            "STATUS_LIMIT" => g.status_limit.to_string(),
            "AS_DOCUMENT" => g.as_document.to_string(),
            "EQUAL_SPLITS" => g.equal_splits.to_string(),
            "SPLIT_EXT_SUFFIX" => g.split_ext_suffix.to_string(),
            "INCOMPLETE_TASK_NOTIFIER" => g.incomplete_task_notifier.to_string(),
            "LEECH_FILENAME_PREFIX" => g.leech_filename_prefix.clone(),
            "LEECH_DUMP_CHAT" => g.leech_dump_chat.to_string(),
            "LEECH_SPLIT_SIZE" => g.leech_split_size.to_string(),
            "EXCLUDED_EXTENSIONS" => g.excluded_extensions.clone(),
            "INCLUDED_EXTENSIONS" => g.included_extensions.clone(),
            "NAME_SUBSTITUTE" => g.name_substitute.clone(),
            "QUEUE_ALL" => g.queue_all.to_string(),
            "QUEUE_DOWNLOAD" => g.queue_download.to_string(),
            "QUEUE_UPLOAD" => g.queue_upload.to_string(),
            "BOT_MAX_TASKS" => g.bot_max_tasks.to_string(),
            "USER_MAX_TASKS" => g.user_max_tasks.to_string(),
            "UPLOAD_CONNECTIONS" => g.upload_connections.to_string(),
            "DOWNLOAD_CONNECTIONS" => g.download_connections.to_string(),
            "HTTP_CONNECTIONS" => g.http_connections.to_string(),
            "TORRENT_METADATA_TIMEOUT" => g.torrent_metadata_timeout.to_string(),
            "TORRENT_STALL_TIMEOUT" => g.torrent_stall_timeout.to_string(),
            "TORRENT_PEER_LIMIT" => g.torrent_peer_limit.to_string(),
            "TORRENT_REQUEST_WINDOW" => g.torrent_request_window.to_string(),
            "RSS_DELAY" => g.rss_delay.to_string(),
            "RSS_CHAT" => g.rss_chat.to_string(),
            _ => return None,
        };
        Some(val)
    }

    /// List filenames stored inside MongoDB `settings.files` (`.` decoded from `__`).
    pub async fn list_private_files(&self) -> Vec<String> {
        let Some(db) = &self.db else {
            return Vec::new();
        };
        let Ok(Some(doc)) = db.load_private_files().await else {
            return Vec::new();
        };
        let mut names: Vec<String> = doc
            .keys()
            .filter(|k| k.as_str() != "_id")
            .map(|k| private_file_path_from_db_key(k))
            .collect();
        names.sort_unstable();
        names
    }

    /// Save a private file upload locally under `private_files/` and inside MongoDB `settings.files`.
    pub async fn handle_private_file_input(
        &self,
        client: &Client,
        message: &GrMessage,
    ) -> Result<String, String> {
        if let Some(Media::Document(doc)) = message.media() {
            let raw_name = doc.name().unwrap_or_default().to_owned();
            let safe_name = sanitize_private_filename(&raw_name)
                .ok_or_else(|| "Rejected unsafe or protected filename.".to_owned())?;
            let mut bytes = Vec::new();
            let mut stream = client.iter_download(&Media::Document(doc));
            while let Some(chunk) = stream
                .next()
                .await
                .map_err(|e| format!("failed to download file: {e}"))?
            {
                bytes.extend_from_slice(&chunk);
                if bytes.len() > MAX_PRIVATE_FILE_BYTES {
                    return Err("Private file exceeds 5 MiB limit.".to_owned());
                }
            }
            tokio::fs::create_dir_all(PRIVATE_FILES_DIR)
                .await
                .map_err(|e| format!("cannot create {PRIVATE_FILES_DIR}: {e}"))?;
            let dest = PathBuf::from(PRIVATE_FILES_DIR).join(&safe_name);
            tokio::fs::write(&dest, &bytes)
                .await
                .map_err(|e| format!("cannot write private file: {e}"))?;
            if let Some(db) = &self.db {
                db.update_private_file(&safe_name, Some(bytes))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            return Ok(format!(
                "✓ Saved private file <code>{}</code>.",
                escape_html(&safe_name)
            ));
        }

        // Plain text deletes the named private file (matching Python's update_private_file).
        let raw_name = message.text().trim();
        let safe_name = sanitize_private_filename(raw_name)
            .ok_or_else(|| "Invalid or protected filename.".to_owned())?;
        let dest = PathBuf::from(PRIVATE_FILES_DIR).join(&safe_name);
        let _ = tokio::fs::remove_file(&dest).await;
        if let Some(db) = &self.db {
            db.update_private_file(&safe_name, None)
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(format!(
            "✕ Removed private file <code>{}</code>.",
            escape_html(&safe_name)
        ))
    }

    /// Reset all runtime bot settings back to `.env` baseline and sync MongoDB.
    pub async fn reset_bot_settings(&self) {
        let base = self.baseline.clone();
        self.status_ui
            .set_refresh_interval(base.status_update_interval);
        self.status_ui.set_status_limit(base.status_limit);
        if let Some(q) = self.queues.read().await.as_ref() {
            q.set_limits(base.queue_all, base.queue_download, base.queue_upload);
        }
        *self.task_limits.write().await = (base.user_max_tasks, base.bot_max_tasks);
        let upload_conns = base
            .upload_connections
            .clamp(1, mltb_uploader::parallel_mtproto::MAX_UPLOAD_CONNECTIONS);
        if let Some(pool) = self.bot_upload_pool.write().await.as_mut() {
            pool.connections = upload_conns;
        }
        if let Some(user_session) = self.user_session.read().await.as_ref() {
            user_session.set_upload_connections(upload_conns).await;
        }
        if let Some(engine) = self.torrent_engine.read().await.as_ref() {
            engine.set_timeouts(base.torrent_metadata_timeout, base.torrent_stall_timeout);
            engine.set_tuning(base.torrent_peer_limit, base.torrent_request_window);
        }
        *self.global.write().await = base.clone();
        self.rss_notify.notify_waiters();
        if let Some(db) = &self.db
            && let Err(err) = db.update_config(base.to_doc()).await
        {
            warn!(error = %err, "failed to persist reset bot settings to MongoDB");
        }
    }

    /// Apply one per-user override and persist via Python's `$replaceRoot` pipeline.
    pub async fn apply_user_setting(
        &self,
        user_id: i64,
        key: &str,
        raw: &str,
    ) -> Result<String, String> {
        let val = raw.trim();
        let mut users = self.users.write().await;
        let entry = users.entry(user_id).or_default();
        let summary = match key {
            "AS_DOCUMENT" => {
                let v = parse_opt_bool(val)?;
                entry.as_document = v;
                v.map_or_else(|| "default".to_owned(), |b| b.to_string())
            }
            "EQUAL_SPLITS" => {
                let v = parse_opt_bool(val)?;
                entry.equal_splits = v;
                v.map_or_else(|| "default".to_owned(), |b| b.to_string())
            }
            "SPLIT_EXT_SUFFIX" => {
                let v = parse_opt_bool(val)?;
                entry.split_ext_suffix = v;
                v.map_or_else(|| "default".to_owned(), |b| b.to_string())
            }
            "MEDIA_GROUP" => {
                let v = parse_opt_bool(val)?;
                entry.media_group = v;
                v.map_or_else(|| "default".to_owned(), |b| b.to_string())
            }
            "LEECH_FILENAME_PREFIX" => {
                validate_user_text_len("Prefix", val)?;
                entry.leech_filename_prefix = opt_string(val);
                entry
                    .leech_filename_prefix
                    .clone()
                    .unwrap_or_else(|| "default".to_owned())
            }
            "LEECH_CAPTION" => {
                validate_user_text_len("Caption", val)?;
                entry.leech_caption = opt_string(val);
                entry
                    .leech_caption
                    .clone()
                    .unwrap_or_else(|| "default".to_owned())
            }
            "LEECH_DUMP_CHAT" => {
                entry.leech_dump_chat = if val == "-" {
                    None
                } else {
                    Some(
                        val.parse::<i64>()
                            .map_err(|_| "Enter numeric chat ID or - to reset".to_owned())?,
                    )
                };
                entry
                    .leech_dump_chat
                    .map_or_else(|| "default".to_owned(), |n| n.to_string())
            }
            "LEECH_SPLIT_SIZE" => {
                let has_sess = self.has_user_session();
                let max = mltb_config::max_split_bytes(has_sess);
                if val == "-" {
                    entry.leech_split_size = None;
                    format!(
                        "default (auto {})",
                        mltb_downloader::common::format_bytes(max)
                    )
                } else {
                    let raw_n =
                        mltb_config::environment::parse_size_bytes(val).ok_or_else(|| {
                            format!(
                                "Enter bytes or size like 500MB / 1.5GB / 2GB (0 for auto, - to reset, max {})",
                                mltb_downloader::common::format_bytes(max)
                            )
                        })?;
                    if raw_n == 0 {
                        entry.leech_split_size = Some(0);
                        format!(
                            "auto ({} / {max} bytes)",
                            mltb_downloader::common::format_bytes(max)
                        )
                    } else if raw_n > max {
                        entry.leech_split_size = Some(max);
                        format!(
                            "{} ({max} bytes, clamped to max)",
                            mltb_downloader::common::format_bytes(max)
                        )
                    } else {
                        entry.leech_split_size = Some(raw_n);
                        format!(
                            "{} ({raw_n} bytes)",
                            mltb_downloader::common::format_bytes(raw_n)
                        )
                    }
                }
            }
            "NAME_SUBSTITUTE" => {
                validate_user_text_len("Name substitute", val)?;
                entry.name_substitute = opt_string(val);
                entry
                    .name_substitute
                    .clone()
                    .unwrap_or_else(|| "default".to_owned())
            }
            "EXCLUDED_EXTENSIONS" => {
                validate_user_text_len("Excluded extensions", val)?;
                entry.excluded_extensions = opt_string(val);
                entry
                    .excluded_extensions
                    .clone()
                    .unwrap_or_else(|| "default".to_owned())
            }
            "INCLUDED_EXTENSIONS" => {
                validate_user_text_len("Included extensions", val)?;
                entry.included_extensions = opt_string(val);
                entry
                    .included_extensions
                    .clone()
                    .unwrap_or_else(|| "default".to_owned())
            }
            _ => return Err(format!("Unknown user setting: {}", escape_html(key))),
        };
        let cloned = entry.clone();
        drop(users);
        self.persist_user(user_id, &cloned).await;
        Ok(summary)
    }

    /// Save or clear a user's custom thumbnail (`private_files/thumb_<uid>.jpg` + MongoDB `settings.files`).
    pub async fn handle_user_thumbnail_input(
        &self,
        client: &Client,
        user_id: i64,
        message: &GrMessage,
    ) -> Result<String, String> {
        let safe_name = format!("thumb_{user_id}.jpg");
        let dest = crate::transfer_opts::user_thumbnail_path(user_id);
        if let Some(media) = message.media() {
            let is_valid = matches!(media, Media::Photo(_))
                || matches!(
                    &media,
                    Media::Document(doc) if doc
                        .name()
                        .unwrap_or_default()
                        .to_ascii_lowercase()
                        .ends_with(".jpg")
                        || doc
                            .name()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .ends_with(".jpeg")
                        || doc
                            .name()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .ends_with(".png")
                        || doc
                            .name()
                            .unwrap_or_default()
                            .to_ascii_lowercase()
                            .ends_with(".webp")
                );
            if !is_valid {
                return Err("Send a photo or image document (jpg/png/webp).".to_owned());
            }
            let mut bytes = Vec::new();
            let mut stream = client.iter_download(&media);
            while let Some(chunk) = stream
                .next()
                .await
                .map_err(|e| format!("failed to download thumbnail: {e}"))?
            {
                bytes.extend_from_slice(&chunk);
                if bytes.len() > MAX_PRIVATE_FILE_BYTES {
                    return Err("Thumbnail exceeds 5 MiB limit.".to_owned());
                }
            }
            tokio::fs::create_dir_all(PRIVATE_FILES_DIR)
                .await
                .map_err(|e| format!("cannot create {PRIVATE_FILES_DIR}: {e}"))?;
            tokio::fs::write(&dest, &bytes)
                .await
                .map_err(|e| format!("cannot save thumbnail: {e}"))?;
            if let Some(db) = &self.db {
                db.update_private_file(&safe_name, Some(bytes))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            return Ok("✓ Custom thumbnail saved.".to_owned());
        }
        if message.text().trim() == "-" {
            let _ = tokio::fs::remove_file(&dest).await;
            if let Some(db) = &self.db {
                db.update_private_file(&safe_name, None)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            return Ok("✕ Custom thumbnail cleared.".to_owned());
        }
        Err("Send a photo/image or send - to clear your thumbnail.".to_owned())
    }

    /// Clear all customizable settings for `user_id` (preserving `AUTH`, `SUDO`, and binary files).
    pub async fn reset_user_settings(&self, user_id: i64) {
        self.users.write().await.remove(&user_id);
        let empty = UserSettings::default();
        self.persist_user(user_id, &empty).await;
    }

    async fn persist_user(&self, user_id: i64, us: &UserSettings) {
        let Some(db) = &self.db else {
            return;
        };
        let (mut auth, mut sudo, mut dm_started, mut tids) = (None, None, None, None);
        if let Ok(Some(existing)) = db.load_user_doc(user_id).await {
            auth = existing.get_bool("AUTH").ok();
            sudo = existing.get_bool("SUDO").ok();
            dm_started = existing.get_bool("DM_STARTED").ok();
            tids = existing.get_array("thread_ids").ok().map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))
                    .collect::<Vec<_>>()
            });
        }
        let mut doc = us.to_doc(auth, sudo, tids.as_deref());
        if let Some(dm) = dm_started {
            doc.insert("DM_STARTED", dm);
        }
        if let Err(err) = db.update_user_data(user_id, doc).await {
            warn!(user_id, error = %err, "failed to save user settings to MongoDB");
        }
    }

    fn bot_settings_root_menu(&self) -> (String, ReplyMarkup) {
        let db_status = if self.db.is_some() {
            "Connected"
        } else {
            "Offline"
        };
        let text = format!(
            "<b>Bot Settings</b>\n<b>Storage:</b> <code>{db_status}</code>\n<i>Live config · credentials locked</i>"
        );
        let mut bm = ButtonMaker::new();
        bm.data_button("Config Variables", "bs:var:0:edit", ButtonPosition::Body);
        bm.data_button("Private Files", "bs:priv", ButtonPosition::Body);
        bm.data_button("Reset All", "bs:rst", ButtonPosition::Footer);
        bm.data_button("Close", "bs:cl", ButtonPosition::Footer);
        (text, bm.build_menu(2, 2, 2))
    }

    fn bot_vars_page(g: &RuntimeSettings, page: usize, edit_mode: bool) -> (String, ReplyMarkup) {
        let total_pages = BOT_VAR_KEYS.len().div_ceil(BOT_VARS_PER_PAGE).max(1);
        let page = page.min(total_pages - 1);
        let start = page * BOT_VARS_PER_PAGE;
        let end = (start + BOT_VARS_PER_PAGE).min(BOT_VAR_KEYS.len());
        let state_label = if edit_mode { "edit" } else { "view" };
        let mut lines = Vec::with_capacity(end - start);
        for &key in &BOT_VAR_KEYS[start..end] {
            let val = Self::get_bot_var_value(g, key).unwrap_or_default();
            lines.push(format!(
                "<b>{key}:</b> <code>{}</code>",
                escape_html(empty_or(&val, "None"))
            ));
        }
        let text = format!(
            "<b>Bot Settings</b> — Page <code>{}/{total_pages}</code>\n<i>Tap a variable to edit.</i>\n\n{}",
            page + 1,
            lines.join("\n")
        );

        let mut bm = ButtonMaker::new();
        for &key in &BOT_VAR_KEYS[start..end] {
            let cb = if edit_mode {
                format!("bs:ed:{key}:{page}")
            } else {
                format!("bs:vw:{key}:{page}")
            };
            bm.data_button(key, cb, ButtonPosition::Body);
        }
        bm.data_button("Back", "bs:main", ButtonPosition::Body);
        bm.data_button("Close", "bs:cl", ButtonPosition::Body);
        for p in 0..total_pages {
            bm.data_button(
                (p + 1).to_string(),
                format!("bs:var:{p}:{state_label}"),
                ButtonPosition::Footer,
            );
        }
        (text, bm.build_menu(2, 2, 4))
    }

    fn bot_var_editor(
        g: &RuntimeSettings,
        key: &str,
        page: usize,
        has_user_session: bool,
        error: Option<&str>,
    ) -> (String, ReplyMarkup) {
        let cur = Self::get_bot_var_value(g, key).unwrap_or_default();
        let display = escape_html(empty_or(&cur, "None"));
        let extra_hint = match key {
            "LEECH_SPLIT_SIZE" => {
                let max = mltb_config::max_split_bytes(has_user_session);
                format!(
                    "\n<i>0 or - = auto ({}). Example: </i><code>500MB</code>, <code>1.5GB</code>, <code>2GB</code>.",
                    mltb_downloader::common::format_bytes(max)
                )
            }
            "UPLOAD_CONNECTIONS" => format!(
                "\n<i>Upload connections (1..=12, default {}). Live.</i>",
                mltb_config::DEFAULT_UPLOAD_CONNECTIONS
            ),
            "DOWNLOAD_CONNECTIONS" => format!(
                "\n<i>Download connections (1..=12, default {}). Live.</i>",
                mltb_config::DEFAULT_DOWNLOAD_CONNECTIONS
            ),
            "HTTP_CONNECTIONS" => format!(
                "\n<i>Default HTTP connections (1..=16, default {}).</i>",
                mltb_config::DEFAULT_HTTP_CONNECTIONS
            ),
            "BOT_MAX_TASKS" | "USER_MAX_TASKS" => {
                "\n<i>Max active tasks (0 or - = unlimited). Live.</i>".to_owned()
            }
            "TORRENT_METADATA_TIMEOUT" => format!(
                "\n<i>Seconds (30..=3600, 0 = disable, - = default {}).</i>",
                mltb_config::DEFAULT_TORRENT_METADATA_TIMEOUT_SECS
            ),
            "TORRENT_STALL_TIMEOUT" => format!(
                "\n<i>Seconds (60..=3600, 0 = disable, - = default {}).</i>",
                mltb_config::DEFAULT_TORRENT_STALL_TIMEOUT_SECS
            ),
            "TORRENT_PEER_LIMIT" => format!(
                "\n<i>Peers per torrent (20..=500, - = default {}). Live.</i>",
                mltb_config::DEFAULT_TORRENT_PEER_LIMIT
            ),
            "TORRENT_REQUEST_WINDOW" => format!(
                "\n<i>16 KiB block window per peer (64..=1024, - = default {}). Live.</i>",
                mltb_config::DEFAULT_TORRENT_REQUEST_WINDOW
            ),
            _ => String::new(),
        };
        let err_line = error
            .map(|e| format!("\n\n✕ {}", escape_html(e)))
            .unwrap_or_default();
        let text = format!(
            "<b>{}</b>\n<b>Current:</b> <code>{display}</code>{extra_hint}{err_line}\n\n<i>Send a new value or </i><code>-</code><i> for default (60s).</i>",
            escape_html(key)
        );
        let mut bm = ButtonMaker::new();
        if is_bool_bot_var(key) {
            let cur_bool = cur.eq_ignore_ascii_case("true");
            bm.data_button(
                format!("Toggle ({} -> {})", on_off(cur_bool), on_off(!cur_bool)),
                format!("bs:tog:{key}:{page}"),
                ButtonPosition::Header,
            );
        }
        bm.data_button("Back", format!("bs:var:{page}:edit"), ButtonPosition::Body);
        bm.data_button(
            "Default",
            format!("bs:rv:{key}:{page}"),
            ButtonPosition::Body,
        );
        bm.data_button("Close", "bs:cl", ButtonPosition::Footer);
        (text, bm.build_menu(2, 2, 2))
    }

    async fn bot_private_files_menu(&self, error: Option<&str>) -> (String, ReplyMarkup) {
        let files = self.list_private_files().await;
        let list_text = if files.is_empty() {
            "<i>No private files saved yet.</i>".to_owned()
        } else {
            files
                .iter()
                .map(|f| format!("• <code>{}</code>", escape_html(f)))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let err_line = error
            .map(|e| format!("\n\n✕ {}", escape_html(e)))
            .unwrap_or_default();
        let text = format!(
            "<b>Private Files</b>\n{list_text}{err_line}\n\n\
<i>Send a file (≤ 5 MiB) to save, or send a filename to delete. (60s)</i>"
        );
        let mut bm = ButtonMaker::new();
        bm.data_button("Back", "bs:main", ButtonPosition::Body);
        bm.data_button("Close", "bs:cl", ButtonPosition::Body);
        (text, bm.build_menu(2, 2, 2))
    }

    /// Build the latest `/bsetting` variables page for in-place menu edits.
    pub async fn render_bot_vars_page(
        &self,
        page: usize,
        edit_mode: bool,
    ) -> (String, ReplyMarkup) {
        let g = self.global.read().await;
        Self::bot_vars_page(&g, page, edit_mode)
    }

    /// Build the `/bsetting` editor screen (optionally with an inline validation error).
    pub async fn render_bot_var_editor(
        &self,
        key: &str,
        page: usize,
        error: Option<&str>,
    ) -> (String, ReplyMarkup) {
        let g = self.global.read().await;
        Self::bot_var_editor(&g, key, page, self.has_user_session(), error)
    }

    /// Build the `/bsetting` private files screen (optionally with an inline error).
    pub async fn render_bot_private_files_menu(
        &self,
        error: Option<&str>,
    ) -> (String, ReplyMarkup) {
        self.bot_private_files_menu(error).await
    }

    fn user_settings_menu(
        user_id: i64,
        g: &RuntimeSettings,
        u: Option<&UserSettings>,
        has_user_session: bool,
    ) -> (String, ReplyMarkup) {
        let eff_doc = u.and_then(|x| x.as_document).unwrap_or(g.as_document);
        let eff_eq = u.and_then(|x| x.equal_splits).unwrap_or(g.equal_splits);
        let eff_ext = u
            .and_then(|x| x.split_ext_suffix)
            .unwrap_or(g.split_ext_suffix);
        let eff_mg = u.and_then(|x| x.media_group).unwrap_or(false);
        let eff_prefix = u
            .and_then(|x| x.leech_filename_prefix.as_deref())
            .unwrap_or(&g.leech_filename_prefix);
        let eff_caption = u.and_then(|x| x.leech_caption.as_deref()).unwrap_or("");
        let has_thumb = crate::transfer_opts::user_thumbnail_path(user_id).is_file();
        let raw_split = u
            .and_then(|x| x.leech_split_size)
            .unwrap_or(g.leech_split_size);
        let eff_split = mltb_config::resolve_leech_split_size_for(raw_split, has_user_session);
        let split_label = if raw_split == 0 {
            format!(
                "{} (auto)",
                mltb_downloader::common::format_bytes(eff_split)
            )
        } else {
            mltb_downloader::common::format_bytes(eff_split)
        };
        let eff_excl = u
            .and_then(|x| x.excluded_extensions.as_deref())
            .unwrap_or(&g.excluded_extensions);
        let eff_incl = u
            .and_then(|x| x.included_extensions.as_deref())
            .unwrap_or(&g.included_extensions);
        let eff_sub = u
            .and_then(|x| x.name_substitute.as_deref())
            .unwrap_or(&g.name_substitute);

        let text = format!(
            "<b>Settings</b>\n<i>Tap to customize · send </i><code>-</code><i> to reset</i>\n\n\
<b>Mode:</b> <code>{}</code> · <b>Equal Splits:</b> <code>{}</code>\n\
<b>Ext Suffix:</b> <code>{}</code> · <b>Media Group:</b> <code>{}</code>\n\
<b>Split Size:</b> <code>{split_label}</code> · <b>Thumbnail:</b> <code>{}</code>\n\
<b>Prefix:</b> <code>{}</code>\n\
<b>Caption:</b> <code>{}</code>\n\
<b>Excluded:</b> <code>{}</code>\n\
<b>Included:</b> <code>{}</code>\n\
<b>Rename:</b> <code>{}</code>",
            if eff_doc { "Document" } else { "Media" },
            on_off(eff_eq),
            on_off(eff_ext),
            on_off(eff_mg),
            if has_thumb { "Custom" } else { "None" },
            escape_html(empty_or(eff_prefix, "None")),
            escape_html(empty_or(eff_caption, "Default")),
            escape_html(empty_or(eff_excl, "None")),
            escape_html(empty_or(eff_incl, "None")),
            escape_html(empty_or(eff_sub, "None")),
        );

        let mut bm = ButtonMaker::new();
        bm.data_button(
            format!("As Doc: {}", on_off(eff_doc)),
            format!("us:tog:{user_id}:AS_DOCUMENT"),
            ButtonPosition::Body,
        );
        bm.data_button(
            format!("Equal Splits: {}", on_off(eff_eq)),
            format!("us:tog:{user_id}:EQUAL_SPLITS"),
            ButtonPosition::Body,
        );
        bm.data_button(
            format!("Ext Suffix: {}", on_off(eff_ext)),
            format!("us:tog:{user_id}:SPLIT_EXT_SUFFIX"),
            ButtonPosition::Body,
        );
        bm.data_button(
            format!("Media Group: {}", on_off(eff_mg)),
            format!("us:tog:{user_id}:MEDIA_GROUP"),
            ButtonPosition::Body,
        );
        for (label, key) in [
            ("Prefix", "LEECH_FILENAME_PREFIX"),
            ("Caption", "LEECH_CAPTION"),
            ("Split Size", "LEECH_SPLIT_SIZE"),
            ("Excluded Ext", "EXCLUDED_EXTENSIONS"),
            ("Included Ext", "INCLUDED_EXTENSIONS"),
            ("Name Sub", "NAME_SUBSTITUTE"),
        ] {
            bm.data_button(
                label,
                format!("us:ed:{user_id}:{key}"),
                ButtonPosition::Body,
            );
        }
        bm.data_button(
            "Thumbnail",
            format!("us:th:{user_id}"),
            ButtonPosition::Body,
        );
        bm.data_button(
            "Reset Mine",
            format!("us:rst:{user_id}"),
            ButtonPosition::Footer,
        );
        bm.data_button("Close", format!("us:cl:{user_id}"), ButtonPosition::Footer);
        (text, bm.build_menu(2, 2, 2))
    }

    /// Handle `/bsetting` (`/bs`) — owner/sudo only.
    pub async fn handle_bsetting_cmd(&self, message: &GrMessage, access: &AccessPolicy) {
        let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        if !access.can_admin(user_id) {
            let _ = message
                .reply(html_message(mltb_core::ui().get("common.owner_only")))
                .await;
            return;
        }
        let (text, markup) = self.bot_settings_root_menu();
        let _ = message
            .reply(html_message(&text).reply_markup(markup))
            .await;
    }

    /// Handle `bs:*` callbacks for `/bsetting` (root, paginated vars, view/edit, per-var default, private files).
    pub async fn handle_bsetting_callback(
        &self,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let clicker = query.sender_id().bot_api_dialog_id();
        if !access.can_admin(clicker) {
            let _ = query
                .answer()
                .alert(mltb_core::ui().get("common.owner_only"))
                .send()
                .await;
            return;
        }
        let op = parts.get(1).copied().unwrap_or("");
        let chat_id = query.peer_id().bot_api_dialog_id().unwrap_or(0);
        let uid = clicker.unwrap_or(0);
        match op {
            "cl" => {
                self.clear_prompt(chat_id, uid).await;
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            "main" => {
                self.clear_prompt(chat_id, uid).await;
                let _ = query.answer().send().await;
                let (text, markup) = self.bot_settings_root_menu();
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "var" => {
                self.clear_prompt(chat_id, uid).await;
                let page = parts
                    .get(2)
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                let edit_mode = parts.get(3).copied() != Some("view");
                let _ = query.answer().send().await;
                let (text, markup) = self.render_bot_vars_page(page, edit_mode).await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "vw" => {
                let key = parts.get(2).copied().unwrap_or("");
                if !BOT_VAR_KEYS.contains(&key) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let g = self.global.read().await;
                let val = Self::get_bot_var_value(&g, key).unwrap_or_default();
                drop(g);
                let msg = truncate_alert(&format!("{key} = {}", empty_or(&val, "(empty)")), 190);
                let _ = query.answer().alert(&msg).send().await;
            }
            "ed" => {
                let key = parts.get(2).copied().unwrap_or("");
                if !BOT_VAR_KEYS.contains(&key) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let key = key.to_owned();
                let page = parts
                    .get(3)
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                let loaded_msg = query.load_message().await.ok();
                let menu_msg = loaded_msg.clone().map(Box::new);
                self.set_prompt(
                    chat_id,
                    uid,
                    PendingKind::BotSetting {
                        key: key.clone(),
                        page,
                        menu_msg,
                    },
                )
                .await;
                let _ = query.answer().send().await;
                let (text, markup) = self.render_bot_var_editor(&key, page, None).await;
                if let Some(msg) = loaded_msg {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "tog" => {
                let key = parts.get(2).copied().unwrap_or("");
                if !BOT_VAR_KEYS.contains(&key) || !is_bool_bot_var(key) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let page = parts
                    .get(3)
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                self.clear_prompt(chat_id, uid).await;
                let current = {
                    let g = self.global.read().await;
                    Self::get_bot_var_value(&g, key).is_some_and(|v| v.eq_ignore_ascii_case("true"))
                };
                let next = if current { "false" } else { "true" };
                let _ = self.apply_bot_setting(key, next).await;
                let _ = query.answer().text(format!("{key} = {next}")).send().await;
                let (text, markup) = self.render_bot_vars_page(page, true).await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "rv" => {
                let key = parts.get(2).copied().unwrap_or("");
                if !BOT_VAR_KEYS.contains(&key) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let page = parts
                    .get(3)
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                self.clear_prompt(chat_id, uid).await;
                let res = self.reset_single_bot_setting(key).await;
                let toast = match res {
                    Ok(v) => {
                        truncate_alert(&format!("{key} reset to {}", empty_or(&v, "(empty)")), 190)
                    }
                    Err(e) => truncate_alert(&e, 190),
                };
                let _ = query.answer().text(&toast).send().await;
                let (text, markup) = self.render_bot_vars_page(page, true).await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "priv" => {
                let loaded_msg = query.load_message().await.ok();
                let menu_msg = loaded_msg.clone().map(Box::new);
                self.set_prompt(chat_id, uid, PendingKind::BotPrivateFile { menu_msg })
                    .await;
                let _ = query.answer().send().await;
                let (text, markup) = self.bot_private_files_menu(None).await;
                if let Some(msg) = loaded_msg {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "rst" => {
                self.clear_prompt(chat_id, uid).await;
                self.reset_bot_settings().await;
                let _ = query
                    .answer()
                    .text("All settings reset to defaults.")
                    .send()
                    .await;
                let (text, markup) = self.bot_settings_root_menu();
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            _ => {
                let _ = query.answer().send().await;
            }
        }
    }

    /// Build the latest `/usetting` menu text and keyboard for `user_id`.
    pub async fn render_user_settings_menu(&self, user_id: i64) -> (String, ReplyMarkup) {
        let g = self.global.read().await;
        let users = self.users.read().await;
        Self::user_settings_menu(user_id, &g, users.get(&user_id), self.has_user_session())
    }

    /// Handle `/usetting` (`/us`).
    pub async fn handle_usetting_cmd(&self, message: &GrMessage) {
        let Some(uid) = message.sender_id().and_then(|id| id.bot_api_dialog_id()) else {
            return;
        };
        let g = self.global.read().await;
        let users = self.users.read().await;
        let (text, markup) =
            Self::user_settings_menu(uid, &g, users.get(&uid), self.has_user_session());
        drop(users);
        drop(g);
        let _ = message
            .reply(html_message(&text).reply_markup(markup))
            .await;
    }

    /// Handle `us:*` callbacks for `/usetting`.
    pub async fn handle_usetting_callback(&self, query: &CallbackQuery, parts: &[&str]) {
        let op = parts.get(1).copied().unwrap_or("");
        let owner_uid = parts
            .get(2)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let clicker = query.sender_id().bot_api_dialog_id().unwrap_or(0);
        if clicker == 0 || clicker != owner_uid {
            let _ = query
                .answer()
                .alert(mltb_core::ui().get("common.not_yours"))
                .send()
                .await;
            return;
        }
        let chat_id = query.peer_id().bot_api_dialog_id().unwrap_or(0);
        match op {
            "cl" => {
                self.clear_prompt(chat_id, clicker).await;
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            "rst" => {
                self.reset_user_settings(clicker).await;
                let _ = query.answer().text("User settings reset.").send().await;
                let g = self.global.read().await;
                let (text, markup) =
                    Self::user_settings_menu(clicker, &g, None, self.has_user_session());
                drop(g);
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "tog" => {
                let key = parts.get(3).copied().unwrap_or("");
                if !matches!(
                    key,
                    "AS_DOCUMENT" | "EQUAL_SPLITS" | "SPLIT_EXT_SUFFIX" | "MEDIA_GROUP"
                ) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let current = {
                    let g = self.global.read().await;
                    let users = self.users.read().await;
                    let u = users.get(&clicker);
                    match key {
                        "AS_DOCUMENT" => u.and_then(|x| x.as_document).unwrap_or(g.as_document),
                        "EQUAL_SPLITS" => u.and_then(|x| x.equal_splits).unwrap_or(g.equal_splits),
                        "SPLIT_EXT_SUFFIX" => u
                            .and_then(|x| x.split_ext_suffix)
                            .unwrap_or(g.split_ext_suffix),
                        "MEDIA_GROUP" => u.and_then(|x| x.media_group).unwrap_or(false),
                        _ => false,
                    }
                };
                let next = if current { "false" } else { "true" };
                let _ = self.apply_user_setting(clicker, key, next).await;
                let _ = query.answer().text(format!("{key} = {next}")).send().await;
                let g = self.global.read().await;
                let users = self.users.read().await;
                let (text, markup) = Self::user_settings_menu(
                    clicker,
                    &g,
                    users.get(&clicker),
                    self.has_user_session(),
                );
                drop(users);
                drop(g);
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
            "th" => {
                let menu_msg = query.load_message().await.ok().map(Box::new);
                let _ = query.answer().send().await;
                let prompt = "Send a photo/image (≤ 5 MiB) to set your custom thumbnail, or send <code>-</code> to clear it (60s timeout):";
                let mut bm = ButtonMaker::new();
                bm.data_button(
                    mltb_core::ui().get("buttons.cancel"),
                    format!("us:cx:{clicker}"),
                    ButtonPosition::Body,
                );
                let prompt_msg = query
                    .answer()
                    .reply(html_message(prompt).reply_markup(bm.build_menu(1, 1, 1)))
                    .await
                    .ok()
                    .map(Box::new);
                self.set_prompt(
                    chat_id,
                    clicker,
                    PendingKind::UserThumbnail {
                        menu_msg,
                        prompt_msg,
                    },
                )
                .await;
            }
            "ed" => {
                let key = parts.get(3).copied().unwrap_or("");
                if !USER_VAR_KEYS.contains(&key) {
                    let _ = query.answer().alert("Unknown setting.").send().await;
                    return;
                }
                let key = key.to_owned();
                let menu_msg = query.load_message().await.ok().map(Box::new);
                let _ = query.answer().send().await;
                let extra_hint = if key == "LEECH_SPLIT_SIZE" {
                    let max = mltb_config::max_split_bytes(self.has_user_session());
                    format!(
                        " Example: <code>500MB</code>, <code>1.5GB</code>, <code>2GB</code> (0 = auto {}).",
                        mltb_downloader::common::format_bytes(max)
                    )
                } else if key == "LEECH_CAPTION" {
                    " Placeholders: <code>{filename}</code>, <code>{size}</code>, <code>{part}</code>, <code>{parts}</code>."
                        .to_owned()
                } else {
                    String::new()
                };
                let prompt = format!(
                    "Send value for <code>{key}</code> (<code>-</code> to reset, 60s):{extra_hint}"
                );
                let mut bm = ButtonMaker::new();
                bm.data_button(
                    mltb_core::ui().get("buttons.cancel"),
                    format!("us:cx:{clicker}"),
                    ButtonPosition::Body,
                );
                let prompt_msg = query
                    .answer()
                    .reply(html_message(&prompt).reply_markup(bm.build_menu(1, 1, 1)))
                    .await
                    .ok()
                    .map(Box::new);
                self.set_prompt(
                    chat_id,
                    clicker,
                    PendingKind::UserSetting {
                        key,
                        menu_msg,
                        prompt_msg,
                    },
                )
                .await;
            }
            "cx" => {
                self.clear_prompt(chat_id, clicker).await;
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            _ => {
                let _ = query.answer().send().await;
            }
        }
    }

    /// Handle `/users` — list MongoDB users (or in-memory state) — owner/sudo only.
    pub async fn handle_users_cmd(
        &self,
        client: &Client,
        message: &GrMessage,
        access_store: &AccessStore,
    ) {
        let access = access_store.snapshot().await;
        let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        if !access.can_admin(user_id) {
            let _ = message
                .reply(html_message(mltb_core::ui().get("common.owner_only")))
                .await;
            return;
        }

        let mut lines = Vec::new();
        if let Some(db) = &self.db {
            match db.list_users().await {
                Ok(docs) => {
                    for d in docs {
                        let Some(uid) = d
                            .get_i64("_id")
                            .ok()
                            .or_else(|| d.get_i32("_id").ok().map(i64::from))
                        else {
                            continue;
                        };
                        let auth = d.get_bool("AUTH").unwrap_or(false);
                        let sudo = d.get_bool("SUDO").unwrap_or(false);
                        let dm = d.get_bool("DM_STARTED").unwrap_or(false);
                        let overrides = UserSettings::from_doc(&d).override_count();
                        lines.push(format_user_row(uid, auth, sudo, dm, overrides));
                    }
                }
                Err(err) => {
                    let _ = message
                        .reply(html_message(&format!(
                            "✕ Could not load users: <code>{}</code>",
                            escape_html(&redact_error(&err, &self.secrets))
                        )))
                        .await;
                    return;
                }
            }
        } else {
            let users = self.users.read().await;
            let dm_started = self.dm_started.read().await;
            let mut ids: HashSet<i64> = users.keys().copied().collect();
            ids.extend(&access.authorized_chats);
            ids.extend(&access.sudo_users);
            ids.extend(dm_started.iter().copied());
            let mut sorted: Vec<i64> = ids.into_iter().collect();
            sorted.sort_unstable();
            for uid in sorted {
                let auth = access.authorized_chats.contains(&uid);
                let sudo = access.sudo_users.contains(&uid);
                let dm = dm_started.contains(&uid);
                let overrides = users.get(&uid).map_or(0, UserSettings::override_count);
                lines.push(format_user_row(uid, auth, sudo, dm, overrides));
            }
        }

        let body = if lines.is_empty() {
            mltb_core::ui().get("users.empty").to_owned()
        } else {
            let count_s = lines.len().to_string();
            let joined = lines.join("\n");
            mltb_core::ui().render("users.header", &[("count", &count_s), ("lines", &joined)])
        };

        if body.len() <= 3800 {
            let _ = message.reply(html_message(&body)).await;
            return;
        }

        let plain = lines
            .join("\n")
            .replace("<code>", "")
            .replace("</code>", "");
        let bytes = plain.into_bytes();
        let mut cursor = std::io::Cursor::new(&bytes);
        if let Ok(uploaded) = client
            .upload_stream(&mut cursor, bytes.len(), "users.txt".to_owned())
            .await
        {
            let input = grammers_client::message::InputMessage::new()
                .text(mltb_core::ui().get("users.file_caption"))
                .document(uploaded);
            let _ = message.reply(input).await;
        }
    }
}

fn format_user_row(uid: i64, auth: bool, sudo: bool, dm: bool, overrides: usize) -> String {
    let mut tags = Vec::new();
    if sudo {
        tags.push("Admin");
    }
    if auth {
        tags.push("Auth");
    }
    if dm {
        tags.push("DM");
    }
    let badge = if tags.is_empty() {
        "Guest".to_owned()
    } else {
        tags.join(" · ")
    };
    if overrides > 0 {
        format!("• <code>{uid}</code> — {badge} (<code>{overrides}</code> custom)")
    } else {
        format!("• <code>{uid}</code> — {badge}")
    }
}

fn on_off(b: bool) -> &'static str {
    if b { "ON" } else { "OFF" }
}

fn empty_or<'a>(s: &'a str, fallback: &'a str) -> &'a str {
    if s.is_empty() { fallback } else { s }
}

fn clear_if_dash(val: &str) -> String {
    if val == "-" {
        String::new()
    } else {
        val.to_owned()
    }
}

fn opt_string(val: &str) -> Option<String> {
    if val == "-" {
        None
    } else {
        Some(val.to_owned())
    }
}

fn parse_toggle_bool(val: &str) -> Result<bool, String> {
    match val.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" => Ok(true),
        "false" | "0" | "off" | "no" => Ok(false),
        _ => Err("Enter true or false".to_owned()),
    }
}

fn parse_opt_bool(val: &str) -> Result<Option<bool>, String> {
    if val == "-" {
        return Ok(None);
    }
    parse_toggle_bool(val).map(Some)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn sample_global() -> RuntimeSettings {
        RuntimeSettings {
            status_update_interval: 3,
            status_limit: 4,
            as_document: false,
            leech_filename_prefix: "[BOT] ".into(),
            leech_dump_chat: 0,
            leech_split_size: 0,
            equal_splits: false,
            split_ext_suffix: false,
            excluded_extensions: "exe".into(),
            included_extensions: String::new(),
            name_substitute: String::new(),
            queue_all: 0,
            queue_download: 0,
            queue_upload: 0,
            bot_max_tasks: 0,
            user_max_tasks: 0,
            upload_connections: 4,
            download_connections: 6,
            http_connections: 8,
            torrent_metadata_timeout: 120,
            torrent_stall_timeout: 300,
            torrent_peer_limit: 200,
            torrent_request_window: 512,
            incomplete_task_notifier: false,
            rss_delay: 600,
            rss_chat: 0,
        }
    }

    #[test]
    fn merges_user_overrides_over_global_settings() {
        let global = sample_global();
        let user = UserSettings {
            as_document: Some(true),
            leech_filename_prefix: Some("[ME] ".into()),
            leech_split_size: Some(1_000_000),
            ..UserSettings::default()
        };
        let eff = merge_transfer_settings(&global, Some(&user));
        assert!(eff.as_document);
        assert_eq!(eff.leech_filename_prefix, "[ME] ");
        assert_eq!(eff.leech_split_size, 1_000_000);
        assert!(eff.excluded_extensions.contains("exe"));
    }

    #[test]
    fn clamps_bot_and_user_split_size_to_bot_upload_limit() {
        let limit = mltb_config::MAX_BOT_UPLOAD_BYTES;
        let mut global = sample_global();
        global.leech_split_size = 0;
        assert_eq!(global.to_transfer_settings().leech_split_size, limit);
        assert_eq!(
            merge_transfer_settings(&global, None).leech_split_size,
            limit
        );

        global.leech_split_size = limit + 500;
        assert_eq!(global.to_transfer_settings().leech_split_size, limit);

        let user_zero = UserSettings {
            leech_split_size: Some(0),
            ..UserSettings::default()
        };
        assert_eq!(
            merge_transfer_settings(&global, Some(&user_zero)).leech_split_size,
            limit
        );

        let user_over = UserSettings {
            leech_split_size: Some(limit + 1),
            ..UserSettings::default()
        };
        assert_eq!(
            merge_transfer_settings(&global, Some(&user_over)).leech_split_size,
            limit
        );

        let user_doc = doc! { "LEECH_SPLIT_SIZE": (limit + 1) as i64 };
        assert_eq!(
            UserSettings::from_doc(&user_doc).leech_split_size,
            Some(limit + 1)
        );
        assert_eq!(
            merge_transfer_settings_for(&global, Some(&UserSettings::from_doc(&user_doc)), false)
                .leech_split_size,
            limit
        );
        let user_zero_doc = doc! { "LEECH_SPLIT_SIZE": 0_i64 };
        assert_eq!(
            UserSettings::from_doc(&user_zero_doc).leech_split_size,
            Some(0)
        );
        // With USER_SESSION_STRING enabled, auto (0) resolves to 4000 MiB and raw custom > 2000 MiB works.
        let user_max = mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES;
        assert_eq!(
            merge_transfer_settings_for(
                &global,
                Some(&UserSettings::from_doc(&user_zero_doc)),
                true
            )
            .leech_split_size,
            user_max
        );
        assert_eq!(
            merge_transfer_settings_for(&global, Some(&UserSettings::from_doc(&user_doc)), true)
                .leech_split_size,
            limit + 1
        );
    }

    #[test]
    fn user_settings_doc_roundtrips_and_preserves_access_fields() {
        let orig = UserSettings {
            as_document: Some(true),
            media_group: Some(true),
            leech_filename_prefix: Some("[X]".into()),
            leech_dump_chat: Some(-100123),
            ..UserSettings::default()
        };
        let d = orig.to_doc(Some(true), Some(false), Some(&[10, 20]));
        assert!(d.get_bool("AUTH").unwrap());
        assert!(!d.get_bool("SUDO").unwrap());
        assert_eq!(d.get_array("thread_ids").unwrap().len(), 2);

        let parsed = UserSettings::from_doc(&d);
        assert_eq!(parsed.as_document, Some(true));
        assert_eq!(parsed.media_group, Some(true));
        assert_eq!(parsed.leech_filename_prefix.as_deref(), Some("[X]"));
        assert_eq!(parsed.leech_dump_chat, Some(-100123));
        assert_eq!(parsed.override_count(), 4);
    }

    #[test]
    fn sanitizes_private_filenames_and_blocks_protected_files() {
        assert_eq!(
            sanitize_private_filename("cookies.txt").as_deref(),
            Some("cookies.txt")
        );
        assert_eq!(
            sanitize_private_filename("rclone.conf").as_deref(),
            Some("rclone.conf")
        );
        assert!(sanitize_private_filename("../.env").is_none());
        assert!(sanitize_private_filename(".env").is_none());
        assert!(sanitize_private_filename("bot.session").is_none());
        assert!(sanitize_private_filename("access.json").is_none());
        assert!(sanitize_private_filename("a/b.txt").is_none());
    }

    #[test]
    fn user_var_allowlist_blocks_dump_chat_and_caps_text_length() {
        assert!(!USER_VAR_KEYS.contains(&"LEECH_DUMP_CHAT"));
        assert!(USER_VAR_KEYS.contains(&"LEECH_SPLIT_SIZE"));
        let long_val = "x".repeat(MAX_USER_SETTING_CHARS + 1);
        assert!(validate_user_text_len("Prefix", &long_val).is_err());
        assert!(validate_user_text_len("Prefix", "-").is_ok());
        assert_eq!(truncate_alert("abcdef", 4), "abcd…");
        assert_eq!(truncate_alert("ab", 4), "ab");
    }

    #[test]
    fn bot_vars_paginate_cleanly_in_view_and_edit_modes() {
        let g = sample_global();
        let (t0, _) = SettingsStore::bot_vars_page(&g, 0, false);
        assert!(t0.contains("Page <code>1/"));
        assert!(t0.contains("<b>STATUS_UPDATE_INTERVAL:</b> <code>3</code>"));
        assert!(t0.contains("<b>LEECH_SPLIT_SIZE:</b> <code>0</code>"));
        let (t1, _) = SettingsStore::bot_vars_page(&g, 1, true);
        assert!(t1.contains("Page <code>2/"));
        assert!(t1.contains("<b>QUEUE_ALL:</b> <code>0</code>"));
    }

    #[tokio::test]
    async fn live_task_limits_update_via_apply_bot_setting_and_reset() {
        let tasks = Arc::new(mltb_scheduler::TaskManager::new());
        let ui = Arc::new(StatusUi::new(
            tasks,
            std::time::Instant::now(),
            std::time::Duration::from_secs(3),
            4,
            Arc::from([]),
        ));
        let mut init = sample_global();
        init.user_max_tasks = 2;
        init.bot_max_tasks = 5;
        let store = SettingsStore::new(init, None, ui, Arc::from([]));
        assert_eq!(store.task_limits().await, (2, 5));

        assert_eq!(
            store
                .apply_bot_setting("USER_MAX_TASKS", "4")
                .await
                .unwrap(),
            "4"
        );
        assert_eq!(
            store
                .apply_bot_setting("BOT_MAX_TASKS", "10")
                .await
                .unwrap(),
            "10"
        );
        assert_eq!(store.task_limits().await, (4, 10));

        store.reset_bot_settings().await;
        assert_eq!(store.task_limits().await, (2, 5));
    }

    #[tokio::test]
    async fn live_connection_and_torrent_settings_update_and_reset() {
        let tasks = Arc::new(mltb_scheduler::TaskManager::new());
        let ui = Arc::new(StatusUi::new(
            tasks,
            std::time::Instant::now(),
            std::time::Duration::from_secs(3),
            4,
            Arc::from([]),
        ));
        let store = SettingsStore::new(sample_global(), None, ui, Arc::from([]));
        assert_eq!(store.http_connections().await, 8);

        assert_eq!(
            store
                .apply_bot_setting("UPLOAD_CONNECTIONS", "10")
                .await
                .unwrap(),
            "10"
        );
        assert_eq!(
            store
                .apply_bot_setting("DOWNLOAD_CONNECTIONS", "9")
                .await
                .unwrap(),
            "9"
        );
        assert_eq!(store.download_connections().await, 9);
        assert_eq!(
            store
                .apply_bot_setting("HTTP_CONNECTIONS", "12")
                .await
                .unwrap(),
            "12"
        );
        assert_eq!(store.http_connections().await, 12);
        assert_eq!(
            store
                .apply_bot_setting("TORRENT_METADATA_TIMEOUT", "180")
                .await
                .unwrap(),
            "180"
        );
        assert_eq!(
            store
                .apply_bot_setting("TORRENT_STALL_TIMEOUT", "420")
                .await
                .unwrap(),
            "420"
        );

        let (t_meta, t_stall) = {
            let g = store.global.read().await;
            (g.torrent_metadata_timeout, g.torrent_stall_timeout)
        };
        assert_eq!((t_meta, t_stall), (180, 420));

        store.reset_bot_settings().await;
        assert_eq!(store.http_connections().await, 8);
        assert_eq!(store.download_connections().await, 6);
        assert_eq!(store.global.read().await.upload_connections, 4);

        // `0` disables torrent timeouts instead of clamping up to 30/60s.
        assert_eq!(
            store
                .apply_bot_setting("TORRENT_METADATA_TIMEOUT", "0")
                .await
                .unwrap(),
            "0"
        );
        assert_eq!(
            store
                .apply_bot_setting("TORRENT_STALL_TIMEOUT", "0")
                .await
                .unwrap(),
            "0"
        );
        assert_eq!(store.global.read().await.torrent_metadata_timeout, 0);
        assert_eq!(store.global.read().await.torrent_stall_timeout, 0);

        // `-` consistently resets/clears every numeric setting shown in the editor prompt.
        for (k, val, reset_expected) in [
            ("STATUS_UPDATE_INTERVAL", "15", "3"),
            ("STATUS_LIMIT", "12", "4"),
            ("QUEUE_ALL", "5", "0"),
            ("QUEUE_DOWNLOAD", "4", "0"),
            ("QUEUE_UPLOAD", "3", "0"),
            ("RSS_DELAY", "1800", "600"),
            ("TORRENT_METADATA_TIMEOUT", "0", "120"),
            ("TORRENT_STALL_TIMEOUT", "0", "300"),
            ("TORRENT_PEER_LIMIT", "350", "200"),
            ("TORRENT_REQUEST_WINDOW", "768", "512"),
        ] {
            assert_eq!(store.apply_bot_setting(k, val).await.unwrap(), val);
            assert_eq!(
                store.apply_bot_setting(k, "-").await.unwrap(),
                reset_expected
            );
        }
    }
}
