//! Typed runtime configuration loaded from environment variables (or `.env`).

use std::collections::HashSet;

use mltb_core::BotError;
use mltb_core::constants::DEFAULT_SESSION_FILE;
use mltb_macros::{optional_env, parse_env, require_env, require_parsed_env};
use mltb_security::AccessPolicy;

use crate::environment::NameSubRule;
use crate::{environment, validation};

/// Default status progress refresh interval in seconds.
pub const DEFAULT_STATUS_UPDATE_INTERVAL: u64 = 3;

/// Default number of tasks shown per `/status` page.
pub const DEFAULT_STATUS_LIMIT: usize = 4;

/// Default MongoDB database name matching Python's `Config.DATABASE_NAME`.
pub const DEFAULT_DATABASE_NAME: &str = "mltb";

/// Default RSS polling delay in seconds matching Python's `Config.RSS_DELAY`.
pub const DEFAULT_RSS_DELAY: u64 = 600;

/// Default log file path served by `/log`.
pub const DEFAULT_LOG_FILE: &str = "log.txt";

/// Default HTTP health-check server port (`BASE_URL_PORT` / `PORT`, `0` disables).
pub const DEFAULT_BASE_URL_PORT: u16 = 8080;

/// Default parallel MTProto connections per big-file upload (`UPLOAD_CONNECTIONS`, `1..=12`).
pub const DEFAULT_UPLOAD_CONNECTIONS: usize = 4;

/// Default parallel MTProto connections per Telegram media download (`DOWNLOAD_CONNECTIONS`, `1..=12`).
pub const DEFAULT_DOWNLOAD_CONNECTIONS: usize = 6;

/// Default parallel HTTP Range connections per `/leech` download (`HTTP_CONNECTIONS`, `1..=16`).
pub const DEFAULT_HTTP_CONNECTIONS: usize = 8;

/// Default BitTorrent metadata timeout in seconds (`TORRENT_METADATA_TIMEOUT`, `0` disables).
pub const DEFAULT_TORRENT_METADATA_TIMEOUT_SECS: u64 = 120;

/// Default BitTorrent stall timeout in seconds (`TORRENT_STALL_TIMEOUT`, `0` disables).
pub const DEFAULT_TORRENT_STALL_TIMEOUT_SECS: u64 = 300;

/// Default maximum peers per torrent (`TORRENT_PEER_LIMIT`, `20..=500`).
pub const DEFAULT_TORRENT_PEER_LIMIT: usize = 200;

/// Default max in-flight 16 KiB block requests per peer (`TORRENT_REQUEST_WINDOW`, `64..=1024`).
pub const DEFAULT_TORRENT_REQUEST_WINDOW: usize = 512;

/// Normalize `TORRENT_METADATA_TIMEOUT`: `0` disables, otherwise clamp to `30..=3600` seconds.
#[must_use]
pub const fn normalize_torrent_metadata_timeout(secs: u64) -> u64 {
    if secs == 0 {
        0
    } else if secs < 30 {
        30
    } else if secs > 3_600 {
        3_600
    } else {
        secs
    }
}

/// Normalize `TORRENT_STALL_TIMEOUT`: `0` disables, otherwise clamp to `60..=3600` seconds.
#[must_use]
pub const fn normalize_torrent_stall_timeout(secs: u64) -> u64 {
    if secs == 0 {
        0
    } else if secs < 60 {
        60
    } else if secs > 3_600 {
        3_600
    } else {
        secs
    }
}

/// Maximum single-file upload size for Telegram MTProto bot uploads.
///
/// `grammers-client 0.12.0` uses `MAX_CHUNK_SIZE = 512 KiB` and enforces no client-side cap;
/// Telegram's `upload.saveBigFilePart` limit for non-Premium accounts/bots is `4000` parts
/// (`4000 * 512 * 1024 = 2,097,152,000` bytes / `2000 MiB`, matching Python's `MAX_SPLIT_SIZE`).
pub const MAX_BOT_UPLOAD_BYTES: u64 = 4_000 * 512 * 1024;

/// Maximum single-file upload size for a Telegram Premium user session (`USER_SESSION_STRING`).
///
/// Telegram allows `8000` parts of `512 KiB` (`8000 * 512 * 1024 = 4,194,304,000` bytes / `4000 MiB`,
/// matching Python's `MAX_SPLIT_SIZE = 4194304000`).
pub const MAX_USER_PREMIUM_UPLOAD_BYTES: u64 = 8_000 * 512 * 1024;

/// Default maximum split size in bytes: `4000 MiB` when `USER_SESSION_STRING` is configured,
/// or `2000 MiB` when uploading as a bot.
#[must_use]
pub const fn max_split_bytes(has_user_session: bool) -> u64 {
    if has_user_session {
        MAX_USER_PREMIUM_UPLOAD_BYTES
    } else {
        MAX_BOT_UPLOAD_BYTES
    }
}

/// Resolve `LEECH_SPLIT_SIZE` for the given session mode: `0` selects automatic splitting at
/// [`max_split_bytes`], and values above that limit are clamped down to it.
#[must_use]
pub const fn resolve_leech_split_size_for(bytes: u64, has_user_session: bool) -> u64 {
    let max = max_split_bytes(has_user_session);
    if bytes == 0 || bytes > max {
        max
    } else {
        bytes
    }
}

/// Resolve `LEECH_SPLIT_SIZE` for bot-only uploads (`0` -> [`MAX_BOT_UPLOAD_BYTES`]).
#[must_use]
pub const fn resolve_leech_split_size(bytes: u64) -> u64 {
    resolve_leech_split_size_for(bytes, false)
}

/// Runtime configuration shared across `mltb-bot`.
#[derive(Debug, Clone)]
pub struct Config {
    /// Telegram API ID from `https://my.telegram.org`.
    pub telegram_api: i32,
    /// Telegram API Hash from `https://my.telegram.org`.
    pub telegram_hash: String,
    /// Telegram Bot token from `@BotFather`.
    pub bot_token: String,
    /// Optional Telegram Premium user session string (`USER_SESSION_STRING`, secret).
    /// When non-empty, default split size is `4000 MiB` instead of `2000 MiB`.
    pub user_session_string: String,
    /// Local file path prefix used for runtime marker/fallback files (MTProto session is in MongoDB).
    pub session_file: String,
    /// Owner, sudo, and authorized chat access policy.
    pub access: AccessPolicy,
    /// Optional command suffix (matches `CMD_SUFFIX` in the reference bot).
    pub cmd_suffix: String,
    /// Shared `/status` refresh interval in seconds (`1..=60`).
    pub status_update_interval: u64,
    /// Number of tasks displayed per `/status` page (`1..=20`).
    pub status_limit: usize,
    /// Path to the log file sent by `/log`.
    pub log_file: String,
    /// Upload videos as generic documents instead of streamable media.
    pub as_document: bool,
    /// Optional prefix prepended to uploaded filenames/captions.
    pub leech_filename_prefix: String,
    /// Optional numeric dump chat ID for uploaded files (`0` = same chat).
    pub leech_dump_chat: i64,
    /// Maximum split size in bytes (`0` = auto: `2000 MiB` bot / `4000 MiB` with `USER_SESSION_STRING`).
    pub leech_split_size: u64,
    /// Split oversized files into equal-sized parts when `true`.
    pub equal_splits: bool,
    /// Use `name.ext.001` naming instead of `name.part001.ext` when `true`.
    pub split_ext_suffix: bool,
    /// Lowercase extensions (no dots) excluded from upload.
    pub excluded_extensions: HashSet<String>,
    /// Lowercase extensions (no dots) allowed for upload (empty = allow all).
    pub included_extensions: HashSet<String>,
    /// Literal filename substitution rules parsed from `NAME_SUBSTITUTE`.
    pub name_substitute: Vec<NameSubRule>,
    /// Max concurrent active transfers (`0` = unlimited).
    pub queue_all: usize,
    /// Max concurrent downloads (`0` = unlimited).
    pub queue_download: usize,
    /// Max concurrent uploads (`0` = unlimited).
    pub queue_upload: usize,
    /// Max concurrent active tasks per user (`0` = unlimited).
    pub user_max_tasks: usize,
    /// Max concurrent active tasks across the whole bot (`0` = unlimited).
    pub bot_max_tasks: usize,
    /// Dedicated MTProto connections per big-file (`> 10 MiB`) upload (`UPLOAD_CONNECTIONS`, `1..=12`).
    pub upload_connections: usize,
    /// Dedicated MTProto connections per Telegram media (`> 10 MiB`) download (`DOWNLOAD_CONNECTIONS`, `1..=12`).
    pub download_connections: usize,
    /// Default parallel HTTP Range connections per download (`HTTP_CONNECTIONS`, `1..=16`).
    pub http_connections: usize,
    /// BitTorrent magnet metadata resolution timeout in seconds (`0` disables).
    pub torrent_metadata_timeout: u64,
    /// BitTorrent stall timeout in seconds (`0` disables).
    pub torrent_stall_timeout: u64,
    /// Maximum peers per torrent (`TORRENT_PEER_LIMIT`, `20..=500`).
    pub torrent_peer_limit: usize,
    /// Maximum in-flight 16 KiB block requests per peer (`TORRENT_REQUEST_WINDOW`, `64..=1024`).
    pub torrent_request_window: usize,
    /// Optional MongoDB connection URI (`DATABASE_URL`).
    pub database_url: String,
    /// MongoDB database name (`DATABASE_NAME`, default `"mltb"`).
    pub database_name: String,
    /// Notify chats about incomplete tasks on restart when MongoDB is connected.
    pub incomplete_task_notifier: bool,
    /// Interval in seconds between background RSS polls (`RSS_DELAY`, min 60s).
    pub rss_delay: u64,
    /// Optional numeric chat ID where RSS updates are posted (`0` = subscriber chat).
    pub rss_chat: i64,
    /// Explicit opt-in enabling the owner-only `/shell` command (`ENABLE_SHELL`, default `false`).
    pub enable_shell: bool,
    /// HTTP health-check server port (`BASE_URL_PORT`, falling back to `PORT`, default `8080`; `0` disables).
    pub base_url_port: u16,
}

impl Config {
    /// Load and validate configuration from process environment variables.
    pub fn from_env() -> Result<Self, BotError> {
        let status_update_interval = parse_env!(
            "STATUS_UPDATE_INTERVAL",
            u64,
            DEFAULT_STATUS_UPDATE_INTERVAL,
            BotError::Config
        )?
        .clamp(1, 60);

        let status_limit = parse_env!(
            "STATUS_LIMIT",
            usize,
            DEFAULT_STATUS_LIMIT,
            BotError::Config
        )?
        .clamp(1, 20);

        let excluded_raw = optional_env!("EXCLUDED_EXTENSIONS", "");
        let included_raw = optional_env!("INCLUDED_EXTENSIONS", "");
        let sub_raw = optional_env!("NAME_SUBSTITUTE", "");

        let leech_split_raw = optional_env!("LEECH_SPLIT_SIZE", "0");
        let leech_split_size = if leech_split_raw.trim().is_empty() {
            0
        } else {
            environment::parse_size_bytes(&leech_split_raw).ok_or_else(|| {
                BotError::Config(format!(
                    "invalid size for LEECH_SPLIT_SIZE: '{leech_split_raw}'"
                ))
            })?
        };

        let base_url_port = if std::env::var("BASE_URL_PORT")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
        {
            parse_env!(
                "BASE_URL_PORT",
                u16,
                DEFAULT_BASE_URL_PORT,
                BotError::Config
            )?
        } else {
            parse_env!("PORT", u16, DEFAULT_BASE_URL_PORT, BotError::Config)?
        };

        let config = Self {
            telegram_api: require_parsed_env!("TELEGRAM_API", i32, BotError::Config)?,
            telegram_hash: require_env!("TELEGRAM_HASH", BotError::Config)?,
            bot_token: require_env!("BOT_TOKEN", BotError::Config)?,
            user_session_string: optional_env!("USER_SESSION_STRING", ""),
            session_file: optional_env!("SESSION_FILE", DEFAULT_SESSION_FILE),
            access: AccessPolicy {
                owner_id: parse_env!("OWNER_ID", i64, 0, BotError::Config)?,
                sudo_users: environment::sudo_users_from_env()?,
                authorized_chats: environment::authorized_chats_from_env()?,
                allow_open_mode: environment::bool_from_env("ALLOW_OPEN_MODE", false)?,
            },
            cmd_suffix: optional_env!("CMD_SUFFIX", ""),
            status_update_interval,
            status_limit,
            log_file: optional_env!("LOG_FILE", DEFAULT_LOG_FILE),
            as_document: environment::bool_from_env("AS_DOCUMENT", false)?,
            leech_filename_prefix: optional_env!("LEECH_FILENAME_PREFIX", ""),
            leech_dump_chat: parse_env!("LEECH_DUMP_CHAT", i64, 0, BotError::Config)?,
            leech_split_size,
            equal_splits: environment::bool_from_env("EQUAL_SPLITS", false)?,
            split_ext_suffix: environment::bool_from_env("SPLIT_EXT_SUFFIX", false)?,
            excluded_extensions: environment::parse_extensions(&excluded_raw),
            included_extensions: environment::parse_extensions(&included_raw),
            name_substitute: environment::parse_name_substitutions(&sub_raw),
            queue_all: parse_env!("QUEUE_ALL", usize, 0, BotError::Config)?,
            queue_download: parse_env!("QUEUE_DOWNLOAD", usize, 0, BotError::Config)?,
            queue_upload: parse_env!("QUEUE_UPLOAD", usize, 0, BotError::Config)?,
            user_max_tasks: parse_env!("USER_MAX_TASKS", usize, 0, BotError::Config)?,
            bot_max_tasks: parse_env!("BOT_MAX_TASKS", usize, 0, BotError::Config)?,
            upload_connections: parse_env!(
                "UPLOAD_CONNECTIONS",
                usize,
                DEFAULT_UPLOAD_CONNECTIONS,
                BotError::Config
            )?
            .clamp(1, 12),
            download_connections: parse_env!(
                "DOWNLOAD_CONNECTIONS",
                usize,
                DEFAULT_DOWNLOAD_CONNECTIONS,
                BotError::Config
            )?
            .clamp(1, 12),
            http_connections: parse_env!(
                "HTTP_CONNECTIONS",
                usize,
                DEFAULT_HTTP_CONNECTIONS,
                BotError::Config
            )?
            .clamp(1, 16),
            torrent_metadata_timeout: normalize_torrent_metadata_timeout(parse_env!(
                "TORRENT_METADATA_TIMEOUT",
                u64,
                DEFAULT_TORRENT_METADATA_TIMEOUT_SECS,
                BotError::Config
            )?),
            torrent_stall_timeout: normalize_torrent_stall_timeout(parse_env!(
                "TORRENT_STALL_TIMEOUT",
                u64,
                DEFAULT_TORRENT_STALL_TIMEOUT_SECS,
                BotError::Config
            )?),
            torrent_peer_limit: parse_env!(
                "TORRENT_PEER_LIMIT",
                usize,
                DEFAULT_TORRENT_PEER_LIMIT,
                BotError::Config
            )?
            .clamp(20, 500),
            torrent_request_window: parse_env!(
                "TORRENT_REQUEST_WINDOW",
                usize,
                DEFAULT_TORRENT_REQUEST_WINDOW,
                BotError::Config
            )?
            .clamp(64, 1024),
            database_url: optional_env!("DATABASE_URL", ""),
            database_name: optional_env!("DATABASE_NAME", DEFAULT_DATABASE_NAME),
            incomplete_task_notifier: environment::bool_from_env(
                "INCOMPLETE_TASK_NOTIFIER",
                false,
            )?,
            rss_delay: parse_env!("RSS_DELAY", u64, DEFAULT_RSS_DELAY, BotError::Config)?
                .clamp(60, 86_400),
            rss_chat: parse_env!("RSS_CHAT", i64, 0, BotError::Config)?,
            enable_shell: environment::bool_from_env("ENABLE_SHELL", false)?,
            base_url_port,
        };
        validation::validate(&config)?;
        Ok(config)
    }

    /// Delegate authorization checks to [`AccessPolicy::is_authorized`].
    #[must_use]
    pub fn is_authorized(&self, user_id: Option<i64>, chat_id: i64) -> bool {
        self.access.is_authorized(user_id, chat_id)
    }

    /// Return `true` when `USER_SESSION_STRING` is configured (non-empty).
    #[must_use]
    pub fn has_user_session(&self) -> bool {
        !self.user_session_string.trim().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_leech_split_size_defaults_zero_and_clamps_above_limit() {
        assert_eq!(MAX_BOT_UPLOAD_BYTES, 2_097_152_000);
        assert_eq!(MAX_USER_PREMIUM_UPLOAD_BYTES, 4_194_304_000);
        assert_eq!(max_split_bytes(false), MAX_BOT_UPLOAD_BYTES);
        assert_eq!(max_split_bytes(true), MAX_USER_PREMIUM_UPLOAD_BYTES);

        assert_eq!(resolve_leech_split_size(0), MAX_BOT_UPLOAD_BYTES);
        assert_eq!(resolve_leech_split_size(1), 1);
        assert_eq!(
            resolve_leech_split_size(MAX_BOT_UPLOAD_BYTES - 1),
            MAX_BOT_UPLOAD_BYTES - 1
        );
        assert_eq!(
            resolve_leech_split_size(MAX_BOT_UPLOAD_BYTES),
            MAX_BOT_UPLOAD_BYTES
        );
        assert_eq!(
            resolve_leech_split_size(MAX_BOT_UPLOAD_BYTES + 1),
            MAX_BOT_UPLOAD_BYTES
        );
        assert_eq!(resolve_leech_split_size(u64::MAX), MAX_BOT_UPLOAD_BYTES);

        assert_eq!(
            resolve_leech_split_size_for(0, true),
            MAX_USER_PREMIUM_UPLOAD_BYTES
        );
        assert_eq!(
            resolve_leech_split_size_for(3_000_000_000, true),
            3_000_000_000
        );
        assert_eq!(
            resolve_leech_split_size_for(MAX_USER_PREMIUM_UPLOAD_BYTES + 1, true),
            MAX_USER_PREMIUM_UPLOAD_BYTES
        );
    }

    #[test]
    fn torrent_timeout_normalization_preserves_zero_and_clamps_nonzero() {
        assert_eq!(normalize_torrent_metadata_timeout(0), 0);
        assert_eq!(normalize_torrent_metadata_timeout(5), 30);
        assert_eq!(normalize_torrent_metadata_timeout(120), 120);
        assert_eq!(normalize_torrent_metadata_timeout(9_999), 3_600);

        assert_eq!(normalize_torrent_stall_timeout(0), 0);
        assert_eq!(normalize_torrent_stall_timeout(10), 60);
        assert_eq!(normalize_torrent_stall_timeout(300), 300);
        assert_eq!(normalize_torrent_stall_timeout(9_999), 3_600);
    }
}
