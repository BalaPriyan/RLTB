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

/// Maximum single-file upload size for Telegram MTProto bot uploads.
///
/// `grammers-client 0.12.0` uses `MAX_CHUNK_SIZE = 512 KiB` and enforces no client-side cap;
/// Telegram's `upload.saveBigFilePart` limit for non-Premium accounts/bots is `4000` parts
/// (`4000 * 512 * 1024 = 2,097,152,000` bytes / `2000 MiB`, matching Python's `MAX_SPLIT_SIZE`).
pub const MAX_BOT_UPLOAD_BYTES: u64 = 4_000 * 512 * 1024;

/// Resolve `LEECH_SPLIT_SIZE`: `0` selects automatic splitting at [`MAX_BOT_UPLOAD_BYTES`],
/// and values above the bot upload limit are clamped down to [`MAX_BOT_UPLOAD_BYTES`].
#[must_use]
pub const fn resolve_leech_split_size(bytes: u64) -> u64 {
    if bytes == 0 || bytes > MAX_BOT_UPLOAD_BYTES {
        MAX_BOT_UPLOAD_BYTES
    } else {
        bytes
    }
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
    /// Maximum split size in bytes (resolved to `MAX_BOT_UPLOAD_BYTES` when `0` or too large).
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

        let config = Self {
            telegram_api: require_parsed_env!("TELEGRAM_API", i32, BotError::Config)?,
            telegram_hash: require_env!("TELEGRAM_HASH", BotError::Config)?,
            bot_token: require_env!("BOT_TOKEN", BotError::Config)?,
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
            leech_split_size: resolve_leech_split_size(parse_env!(
                "LEECH_SPLIT_SIZE",
                u64,
                0,
                BotError::Config
            )?),
            equal_splits: environment::bool_from_env("EQUAL_SPLITS", false)?,
            split_ext_suffix: environment::bool_from_env("SPLIT_EXT_SUFFIX", false)?,
            excluded_extensions: environment::parse_extensions(&excluded_raw),
            included_extensions: environment::parse_extensions(&included_raw),
            name_substitute: environment::parse_name_substitutions(&sub_raw),
            queue_all: parse_env!("QUEUE_ALL", usize, 0, BotError::Config)?,
            queue_download: parse_env!("QUEUE_DOWNLOAD", usize, 0, BotError::Config)?,
            queue_upload: parse_env!("QUEUE_UPLOAD", usize, 0, BotError::Config)?,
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
        };
        validation::validate(&config)?;
        Ok(config)
    }

    /// Delegate authorization checks to [`AccessPolicy::is_authorized`].
    #[must_use]
    pub fn is_authorized(&self, user_id: Option<i64>, chat_id: i64) -> bool {
        self.access.is_authorized(user_id, chat_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_leech_split_size_defaults_zero_and_clamps_above_limit() {
        assert_eq!(MAX_BOT_UPLOAD_BYTES, 2_097_152_000);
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
    }
}
