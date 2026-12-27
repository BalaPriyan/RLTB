//! Validation rules for loaded configuration values.

use mltb_core::BotError;

use crate::loader::Config;

/// Validate required Telegram credentials and invariants.
pub fn validate(config: &Config) -> Result<(), BotError> {
    if config.telegram_api <= 0 {
        return Err(BotError::Config(
            "TELEGRAM_API must be a positive integer from https://my.telegram.org".into(),
        ));
    }
    if config.telegram_hash.trim().is_empty() {
        return Err(BotError::Config("TELEGRAM_HASH must not be empty".into()));
    }
    if config.bot_token.trim().is_empty() {
        return Err(BotError::Config("BOT_TOKEN must not be empty".into()));
    }
    if config.access.owner_id <= 0 {
        return Err(BotError::Config(
            "OWNER_ID is required and must be a positive Telegram user ID (set OWNER_ID in .env)"
                .into(),
        ));
    }
    if config.database_url.trim().is_empty() {
        return Err(BotError::Config(
            "DATABASE_URL is required (SQLite has been removed; MongoDB stores session and bot data)"
                .into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mltb_core::constants::DEFAULT_SESSION_FILE;
    use mltb_security::AccessPolicy;

    fn base_config() -> Config {
        Config {
            telegram_api: 12345,
            telegram_hash: "hash".into(),
            bot_token: "token".into(),
            user_session_string: String::new(),
            session_file: DEFAULT_SESSION_FILE.into(),
            access: AccessPolicy {
                owner_id: 99,
                ..AccessPolicy::default()
            },
            cmd_suffix: String::new(),
            status_update_interval: 3,
            status_limit: 4,
            log_file: "log.txt".into(),
            as_document: false,
            leech_filename_prefix: String::new(),
            leech_dump_chat: 0,
            leech_split_size: 0,
            equal_splits: false,
            split_ext_suffix: false,
            excluded_extensions: Default::default(),
            included_extensions: Default::default(),
            name_substitute: Vec::new(),
            queue_all: 0,
            queue_download: 0,
            queue_upload: 0,
            user_max_tasks: 0,
            bot_max_tasks: 0,
            upload_connections: 4,
            download_connections: 6,
            http_connections: 8,
            torrent_metadata_timeout: 120,
            torrent_stall_timeout: 300,
            torrent_peer_limit: 200,
            torrent_request_window: 512,
            database_url: "mongodb://localhost:27017".into(),
            database_name: "mltb".into(),
            incomplete_task_notifier: false,
            rss_delay: 600,
            rss_chat: 0,
            enable_shell: false,
            base_url_port: 8080,
        }
    }

    #[test]
    fn rejects_non_positive_api_id() {
        let mut cfg = base_config();
        cfg.telegram_api = 0;
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn rejects_missing_or_non_positive_owner_id() {
        let mut cfg = base_config();
        cfg.access.owner_id = 0;
        let err = validate(&cfg)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("OWNER_ID"), "unexpected error: {err}");

        cfg.access.owner_id = -5;
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn rejects_missing_database_url() {
        let mut cfg = base_config();
        cfg.database_url = "   ".into();
        let err = validate(&cfg)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("DATABASE_URL"), "unexpected error: {err}");
    }
}
