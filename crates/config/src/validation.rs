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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mltb_core::constants::DEFAULT_SESSION_FILE;
    use mltb_security::AccessPolicy;

    #[test]
    fn rejects_non_positive_api_id() {
        let cfg = Config {
            telegram_api: 0,
            telegram_hash: "hash".into(),
            bot_token: "token".into(),
            session_file: DEFAULT_SESSION_FILE.into(),
            access: AccessPolicy::default(),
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
            database_url: String::new(),
            database_name: "mltb".into(),
            incomplete_task_notifier: false,
            rss_delay: 600,
            rss_chat: 0,
        };
        assert!(validate(&cfg).is_err());
    }
}
