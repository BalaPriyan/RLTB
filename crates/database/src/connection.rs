//! MongoDB connection management using `ServerApi::v1` and 60s timeouts,
//! matching Python's `AsyncMongoClient` setup.

use std::sync::Arc;
use std::time::Duration;

use mltb_core::BotError;
use mltb_security::redact_error;
use mongodb::options::{ClientOptions, ServerApi, ServerApiVersion};
use mongodb::{Client, Database, bson::doc};
use tracing::info;

/// Extract Python's `BOT_ID` string (`BOT_TOKEN.split(":", 1)[0]`).
///
/// Matches `bot/core/telegram_manager.py` and `bot/core/startup.py`, where
/// MongoDB `_id` in `settings.*` and collection suffixes are strings.
#[must_use]
pub fn bot_id_from_token(bot_token: &str) -> String {
    bot_token
        .split(':')
        .next()
        .unwrap_or(bot_token)
        .trim()
        .to_owned()
}

/// Connected MongoDB handle scoped to a single `DATABASE_NAME` and string `bot_id`.
#[derive(Clone)]
pub struct MongoDatabase {
    client: Client,
    db: Database,
    bot_id: String,
    secrets: Arc<[String]>,
}

impl MongoDatabase {
    /// Connect to MongoDB using `uri` (`DATABASE_URL`), verify with `ping`, and bind `db_name`.
    pub async fn connect(
        uri: &str,
        db_name: &str,
        bot_id: impl Into<String>,
        secrets: Arc<[String]>,
    ) -> Result<Self, BotError> {
        let bot_id = bot_id.into();
        let mut options = ClientOptions::parse(uri).await.map_err(|e| {
            BotError::Database(format!(
                "invalid MongoDB URI: {}",
                redact_error(&e, &secrets)
            ))
        })?;
        options.server_api = Some(ServerApi::builder().version(ServerApiVersion::V1).build());
        options.connect_timeout = Some(Duration::from_secs(60));
        options.server_selection_timeout = Some(Duration::from_secs(60));

        let client = Client::with_options(options).map_err(|e| {
            BotError::Database(format!(
                "failed to create MongoDB client: {}",
                redact_error(&e, &secrets)
            ))
        })?;

        let db = client.database(db_name);
        db.run_command(doc! { "ping": 1 }).await.map_err(|e| {
            BotError::Database(format!(
                "MongoDB ping failed: {}",
                redact_error(&e, &secrets)
            ))
        })?;

        info!(database = %db_name, bot_id = %bot_id, "Connected to MongoDB (ServerApi v1).");
        Ok(Self {
            client,
            db,
            bot_id,
            secrets,
        })
    }

    /// Underlying [`Database`] handle.
    #[must_use]
    pub fn db(&self) -> &Database {
        &self.db
    }

    /// String bot ID used as `_id` in `settings.*` and suffix in `tasks.<id>` / `rss.<id>`,
    /// matching Python's `TgClient.ID = Config.BOT_TOKEN.split(":", 1)[0]`.
    #[must_use]
    pub fn bot_id(&self) -> &str {
        &self.bot_id
    }

    /// Secrets slice used for error redaction.
    #[must_use]
    pub fn secrets(&self) -> &[String] {
        &self.secrets
    }

    /// Format a DB error while redacting sensitive tokens and credentials.
    #[must_use]
    pub(crate) fn redact(&self, context: &str, err: &mongodb::error::Error) -> BotError {
        BotError::Database(format!("{context}: {}", redact_error(err, &self.secrets)))
    }

    /// Drop a bot-scoped collection `<name>.<bot_id>` matching Python's `trunc_table`.
    pub async fn trunc_table(&self, name: &str) -> Result<(), BotError> {
        let coll_name = format!("{name}.{}", self.bot_id);
        self.db
            .collection::<mongodb::bson::Document>(&coll_name)
            .drop()
            .await
            .map_err(|e| self.redact("trunc_table failed", &e))
    }

    /// Shut down the underlying MongoDB client pool gracefully.
    pub async fn disconnect(self) {
        self.client.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_string_bot_id_like_python() {
        assert_eq!(bot_id_from_token("7480227009:AAHxyz_123"), "7480227009");
        assert_eq!(bot_id_from_token(" 12345:token "), "12345");
    }
}
