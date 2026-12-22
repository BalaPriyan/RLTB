//! SQLite MTProto session loading.

use std::sync::Arc;

use grammers_session::storages::SqliteSession;
use mltb_core::BotError;

/// Open or initialize the SQLite session file used by `grammers`.
pub async fn open_sqlite_session(path: &str) -> Result<Arc<SqliteSession>, BotError> {
    let session = SqliteSession::open(path).await.map_err(BotError::session)?;
    Ok(Arc::new(session))
}
