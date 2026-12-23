//! Shared application constants.

/// Application display name.
pub const APP_NAME: &str = "MLTB Rust Bot";

/// Crate version shared across startup logs and diagnostics.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Upstream Python reference repository URL.
pub const REFERENCE_REPO_URL: &str = "https://github.com/anasty17/mirror-leech-telegram-bot";

/// Upstream code owner URL.
pub const CODE_OWNER_URL: &str = "https://t.me/anas_tayyar";

/// Default path prefix for local runtime marker files (MTProto session is stored in MongoDB).
pub const DEFAULT_SESSION_FILE: &str = "bot.session";
