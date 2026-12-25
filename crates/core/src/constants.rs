//! Shared application constants.

/// Application display name.
pub const APP_NAME: &str = "LTB Rust Bot";

/// Crate version shared across startup logs and diagnostics.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Bot owner Telegram profile URL shown on `/start`.
pub const OWNER_PROFILE_URL: &str = "https://t.me/KingOfFondness";

/// Main Telegram channel URL shown on `/start`.
pub const MAIN_CHANNEL_URL: &str = "https://t.me/TomanBots";

/// Default path prefix for local runtime marker files (MTProto session is stored in MongoDB).
pub const DEFAULT_SESSION_FILE: &str = "bot.session";
