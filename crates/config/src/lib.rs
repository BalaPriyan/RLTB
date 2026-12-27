//! Configuration loading, parsing, and validation for `mltb-rust`.

pub mod environment;
pub mod loader;
pub mod validation;

pub use environment::NameSubRule;
pub use loader::{
    Config, DEFAULT_DOWNLOAD_CONNECTIONS, DEFAULT_HTTP_CONNECTIONS, DEFAULT_RSS_DELAY,
    DEFAULT_STATUS_LIMIT, DEFAULT_STATUS_UPDATE_INTERVAL, DEFAULT_TORRENT_METADATA_TIMEOUT_SECS,
    DEFAULT_TORRENT_PEER_LIMIT, DEFAULT_TORRENT_REQUEST_WINDOW, DEFAULT_TORRENT_STALL_TIMEOUT_SECS,
    DEFAULT_UPLOAD_CONNECTIONS, MAX_BOT_UPLOAD_BYTES, MAX_USER_PREMIUM_UPLOAD_BYTES,
    max_split_bytes, normalize_torrent_metadata_timeout, normalize_torrent_stall_timeout,
    resolve_leech_split_size, resolve_leech_split_size_for,
};
