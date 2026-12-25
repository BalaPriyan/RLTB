//! Configuration loading, parsing, and validation for `mltb-rust`.

pub mod environment;
pub mod loader;
pub mod validation;

pub use environment::NameSubRule;
pub use loader::{
    Config, MAX_BOT_UPLOAD_BYTES, MAX_USER_PREMIUM_UPLOAD_BYTES, max_split_bytes,
    resolve_leech_split_size, resolve_leech_split_size_for,
};
