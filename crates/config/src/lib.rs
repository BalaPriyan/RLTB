//! Configuration loading, parsing, and validation for `mltb-rust`.

pub mod environment;
pub mod loader;
pub mod validation;

pub use environment::NameSubRule;
pub use loader::{Config, MAX_BOT_UPLOAD_BYTES, resolve_leech_split_size};
