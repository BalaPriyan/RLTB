//! User-defined declarative macros for `mltb-rust`.
//!
//! Organized by domain:
//! - [`env`] — environment variable loading & parsing macros
//! - [`security`] — secret-redaction macros
//! - [`commands`] — command definition, inline button, and reply macros
//! - [`formatting`] — compact duration and latency formatting macros
//!
//! All macros are exported at the crate root via `#[macro_export]` and also
//! documented under their respective modules.

pub mod commands;
pub mod env;
pub mod formatting;
pub mod security;
