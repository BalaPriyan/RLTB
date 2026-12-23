//! Structured error types with secret redaction support.

use std::fmt;

use mltb_macros::redact_secret_slice;
use thiserror::Error;

/// Shared structured error type across `mltb-rust` crates.
#[derive(Debug, Error)]
pub enum BotError {
    /// Missing or invalid configuration.
    #[error("configuration error: {0}")]
    Config(String),

    /// MTProto RPC or network invocation error (sanitized so secrets never print).
    #[error("telegram MTProto error: {0}")]
    MtProto(String),

    /// Session storage (MongoDB) error.
    #[error("session storage error: {0}")]
    Session(String),

    /// Media extraction or download error.
    #[error("download error: {0}")]
    Download(String),

    /// Media upload error.
    #[error("upload error: {0}")]
    Upload(String),

    /// MongoDB persistence error.
    #[error("database error: {0}")]
    Database(String),
}

impl BotError {
    /// Convert any displayable error into [`BotError::MtProto`] while redacting secrets.
    pub fn mtproto(err: impl fmt::Display, secrets: &[&str]) -> Self {
        Self::MtProto(Self::redact_many(err, secrets))
    }

    /// Convert any displayable error into [`BotError::Session`].
    pub fn session(err: impl fmt::Display) -> Self {
        Self::Session(err.to_string())
    }

    /// Redact a single secret from an arbitrary error string.
    pub fn redact(text: impl fmt::Display, secret: &str) -> String {
        Self::redact_many(text, &[secret])
    }

    /// Redact multiple secrets from an arbitrary error string.
    pub fn redact_many(text: impl fmt::Display, secrets: &[&str]) -> String {
        redact_secret_slice!(text, secrets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_strips_secrets() {
        let token = "123456:ABC-SECRET-TOKEN";
        let api_hash = "deadbeefcafebabe0123456789abcdef";
        let raw = format!("auth failed token={token} hash={api_hash}");
        let redacted = BotError::redact_many(raw, &[token, api_hash]);
        assert!(!redacted.contains(token));
        assert!(!redacted.contains(api_hash));
        assert!(redacted.contains("<REDACTED>"));
    }
}
