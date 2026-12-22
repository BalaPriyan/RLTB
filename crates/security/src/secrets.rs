//! Secret-redaction helpers so tokens and hashes never leak into logs.

use std::fmt::Display;

use mltb_macros::redact_secret_slice;

/// Format `err` while replacing every non-empty secret in `secrets` with `"<REDACTED>"`.
#[must_use]
pub fn redact_error(err: &impl Display, secrets: &[String]) -> String {
    redact_secret_slice!(err, secrets)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_error_strips_all_configured_secrets() {
        let secrets = vec!["bot-secret".to_owned(), "api-hash".to_owned()];
        let out = redact_error(&"failed bot-secret and api-hash", &secrets);
        assert_eq!(out, "failed <REDACTED> and <REDACTED>");
    }
}
