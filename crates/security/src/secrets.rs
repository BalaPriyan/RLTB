//! Secret-redaction helpers so tokens and hashes never leak into logs.

use std::fmt::Display;

use mltb_macros::redact_secret_slice;

/// Format `err` while replacing every non-empty secret in `secrets` with `"<REDACTED>"`.
#[must_use]
pub fn redact_error(err: &impl Display, secrets: &[String]) -> String {
    redact_secret_slice!(err, secrets)
}

/// Redact embedded `user:pass@` authority credentials and query parameters from a URL for
/// safe logging and checkpoint persistence (e.g. `https://u:p@host/file?sig=1` -> `https://***@host/file?<redacted>`).
#[must_use]
pub fn sanitize_url_for_log(raw: &str) -> String {
    let trimmed = raw.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_owned();
    };
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(auth_end);
    let sanitized_auth = match authority.rfind('@') {
        Some(at) => format!("***@{}", &authority[at + 1..]),
        None => authority.to_owned(),
    };
    let sanitized_suffix = match suffix.find(['?', '#']) {
        Some(q) => {
            if suffix[q..].starts_with('?') {
                format!("{}?<redacted>", &suffix[..q])
            } else {
                suffix[..q].to_owned()
            }
        }
        None => suffix.to_owned(),
    };
    format!("{scheme}://{sanitized_auth}{sanitized_suffix}")
}

/// Extract an embedded `userinfo` password from `http(s)://user:pass@host/...` if present.
#[must_use]
pub fn extract_url_password(raw: &str) -> Option<String> {
    let (_, rest) = raw.trim().split_once("://")?;
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..auth_end];
    let at = authority.rfind('@')?;
    let userinfo = &authority[..at];
    let (_, pass) = userinfo.split_once(':')?;
    if pass.is_empty() {
        None
    } else {
        Some(pass.to_owned())
    }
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

    #[test]
    fn sanitizes_url_credentials_and_query_tokens() {
        assert_eq!(
            sanitize_url_for_log("https://alice:s3cr3t@cdn.example.com/file.mp4?token=xyz#top"),
            "https://***@cdn.example.com/file.mp4?<redacted>"
        );
        assert_eq!(
            sanitize_url_for_log("https://cdn.example.com/path/file.bin"),
            "https://cdn.example.com/path/file.bin"
        );
        assert_eq!(
            extract_url_password("https://alice:s3cr3t@cdn.example.com/file.mp4"),
            Some("s3cr3t".to_owned())
        );
        assert_eq!(
            extract_url_password("https://cdn.example.com/file.mp4"),
            None
        );
    }
}
