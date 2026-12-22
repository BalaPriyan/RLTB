//! Shared downloader utilities reused across all downloader backends.

use mltb_core::BotError;

/// Size unit suffixes matching Python's `SIZE_UNITS`.
const SIZE_UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];

/// Format bytes into `0B`, `1.23KB`, `45.67MB`, etc.
#[must_use]
pub fn format_bytes(bytes: u64) -> String {
    if bytes == 0 {
        return "0B".into();
    }
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < SIZE_UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    format!("{val:.2}{}", SIZE_UNITS[idx])
}

/// Validate that a user-supplied URL uses `http://` or `https://` and has a host.
pub fn validate_media_url(raw: &str) -> Result<&str, BotError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(BotError::Download("URL must not be empty".into()));
    }
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| BotError::Download("Only http:// and https:// URLs are supported".into()))?;
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    if host.is_empty() || host.contains(char::is_whitespace) {
        return Err(BotError::Download("URL is missing a valid host".into()));
    }
    Ok(trimmed)
}

/// Return `true` if `raw` is a BitTorrent magnet link (`magnet:?xt=urn:bt...`).
#[must_use]
pub fn is_magnet(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("magnet:?")
        && (lower.contains("xt=urn:btih:") || lower.contains("xt=urn:btmh:"))
}

/// Return `true` if `raw` is an HTTP(S) URL pointing to a `.torrent` file.
#[must_use]
pub fn is_torrent_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    let is_http = lower.starts_with("http://") || lower.starts_with("https://");
    let path_part = lower.split(['?', '#']).next().unwrap_or(&lower);
    is_http && path_part.ends_with(".torrent")
}

/// Return `true` if `raw` uses `ftp://` or `ftps://`.
#[must_use]
pub fn is_ftp_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("ftp://") || lower.starts_with("ftps://")
}

/// Return `true` if `raw` uses `sftp://`.
#[must_use]
pub fn is_sftp_url(raw: &str) -> bool {
    raw.trim().to_ascii_lowercase().starts_with("sftp://")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn validates_urls_and_formats_bytes() {
        assert!(validate_media_url("https://youtu.be/abc").is_ok());
        assert!(validate_media_url("ftp://example.com").is_err());
        assert_eq!(format_bytes(0), "0B");
        assert_eq!(format_bytes(1024), "1.00KB");
    }

    #[test]
    fn classifies_download_url_schemes() {
        assert!(is_magnet(
            "magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862"
        ));
        assert!(!is_magnet("https://example.com/file.zip"));
        assert!(is_torrent_url("https://example.com/ubuntu.torrent?token=1"));
        assert!(!is_torrent_url("https://example.com/ubuntu.iso"));
        assert!(is_ftp_url("ftp://user:pass@host/file.bin"));
        assert!(is_ftp_url("ftps://host:990/file.bin"));
        assert!(is_sftp_url("sftp://user:pass@host:22/home/a.zip"));
    }
}
