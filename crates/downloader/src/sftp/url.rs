//! SFTP URL parser with safe credential handling.

use mltb_core::BotError;

use crate::ftp::url::{parse_host_port, percent_decode, split_authority_and_path};
use crate::http::sanitize_filename;

/// Parsed `sftp://[user[:pass]@]host[:port]/path/to/file` target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SftpTarget {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub remote_path: String,
    pub file_name: String,
}

impl SftpTarget {
    /// Display string safe for logs and Telegram UI (never includes password).
    #[must_use]
    pub fn redacted_label(&self) -> String {
        format!("sftp://{}:{}{}", self.host, self.port, self.remote_path)
    }
}

/// Parse an `sftp://` URL.
pub fn parse_sftp_url(raw: &str) -> Result<SftpTarget, BotError> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("sftp://")
        .ok_or_else(|| BotError::Download("URL must start with sftp://".into()))?;
    let (authority, path_raw) = split_authority_and_path(rest, "SFTP")?;
    let remote_path = format!("/{}", path_raw.split(['?', '#']).next().unwrap_or(path_raw));
    if remote_path.len() <= 1 || remote_path.ends_with('/') {
        return Err(BotError::Download(
            "SFTP URL must point to a file, not a directory".into(),
        ));
    }

    let (creds, host_port) = authority.rsplit_once('@').ok_or_else(|| {
        BotError::Download("SFTP URL requires username (sftp://user:pass@host/path)".into())
    })?;
    let (username, password) = match creds.split_once(':') {
        Some((u, p)) => (percent_decode(u), percent_decode(p)),
        None => (percent_decode(creds), String::new()),
    };
    if username.is_empty() {
        return Err(BotError::Download(
            "SFTP URL username must not be empty".into(),
        ));
    }

    let (host, port) = parse_host_port(host_port, 22)?;
    let leaf = remote_path.rsplit('/').next().unwrap_or("download.bin");
    let file_name = sanitize_filename(&percent_decode(leaf));

    Ok(SftpTarget {
        host,
        port,
        username,
        password,
        remote_path: percent_decode(&remote_path),
        file_name,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_sftp_url_and_redacts_password() {
        let t = parse_sftp_url("sftp://bob:p%3Ass@ssh.example.com:2222/var/data/archive.tar.gz")
            .unwrap();
        assert_eq!(t.host, "ssh.example.com");
        assert_eq!(t.port, 2222);
        assert_eq!(t.username, "bob");
        assert_eq!(t.password, "p:ss");
        assert_eq!(t.remote_path, "/var/data/archive.tar.gz");
        assert_eq!(t.file_name, "archive.tar.gz");
        assert!(!t.redacted_label().contains("p:ss"));
    }

    #[test]
    fn rejects_query_or_fragment_authority_bypass() {
        for url in [
            "sftp://public.com?@127.0.0.1/file",
            "sftp://public.com#@127.0.0.1/file",
        ] {
            assert!(
                parse_sftp_url(url).is_err(),
                "expected authority bypass URL to be rejected: {url}"
            );
        }
    }
}
