//! FTP / FTPS URL parser with safe credential handling.

use mltb_core::BotError;

use crate::http::sanitize_filename;

/// Parsed `ftp://` or `ftps://` target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtpTarget {
    pub secure: bool,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub remote_path: String,
    pub file_name: String,
}

impl FtpTarget {
    /// Display string safe for logs and Telegram UI (never includes password).
    #[must_use]
    pub fn redacted_label(&self) -> String {
        let scheme = if self.secure { "ftps" } else { "ftp" };
        format!("{scheme}://{}:{}{}", self.host, self.port, self.remote_path)
    }
}

/// Parse `ftp://[user[:pass]@]host[:port]/path/to/file` or `ftps://...`.
pub fn parse_ftp_url(raw: &str) -> Result<FtpTarget, BotError> {
    let trimmed = raw.trim();
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("ftps://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("ftp://") {
        (false, r)
    } else {
        return Err(BotError::Download(
            "URL must start with ftp:// or ftps://".into(),
        ));
    };

    let (authority, path_raw) = rest
        .split_once('/')
        .ok_or_else(|| BotError::Download("FTP URL is missing a remote file path".into()))?;
    let remote_path = format!("/{}", path_raw.split(['?', '#']).next().unwrap_or(path_raw));
    if remote_path.len() <= 1 || remote_path.ends_with('/') {
        return Err(BotError::Download(
            "FTP URL must point to a file, not a directory".into(),
        ));
    }

    let (creds, host_port) = match authority.rsplit_once('@') {
        Some((c, hp)) => (Some(c), hp),
        None => (None, authority),
    };
    let (username, password) = match creds {
        Some(c) => match c.split_once(':') {
            Some((u, p)) => (percent_decode(u), percent_decode(p)),
            None => (percent_decode(c), String::new()),
        },
        None => ("anonymous".to_owned(), "anonymous@".to_owned()),
    };

    // Both plain FTP and explicit FTPS (AUTH TLS) default to port 21.
    let (host, port) = parse_host_port(host_port, 21)?;
    let leaf = remote_path.rsplit('/').next().unwrap_or("download.bin");
    let file_name = sanitize_filename(&percent_decode(leaf));

    Ok(FtpTarget {
        secure,
        host,
        port,
        username,
        password,
        remote_path: percent_decode(&remote_path),
        file_name,
    })
}

pub(crate) fn parse_host_port(
    host_port: &str,
    default_port: u16,
) -> Result<(String, u16), BotError> {
    if host_port.is_empty() {
        return Err(BotError::Download("URL is missing host".into()));
    }
    if let Some(ipv6_rest) = host_port.strip_prefix('[') {
        let (host, after) = ipv6_rest
            .split_once(']')
            .ok_or_else(|| BotError::Download("invalid IPv6 host in URL".into()))?;
        let port = if let Some(p_str) = after.strip_prefix(':') {
            p_str
                .parse::<u16>()
                .map_err(|_| BotError::Download("invalid port in URL".into()))?
        } else {
            default_port
        };
        return Ok((host.to_owned(), port));
    }
    match host_port.rsplit_once(':') {
        Some((h, p_str)) if !h.is_empty() => {
            let port = p_str
                .parse::<u16>()
                .map_err(|_| BotError::Download("invalid port in URL".into()))?;
            Ok((h.to_owned(), port))
        }
        _ => Ok((host_port.to_owned(), default_port)),
    }
}

pub(crate) fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_ftp_and_ftps_urls_and_redacts_password() {
        let t =
            parse_ftp_url("ftp://alice:s%40cret@files.example.com:2121/dir/my%20file.zip").unwrap();
        assert!(!t.secure);
        assert_eq!(t.host, "files.example.com");
        assert_eq!(t.port, 2121);
        assert_eq!(t.username, "alice");
        assert_eq!(t.password, "s@cret");
        assert_eq!(t.remote_path, "/dir/my file.zip");
        assert_eq!(t.file_name, "my file.zip");
        assert!(!t.redacted_label().contains("s@cret"));

        let anon = parse_ftp_url("ftps://mirror.example.org/pub/iso.img").unwrap();
        assert!(anon.secure);
        assert_eq!(anon.username, "anonymous");
        assert_eq!(anon.file_name, "iso.img");
    }
}
