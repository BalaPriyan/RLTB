//! Configuration for the native Rust HTTPS download engine.

use std::time::Duration;

/// Default parallel Range connections per multipart download.
pub const DEFAULT_CONNECTIONS: usize = 8;

/// Maximum allowed parallel connections per single download.
pub const MAX_CONNECTIONS: usize = 16;

/// Default global concurrent Range-worker socket budget across ALL active downloads.
/// Prevents simultaneous large downloads from exhausting FDs or starving the bot loop.
pub const DEFAULT_GLOBAL_MAX_CONNECTIONS: usize = 128;

/// Minimum file size (2 MiB) required before splitting into multipart Range chunks.
pub const DEFAULT_MULTIPART_THRESHOLD: u64 = 2 * 1024 * 1024;

/// Default retry attempts for transient HTTP/network failures.
pub const DEFAULT_MAX_RETRIES: usize = 5;

/// Default User-Agent string sent with HTTP probes and downloads.
pub const DEFAULT_USER_AGENT: &str = "mltb-rust-http/0.18";

/// Per-download configuration for [`crate::http::HttpDownloader`].
#[derive(Debug, Clone)]
pub struct HttpDownloadConfig {
    /// Parallel connections for Range-capable files (`1..=16`).
    pub connections: usize,
    /// Minimum known `Content-Length` to enable multipart downloads.
    pub multipart_threshold: u64,
    /// Maximum retries per stream/segment on transient errors.
    pub max_retries: usize,
    /// Timeout for establishing the HTTP connection & headers.
    pub connect_timeout: Duration,
    /// Timeout for receiving the next body chunk before treating the stream as stalled.
    pub stall_timeout: Duration,
    /// Optional hard cap on downloaded bytes (`None` = unlimited).
    pub max_bytes: Option<u64>,
    /// Optional aggregate bandwidth cap in bytes/sec (`None` = unlimited).
    pub bandwidth_limit_bps: Option<u64>,
    /// HTTP User-Agent header.
    pub user_agent: String,
    /// Optional custom filename override (sanitized before writing to disk).
    pub custom_name: Option<String>,
    /// Optional extra HTTP request headers (`(name, value)`).
    pub headers: Vec<(String, String)>,
    /// Resume from existing `.part` / `.mltb-meta.json` checkpoint when validator matches.
    pub allow_resume: bool,
    /// Overwrite an existing completed target file if present.
    pub overwrite: bool,
    /// Allow private/loopback/link-local URLs (defaults to `ALLOW_PRIVATE_URLS` env = `false`).
    pub allow_private_urls: bool,
}

impl Default for HttpDownloadConfig {
    fn default() -> Self {
        Self {
            connections: DEFAULT_CONNECTIONS,
            multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
            max_retries: DEFAULT_MAX_RETRIES,
            connect_timeout: Duration::from_secs(30),
            stall_timeout: Duration::from_secs(60),
            max_bytes: None,
            bandwidth_limit_bps: None,
            user_agent: DEFAULT_USER_AGENT.to_owned(),
            custom_name: None,
            headers: Vec::new(),
            allow_resume: true,
            overwrite: false,
            allow_private_urls: mltb_security::allow_private_urls_from_env(),
        }
    }
}

impl HttpDownloadConfig {
    /// Return `connections` clamped to `1..=16`.
    #[must_use]
    pub fn effective_connections(&self) -> usize {
        self.connections.clamp(1, MAX_CONNECTIONS)
    }

    /// Choose an adaptive connection count based on file size and `self.connections`,
    /// avoiding pointless socket overhead on tiny files while ramping up aggressively
    /// to saturate high-bandwidth links.
    #[must_use]
    pub fn adaptive_connections(&self, total_size: u64) -> usize {
        let cap = self.effective_connections();
        if total_size < self.multipart_threshold || cap <= 1 {
            1
        } else if total_size < 16 * 1024 * 1024 {
            cap.min(4)
        } else if total_size < 64 * 1024 * 1024 {
            cap.min(8)
        } else {
            cap
        }
    }
}
