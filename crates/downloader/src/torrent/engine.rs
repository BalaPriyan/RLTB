//! Native Rust BitTorrent / magnet / `.torrent` engine powered by `librqbit` (9.1.0).
//!
//! Uses a single shared lazy [`Session`] (`OnceCell`) so 10-12+ concurrent torrents
//! share one DHT swarm, one port pool, and bounded peer connections instead of
//! spawning a separate swarm per task.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use librqbit::api::TorrentIdOrHash;
use librqbit::{AddTorrent, AddTorrentOptions, AddTorrentResponse, Session};
use mltb_core::BotError;
use tokio::sync::OnceCell;
use tracing::{info, warn};

use crate::ftp::url::percent_decode;

const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Maximum size for `.torrent` files fetched from HTTP(S) URLs (20 MiB).
pub const MAX_TORRENT_BYTES: usize = 20 * 1024 * 1024;

/// Input source for a BitTorrent download.
pub enum TorrentSource {
    /// Magnet link (`magnet:?xt=urn:btih:...`) or HTTP(S) `.torrent` URL.
    Url(String),
    /// Raw `.torrent` file bytes (e.g. uploaded/replied Telegram document).
    Bytes(Vec<u8>),
}

/// Live progress snapshot emitted while downloading a torrent.
#[derive(Debug, Clone, Copy)]
pub struct TorrentProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
}

/// Completed torrent output (single or multi-file).
#[derive(Debug, Clone)]
pub struct TorrentDownloadResult {
    pub name: String,
    pub files: Vec<PathBuf>,
    pub total_bytes: u64,
    pub elapsed: Duration,
}

/// Fetch a `.torrent` file over HTTP(S) using the caller's SSRF-guarded `reqwest::Client`,
/// enforcing a streaming byte-size cap so oversized responses cannot exhaust memory.
pub async fn fetch_torrent_bytes(
    client: &reqwest::Client,
    url: &str,
    max_bytes: usize,
    allow_private: bool,
) -> Result<Vec<u8>, BotError> {
    mltb_security::ensure_public_url(url, 80, allow_private)
        .await
        .map_err(BotError::Download)?;
    let mut resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| BotError::Download(format!("failed to fetch .torrent URL: {e}")))?;
    mltb_security::ensure_public_url(resp.url().as_str(), 80, allow_private)
        .await
        .map_err(BotError::Download)?;
    let status = resp.status();
    if !status.is_success() {
        return Err(BotError::Download(format!(
            ".torrent URL returned HTTP {status}"
        )));
    }
    if let Some(len) = resp.content_length()
        && len > u64::try_from(max_bytes).unwrap_or(u64::MAX)
    {
        return Err(BotError::Download(format!(
            ".torrent file exceeds {max_bytes} byte safety limit"
        )));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| BotError::Download(format!("failed reading .torrent body: {e}")))?
    {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(BotError::Download(format!(
                ".torrent file exceeds {max_bytes} byte safety limit"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(BotError::Download(".torrent file was empty".into()));
    }
    Ok(bytes)
}

/// Remove magnet tracker (`tr=`) parameters targeting blocked/local addresses or
/// unsupported schemes before passing the URI to `librqbit`.
pub async fn filter_magnet_trackers(magnet: &str, allow_private: bool) -> Result<String, BotError> {
    let trimmed = magnet.trim();
    let Some(query) = trimmed.strip_prefix("magnet:?") else {
        return Ok(trimmed.to_owned());
    };
    let mut kept = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let Some((key, val)) = pair.split_once('=') else {
            kept.push(pair);
            continue;
        };
        if !key.eq_ignore_ascii_case("tr") {
            kept.push(pair);
            continue;
        }
        let tracker = percent_decode(val);
        let lower = tracker.to_ascii_lowercase();
        let default_port = if lower.starts_with("https://") {
            443
        } else if lower.starts_with("http://") {
            80
        } else if lower.starts_with("udp://") {
            6969
        } else {
            warn!("dropping magnet tracker with unsupported scheme");
            continue;
        };
        match mltb_security::ensure_public_url(&tracker, default_port, allow_private).await {
            Ok(()) => kept.push(pair),
            Err(reason) => {
                warn!(reason = %reason, "dropping blocked magnet tracker");
            }
        }
    }
    Ok(format!("magnet:?{}", kept.join("&")))
}

/// Shared lazy `librqbit::Session` serving all concurrent torrents in the bot.
#[derive(Clone)]
pub struct TorrentEngine {
    session_dir: PathBuf,
    http_client: reqwest::Client,
    session: Arc<OnceCell<Arc<Session>>>,
}

impl TorrentEngine {
    /// Create a shared torrent engine storing DHT/session state under `session_dir`
    /// and fetching HTTP(S) `.torrent` URLs via `http_client`.
    #[must_use]
    pub fn new(session_dir: PathBuf, http_client: reqwest::Client) -> Self {
        Self {
            session_dir,
            http_client,
            session: Arc::new(OnceCell::new()),
        }
    }

    async fn get_session(&self) -> Result<Arc<Session>, BotError> {
        let dir = self.session_dir.clone();
        self.session
            .get_or_try_init(|| async move {
                tokio::fs::create_dir_all(&dir).await.map_err(|e| {
                    BotError::Download(format!("cannot create torrent session dir: {e}"))
                })?;
                Session::new(dir).await.map_err(|e| {
                    BotError::Download(format!("failed to start shared torrent session: {e}"))
                })
            })
            .await
            .cloned()
    }

    /// Download a magnet link, `.torrent` URL, or `.torrent` bytes into `out_dir/files/`.
    pub async fn download<F, Fut>(
        &self,
        source: TorrentSource,
        out_dir: &Path,
        cancelled: Arc<AtomicBool>,
        on_progress: F,
    ) -> Result<TorrentDownloadResult, BotError>
    where
        F: Fn(TorrentProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }
        let allow_private = mltb_security::allow_private_urls_from_env();
        let add = match source {
            TorrentSource::Bytes(b) => AddTorrent::from_bytes(b),
            TorrentSource::Url(u) => {
                let lower = u.trim().to_ascii_lowercase();
                if lower.starts_with("http://") || lower.starts_with("https://") {
                    let bytes = fetch_torrent_bytes(
                        &self.http_client,
                        &u,
                        MAX_TORRENT_BYTES,
                        allow_private,
                    )
                    .await?;
                    AddTorrent::from_bytes(bytes)
                } else if lower.starts_with("magnet:") {
                    let filtered = filter_magnet_trackers(&u, allow_private).await?;
                    AddTorrent::from_url(filtered)
                } else {
                    return Err(BotError::Download(
                        "unsupported torrent source URL (use magnet:, http://, or https://)".into(),
                    ));
                }
            }
        };

        let files_dir = out_dir.join("files");
        tokio::fs::create_dir_all(&files_dir)
            .await
            .map_err(|e| BotError::Download(format!("cannot create torrent output dir: {e}")))?;

        let started = Instant::now();
        let session = self.get_session().await?;
        let opts = AddTorrentOptions {
            overwrite: true,
            output_folder: Some(files_dir.to_string_lossy().into_owned()),
            ..AddTorrentOptions::default()
        };

        let (tid, handle) = match session
            .add_torrent(add, Some(opts))
            .await
            .map_err(|e| BotError::Download(format!("failed to add torrent: {e}")))?
        {
            AddTorrentResponse::Added(id, h) | AddTorrentResponse::AlreadyManaged(id, h) => (id, h),
            AddTorrentResponse::ListOnly(_) => {
                return Err(BotError::Download(
                    "torrent opened in list-only mode".into(),
                ));
            }
        };

        let torrent_name = handle.name().unwrap_or_else(|| "torrent".to_owned());
        info!(tid, name = %torrent_name, "starting librqbit torrent download (shared session)");

        let mut wait_fut = std::pin::pin!(handle.wait_until_completed());
        let mut tick = tokio::time::interval(POLL_INTERVAL);

        loop {
            tokio::select! {
                res = &mut wait_fut => {
                    if let Err(err) = res {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(BotError::Download(format!("torrent download failed: {err}")));
                    }
                    break;
                }
                _ = tick.tick() => {
                    if cancelled.load(Ordering::Relaxed) {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(BotError::Download("Stopped by User!".into()));
                    }
                    let stats = handle.stats();
                    if let Some(err) = stats.error {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(BotError::Download(format!("torrent error: {err}")));
                    }
                    let total = (stats.total_bytes > 0).then_some(stats.total_bytes);
                    let speed_bps = stats
                        .live
                        .as_ref()
                        .map_or(0.0, |l| l.download_speed.mbps * 1024.0 * 1024.0);
                    let eta_secs = if speed_bps > 1.0 && stats.total_bytes > stats.progress_bytes {
                        Some(((stats.total_bytes - stats.progress_bytes) as f64 / speed_bps) as u64)
                    } else {
                        None
                    };
                    on_progress(TorrentProgress {
                        downloaded: stats.progress_bytes,
                        total,
                        speed_bps,
                        eta_secs,
                    })
                    .await;
                }
            }
        }

        let final_stats = handle.stats();
        let final_name = handle.name().unwrap_or(torrent_name);
        let mut files = Vec::new();
        collect_files(&files_dir, &mut files).await;
        files.sort();
        if files.is_empty() {
            warn!(tid, name = %final_name, "torrent completed but no files found in output dir");
        }

        // Remove handle from shared session while keeping downloaded files on disk for upload.
        let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;

        Ok(TorrentDownloadResult {
            name: final_name,
            files,
            total_bytes: final_stats.total_bytes.max(final_stats.progress_bytes),
            elapsed: started.elapsed(),
        })
    }
}

async fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(mut rd) = tokio::fs::read_dir(&cur).await else {
            continue;
        };
        while let Ok(Some(entry)) = rd.next_entry().await {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.is_file() {
                out.push(p);
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_torrent_mock_server(body: Vec<u8>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let data = body.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        data.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&data).await;
                });
            }
        });
        format!("http://{addr}/sample.torrent")
    }

    #[tokio::test]
    async fn fetch_torrent_bytes_blocks_loopback_and_enforces_cap() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::new();

        let err = fetch_torrent_bytes(&client, "http://127.0.0.1:9999/a.torrent", 1024, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("SSRF"), "unexpected error: {err}");

        let url = spawn_torrent_mock_server(vec![b'x'; 2048]).await;
        let cap_err = fetch_torrent_bytes(&client, &url, 1024, true)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            cap_err.contains("safety limit"),
            "unexpected error: {cap_err}"
        );

        let ok = fetch_torrent_bytes(&client, &url, 4096, true)
            .await
            .unwrap();
        assert_eq!(ok.len(), 2048);
    }

    #[tokio::test]
    async fn filter_magnet_trackers_drops_private_and_unsupported_schemes() {
        let magnet = "magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862&dn=test\
&tr=http%3A%2F%2F127.0.0.1%3A8080%2Fannounce\
&tr=http%3A%2F%2F169.254.169.254%2Flatest%2Fmeta-data%2F\
&tr=udp%3A%2F%2F10.0.0.1%3A6969%2Fannounce\
&tr=http%3A%2F%2F%5B%3A%3A1%5D%3A8080%2Fannounce\
&tr=http%3A%2F%2F240.0.0.1%3A8080%2Fannounce\
&tr=ftp%3A%2F%2F93.184.216.34%2Fannounce\
&tr=http%3A%2F%2Flocalhost%2Fannounce\
&tr=http%3A%2F%2F93.184.216.34%3A6969%2Fannounce";
        let filtered = filter_magnet_trackers(magnet, false).await.unwrap();
        assert!(filtered.contains("xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862"));
        assert!(filtered.contains("dn=test"));
        assert!(filtered.contains("93.184.216.34%3A6969"));
        assert!(!filtered.contains("127.0.0.1"));
        assert!(!filtered.contains("169.254.169.254"));
        assert!(!filtered.contains("10.0.0.1"));
        assert!(!filtered.contains("%3A%3A1"));
        assert!(!filtered.contains("240.0.0.1"));
        assert!(!filtered.contains("ftp%3A"));
        assert!(!filtered.contains("localhost"));
    }

    #[tokio::test]
    async fn ssrf_client_blocks_torrent_redirect_to_loopback() {
        use reqwest::dns::{Addrs, Name, Resolve, Resolving};
        use std::net::SocketAddr;

        struct MockResolver(SocketAddr);
        impl Resolve for MockResolver {
            fn resolve(&self, _name: Name) -> Resolving {
                let addr = self.0;
                Box::pin(async move {
                    let iter: Addrs = Box::new(std::iter::once(addr));
                    Ok(iter)
                })
            }
        }

        // Target internal server (must never be hit).
        let internal_hit = Arc::new(AtomicBool::new(false));
        let hit_flag = Arc::clone(&internal_hit);
        let internal = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let internal_addr = internal.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = internal.accept().await {
                hit_flag.store(true, Ordering::SeqCst);
                let mut buf = [0u8; 512];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecret")
                    .await;
            }
        });

        // Front server redirects to http://127.0.0.1:<internal_port>/evil.torrent.
        let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let front_addr = front.local_addr().unwrap();
        let loc = format!("http://{internal_addr}/evil.torrent");
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = front.accept().await {
                let l = loc.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: {l}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .dns_resolver(Arc::new(MockResolver(front_addr)))
            .redirect(crate::http::ssrf_redirect_policy(15, false))
            .build()
            .unwrap();

        let err = client
            .get(format!(
                "http://mock-public.test:{}/start.torrent",
                front_addr.port()
            ))
            .send()
            .await
            .unwrap_err();
        let mut chain = err.to_string();
        let mut src = std::error::Error::source(&err);
        while let Some(s) = src {
            chain.push_str(": ");
            chain.push_str(&s.to_string());
            src = s.source();
        }
        assert!(err.is_redirect(), "expected redirect error: {chain}");
        assert!(
            chain.contains("SSRF guard blocked redirect"),
            "unexpected redirect error chain: {chain}"
        );
        assert!(
            !internal_hit.load(Ordering::SeqCst),
            "internal server must not be contacted"
        );
    }

    #[tokio::test]
    async fn engine_rejects_loopback_torrent_url_before_starting_session() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let sess_dir =
            std::env::temp_dir().join(format!("mltb_rqbit_ssrf_sess_{}", std::process::id()));
        let out_dir =
            std::env::temp_dir().join(format!("mltb_rqbit_ssrf_out_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&sess_dir);
        let engine = TorrentEngine::new(sess_dir.clone(), reqwest::Client::new());
        let err = engine
            .download(
                TorrentSource::Url("http://127.0.0.1:9/evil.torrent".into()),
                &out_dir,
                Arc::new(AtomicBool::new(false)),
                |_| async {},
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("SSRF"), "unexpected error: {err}");
        assert!(
            !sess_dir.exists(),
            "DHT session must not start on blocked URL"
        );
    }
}
