//! Native Rust BitTorrent / magnet / `.torrent` engine powered by `librqbit` (9.1.0).
//!
//! Uses a single shared lazy [`Session`] (`OnceCell`) so 10-12+ concurrent torrents
//! share one DHT swarm, one port pool, and bounded peer connections instead of
//! spawning a separate swarm per task.

use std::collections::HashSet;
use std::future::Future;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use librqbit::api::TorrentIdOrHash;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ConnectionOptions, ListenerMode,
    ListenerOptions, PeerConnectionOptions, Session, SessionOptions,
};
use mltb_core::BotError;
use tokio::sync::OnceCell;
use tracing::{info, warn};

use crate::ftp::url::percent_decode;

const POLL_INTERVAL: Duration = Duration::from_millis(500);
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Default timeout waiting for magnet metadata resolution (`120s`).
pub const DEFAULT_METADATA_TIMEOUT: Duration = Duration::from_secs(120);

/// Default timeout waiting for download progress before aborting a stalled torrent (`300s`).
pub const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(300);

/// Maximum size for `.torrent` files fetched from HTTP(S) URLs (20 MiB).
pub const MAX_TORRENT_BYTES: usize = 20 * 1024 * 1024;

/// Maximum peer connections per torrent (raised from `librqbit`'s default `128`).
const TORRENT_PEER_LIMIT: usize = 200;

/// Maximum concurrent torrent/magnet metadata initializations (raised from default `3`).
const TORRENT_CONCURRENT_INIT_LIMIT: usize = 8;

/// Maximum in-flight 16 KiB block requests per peer (`512` = 8 MiB window, up from default `128`).
const TORRENT_MAX_REQUEST_WINDOW: usize = 512;

/// Well-known public trackers automatically merged into torrents and magnets
/// so sparse magnet links resolve metadata and find seeders faster than DHT alone.
const DEFAULT_PUBLIC_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.openbittorrent.com:6969/announce",
    "udp://explodie.org:6969/announce",
    "udp://tracker.moeking.me:6969/announce",
    "https://tracker.tamersunion.org:443/announce",
];

fn build_default_trackers() -> HashSet<reqwest::Url> {
    DEFAULT_PUBLIC_TRACKERS
        .iter()
        .filter_map(|u| reqwest::Url::parse(u).ok())
        .collect()
}

fn build_tuned_session_options(listen: Option<ListenerOptions>, ipv4_only: bool) -> SessionOptions {
    SessionOptions {
        listen,
        ipv4_only,
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            proxy_url: None,
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(Duration::from_secs(10)),
                read_write_timeout: Some(Duration::from_secs(20)),
                keep_alive_interval: Some(Duration::from_secs(60)),
                max_request_window: Some(TORRENT_MAX_REQUEST_WINDOW),
            }),
        }),
        concurrent_init_limit: Some(TORRENT_CONCURRENT_INIT_LIMIT),
        peer_limit: Some(TORRENT_PEER_LIMIT),
        disable_local_service_discovery: true,
        trackers: build_default_trackers(),
        ..SessionOptions::default()
    }
}

/// Configurable timeouts for BitTorrent metadata resolution and stall detection.
///
/// Setting a duration to `Duration::ZERO` disables that timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TorrentTimeouts {
    pub metadata: Duration,
    pub stall: Duration,
}

impl Default for TorrentTimeouts {
    fn default() -> Self {
        Self {
            metadata: DEFAULT_METADATA_TIMEOUT,
            stall: DEFAULT_STALL_TIMEOUT,
        }
    }
}

impl TorrentTimeouts {
    /// Load `TORRENT_METADATA_TIMEOUT` and `TORRENT_STALL_TIMEOUT` (seconds) from env.
    /// Defaults to `120s` metadata / `300s` stall when unset or invalid; `0` disables.
    #[must_use]
    pub fn from_env() -> Self {
        Self {
            metadata: parse_timeout_env("TORRENT_METADATA_TIMEOUT", DEFAULT_METADATA_TIMEOUT),
            stall: parse_timeout_env("TORRENT_STALL_TIMEOUT", DEFAULT_STALL_TIMEOUT),
        }
    }
}

fn parse_timeout_env(key: &str, default: Duration) -> Duration {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(default, Duration::from_secs)
}

#[derive(Debug, Clone)]
struct StallTracker {
    timeout: Duration,
    last_bytes: u64,
    last_progress_at: Instant,
}

impl StallTracker {
    fn new(timeout: Duration, now: Instant) -> Self {
        Self {
            timeout,
            last_bytes: 0,
            last_progress_at: now,
        }
    }

    /// Record latest `progress_bytes`; returns `true` when stalled past `timeout`.
    fn check(&mut self, progress_bytes: u64, now: Instant) -> bool {
        if self.timeout.is_zero() {
            return false;
        }
        if progress_bytes > self.last_bytes {
            self.last_bytes = progress_bytes;
            self.last_progress_at = now;
            return false;
        }
        now.saturating_duration_since(self.last_progress_at) >= self.timeout
    }
}

async fn wait_cancelled(cancelled: Arc<AtomicBool>) {
    let mut tick = tokio::time::interval(CANCEL_POLL_INTERVAL);
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return;
        }
        tick.tick().await;
    }
}

async fn race_add_torrent<F, T>(
    add_fut: F,
    cancelled: Arc<AtomicBool>,
    metadata_timeout: Duration,
) -> Result<T, BotError>
where
    F: Future<Output = Result<T, BotError>>,
{
    let timeout_fut = async {
        if metadata_timeout.is_zero() {
            std::future::pending::<()>().await;
        } else {
            tokio::time::sleep(metadata_timeout).await;
        }
    };
    tokio::select! {
        res = add_fut => res,
        () = wait_cancelled(cancelled) => Err(BotError::Download("Stopped by User!".into())),
        () = timeout_fut => Err(BotError::Download(format!(
            "torrent metadata resolution timed out after {}s",
            metadata_timeout.as_secs()
        ))),
    }
}

fn unwrap_added_torrent(
    resp: AddTorrentResponse,
) -> Result<(usize, Arc<librqbit::ManagedTorrent>), BotError> {
    match resp {
        AddTorrentResponse::Added(id, h) => Ok((id, h)),
        AddTorrentResponse::AlreadyManaged(_, _) => Err(BotError::Download(
            "This torrent is already being downloaded by another task.".into(),
        )),
        AddTorrentResponse::ListOnly(_) => Err(BotError::Download(
            "torrent opened in list-only mode".into(),
        )),
    }
}

/// Input source for a BitTorrent download.
pub enum TorrentSource {
    /// Magnet link (`magnet:?xt=urn:btih:...`) or HTTP(S) `.torrent` URL.
    Url(String),
    /// Raw `.torrent` file bytes (e.g. uploaded/replied Telegram document).
    Bytes(Vec<u8>),
}

/// Live progress snapshot emitted while downloading a torrent.
#[derive(Debug, Clone)]
pub struct TorrentProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
    /// Resolved torrent name once metadata is available (used to replace `"Fetching metadata..."`).
    pub name: Option<String>,
    /// Active connected peers count when live stats are available.
    pub peers_live: Option<u32>,
    /// Active connected seeders count when live stats are available.
    pub seeders_live: Option<u32>,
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
    metadata_timeout_secs: Arc<AtomicU64>,
    stall_timeout_secs: Arc<AtomicU64>,
    peer_limit: Arc<AtomicUsize>,
    request_window: Arc<AtomicUsize>,
    session: Arc<OnceCell<Arc<Session>>>,
}

impl TorrentEngine {
    /// Create a shared torrent engine storing DHT/session state under `session_dir`,
    /// fetching HTTP(S) `.torrent` URLs via `http_client`, and loading timeouts from env.
    #[must_use]
    pub fn new(session_dir: PathBuf, http_client: reqwest::Client) -> Self {
        Self::with_timeouts(session_dir, http_client, TorrentTimeouts::from_env())
    }

    /// Create a shared torrent engine with explicit metadata and stall timeouts.
    #[must_use]
    pub fn with_timeouts(
        session_dir: PathBuf,
        http_client: reqwest::Client,
        timeouts: TorrentTimeouts,
    ) -> Self {
        Self {
            session_dir,
            http_client,
            metadata_timeout_secs: Arc::new(AtomicU64::new(timeouts.metadata.as_secs())),
            stall_timeout_secs: Arc::new(AtomicU64::new(timeouts.stall.as_secs())),
            peer_limit: Arc::new(AtomicUsize::new(TORRENT_PEER_LIMIT)),
            request_window: Arc::new(AtomicUsize::new(TORRENT_MAX_REQUEST_WINDOW)),
            session: Arc::new(OnceCell::new()),
        }
    }

    /// Update metadata and stall timeouts live (e.g. from `/bsetting`, in seconds; `0` disables).
    pub fn set_timeouts(&self, metadata_secs: u64, stall_secs: u64) {
        self.metadata_timeout_secs
            .store(metadata_secs, Ordering::Relaxed);
        self.stall_timeout_secs.store(stall_secs, Ordering::Relaxed);
    }

    /// Update per-torrent peer limit (`20..=500`) and request window (`64..=1024`) live.
    pub fn set_tuning(&self, peer_limit: usize, request_window: usize) {
        self.peer_limit
            .store(peer_limit.clamp(20, 500), Ordering::Relaxed);
        self.request_window
            .store(request_window.clamp(64, 1024), Ordering::Relaxed);
    }

    /// Snapshot current `(peer_limit, request_window)` tuning values.
    #[must_use]
    pub fn tuning(&self) -> (usize, usize) {
        (
            self.peer_limit.load(Ordering::Relaxed),
            self.request_window.load(Ordering::Relaxed),
        )
    }

    /// Snapshot current metadata and stall timeouts.
    #[must_use]
    pub fn timeouts(&self) -> TorrentTimeouts {
        TorrentTimeouts {
            metadata: Duration::from_secs(self.metadata_timeout_secs.load(Ordering::Relaxed)),
            stall: Duration::from_secs(self.stall_timeout_secs.load(Ordering::Relaxed)),
        }
    }

    async fn get_session(&self) -> Result<Arc<Session>, BotError> {
        let dir = self.session_dir.clone();
        self.session
            .get_or_try_init(|| async move {
                tokio::fs::create_dir_all(&dir).await.map_err(|e| {
                    BotError::Download(format!("cannot create torrent session dir: {e}"))
                })?;

                // Try dual-stack TCP+uTP first so peers can connect inward, then gracefully
                // fall back for IPv4-only or UDP-restricted container environments.
                let attempts: [(Option<ListenerOptions>, bool, &str); 4] = [
                    (
                        Some(ListenerOptions {
                            mode: ListenerMode::TcpAndUtp,
                            listen_addr: (Ipv6Addr::UNSPECIFIED, 0).into(),
                            enable_upnp_port_forwarding: false,
                            ipv4_only: false,
                            ..ListenerOptions::default()
                        }),
                        false,
                        "dual-stack TCP+uTP",
                    ),
                    (
                        Some(ListenerOptions {
                            mode: ListenerMode::TcpAndUtp,
                            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
                            enable_upnp_port_forwarding: false,
                            ipv4_only: true,
                            ..ListenerOptions::default()
                        }),
                        true,
                        "IPv4 TCP+uTP",
                    ),
                    (
                        Some(ListenerOptions {
                            mode: ListenerMode::TcpOnly,
                            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
                            enable_upnp_port_forwarding: false,
                            ipv4_only: true,
                            ..ListenerOptions::default()
                        }),
                        true,
                        "IPv4 TCP",
                    ),
                    (None, false, "outbound-only"),
                ];

                let mut last_err = None;
                for (listen, ipv4_only, label) in attempts {
                    let opts = build_tuned_session_options(listen, ipv4_only);
                    match Session::new_with_opts(dir.clone(), opts).await {
                        Ok(session) => {
                            info!(
                                listener = label,
                                peer_limit = TORRENT_PEER_LIMIT,
                                init_limit = TORRENT_CONCURRENT_INIT_LIMIT,
                                request_window = TORRENT_MAX_REQUEST_WINDOW,
                                trackers = DEFAULT_PUBLIC_TRACKERS.len(),
                                "started tuned shared torrent session"
                            );
                            return Ok(session);
                        }
                        Err(err) => {
                            warn!(listener = label, error = %err, "torrent listener bind failed; trying fallback");
                            last_err = Some(err);
                        }
                    }
                }
                Err(BotError::Download(format!(
                    "failed to start shared torrent session: {}",
                    last_err.map_or_else(|| "unknown error".to_owned(), |e| e.to_string())
                )))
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
        self.download_checked(source, out_dir, cancelled, |_| Ok(()), on_progress)
            .await
    }

    /// Download a torrent, invoking `on_size_check(file_sizes)` as soon as metadata is
    /// available and deleting the torrent immediately if the check fails.
    pub async fn download_checked<C, F, Fut>(
        &self,
        source: TorrentSource,
        out_dir: &Path,
        cancelled: Arc<AtomicBool>,
        on_size_check: C,
        on_progress: F,
    ) -> Result<TorrentDownloadResult, BotError>
    where
        C: FnOnce(&[u64]) -> Result<(), BotError>,
        F: Fn(TorrentProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }
        let allow_private = mltb_security::allow_private_urls_from_env();
        let (add, start_paused) = match source {
            TorrentSource::Bytes(b) => (AddTorrent::from_bytes(b), true),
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
                    (AddTorrent::from_bytes(bytes), true)
                } else if lower.starts_with("magnet:") {
                    let filtered = filter_magnet_trackers(&u, allow_private).await?;
                    (AddTorrent::from_url(filtered), false)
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
        let (live_peer_limit, live_req_window) = self.tuning();
        let opts = AddTorrentOptions {
            paused: start_paused,
            overwrite: true,
            output_folder: Some(files_dir.to_string_lossy().into_owned()),
            peer_limit: Some(live_peer_limit),
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(Duration::from_secs(10)),
                read_write_timeout: Some(Duration::from_secs(20)),
                keep_alive_interval: Some(Duration::from_secs(60)),
                max_request_window: Some(live_req_window),
            }),
            ..AddTorrentOptions::default()
        };

        let timeouts = self.timeouts();
        let add_resp = race_add_torrent(
            async {
                session
                    .add_torrent(add, Some(opts))
                    .await
                    .map_err(|e| BotError::Download(format!("failed to add torrent: {e}")))
            },
            Arc::clone(&cancelled),
            timeouts.metadata,
        )
        .await?;
        let (tid, handle) = unwrap_added_torrent(add_resp)?;

        let mut size_check = Some(on_size_check);
        if let Ok(file_sizes) =
            handle.with_metadata(|m| m.file_infos.iter().map(|f| f.len).collect::<Vec<u64>>())
            && let Some(check) = size_check.take()
            && let Err(err) = check(&file_sizes)
        {
            let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
            return Err(err);
        }
        if start_paused && let Err(err) = session.unpause(&handle).await {
            let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
            return Err(BotError::Download(format!(
                "failed to start torrent after pre-flight check: {err}"
            )));
        }

        let torrent_name = handle.name().unwrap_or_else(|| "torrent".to_owned());
        info!(tid, name = %torrent_name, "starting librqbit torrent download (shared session)");

        let mut wait_fut = std::pin::pin!(handle.wait_until_completed());
        let mut tick = tokio::time::interval(POLL_INTERVAL);
        let mut stall = StallTracker::new(timeouts.stall, Instant::now());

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
                    if size_check.is_some()
                        && let Ok(file_sizes) = handle
                            .with_metadata(|m| m.file_infos.iter().map(|f| f.len).collect::<Vec<u64>>())
                        && let Some(check) = size_check.take()
                        && let Err(err) = check(&file_sizes)
                    {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(err);
                    }
                    let stats = handle.stats();
                    if let Some(err) = stats.error {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(BotError::Download(format!("torrent error: {err}")));
                    }
                    if stall.check(stats.progress_bytes, Instant::now()) {
                        let _ = session.delete(TorrentIdOrHash::Id(tid), true).await;
                        return Err(BotError::Download(format!(
                            "torrent stalled: no download progress for {}s",
                            timeouts.stall.as_secs()
                        )));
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
                    let (peers_live, seeders_live) = match stats.live.as_ref() {
                        Some(l) => (
                            Some(l.snapshot.peer_stats.live),
                            Some(l.snapshot.peer_stats.live_seeders),
                        ),
                        None => (None, None),
                    };
                    on_progress(TorrentProgress {
                        downloaded: stats.progress_bytes,
                        total,
                        speed_bps,
                        eta_secs,
                        name: handle.name(),
                        peers_live,
                        seeders_live,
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

    #[test]
    fn tuned_session_options_sets_high_throughput_defaults() {
        let opts = build_tuned_session_options(None, false);
        assert_eq!(opts.peer_limit, Some(TORRENT_PEER_LIMIT));
        assert_eq!(
            opts.concurrent_init_limit,
            Some(TORRENT_CONCURRENT_INIT_LIMIT)
        );
        assert!(opts.disable_local_service_discovery);
        assert_eq!(opts.trackers.len(), DEFAULT_PUBLIC_TRACKERS.len());
        let peer_opts = opts.connect.unwrap().peer_opts.unwrap();
        assert_eq!(
            peer_opts.max_request_window,
            Some(TORRENT_MAX_REQUEST_WINDOW)
        );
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

    fn minimal_torrent_bytes() -> Vec<u8> {
        // Bencoded single-file torrent: d4:infod6:lengthi10e4:name8:test.bin12:piece lengthi16384e6:pieces20:<20 bytes>ee
        let mut out =
            b"d4:infod6:lengthi10e4:name8:test.bin12:piece lengthi16384e6:pieces20:".to_vec();
        out.extend_from_slice(&[0xAB; 20]);
        out.extend_from_slice(b"ee");
        out
    }

    #[tokio::test]
    async fn duplicate_torrent_is_rejected_without_deleting_first() {
        let base = std::env::temp_dir().join(format!(
            "mltb_rqbit_dup_{}_{}",
            std::process::id(),
            Instant::now().elapsed().as_nanos()
        ));
        let sess_dir = base.join("sess");
        let dir1 = base.join("t1");
        let dir2 = base.join("t2");
        tokio::fs::create_dir_all(&sess_dir).await.unwrap();
        tokio::fs::create_dir_all(&dir1).await.unwrap();
        tokio::fs::create_dir_all(&dir2).await.unwrap();

        let sopts = librqbit::SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..librqbit::SessionOptions::default()
        };
        let session = Session::new_with_opts(sess_dir, sopts).await.unwrap();
        let bytes = minimal_torrent_bytes();

        let r1 = session
            .add_torrent(
                AddTorrent::from_bytes(bytes.clone()),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true,
                    output_folder: Some(dir1.to_string_lossy().into_owned()),
                    ..AddTorrentOptions::default()
                }),
            )
            .await
            .unwrap();
        let tid1 = unwrap_added_torrent(r1).ok().map(|(id, _)| id);
        let tid1 = tid1.unwrap();

        // Second task submits the same torrent: must be rejected cleanly and leave task 1 intact.
        let r2 = session
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true,
                    output_folder: Some(dir2.to_string_lossy().into_owned()),
                    ..AddTorrentOptions::default()
                }),
            )
            .await
            .unwrap();
        let dup_err = unwrap_added_torrent(r2).err().map(|e| e.to_string());
        let dup_err = dup_err.unwrap_or_default();
        assert!(
            dup_err.contains("already being downloaded"),
            "unexpected error: {dup_err}"
        );
        assert!(
            session.get(TorrentIdOrHash::Id(tid1)).is_some(),
            "first task's torrent must remain intact"
        );

        let _ = session.delete(TorrentIdOrHash::Id(tid1), true).await;
        let _ = tokio::fs::remove_dir_all(&base).await;
    }

    #[tokio::test]
    async fn race_add_torrent_supports_cancel_and_metadata_timeout() {
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let setter = Arc::clone(&cancel_flag);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            setter.store(true, Ordering::Relaxed);
        });
        let err = race_add_torrent(
            std::future::pending::<Result<(), BotError>>(),
            cancel_flag,
            Duration::from_secs(10),
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(err, "download error: Stopped by User!");

        let timeout_err = race_add_torrent(
            std::future::pending::<Result<(), BotError>>(),
            Arc::new(AtomicBool::new(false)),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            timeout_err.contains("metadata resolution timed out"),
            "unexpected error: {timeout_err}"
        );
    }

    #[test]
    fn stall_tracker_resets_on_progress_and_respects_zero() {
        let t0 = Instant::now();
        let mut tracker = StallTracker::new(Duration::from_secs(10), t0);
        assert!(!tracker.check(0, t0 + Duration::from_secs(5)));
        assert!(!tracker.check(1024, t0 + Duration::from_secs(9)));
        assert!(!tracker.check(1024, t0 + Duration::from_secs(18)));
        assert!(tracker.check(1024, t0 + Duration::from_secs(19)));

        let mut disabled = StallTracker::new(Duration::ZERO, t0);
        assert!(!disabled.check(0, t0 + Duration::from_secs(3600)));
    }
}
