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

const POLL_INTERVAL: Duration = Duration::from_millis(500);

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

/// Shared lazy `librqbit::Session` serving all concurrent torrents in the bot.
#[derive(Clone)]
pub struct TorrentEngine {
    session_dir: PathBuf,
    session: Arc<OnceCell<Arc<Session>>>,
}

impl TorrentEngine {
    /// Create a shared torrent engine storing DHT/session state under `session_dir`.
    #[must_use]
    pub fn new(session_dir: PathBuf) -> Self {
        Self {
            session_dir,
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
        let files_dir = out_dir.join("files");
        tokio::fs::create_dir_all(&files_dir)
            .await
            .map_err(|e| BotError::Download(format!("cannot create torrent output dir: {e}")))?;

        let started = Instant::now();
        let session = self.get_session().await?;

        let add = match source {
            TorrentSource::Url(u) => AddTorrent::from_url(u),
            TorrentSource::Bytes(b) => AddTorrent::from_bytes(b),
        };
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
