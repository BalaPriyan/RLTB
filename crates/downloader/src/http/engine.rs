//! High-throughput native Rust HTTPS/HTTP download engine designed for
//! 10-12+ concurrent large downloads (10 GB - 30 GB+) without starving the bot:
//! - Single pre-sized `.dl` file with direct parallel positioned writes (1x disk, zero merge copy)
//! - Global shared socket semaphore (`DEFAULT_GLOBAL_MAX_CONNECTIONS = 64`)
//! - Bounded `BufWriter` coalescing (256 KiB multipart / 1 MiB single-stream)
//! - Adaptive connection scaling based on `Content-Length`
//! - Atomic JSON resume checkpoints (`.mltb-meta.json`) flushed periodically & on abort
//! - Exponential backoff + `Retry-After`, stall timeout, bandwidth limit, real-time cancellation

use std::future::Future;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mltb_core::BotError;
use reqwest::header::RANGE;
use reqwest::{Client, StatusCode};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::common::validate_media_url;
use crate::http::checkpoint::{
    CheckpointMeta, Segment, checkpoint_path, load_checkpoint, plan_dynamic_segments,
    save_checkpoint, staging_path,
};
use crate::http::config::{DEFAULT_GLOBAL_MAX_CONNECTIONS, HttpDownloadConfig};
use crate::http::probe::{ProbeResult, apply_headers, probe_url};
use crate::http::retry::{backoff_delay, is_retryable_status, parse_retry_after_secs};

const MULTIPART_BUF_BYTES: usize = 1024 * 1024;
const SINGLE_BUF_BYTES: usize = 4 * 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);

/// Mode selected after probing the remote server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadMode {
    SingleStream,
    Multipart { connections: usize },
}

/// Lightweight EWMA rolling speed estimator (reacts within ~2–3s to CDN speed changes).
struct EwmaSpeed {
    last_bytes: u64,
    last_at: Instant,
    smoothed_bps: f64,
}

impl EwmaSpeed {
    fn new(initial_bytes: u64, now: Instant) -> Self {
        Self {
            last_bytes: initial_bytes,
            last_at: now,
            smoothed_bps: 0.0,
        }
    }

    fn update(&mut self, cur_bytes: u64, now: Instant) -> f64 {
        let dt = now.saturating_duration_since(self.last_at).as_secs_f64();
        if dt < 0.05 {
            return self.smoothed_bps;
        }
        let delta = cur_bytes.saturating_sub(self.last_bytes) as f64;
        let inst_bps = delta / dt;
        // Exponential smoothing factor alpha ~= 0.35 over 500ms ticks (~3s window).
        self.smoothed_bps = if self.smoothed_bps <= 0.0 {
            inst_bps
        } else {
            self.smoothed_bps * 0.65 + inst_bps * 0.35
        };
        self.last_bytes = cur_bytes;
        self.last_at = now;
        self.smoothed_bps
    }
}

/// Shared host-level cooldown gate so a `429`/`503` response pauses sibling workers cleanly
/// instead of letting all 16 sockets hammer a rate-limited server at once.
struct HostCooldown {
    origin: Instant,
    until_ms: AtomicU64,
}

impl HostCooldown {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            until_ms: AtomicU64::new(0),
        }
    }

    fn push(&self, delay: Duration) {
        let now_ms = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        let add_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        let target = now_ms.saturating_add(add_ms);
        self.until_ms.fetch_max(target, Ordering::Relaxed);
    }

    async fn wait_if_active(&self, cancelled: &Arc<AtomicBool>) -> Result<(), BotError> {
        let now_ms = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        let until = self.until_ms.load(Ordering::Relaxed);
        if until > now_ms {
            let wait = Duration::from_millis((until - now_ms).min(60_000));
            race_cancel(cancelled, tokio::time::sleep(wait)).await?;
        }
        Ok(())
    }
}

/// Live progress snapshot emitted during an HTTP download.
#[derive(Debug, Clone, Copy)]
pub struct HttpProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
}

/// Final metadata returned once a file is completely written and verified.
#[derive(Debug, Clone)]
pub struct HttpDownloadResult {
    pub path: PathBuf,
    pub file_name: String,
    pub size: u64,
    pub content_type: Option<String>,
    pub mode: DownloadMode,
    pub connections_used: usize,
    pub resumed: bool,
    pub elapsed: Duration,
}

/// Reusable async HTTP/HTTPS download engine wrapping a pooled [`reqwest::Client`]
/// and a global socket semaphore shared across all concurrent downloads.
#[derive(Clone)]
pub struct HttpDownloader {
    client: Client,
    global_permits: Arc<Semaphore>,
}

impl HttpDownloader {
    /// Construct a new downloader with the default global socket budget (`64`).
    #[must_use]
    pub fn new(client: Client) -> Self {
        Self::with_global_limit(client, DEFAULT_GLOBAL_MAX_CONNECTIONS)
    }

    /// Construct a new downloader with an explicit global concurrent worker limit.
    #[must_use]
    pub fn with_global_limit(client: Client, max_global_connections: usize) -> Self {
        Self {
            client,
            global_permits: Arc::new(Semaphore::new(max_global_connections.max(1))),
        }
    }

    /// Download `url` into `out_dir`, returning the completed local file path & metadata.
    pub async fn download_to_dir<F, Fut>(
        &self,
        url: &str,
        out_dir: &Path,
        cfg: &HttpDownloadConfig,
        cancelled: Arc<AtomicBool>,
        on_progress: F,
    ) -> Result<HttpDownloadResult, BotError>
    where
        F: Fn(HttpProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.download_to_dir_checked(url, out_dir, cfg, cancelled, |_| Ok(()), on_progress)
            .await
    }

    /// Download `url` into `out_dir`, invoking `on_size_check(probe.total_size)` right after
    /// probing (and redirect SSRF verification) **before** creating staging files or fetching the body.
    #[allow(clippy::too_many_arguments)]
    pub async fn download_to_dir_checked<C, F, Fut>(
        &self,
        url: &str,
        out_dir: &Path,
        cfg: &HttpDownloadConfig,
        cancelled: Arc<AtomicBool>,
        on_size_check: C,
        on_progress: F,
    ) -> Result<HttpDownloadResult, BotError>
    where
        C: FnOnce(Option<u64>) -> Result<(), BotError>,
        F: Fn(HttpProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let validated = validate_media_url(url)?.to_owned();
        mltb_security::ensure_public_url(&validated, 80, cfg.allow_private_urls)
            .await
            .map_err(BotError::Download)?;
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }

        tokio::fs::create_dir_all(out_dir)
            .await
            .map_err(|e| BotError::Download(format!("cannot create download dir: {e}")))?;

        let started = Instant::now();
        let probe = race_cancel(&cancelled, probe_url(&self.client, &validated, cfg)).await??;
        // Re-check final URL after any HTTP redirects to block redirect-based SSRF.
        mltb_security::ensure_public_url(&probe.final_url, 80, cfg.allow_private_urls)
            .await
            .map_err(BotError::Download)?;

        if let (Some(max), Some(total)) = (cfg.max_bytes, probe.total_size)
            && total > max
        {
            return Err(BotError::Download(format!(
                "file size ({total} bytes) exceeds limit ({max} bytes)"
            )));
        }

        // Caller pre-flight check (upload capability + disk space) before touching disk or body.
        on_size_check(probe.total_size)?;

        let target = out_dir.join(&probe.suggested_name);
        if target.exists()
            && !cfg.overwrite
            && let Ok(meta) = tokio::fs::metadata(&target).await
            && probe
                .total_size
                .is_some_and(|expected| expected == meta.len())
        {
            return Ok(HttpDownloadResult {
                file_name: probe.suggested_name,
                path: target,
                size: meta.len(),
                content_type: probe.content_type,
                mode: DownloadMode::SingleStream,
                connections_used: 1,
                resumed: true,
                elapsed: started.elapsed(),
            });
        }

        let conns = probe
            .total_size
            .map_or(1, |sz| cfg.adaptive_connections(sz));
        let use_multipart = probe.accept_ranges
            && probe
                .total_size
                .is_some_and(|sz| sz >= cfg.multipart_threshold)
            && conns > 1;

        let mode = if use_multipart {
            DownloadMode::Multipart { connections: conns }
        } else {
            DownloadMode::SingleStream
        };

        let safe_probe_url = mltb_security::sanitize_url_for_log(&probe.final_url);
        info!(
            url = %safe_probe_url,
            size = ?probe.total_size,
            ranges = probe.accept_ranges,
            mode = ?mode,
            name = %probe.suggested_name,
            "starting optimized rust-http download"
        );

        let (size, resumed) = match mode {
            DownloadMode::Multipart { connections } => {
                let total = probe.total_size.unwrap_or(0);
                self.download_multipart(
                    &probe,
                    total,
                    connections,
                    &target,
                    cfg,
                    Arc::clone(&cancelled),
                    on_progress,
                )
                .await?
            }
            DownloadMode::SingleStream => {
                self.download_single(&probe, &target, cfg, Arc::clone(&cancelled), on_progress)
                    .await?
            }
        };

        Ok(HttpDownloadResult {
            path: target,
            file_name: probe.suggested_name,
            size,
            content_type: probe.content_type,
            mode,
            connections_used: match mode {
                DownloadMode::SingleStream => 1,
                DownloadMode::Multipart { connections } => connections,
            },
            resumed,
            elapsed: started.elapsed(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_multipart<F, Fut>(
        &self,
        probe: &ProbeResult,
        total_size: u64,
        connections: usize,
        target: &Path,
        cfg: &HttpDownloadConfig,
        cancelled: Arc<AtomicBool>,
        on_progress: F,
    ) -> Result<(u64, bool), BotError>
    where
        F: Fn(HttpProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let segments = Arc::new(plan_dynamic_segments(total_size, connections));
        let worker_count = connections.min(segments.len()).max(1);
        let meta_file = checkpoint_path(target);
        let stage_file = staging_path(target);

        let prev_ckpt = if cfg.allow_resume && stage_file.exists() {
            load_checkpoint(&meta_file)
                .await
                .filter(|prev| prev.matches_probe(probe, segments.len()))
        } else {
            None
        };

        let (mut completed, resumed) = if let Some(prev) = prev_ckpt {
            let clamped: Vec<u64> = prev
                .completed
                .into_iter()
                .zip(segments.iter())
                .map(|(done, seg)| done.min(seg.len()))
                .collect();
            let any = clamped.iter().any(|&b| b > 0);
            (clamped, any)
        } else {
            // Pre-size single staging file once (1x disk space, zero merge copy!).
            let file = tokio::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&stage_file)
                .await
                .map_err(|e| BotError::Download(format!("cannot create staging file: {e}")))?;
            file.set_len(total_size)
                .await
                .map_err(|e| BotError::Download(format!("cannot pre-size staging file: {e}")))?;
            drop(file);
            let zeros = vec![0u64; segments.len()];
            let initial_meta = CheckpointMeta {
                url: mltb_security::sanitize_url_for_log(&probe.final_url),
                total_size,
                etag: probe.etag.clone(),
                last_modified: probe.last_modified.clone(),
                segments: segments.len(),
                completed: zeros.clone(),
            };
            save_checkpoint(&meta_file, &initial_meta).await?;
            (zeros, false)
        };

        // Ensure stage file length matches total_size even when resuming.
        let stage_len = tokio::fs::metadata(&stage_file)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if stage_len != total_size {
            let file = tokio::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&stage_file)
                .await
                .map_err(|e| BotError::Download(format!("cannot recreate staging file: {e}")))?;
            file.set_len(total_size)
                .await
                .map_err(|e| BotError::Download(format!("cannot pre-size staging file: {e}")))?;
            drop(file);
            completed.fill(0);
        }

        let seg_counters: Arc<Vec<AtomicU64>> = Arc::new(
            completed
                .iter()
                .copied()
                .map(AtomicU64::new)
                .collect::<Vec<_>>(),
        );
        let initial_done: u64 = completed.iter().copied().sum();
        let downloaded_total = Arc::new(AtomicU64::new(initial_done));
        let done_flag = Arc::new(AtomicBool::new(false));
        let per_worker_bps = cfg.bandwidth_limit_bps.map(|total_bps| {
            (total_bps / u64::try_from(worker_count).unwrap_or(1).max(1)).max(1024)
        });

        // Dedicated reporter handles both /status updates (500ms) and checkpoint flushes (5s).
        let prog_total = Arc::clone(&downloaded_total);
        let prog_done = Arc::clone(&done_flag);
        let prog_cancel = Arc::clone(&cancelled);
        let ckpt_counters = Arc::clone(&seg_counters);
        let ckpt_path = meta_file.clone();
        let ckpt_base = CheckpointMeta {
            url: mltb_security::sanitize_url_for_log(&probe.final_url),
            total_size,
            etag: probe.etag.clone(),
            last_modified: probe.last_modified.clone(),
            segments: segments.len(),
            completed: Vec::new(),
        };
        let start_inst = Instant::now();
        let reporter = tokio::spawn(async move {
            let mut tick = tokio::time::interval(PROGRESS_INTERVAL);
            let mut last_ckpt = Instant::now();
            let mut ewma = EwmaSpeed::new(initial_done, start_inst);
            loop {
                tick.tick().await;
                if prog_done.load(Ordering::Relaxed) || prog_cancel.load(Ordering::Relaxed) {
                    break;
                }
                let cur = prog_total.load(Ordering::Relaxed);
                let speed = ewma.update(cur, Instant::now());
                let eta = if speed > 1.0 && cur < total_size {
                    Some(((total_size - cur) as f64 / speed) as u64)
                } else {
                    None
                };
                on_progress(HttpProgress {
                    downloaded: cur,
                    total: Some(total_size),
                    speed_bps: speed,
                    eta_secs: eta,
                })
                .await;

                if last_ckpt.elapsed() >= CHECKPOINT_INTERVAL {
                    let snapshot = CheckpointMeta {
                        completed: ckpt_counters
                            .iter()
                            .map(|c| c.load(Ordering::Relaxed))
                            .collect(),
                        ..ckpt_base.clone()
                    };
                    let _ = save_checkpoint(&ckpt_path, &snapshot).await;
                    last_ckpt = Instant::now();
                }
            }
        });

        let next_seg = Arc::new(AtomicUsize::new(0));
        let cooldown = Arc::new(HostCooldown::new());
        let mut join_set = JoinSet::new();
        for _ in 0..worker_count {
            let client = self.client.clone();
            let permits = Arc::clone(&self.global_permits);
            let url = probe.final_url.clone();
            let stage = stage_file.clone();
            let worker_cfg = cfg.clone();
            let worker_cancel = Arc::clone(&cancelled);
            let counter = Arc::clone(&downloaded_total);
            let counters_ref = Arc::clone(&seg_counters);
            let segs_ref = Arc::clone(&segments);
            let cursor = Arc::clone(&next_seg);
            let cd = Arc::clone(&cooldown);
            join_set.spawn(async move {
                let _permit = race_cancel(&worker_cancel, permits.acquire_owned())
                    .await?
                    .map_err(|_| BotError::Download("global socket pool closed".into()))?;
                let raw_file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&stage)
                    .await
                    .map_err(|e| BotError::Download(format!("cannot open staging file: {e}")))?;
                let mut file = BufWriter::with_capacity(MULTIPART_BUF_BYTES, raw_file);
                loop {
                    let idx = cursor.fetch_add(1, Ordering::Relaxed);
                    let Some(&seg) = segs_ref.get(idx) else {
                        break;
                    };
                    download_segment_positioned(
                        &client,
                        &url,
                        seg,
                        &mut file,
                        &worker_cfg,
                        per_worker_bps,
                        &worker_cancel,
                        &counter,
                        &counters_ref[seg.index],
                        &cd,
                    )
                    .await?;
                }
                Ok::<(), BotError>(())
            });
        }

        let mut first_err: Option<BotError> = None;
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    first_err = Some(err);
                    join_set.abort_all();
                    break;
                }
                Err(join_err) => {
                    first_err = Some(BotError::Download(format!("worker failed: {join_err}")));
                    join_set.abort_all();
                    break;
                }
            }
        }
        done_flag.store(true, Ordering::Relaxed);
        let _ = reporter.await;

        if let Some(err) = first_err {
            // Persist exact finished byte offsets so retrying resumes cleanly.
            let snapshot = CheckpointMeta {
                url: mltb_security::sanitize_url_for_log(&probe.final_url),
                total_size,
                etag: probe.etag.clone(),
                last_modified: probe.last_modified.clone(),
                segments: segments.len(),
                completed: seg_counters
                    .iter()
                    .map(|c| c.load(Ordering::Relaxed))
                    .collect(),
            };
            let _ = save_checkpoint(&meta_file, &snapshot).await;
            return Err(err);
        }

        let final_len = tokio::fs::metadata(&stage_file)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if final_len != total_size {
            return Err(BotError::Download(format!(
                "size mismatch: got {final_len} bytes, expected {total_size}"
            )));
        }

        // O(1) instant finalization — zero merge copy!
        if target.exists() {
            let _ = tokio::fs::remove_file(target).await;
        }
        tokio::fs::rename(&stage_file, target)
            .await
            .map_err(|e| BotError::Download(format!("failed to finalize download file: {e}")))?;
        let _ = tokio::fs::remove_file(&meta_file).await;
        Ok((total_size, resumed))
    }

    async fn download_single<F, Fut>(
        &self,
        probe: &ProbeResult,
        target: &Path,
        cfg: &HttpDownloadConfig,
        cancelled: Arc<AtomicBool>,
        on_progress: F,
    ) -> Result<(u64, bool), BotError>
    where
        F: Fn(HttpProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let _permit = race_cancel(&cancelled, self.global_permits.acquire())
            .await?
            .map_err(|_| BotError::Download("global socket pool closed".into()))?;

        let stage = staging_path(target);
        let meta_file = checkpoint_path(target);
        let expected_meta = CheckpointMeta {
            url: mltb_security::sanitize_url_for_log(&probe.final_url),
            total_size: probe.total_size.unwrap_or(0),
            etag: probe.etag.clone(),
            last_modified: probe.last_modified.clone(),
            segments: 1,
            completed: vec![0],
        };

        let mut offset = 0u64;
        let mut resumed = false;
        if cfg.allow_resume
            && probe.accept_ranges
            && probe.total_size.is_some()
            && load_checkpoint(&meta_file)
                .await
                .is_some_and(|prev| prev.matches_probe(probe, 1))
            && let Ok(m) = tokio::fs::metadata(&stage).await
            && m.len() > 0
            && probe.total_size.is_some_and(|t| m.len() <= t)
        {
            offset = m.len();
            resumed = true;
        } else {
            let _ = tokio::fs::remove_file(&stage).await;
            if probe.total_size.is_some() {
                save_checkpoint(&meta_file, &expected_meta).await?;
            }
        }

        let start_inst = Instant::now();
        let initial_offset = offset;
        let mut ewma = EwmaSpeed::new(initial_offset, start_inst);
        let mut attempt = 0usize;

        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(BotError::Download("Stopped by User!".into()));
            }
            let mut req = apply_headers(self.client.get(&probe.final_url), cfg);
            if offset > 0 {
                req = req.header(RANGE, format!("bytes={offset}-"));
            }
            let resp = match race_cancel(&cancelled, req.send()).await? {
                Ok(r) => r,
                Err(err) if attempt < cfg.max_retries => {
                    let delay = backoff_delay(attempt, None, offset);
                    attempt += 1;
                    warn!(attempt, error = %err, "retrying single-stream request");
                    race_cancel(&cancelled, tokio::time::sleep(delay)).await?;
                    continue;
                }
                Err(err) => return Err(BotError::Download(format!("HTTP GET failed: {err}"))),
            };

            let status = resp.status();
            if is_retryable_status(status) && attempt < cfg.max_retries {
                let ra = parse_retry_after_secs(resp.headers());
                let delay = backoff_delay(attempt, ra, offset);
                attempt += 1;
                race_cancel(&cancelled, tokio::time::sleep(delay)).await?;
                continue;
            }
            if !status.is_success() {
                return Err(BotError::Download(format!("HTTP server returned {status}")));
            }

            let append = offset > 0 && status == StatusCode::PARTIAL_CONTENT;
            if !append && offset > 0 {
                offset = 0;
                resumed = false;
            }

            let raw_file = if append {
                tokio::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&stage)
                    .await
            } else {
                tokio::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&stage)
                    .await
            }
            .map_err(|e| BotError::Download(format!("cannot open staging file: {e}")))?;
            let mut file = BufWriter::with_capacity(SINGLE_BUF_BYTES, raw_file);

            let mut resp = resp;
            let mut last_emit = Instant::now();
            let mut stream_err: Option<BotError> = None;
            loop {
                let chunk_res = race_cancel(
                    &cancelled,
                    tokio::time::timeout(cfg.stall_timeout, resp.chunk()),
                )
                .await?;
                let chunk = match chunk_res {
                    Ok(Ok(Some(c))) => c,
                    Ok(Ok(None)) => break,
                    Ok(Err(e)) => {
                        stream_err = Some(BotError::Download(format!("HTTP body read error: {e}")));
                        break;
                    }
                    Err(_) => {
                        stream_err = Some(BotError::Download("HTTP stream stalled".into()));
                        break;
                    }
                };

                let next_total = offset.saturating_add(u64::try_from(chunk.len()).unwrap_or(0));
                if let Some(max) = cfg.max_bytes
                    && next_total > max
                {
                    let _ = file.flush().await;
                    drop(file);
                    let _ = tokio::fs::remove_file(&stage).await;
                    let _ = tokio::fs::remove_file(&meta_file).await;
                    return Err(BotError::Download(format!(
                        "download exceeded max_bytes limit ({max})"
                    )));
                }

                file.write_all(&chunk)
                    .await
                    .map_err(|e| BotError::Download(format!("disk write failed: {e}")))?;
                offset = next_total;

                if let Some(bps) = cfg.bandwidth_limit_bps {
                    throttle_bps(offset.saturating_sub(initial_offset), start_inst, bps).await;
                }

                if last_emit.elapsed() >= PROGRESS_INTERVAL {
                    let speed = ewma.update(offset, Instant::now());
                    let eta = probe.total_size.and_then(|t| {
                        if speed > 1.0 && offset < t {
                            Some(((t - offset) as f64 / speed) as u64)
                        } else {
                            None
                        }
                    });
                    on_progress(HttpProgress {
                        downloaded: offset,
                        total: probe.total_size,
                        speed_bps: speed,
                        eta_secs: eta,
                    })
                    .await;
                    last_emit = Instant::now();
                }
            }

            file.flush()
                .await
                .map_err(|e| BotError::Download(format!("disk flush failed: {e}")))?;
            drop(file);

            if let Some(err) = stream_err {
                if attempt < cfg.max_retries && probe.accept_ranges {
                    let delay = backoff_delay(attempt, None, offset);
                    attempt += 1;
                    warn!(attempt, error = %err, offset, "resuming single-stream after error");
                    race_cancel(&cancelled, tokio::time::sleep(delay)).await?;
                    continue;
                }
                return Err(err);
            }
            break;
        }

        if let Some(expected) = probe.total_size
            && offset != expected
        {
            return Err(BotError::Download(format!(
                "size mismatch: got {offset} bytes, expected {expected}"
            )));
        }

        if target.exists() {
            let _ = tokio::fs::remove_file(target).await;
        }
        tokio::fs::rename(&stage, target)
            .await
            .map_err(|e| BotError::Download(format!("failed to finalize download file: {e}")))?;
        let _ = tokio::fs::remove_file(&meta_file).await;
        Ok((offset, resumed))
    }
}

#[allow(clippy::too_many_arguments)]
async fn download_segment_positioned(
    client: &Client,
    url: &str,
    seg: Segment,
    file: &mut BufWriter<tokio::fs::File>,
    cfg: &HttpDownloadConfig,
    bps_limit: Option<u64>,
    cancelled: &Arc<AtomicBool>,
    global_counter: &Arc<AtomicU64>,
    seg_counter: &AtomicU64,
    cooldown: &HostCooldown,
) -> Result<(), BotError> {
    let mut existing = seg_counter.load(Ordering::Relaxed).min(seg.len());
    if existing == seg.len() {
        debug!(segment = seg.index, "segment already complete, skipping");
        return Ok(());
    }

    let seg_start_inst = Instant::now();
    let mut local_new_bytes = 0u64;
    let mut attempt = 0usize;

    loop {
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }
        cooldown.wait_if_active(cancelled).await?;
        let range_start = seg.start + existing;
        let range_header = format!("bytes={range_start}-{}", seg.end);
        let req = apply_headers(client.get(url).header(RANGE, &range_header), cfg);

        let resp = match race_cancel(cancelled, req.send()).await? {
            Ok(r) => r,
            Err(err) if attempt < cfg.max_retries => {
                let delay = backoff_delay(attempt, None, range_start);
                attempt += 1;
                warn!(segment = seg.index, attempt, error = %err, "retrying segment");
                race_cancel(cancelled, tokio::time::sleep(delay)).await?;
                continue;
            }
            Err(err) => {
                return Err(BotError::Download(format!(
                    "segment {} request failed: {err}",
                    seg.index
                )));
            }
        };

        let status = resp.status();
        if is_retryable_status(status) && attempt < cfg.max_retries {
            let ra = parse_retry_after_secs(resp.headers());
            let delay = backoff_delay(attempt, ra, range_start);
            if matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            ) {
                cooldown.push(delay);
                warn!(
                    segment = seg.index,
                    status = %status,
                    delay_secs = delay.as_secs(),
                    "rate-limited; pausing sibling workers"
                );
            }
            attempt += 1;
            race_cancel(cancelled, tokio::time::sleep(delay)).await?;
            continue;
        }
        if status != StatusCode::PARTIAL_CONTENT {
            return Err(BotError::Download(format!(
                "segment {} expected 206 Partial Content, got {status}",
                seg.index
            )));
        }

        file.seek(SeekFrom::Start(range_start))
            .await
            .map_err(|e| BotError::Download(format!("seek failed: {e}")))?;

        let mut resp = resp;
        let mut seg_err: Option<BotError> = None;
        loop {
            let chunk_res = race_cancel(
                cancelled,
                tokio::time::timeout(cfg.stall_timeout, resp.chunk()),
            )
            .await?;
            let chunk = match chunk_res {
                Ok(Ok(Some(c))) => c,
                Ok(Ok(None)) => break,
                Ok(Err(e)) => {
                    seg_err = Some(BotError::Download(format!(
                        "segment {} read error: {e}",
                        seg.index
                    )));
                    break;
                }
                Err(_) => {
                    seg_err = Some(BotError::Download(format!("segment {} stalled", seg.index)));
                    break;
                }
            };
            let n = u64::try_from(chunk.len()).unwrap_or(0);
            let remaining = seg.len().saturating_sub(existing);
            let write_len = usize::try_from(n.min(remaining)).unwrap_or(0);
            if write_len > 0 {
                file.write_all(&chunk[..write_len])
                    .await
                    .map_err(|e| BotError::Download(format!("segment write failed: {e}")))?;
                let written = u64::try_from(write_len).unwrap_or(0);
                existing = existing.saturating_add(written);
                local_new_bytes = local_new_bytes.saturating_add(written);
                seg_counter.store(existing, Ordering::Relaxed);
                global_counter.fetch_add(written, Ordering::Relaxed);
                if let Some(bps) = bps_limit {
                    throttle_bps(local_new_bytes, seg_start_inst, bps).await;
                }
            }
            if existing >= seg.len() {
                break;
            }
        }
        file.flush()
            .await
            .map_err(|e| BotError::Download(format!("segment flush failed: {e}")))?;

        if existing == seg.len() {
            return Ok(());
        }
        if attempt < cfg.max_retries {
            let delay = backoff_delay(attempt, None, existing);
            attempt += 1;
            warn!(
                segment = seg.index,
                attempt,
                got = existing,
                expected = seg.len(),
                err = ?seg_err,
                "resuming incomplete segment"
            );
            race_cancel(cancelled, tokio::time::sleep(delay)).await?;
            continue;
        }
        return Err(seg_err.unwrap_or_else(|| {
            BotError::Download(format!(
                "segment {} truncated ({existing}/{})",
                seg.index,
                seg.len()
            ))
        }));
    }
}

async fn throttle_bps(bytes_transferred: u64, started: Instant, bps_limit: u64) {
    if bps_limit == 0 {
        return;
    }
    let expected_secs = bytes_transferred as f64 / bps_limit as f64;
    let actual_secs = started.elapsed().as_secs_f64();
    if expected_secs > actual_secs {
        let sleep_dur = Duration::from_secs_f64((expected_secs - actual_secs).min(1.0));
        tokio::time::sleep(sleep_dur).await;
    }
}

async fn race_cancel<T, F>(cancelled: &Arc<AtomicBool>, fut: F) -> Result<T, BotError>
where
    F: Future<Output = T>,
{
    let cancel_watch = async {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return;
            }
            tick.tick().await;
        }
    };
    tokio::select! {
        val = fut => Ok(val),
        () = cancel_watch => Err(BotError::Download("Stopped by User!".into())),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    fn test_client() -> Client {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        });
        Client::builder()
            .tcp_nodelay(true)
            .pool_max_idle_per_host(32)
            .build()
            .unwrap()
    }

    async fn spawn_mock_server(payload: Arc<Vec<u8>>, allow_ranges: bool) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let data = Arc::clone(&payload);
                tokio::spawn(async move {
                    let mut req_buf = vec![0u8; 4096];
                    let Ok(n) = sock.read(&mut req_buf).await else {
                        return;
                    };
                    let req = String::from_utf8_lossy(&req_buf[..n]).into_owned();
                    let is_head = req.starts_with("HEAD ");
                    let range_hdr = req.lines().find_map(|l| {
                        let lower = l.to_ascii_lowercase();
                        lower
                            .strip_prefix("range: bytes=")
                            .map(|v| v.trim().to_owned())
                    });
                    let total = data.len();
                    if is_head {
                        let ar = if allow_ranges {
                            "Accept-Ranges: bytes\r\n"
                        } else {
                            ""
                        };
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\n{ar}ETag: \"v1\"\r\nContent-Disposition: attachment; filename=\"sample.bin\"\r\nConnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        return;
                    }
                    if allow_ranges
                        && let Some(r) = range_hdr
                        && let Some((s_str, e_str)) = r.split_once('-')
                    {
                        let s: usize = s_str.parse().unwrap_or(0);
                        let e: usize = if e_str.is_empty() {
                            total.saturating_sub(1)
                        } else {
                            e_str.parse().unwrap_or(total.saturating_sub(1))
                        };
                        let slice = &data[s..=e.min(total - 1)];
                        let len = slice.len();
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {len}\r\nContent-Range: bytes {s}-{e}/{total}\r\nETag: \"v1\"\r\nContent-Disposition: attachment; filename=\"sample.bin\"\r\nConnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        let _ = sock.write_all(slice).await;
                        return;
                    }
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nETag: \"v1\"\r\nContent-Disposition: attachment; filename=\"sample.bin\"\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&data).await;
                });
            }
        });
        format!("http://{addr}/sample.bin")
    }

    fn temp_test_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mltb_http_opt_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[tokio::test]
    async fn downloads_single_stream_when_no_ranges() {
        let payload = Arc::new((0u8..=255).cycle().take(65_536).collect::<Vec<_>>());
        let url = spawn_mock_server(Arc::clone(&payload), false).await;
        let dir = temp_test_dir("single");
        let engine = HttpDownloader::new(test_client());
        let cfg = HttpDownloadConfig {
            connections: 4,
            multipart_threshold: 1024,
            allow_private_urls: true,
            ..HttpDownloadConfig::default()
        };
        let res = engine
            .download_to_dir(
                &url,
                &dir,
                &cfg,
                Arc::new(AtomicBool::new(false)),
                |_| async {},
            )
            .await
            .unwrap();
        assert_eq!(res.mode, DownloadMode::SingleStream);
        assert_eq!(tokio::fs::read(&res.path).await.unwrap(), *payload);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn downloads_multipart_zero_merge_direct_writes() {
        let payload = Arc::new((0u8..=251).cycle().take(131_072).collect::<Vec<_>>());
        let url = spawn_mock_server(Arc::clone(&payload), true).await;
        let dir = temp_test_dir("zeromerge");
        let engine = HttpDownloader::new(test_client());
        let cfg = HttpDownloadConfig {
            connections: 4,
            multipart_threshold: 1024,
            allow_private_urls: true,
            ..HttpDownloadConfig::default()
        };
        let res = engine
            .download_to_dir(
                &url,
                &dir,
                &cfg,
                Arc::new(AtomicBool::new(false)),
                |_| async {},
            )
            .await
            .unwrap();
        assert_eq!(res.mode, DownloadMode::Multipart { connections: 4 });
        assert_eq!(res.size, payload.len() as u64);
        assert_eq!(tokio::fs::read(&res.path).await.unwrap(), *payload);
        assert!(!checkpoint_path(&res.path).exists());
        assert!(!staging_path(&res.path).exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn resumes_zero_merge_multipart_from_checkpoint() {
        let payload = Arc::new((0u8..=250).cycle().take(100_000).collect::<Vec<_>>());
        let url = spawn_mock_server(Arc::clone(&payload), true).await;
        let dir = temp_test_dir("resume");
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let target = dir.join("sample.bin");
        let stage = staging_path(&target);
        let segs = crate::http::checkpoint::plan_segments(payload.len() as u64, 4);

        // Pre-size staging file and write first half of segment 0.
        let mut buf = vec![0u8; payload.len()];
        let half = (segs[0].len() / 2) as usize;
        buf[..half].copy_from_slice(&payload[..half]);
        tokio::fs::write(&stage, &buf).await.unwrap();

        save_checkpoint(
            &checkpoint_path(&target),
            &CheckpointMeta {
                url: url.clone(),
                total_size: payload.len() as u64,
                etag: Some("\"v1\"".into()),
                last_modified: None,
                segments: 4,
                completed: vec![half as u64, 0, 0, 0],
            },
        )
        .await
        .unwrap();

        let engine = HttpDownloader::new(test_client());
        let cfg = HttpDownloadConfig {
            connections: 4,
            multipart_threshold: 1024,
            allow_private_urls: true,
            ..HttpDownloadConfig::default()
        };
        let res = engine
            .download_to_dir(
                &url,
                &dir,
                &cfg,
                Arc::new(AtomicBool::new(false)),
                |_| async {},
            )
            .await
            .unwrap();
        assert!(res.resumed);
        assert_eq!(tokio::fs::read(&res.path).await.unwrap(), *payload);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn enforces_max_bytes_and_cancellation() {
        let payload = Arc::new(vec![42u8; 4096]);
        let url = spawn_mock_server(payload, true).await;
        let dir = temp_test_dir("limits");
        let engine = HttpDownloader::new(test_client());
        let cfg = HttpDownloadConfig {
            max_bytes: Some(1024),
            allow_private_urls: true,
            ..HttpDownloadConfig::default()
        };
        assert!(
            engine
                .download_to_dir(
                    &url,
                    &dir,
                    &cfg,
                    Arc::new(AtomicBool::new(false)),
                    |_| async {},
                )
                .await
                .is_err()
        );

        let cancelled = Arc::new(AtomicBool::new(true));
        let err = engine
            .download_to_dir(
                &url,
                &dir,
                &HttpDownloadConfig {
                    allow_private_urls: true,
                    ..HttpDownloadConfig::default()
                },
                cancelled,
                |_| async {},
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Stopped"));
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn ewma_speed_reacts_smoothly_to_rate_changes() {
        let t0 = Instant::now();
        let mut ewma = EwmaSpeed::new(0, t0);
        let s1 = ewma.update(1_000_000, t0 + Duration::from_secs(1));
        assert!((s1 - 1_000_000.0).abs() < 1.0);
        let s2 = ewma.update(3_000_000, t0 + Duration::from_secs(2));
        // 0.65 * 1M + 0.35 * 2M = 1.35M
        assert!((s2 - 1_350_000.0).abs() < 1.0);
    }
}
