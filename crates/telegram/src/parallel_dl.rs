//! Multi-connection parallel MTProto file downloader (`upload.GetFile`).
//!
//! Bypasses single-stream RTT bottlenecks on Telegram files larger than `10 MiB` by
//! opening `N` dedicated `SenderPool` sockets (`DOWNLOAD_CONNECTIONS`, default `4`, max `12`)
//! to the target DC, pipelining `512 KiB` chunks across lock-free atomic part claims with a
//! shared `FLOOD_WAIT` cooldown + adaptive pacing across sibling workers, flushing sequentially
//! via a bounded reorder buffer + `4 MiB` `BufWriter`, and falling back cleanly to single-stream
//! `iter_download` if Telegram still throttles parallel `upload.GetFile`.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use grammers_client::media::{Downloadable, Media};
use grammers_client::{Client, tl};
use grammers_mtsender::InvocationError;
use grammers_session::Session;
use mltb_core::BotError;
use mltb_security::redact_error;
use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::flood_wait::{flood_wait_delay, parse_flood_wait_secs};
use crate::mtproto_pool::{
    MtprotoPoolConfig, PersistentMtprotoSockets, export_session_data, is_retryable_transfer_error,
    sleep_or_cancel,
};

/// Maximum MTProto download part payload size (`512 KiB`, must be divisible by 4 KiB).
pub const DL_CHUNK_SIZE: usize = 512 * 1024;

/// Minimum media size above which multi-connection `upload.GetFile` pooling activates (`10 MiB`).
pub const PARALLEL_DL_THRESHOLD: u64 = 10 * 1024 * 1024;

/// Default parallel MTProto connections per Telegram file download (`1..=12`).
pub const DEFAULT_DOWNLOAD_CONNECTIONS: usize = 4;

/// Upper bound on parallel MTProto download connections.
pub const MAX_DOWNLOAD_CONNECTIONS: usize = 12;

/// Concurrent `GetFile` RPC workers pipelined per TCP connection (`4 * 3 = 12` inflight RPCs).
/// Kept moderate to avoid tripping Telegram's strict per-bot `upload.GetFile` `FLOOD_WAIT`.
const DL_WORKERS_PER_CONNECTION: usize = 3;

/// `BufWriter` size for sequential disk output (`4 MiB`).
const DISK_WRITE_BUF_BYTES: usize = 4 * 1024 * 1024;

/// Bounded reorder buffer limit (~`48 MiB` at 512 KiB chunks) before out-of-order positioned flush.
const MAX_REORDER_CHUNKS: usize = 96;

const FILE_MIGRATE_ERROR_CODE: i32 = 303;
const MAX_PART_RETRIES: usize = 4;
const MAX_FLOOD_RETRIES: usize = 8;
const MAX_SINGLE_STREAM_RETRIES: usize = 8;
const MAX_FLOOD_WAIT_SECS: u64 = 120;
const FLOOD_PACING_STEP_MS: u64 = 40;
const FLOOD_PACING_MAX_MS: u64 = 250;

/// Shared `FLOOD_WAIT` coordinator so one throttled worker pauses **all** sibling
/// `upload.GetFile` workers together and gently paces subsequent RPCs instead of
/// triggering cascading flood storms.
struct FloodCooldown {
    origin: Instant,
    until_ms: AtomicU64,
    pacing_ms: AtomicU64,
}

impl FloodCooldown {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            until_ms: AtomicU64::new(0),
            pacing_ms: AtomicU64::new(0),
        }
    }

    fn record_flood(&self, delay: Duration) {
        let now_ms = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        let add_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.until_ms
            .fetch_max(now_ms.saturating_add(add_ms), Ordering::Relaxed);
        let cur = self.pacing_ms.load(Ordering::Relaxed);
        let next = cur
            .saturating_add(FLOOD_PACING_STEP_MS)
            .min(FLOOD_PACING_MAX_MS);
        self.pacing_ms.store(next, Ordering::Relaxed);
    }

    async fn wait_before_rpc(&self, cancelled: &Arc<AtomicBool>) -> bool {
        let now_ms = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
        let until = self.until_ms.load(Ordering::Relaxed);
        if until > now_ms {
            let wait = Duration::from_millis(until - now_ms);
            if !sleep_or_cancel(wait, cancelled).await {
                return false;
            }
        }
        let pace = self.pacing_ms.load(Ordering::Relaxed);
        pace == 0 || sleep_or_cancel(Duration::from_millis(pace), cancelled).await
    }
}

/// Progress snapshot emitted periodically during Telegram media download.
#[derive(Debug, Clone, Copy)]
pub struct TgDownloadProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
}

/// Download `media` into `dest`, using multi-connection `upload.GetFile` when `media` exceeds
/// `10 MiB` and `connections > 1`, or falling back cleanly to resumable single-stream `iter_download`.
///
/// Returns `(bytes_written, tool_badge)`.
#[allow(clippy::too_many_arguments)]
pub async fn download_media_parallel<S, F, Fut>(
    primary_client: &Client,
    session: Option<&Arc<S>>,
    api_id: i32,
    media: &Media,
    dest: &Path,
    connections: usize,
    cancelled: Arc<AtomicBool>,
    secrets: &[String],
    mut on_progress: F,
) -> Result<(u64, String), BotError>
where
    S: Session + 'static,
    F: FnMut(TgDownloadProgress) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Download("Stopped by User!".into()));
    }

    let conns = connections.clamp(1, MAX_DOWNLOAD_CONNECTIONS);
    let total_opt = media.size().and_then(|s| u64::try_from(s).ok());
    let location = media.to_raw_input_location();

    if conns > 1
        && let Some(total_bytes) = total_opt
        && total_bytes > PARALLEL_DL_THRESHOLD
        && let Some(raw_location) = location
        && let Some(sess) = session
        && let Some(target_dc) = ensure_target_dc_ready(primary_client, sess.as_ref(), media).await
        && let Some(session_data) = export_session_data(sess.as_ref())
        && session_data
            .dc_options
            .get(&target_dc)
            .is_some_and(|dc| dc.auth_key.is_some())
    {
        let pool_cfg = MtprotoPoolConfig {
            api_id,
            session_data,
            connections: conns,
        };
        match run_parallel_get_file(
            primary_client,
            &pool_cfg,
            target_dc,
            raw_location,
            total_bytes,
            dest,
            Arc::clone(&cancelled),
            secrets,
            &mut on_progress,
        )
        .await
        {
            Ok(bytes) => return Ok((bytes, format!("Cloud ({conns}x)"))),
            Err(err) => {
                let msg = err.to_string();
                if !cancelled.load(Ordering::Relaxed) && parse_flood_wait_secs(&msg).is_some() {
                    warn!(
                        error = %redact_error(&msg, secrets),
                        "parallel upload.GetFile hit FLOOD_WAIT; falling back to paced single-stream download"
                    );
                } else {
                    return Err(err);
                }
            }
        }
    }

    let bytes = download_single_stream(
        primary_client,
        media,
        total_opt,
        dest,
        &cancelled,
        secrets,
        &mut on_progress,
    )
    .await?;
    Ok((bytes, "Cloud".to_owned()))
}

/// Ensure the file's target DC has a cached `auth_key` inside `session` by performing a single
/// 4 KiB probe via `primary_client` only when the DC key is not cached yet.
async fn ensure_target_dc_ready<S: Session>(
    primary_client: &Client,
    session: &S,
    media: &Media,
) -> Option<i32> {
    let home_dc = session.home_dc_id().ok()?;
    let target_dc = media.dc_id().unwrap_or(home_dc);
    let already_cached = session
        .dc_option(target_dc)
        .ok()
        .flatten()
        .is_some_and(|dc| dc.auth_key.is_some());
    if already_cached {
        return Some(target_dc);
    }

    // Trigger `grammers` internal DC auth export/import via one tiny 4 KiB read.
    let mut probe = primary_client.iter_download(media).chunk_size(4096);
    match probe.next().await {
        Ok(_) => {
            if session
                .dc_option(target_dc)
                .ok()
                .flatten()
                .is_some_and(|dc| dc.auth_key.is_some())
            {
                Some(target_dc)
            } else {
                None
            }
        }
        Err(_) => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_parallel_get_file<F, Fut>(
    primary_client: &Client,
    pool_cfg: &MtprotoPoolConfig,
    initial_dc: i32,
    location: tl::enums::InputFileLocation,
    total_bytes: u64,
    dest: &Path,
    cancelled: Arc<AtomicBool>,
    secrets: &[String],
    on_progress: &mut F,
) -> Result<u64, BotError>
where
    F: FnMut(TgDownloadProgress) -> Fut,
    Fut: Future<Output = ()>,
{
    let sockets = PersistentMtprotoSockets::open_with_max(pool_cfg, MAX_DOWNLOAD_CONNECTIONS);
    let res = run_get_file_with_sockets(
        primary_client,
        sockets.clients(),
        initial_dc,
        location,
        total_bytes,
        dest,
        cancelled,
        secrets,
        on_progress,
    )
    .await;
    sockets.shutdown().await;
    res
}

#[allow(clippy::too_many_arguments)]
async fn run_get_file_with_sockets<F, Fut>(
    primary_client: &Client,
    clients: &[Client],
    initial_dc: i32,
    location: tl::enums::InputFileLocation,
    total_bytes: u64,
    dest: &Path,
    cancelled: Arc<AtomicBool>,
    secrets: &[String],
    on_progress: &mut F,
) -> Result<u64, BotError>
where
    F: FnMut(TgDownloadProgress) -> Fut,
    Fut: Future<Output = ()>,
{
    if clients.is_empty() {
        return Err(BotError::Download(
            "no MTProto download sockets available".into(),
        ));
    }

    let file = File::create(dest)
        .await
        .map_err(|e| BotError::Download(format!("cannot create download file: {e}")))?;
    file.set_len(total_bytes)
        .await
        .map_err(|e| BotError::Download(format!("cannot pre-allocate file: {e}")))?;
    let mut writer = BufWriter::with_capacity(DISK_WRITE_BUF_BYTES, file);

    let chunk_u64 = u64::try_from(DL_CHUNK_SIZE).unwrap_or(524_288);
    let total_chunks = total_bytes.div_ceil(chunk_u64);
    let conns = clients.len();
    let total_workers = conns * DL_WORKERS_PER_CONNECTION;

    debug!(
        conns,
        workers = total_workers,
        dc = initial_dc,
        total_chunks,
        total_bytes,
        "starting parallel multi-socket upload.GetFile download"
    );

    let next_chunk = Arc::new(AtomicU64::new(0));
    let downloaded_counter = Arc::new(AtomicU64::new(0));
    let cooldown = Arc::new(FloodCooldown::new());
    let (tx, mut rx) = mpsc::channel::<(u64, Vec<u8>)>(total_workers * 2);

    let mut worker_set: JoinSet<Result<(), BotError>> = JoinSet::new();
    for worker_idx in 0..total_workers {
        let pool_client = clients[worker_idx % conns].clone();
        let fallback_client = primary_client.clone();
        let loc = location.clone();
        let cursor = Arc::clone(&next_chunk);
        let counter = Arc::clone(&downloaded_counter);
        let cancel_flag = Arc::clone(&cancelled);
        let tx_chunk = tx.clone();
        let worker_secrets = secrets.to_vec();
        let worker_cd = Arc::clone(&cooldown);

        worker_set.spawn(async move {
            let mut active_dc = initial_dc;
            let mut use_primary = false;

            loop {
                if cancel_flag.load(Ordering::Relaxed) {
                    return Err(BotError::Download("Stopped by User!".into()));
                }
                let chunk_idx = cursor.fetch_add(1, Ordering::Relaxed);
                if chunk_idx >= total_chunks {
                    return Ok(());
                }
                let offset_u64 = chunk_idx.saturating_mul(chunk_u64);
                let offset = i64::try_from(offset_u64).map_err(|_| {
                    BotError::Download("file offset exceeds MTProto i64 limit".into())
                })?;
                let limit = i32::try_from(DL_CHUNK_SIZE).unwrap_or(524_288);

                let mut attempt = 0usize;
                let mut flood_attempt = 0usize;
                loop {
                    if !worker_cd.wait_before_rpc(&cancel_flag).await {
                        return Err(BotError::Download("Stopped by User!".into()));
                    }
                    let req = tl::functions::upload::GetFile {
                        precise: false,
                        cdn_supported: false,
                        location: loc.clone(),
                        offset,
                        limit,
                    };
                    let rpc_res = if use_primary {
                        fallback_client.invoke_in_dc(active_dc, &req).await
                    } else {
                        pool_client.invoke_in_dc(active_dc, &req).await
                    };

                    match rpc_res {
                        Ok(tl::enums::upload::File::File(f)) => {
                            let len = u64::try_from(f.bytes.len()).unwrap_or(0);
                            if tx_chunk.send((offset_u64, f.bytes)).await.is_err() {
                                return Err(BotError::Download("disk writer closed early".into()));
                            }
                            counter.fetch_add(len, Ordering::Relaxed);
                            break;
                        }
                        Ok(tl::enums::upload::File::CdnRedirect(_)) => {
                            return Err(BotError::Download(
                                "Telegram returned unsupported CDN redirect".into(),
                            ));
                        }
                        Err(InvocationError::Rpc(err)) if err.name == "AUTH_KEY_UNREGISTERED" => {
                            if !use_primary {
                                use_primary = true;
                                continue;
                            }
                            return Err(BotError::Download(format!(
                                "MTProto DC {active_dc} download failed: AUTH_KEY_UNREGISTERED"
                            )));
                        }
                        Err(InvocationError::Rpc(err))
                            if err.code == 420 || err.name.starts_with("FLOOD") =>
                        {
                            let wait_secs = err.value.map(u64::from).unwrap_or(5);
                            let clean = redact_error(&err, &worker_secrets);
                            if wait_secs > MAX_FLOOD_WAIT_SECS || flood_attempt >= MAX_FLOOD_RETRIES
                            {
                                return Err(BotError::Download(format!(
                                    "MTProto download chunk {chunk_idx} failed: {clean}"
                                )));
                            }
                            let delay = flood_wait_delay(wait_secs);
                            worker_cd.record_flood(delay);
                            flood_attempt += 1;
                            warn!(
                                chunk = chunk_idx,
                                flood_attempt,
                                wait_secs,
                                delay_secs = delay.as_secs(),
                                error = %clean,
                                "upload.GetFile hit FLOOD_WAIT; pausing all download workers and pacing"
                            );
                            if !sleep_or_cancel(delay, &cancel_flag).await {
                                return Err(BotError::Download("Stopped by User!".into()));
                            }
                        }
                        Err(InvocationError::Rpc(err)) if err.code == FILE_MIGRATE_ERROR_CODE => {
                            if let Some(new_dc) = err.value.and_then(|v| i32::try_from(v).ok())
                                && new_dc != active_dc
                            {
                                active_dc = new_dc;
                                use_primary = true;
                                continue;
                            }
                            return Err(BotError::Download(format!(
                                "MTProto FILE_MIGRATE failed on DC {active_dc}"
                            )));
                        }
                        Err(err) => {
                            let clean = redact_error(&err, &worker_secrets);
                            if let Some(wait_secs) = parse_flood_wait_secs(&clean)
                                && wait_secs <= MAX_FLOOD_WAIT_SECS
                            {
                                if flood_attempt >= MAX_FLOOD_RETRIES {
                                    return Err(BotError::Download(format!(
                                        "MTProto download chunk {chunk_idx} failed: {clean}"
                                    )));
                                }
                                let delay = flood_wait_delay(wait_secs);
                                worker_cd.record_flood(delay);
                                flood_attempt += 1;
                                warn!(
                                    chunk = chunk_idx,
                                    flood_attempt,
                                    delay_secs = delay.as_secs(),
                                    error = %clean,
                                    "upload.GetFile hit FLOOD_WAIT; pausing all download workers and pacing"
                                );
                                if !sleep_or_cancel(delay, &cancel_flag).await {
                                    return Err(BotError::Download("Stopped by User!".into()));
                                }
                                continue;
                            }
                            if attempt >= MAX_PART_RETRIES || !is_retryable_transfer_error(&clean) {
                                return Err(BotError::Download(format!(
                                    "MTProto download chunk {chunk_idx} failed: {clean}"
                                )));
                            }
                            let delay =
                                Duration::from_secs(u64::try_from(attempt + 1).unwrap_or(1) * 2);
                            attempt += 1;
                            warn!(
                                chunk = chunk_idx,
                                attempt,
                                delay_secs = delay.as_secs(),
                                error = %clean,
                                "download chunk failed transiently; retrying single part"
                            );
                            if !sleep_or_cancel(delay, &cancel_flag).await {
                                return Err(BotError::Download("Stopped by User!".into()));
                            }
                        }
                    }
                }
            }
        });
    }
    drop(tx);

    let mut reorder = OrderedChunkFlusher::new();
    let started = Instant::now();
    let mut progress_tick = tokio::time::interval(Duration::from_millis(500));
    progress_tick.tick().await;

    let mut first_err: Option<BotError> = None;
    let mut rx_open = true;

    loop {
        tokio::select! {
            maybe_chunk = rx.recv(), if rx_open => {
                match maybe_chunk {
                    Some((offset, data)) => {
                        if let Err(err) = reorder.push_and_flush(&mut writer, offset, data).await {
                            first_err = Some(err);
                            worker_set.abort_all();
                            break;
                        }
                    }
                    None => {
                        rx_open = false;
                    }
                }
            }
            worker_res = worker_set.join_next(), if !worker_set.is_empty() => {
                match worker_res {
                    Some(Ok(Ok(()))) => {}
                    Some(Ok(Err(err))) => {
                        first_err = Some(err);
                        worker_set.abort_all();
                        break;
                    }
                    Some(Err(join_err)) => {
                        first_err = Some(BotError::Download(format!("download worker panicked: {join_err}")));
                        worker_set.abort_all();
                        break;
                    }
                    None => {}
                }
            }
            _ = progress_tick.tick() => {
                if cancelled.load(Ordering::Relaxed) {
                    first_err = Some(BotError::Download("Stopped by User!".into()));
                    worker_set.abort_all();
                    break;
                }
                let done = downloaded_counter.load(Ordering::Relaxed).min(total_bytes);
                let speed = done as f64 / started.elapsed().as_secs_f64().max(0.001);
                let eta = (speed > 1.0 && done < total_bytes)
                    .then(|| ((total_bytes - done) as f64 / speed) as u64);
                on_progress(TgDownloadProgress {
                    downloaded: done,
                    total: Some(total_bytes),
                    speed_bps: speed,
                    eta_secs: eta,
                })
                .await;
            }
        }
        if !rx_open && worker_set.is_empty() {
            break;
        }
    }

    worker_set.shutdown().await;
    if let Some(err) = first_err {
        return Err(err);
    }
    while let Some((offset, data)) = rx.recv().await {
        reorder.push_and_flush(&mut writer, offset, data).await?;
    }
    reorder.finish(&mut writer).await?;
    writer
        .flush()
        .await
        .map_err(|e| BotError::Download(format!("failed to flush downloaded file: {e}")))?;

    Ok(reorder.bytes_written())
}

/// Reorders out-of-order MTProto download chunks into sequential writes while strictly
/// bounding memory (`MAX_REORDER_CHUNKS`) via fallback positioned seeks when necessary.
struct OrderedChunkFlusher {
    expected_seq: u64,
    file_pos: u64,
    bytes_written: u64,
    pending: BTreeMap<u64, Vec<u8>>,
    early_written: HashMap<u64, u64>,
}

impl OrderedChunkFlusher {
    fn new() -> Self {
        Self {
            expected_seq: 0,
            file_pos: 0,
            bytes_written: 0,
            pending: BTreeMap::new(),
            early_written: HashMap::new(),
        }
    }

    #[must_use]
    fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    async fn push_and_flush(
        &mut self,
        writer: &mut BufWriter<File>,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<(), BotError> {
        if data.is_empty() {
            return Ok(());
        }
        self.pending.insert(offset, data);
        self.flush_contiguous(writer).await?;
        while self.pending.len() >= MAX_REORDER_CHUNKS {
            let Some((early_off, buf)) = self.pending.pop_first() else {
                break;
            };
            self.write_at(writer, early_off, &buf).await?;
            let len = u64::try_from(buf.len()).unwrap_or(0);
            self.early_written.insert(early_off, len);
            self.advance_expected_over_early();
        }
        Ok(())
    }

    async fn finish(&mut self, writer: &mut BufWriter<File>) -> Result<(), BotError> {
        self.flush_contiguous(writer).await?;
        while let Some((off, buf)) = self.pending.pop_first() {
            self.write_at(writer, off, &buf).await?;
        }
        Ok(())
    }

    async fn flush_contiguous(&mut self, writer: &mut BufWriter<File>) -> Result<(), BotError> {
        self.advance_expected_over_early();
        while let Some(buf) = self.pending.remove(&self.expected_seq) {
            let off = self.expected_seq;
            self.write_at(writer, off, &buf).await?;
            let len = u64::try_from(buf.len()).unwrap_or(0);
            self.expected_seq = self.expected_seq.saturating_add(len);
            self.advance_expected_over_early();
        }
        Ok(())
    }

    fn advance_expected_over_early(&mut self) {
        while let Some(len) = self.early_written.remove(&self.expected_seq) {
            self.expected_seq = self.expected_seq.saturating_add(len);
        }
    }

    async fn write_at(
        &mut self,
        writer: &mut BufWriter<File>,
        offset: u64,
        buf: &[u8],
    ) -> Result<(), BotError> {
        if self.file_pos != offset {
            writer
                .seek(SeekFrom::Start(offset))
                .await
                .map_err(|e| BotError::Download(format!("disk seek failed: {e}")))?;
        }
        writer
            .write_all(buf)
            .await
            .map_err(|e| BotError::Download(format!("disk write failed: {e}")))?;
        let len = u64::try_from(buf.len()).unwrap_or(0);
        self.file_pos = offset.saturating_add(len);
        self.bytes_written = self.bytes_written.saturating_add(len);
        Ok(())
    }
}

async fn download_single_stream<F, Fut>(
    client: &Client,
    media: &Media,
    total_opt: Option<u64>,
    dest: &Path,
    cancelled: &AtomicBool,
    secrets: &[String],
    on_progress: &mut F,
) -> Result<u64, BotError>
where
    F: FnMut(TgDownloadProgress) -> Fut,
    Fut: Future<Output = ()>,
{
    let file = File::create(dest)
        .await
        .map_err(|e| BotError::Download(format!("cannot create download file: {e}")))?;
    let mut writer = BufWriter::with_capacity(1024 * 1024, file);
    let chunk_i32 = i32::try_from(DL_CHUNK_SIZE).unwrap_or(524_288);
    let mut stream = client.iter_download(media).chunk_size(chunk_i32);
    let mut done = 0u64;
    let mut chunks_done = 0i32;
    let mut retries = 0usize;
    let started = Instant::now();
    let mut last_emit = Instant::now();

    loop {
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }
        match stream.next().await {
            Ok(Some(chunk)) => {
                retries = 0;
                writer
                    .write_all(&chunk)
                    .await
                    .map_err(|e| BotError::Download(format!("disk write failed: {e}")))?;
                chunks_done = chunks_done.saturating_add(1);
                done = done.saturating_add(u64::try_from(chunk.len()).unwrap_or(0));
                if last_emit.elapsed() >= Duration::from_millis(500) {
                    let speed = done as f64 / started.elapsed().as_secs_f64().max(0.001);
                    let eta = total_opt.and_then(|t| {
                        (speed > 1.0 && done < t).then(|| ((t - done) as f64 / speed) as u64)
                    });
                    on_progress(TgDownloadProgress {
                        downloaded: done,
                        total: total_opt,
                        speed_bps: speed,
                        eta_secs: eta,
                    })
                    .await;
                    last_emit = Instant::now();
                }
            }
            Ok(None) => break,
            Err(err) => {
                let clean = redact_error(&err, secrets);
                if let Some(wait_secs) = parse_flood_wait_secs(&clean)
                    && wait_secs <= MAX_FLOOD_WAIT_SECS
                    && retries < MAX_SINGLE_STREAM_RETRIES
                    && !cancelled.load(Ordering::Relaxed)
                {
                    retries += 1;
                    let delay = flood_wait_delay(wait_secs);
                    warn!(
                        attempt = retries,
                        chunks_done,
                        delay_secs = delay.as_secs(),
                        "Telegram FloodWait during single-stream download; pausing then resuming"
                    );
                    if !sleep_or_cancel(delay, cancelled).await {
                        return Err(BotError::Download("Stopped by User!".into()));
                    }
                    stream = client
                        .iter_download(media)
                        .chunk_size(chunk_i32)
                        .skip_chunks(chunks_done);
                    continue;
                }
                if is_retryable_transfer_error(&clean)
                    && retries < MAX_SINGLE_STREAM_RETRIES
                    && !cancelled.load(Ordering::Relaxed)
                {
                    retries += 1;
                    warn!(
                        attempt = retries,
                        chunks_done,
                        error = %clean,
                        "transient MTProto drop during single-stream download; resuming"
                    );
                    if !sleep_or_cancel(Duration::from_secs(2), cancelled).await {
                        return Err(BotError::Download("Stopped by User!".into()));
                    }
                    stream = client
                        .iter_download(media)
                        .chunk_size(chunk_i32)
                        .skip_chunks(chunks_done);
                    continue;
                }
                return Err(BotError::Download(clean));
            }
        }
    }
    writer
        .flush()
        .await
        .map_err(|e| BotError::Download(format!("disk flush failed: {e}")))?;
    Ok(done)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    #[tokio::test]
    async fn ordered_chunk_flusher_reassembles_out_of_order_chunks_cleanly() {
        let dir = std::env::temp_dir().join("mltb_parallel_dl_test");
        let _ = tokio::fs::create_dir_all(&dir).await;
        let path = dir.join("reorder.bin");
        let file = File::create(&path).await.unwrap();
        let mut writer = BufWriter::new(file);

        let mut flusher = OrderedChunkFlusher::new();
        // Deliver parts completely out of order (2, 0, 3, 1).
        flusher
            .push_and_flush(&mut writer, 8, b"IIII".to_vec())
            .await
            .unwrap();
        flusher
            .push_and_flush(&mut writer, 0, b"AAAA".to_vec())
            .await
            .unwrap();
        flusher
            .push_and_flush(&mut writer, 12, b"JJJJ".to_vec())
            .await
            .unwrap();
        flusher
            .push_and_flush(&mut writer, 4, b"BBBB".to_vec())
            .await
            .unwrap();
        flusher.finish(&mut writer).await.unwrap();
        writer.flush().await.unwrap();

        assert_eq!(flusher.bytes_written(), 16);
        let mut got = Vec::new();
        File::open(&path)
            .await
            .unwrap()
            .read_to_end(&mut got)
            .await
            .unwrap();
        assert_eq!(&got, b"AAAABBBBIIIIJJJJ");

        // Also exercise bounded overflow flush (> MAX_REORDER_CHUNKS) with missing offset 0 until last.
        let overflow_path = dir.join("overflow.bin");
        let of_file = File::create(&overflow_path).await.unwrap();
        let total_chunks = MAX_REORDER_CHUNKS + 10;
        of_file.set_len((total_chunks * 4) as u64).await.unwrap();
        let mut of_writer = BufWriter::new(of_file);
        let mut of_flusher = OrderedChunkFlusher::new();
        for idx in 1..total_chunks {
            let chunk = format!("{idx:04}").into_bytes();
            of_flusher
                .push_and_flush(&mut of_writer, (idx * 4) as u64, chunk)
                .await
                .unwrap();
        }
        of_flusher
            .push_and_flush(&mut of_writer, 0, b"0000".to_vec())
            .await
            .unwrap();
        of_flusher.finish(&mut of_writer).await.unwrap();
        of_writer.flush().await.unwrap();
        assert_eq!(of_flusher.bytes_written(), (total_chunks * 4) as u64);

        let mut of_got = Vec::new();
        File::open(&overflow_path)
            .await
            .unwrap()
            .read_to_end(&mut of_got)
            .await
            .unwrap();
        for idx in 0..total_chunks {
            let expected = format!("{idx:04}");
            assert_eq!(&of_got[idx * 4..(idx + 1) * 4], expected.as_bytes());
        }
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn flood_cooldown_escalates_pacing_and_caps_at_max() {
        let cd = FloodCooldown::new();
        assert_eq!(cd.pacing_ms.load(Ordering::Relaxed), 0);
        cd.record_flood(Duration::from_millis(50));
        assert_eq!(cd.pacing_ms.load(Ordering::Relaxed), FLOOD_PACING_STEP_MS);
        for _ in 0..20 {
            cd.record_flood(Duration::from_millis(10));
        }
        assert_eq!(cd.pacing_ms.load(Ordering::Relaxed), FLOOD_PACING_MAX_MS);
        let cancel = Arc::new(AtomicBool::new(false));
        assert!(cd.wait_before_rpc(&cancel).await);
    }
}
