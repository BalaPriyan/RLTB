//! Multi-connection parallel MTProto big-file uploader (`SaveBigFilePart`).
//!
//! Bypasses `grammers-client`'s single-socket / 4-worker bottleneck on files larger than
//! 10 MiB by opening `N` dedicated `SenderPool` connections (`UPLOAD_CONNECTIONS`, default `4`,
//! max `12`) sharing the active DC `auth_key`, feeding `512 KiB` parts from a `4 MiB` `BufReader`
//! read-ahead queue (zero-copy move on first send, disk re-read only on retry), and retrying
//! individual failed parts on `FLOOD_WAIT` or transient socket drops instead of restarting from byte 0.

use std::collections::VecDeque;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grammers_client::media::Uploaded;
use grammers_client::{Client, tl};
use grammers_session::{Session, SessionData};
use mltb_core::BotError;
use mltb_security::redact_error;
use mltb_telegram::{
    MtprotoPoolConfig, PersistentMtprotoSockets, export_session_data, flood_wait_delay,
    is_retryable_transfer_error, parse_flood_wait_secs, sleep_or_cancel,
};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, BufReader};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, warn};

/// Telegram maximum MTProto part payload size (`512 KiB`).
pub const MAX_CHUNK_SIZE: usize = 512 * 1024;

/// Telegram threshold above which `SaveBigFilePart` + `InputFileBig` is required (`10 MiB`).
pub const BIG_FILE_THRESHOLD: u64 = 10 * 1024 * 1024;

/// Default dedicated MTProto TCP connections per big-file upload.
pub const DEFAULT_UPLOAD_CONNECTIONS: usize = 4;

/// Hard upper bound on parallel connections per upload to maximize throughput without FloodWait storms.
pub const MAX_UPLOAD_CONNECTIONS: usize = 12;

/// Concurrent `SaveBigFilePart` workers pipelined per TCP connection (`4 * 6 = 24` inflight RPCs at default).
const WORKERS_PER_CONNECTION: usize = 6;

/// `BufReader` capacity ahead of chunking (`4 MiB`).
const FILE_READ_BUF_BYTES: usize = 4 * 1024 * 1024;

const MAX_PART_RETRIES: usize = 4;
const MAX_PART_FLOOD_WAIT_SECS: u64 = 120;

static FILE_ID_SEQ: AtomicU64 = AtomicU64::new(1);

/// Snapshot of DC endpoints & auth keys needed to spin up parallel upload sockets.
pub type UploadPoolConfig = MtprotoPoolConfig;

/// Extract DC options (including auth keys) from an existing session into [`SessionData`]
/// suitable for spawning isolated upload-only `SenderPool` sockets.
pub fn export_upload_session_data<S: Session>(session: &S) -> Option<SessionData> {
    export_session_data(session)
}

/// Compute `SaveBigFilePart` `file_total_parts` (`ceil(total_bytes / 512 KiB)`) cleanly.
pub fn compute_total_parts(total_bytes: u64) -> Result<i32, BotError> {
    if total_bytes == 0 {
        return Err(BotError::Upload("cannot upload empty big file".into()));
    }
    let chunk = u64::try_from(MAX_CHUNK_SIZE).unwrap_or(524_288);
    let parts_u64 = total_bytes.div_ceil(chunk);
    i32::try_from(parts_u64)
        .map_err(|_| BotError::Upload("file part count exceeds MTProto i32 limit".into()))
}

fn generate_file_id() -> i64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    let seq = FILE_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut z = nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let signed = (z & i64::MAX as u64) as i64;
    if signed == 0 { 1 } else { signed }
}

struct PartChunk {
    index: i32,
    len: usize,
    bytes: Vec<u8>,
}

/// Bounded semaphore-paced MPMC queue backed by a tiny non-async `std::sync::Mutex<VecDeque>`.
/// Eliminates `tokio::sync::Mutex` contention across high-concurrency upload workers.
struct BoundedChunkQueue {
    buf: std::sync::Mutex<VecDeque<Result<PartChunk, BotError>>>,
    closed: AtomicBool,
    space: Semaphore,
    data: Semaphore,
}

impl BoundedChunkQueue {
    fn new(capacity: usize) -> Self {
        Self {
            buf: std::sync::Mutex::new(VecDeque::with_capacity(capacity)),
            closed: AtomicBool::new(false),
            space: Semaphore::new(capacity),
            data: Semaphore::new(0),
        }
    }

    async fn push(&self, item: Result<PartChunk, BotError>) -> bool {
        let Ok(permit) = self.space.acquire().await else {
            return false;
        };
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        permit.forget();
        if let Ok(mut guard) = self.buf.lock() {
            guard.push_back(item);
        }
        self.data.add_permits(1);
        true
    }

    async fn pop(&self) -> Option<Result<PartChunk, BotError>> {
        loop {
            let Ok(permit) = self.data.acquire().await else {
                return None;
            };
            permit.forget();
            let item = self.buf.lock().ok().and_then(|mut g| g.pop_front());
            if let Some(chunk) = item {
                self.space.add_permits(1);
                return Some(chunk);
            }
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
        }
    }

    fn close(&self, total_workers: usize) {
        self.closed.store(true, Ordering::Release);
        self.space.close();
        self.data.add_permits(total_workers + 4);
    }
}

/// Reusable warm MTProto `SenderPool` socket pool held open across multi-part batch uploads
/// so split parts avoid repeating TCP + MTProto handshakes between parts.
pub struct PersistentUploadSockets(PersistentMtprotoSockets);

impl PersistentUploadSockets {
    /// Open `pool_cfg.connections` (`1..=12`) warm MTProto sockets sharing `pool_cfg.session_data`.
    #[must_use]
    pub fn open(pool_cfg: &UploadPoolConfig) -> Self {
        Self(PersistentMtprotoSockets::open_with_max(
            pool_cfg,
            MAX_UPLOAD_CONNECTIONS,
        ))
    }

    /// Borrow the active pooled `Client` handles.
    #[must_use]
    pub fn clients(&self) -> &[Client] {
        self.0.clients()
    }

    /// Gracefully close all pooled MTProto connections and await their runner tasks.
    pub async fn shutdown(self) {
        self.0.shutdown().await;
    }
}

/// Read exact `[base_offset + index * 512 KiB .. +len]` bytes from `path` only when a rare chunk retry happens.
async fn read_part_from_disk(
    path: &Path,
    base_offset: u64,
    part_index: i32,
    len: usize,
) -> Result<Vec<u8>, BotError> {
    let part_off = u64::try_from(part_index)
        .unwrap_or(0)
        .saturating_mul(u64::try_from(MAX_CHUNK_SIZE).unwrap_or(524_288));
    let offset = base_offset.saturating_add(part_off);
    let mut file = File::open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot reopen file for part retry: {e}")))?;
    file.seek(SeekFrom::Start(offset))
        .await
        .map_err(|e| BotError::Upload(format!("cannot seek file for part retry: {e}")))?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf)
        .await
        .map_err(|e| BotError::Upload(format!("part retry disk read failed: {e}")))?;
    Ok(buf)
}

/// Upload `path` (`total_bytes > 10 MiB`) across `pool_cfg.connections` dedicated MTProto
/// connections with a `4 MiB` `BufReader` read-ahead pipeline and per-part FloodWait/drop retries.
#[allow(clippy::too_many_arguments)]
pub async fn upload_big_file_parallel(
    pool_cfg: &UploadPoolConfig,
    path: &Path,
    total_bytes: u64,
    file_name: &str,
    counter: Arc<AtomicU64>,
    cancelled: &Arc<AtomicBool>,
    secrets: &[String],
) -> Result<Uploaded, BotError> {
    upload_big_file_slice_parallel(
        pool_cfg,
        path,
        0,
        total_bytes,
        file_name,
        counter,
        cancelled,
        secrets,
    )
    .await
}

/// Upload a byte slice `[base_offset .. base_offset + slice_len]` of `path` across parallel
/// MTProto connections without creating a temporary split copy on disk.
#[allow(clippy::too_many_arguments)]
pub async fn upload_big_file_slice_parallel(
    pool_cfg: &UploadPoolConfig,
    path: &Path,
    base_offset: u64,
    slice_len: u64,
    file_name: &str,
    counter: Arc<AtomicU64>,
    cancelled: &Arc<AtomicBool>,
    secrets: &[String],
) -> Result<Uploaded, BotError> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    let sockets = PersistentUploadSockets::open(pool_cfg);
    let res = upload_big_file_slice_with_sockets(
        sockets.clients(),
        path,
        base_offset,
        slice_len,
        file_name,
        counter,
        cancelled,
        secrets,
    )
    .await;
    sockets.shutdown().await;
    res
}

/// Upload `path` (`total_bytes > 10 MiB`) reusing already-open warm `clients` MTProto sockets.
#[allow(clippy::too_many_arguments)]
pub async fn upload_big_file_with_sockets(
    clients: &[Client],
    path: &Path,
    total_bytes: u64,
    file_name: &str,
    counter: Arc<AtomicU64>,
    cancelled: &Arc<AtomicBool>,
    secrets: &[String],
) -> Result<Uploaded, BotError> {
    upload_big_file_slice_with_sockets(
        clients,
        path,
        0,
        total_bytes,
        file_name,
        counter,
        cancelled,
        secrets,
    )
    .await
}

/// Upload a byte slice `[base_offset .. base_offset + slice_len]` of `path` reusing already-open
/// warm `clients` MTProto sockets (zero-copy virtual split).
#[allow(clippy::too_many_arguments)]
pub async fn upload_big_file_slice_with_sockets(
    clients: &[Client],
    path: &Path,
    base_offset: u64,
    slice_len: u64,
    file_name: &str,
    counter: Arc<AtomicU64>,
    cancelled: &Arc<AtomicBool>,
    secrets: &[String],
) -> Result<Uploaded, BotError> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    if clients.is_empty() {
        return Err(BotError::Upload(
            "no MTProto upload sockets available".into(),
        ));
    }
    let total_parts = compute_total_parts(slice_len)?;
    let conns = clients.len();
    let total_workers = conns * WORKERS_PER_CONNECTION;
    let file_id = generate_file_id();
    let safe_name = if file_name.is_empty() {
        "media.bin".to_owned()
    } else {
        file_name.to_owned()
    };

    debug!(
        file_id,
        conns,
        workers = total_workers,
        total_parts,
        base_offset,
        slice_len,
        "starting high-throughput multi-socket SaveBigFilePart upload"
    );

    let mut file = File::open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot open file: {e}")))?;
    if base_offset > 0 {
        file.seek(SeekFrom::Start(base_offset))
            .await
            .map_err(|e| BotError::Upload(format!("cannot seek file slice: {e}")))?;
    }

    let queue_cap = (total_workers * 2).max(16);
    let queue = Arc::new(BoundedChunkQueue::new(queue_cap));

    // Sequential disk reader feeding exact 512 KiB slices directly without extra zero-fill/copies.
    // Spawned inside a `JoinSet` so external future `.abort()` drops the reader immediately too.
    let reader_cancel = Arc::clone(cancelled);
    let reader_queue = Arc::clone(&queue);
    let mut reader_set = JoinSet::new();
    reader_set.spawn(async move {
        let mut reader = BufReader::with_capacity(FILE_READ_BUF_BYTES, file.take(slice_len));
        let mut part_idx: i32 = 0;
        loop {
            if reader_cancel.load(Ordering::Relaxed) {
                break;
            }
            let mut chunk_buf = Vec::with_capacity(MAX_CHUNK_SIZE);
            while chunk_buf.len() < MAX_CHUNK_SIZE {
                match reader.read_buf(&mut chunk_buf).await {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) => {
                        let _ = reader_queue
                            .push(Err(BotError::Upload(format!("file read failed: {e}"))))
                            .await;
                        reader_queue.close(total_workers);
                        return;
                    }
                }
            }
            if chunk_buf.is_empty() {
                break;
            }
            let is_last = chunk_buf.len() < MAX_CHUNK_SIZE;
            let len = chunk_buf.len();
            let chunk = PartChunk {
                index: part_idx,
                len,
                bytes: chunk_buf,
            };
            part_idx = part_idx.saturating_add(1);
            if !reader_queue.push(Ok(chunk)).await {
                break;
            }
            if is_last {
                break;
            }
        }
        reader_queue.close(total_workers);
    });

    let path_shared: Arc<PathBuf> = Arc::new(path.to_path_buf());
    let mut worker_set = JoinSet::new();
    for worker_idx in 0..total_workers {
        let client = clients[worker_idx % conns].clone();
        let worker_queue = Arc::clone(&queue);
        let worker_cancel = Arc::clone(cancelled);
        let counter_ref = Arc::clone(&counter);
        let worker_secrets = secrets.to_vec();
        let worker_path = Arc::clone(&path_shared);
        worker_set.spawn(async move {
            loop {
                if worker_cancel.load(Ordering::Relaxed) {
                    return Err(BotError::Upload("Stopped by User!".into()));
                }
                let Some(chunk_res) = worker_queue.pop().await else {
                    return Ok(());
                };
                let chunk = chunk_res?;
                let part_index = chunk.index;
                let part_len = chunk.len;
                let chunk_len_u64 = u64::try_from(part_len).unwrap_or(0);
                // Move initial 512 KiB buffer zero-copy; only re-read from disk on rare retries.
                let mut payload_opt = Some(chunk.bytes);

                let mut attempt = 0usize;
                loop {
                    if worker_cancel.load(Ordering::Relaxed) {
                        return Err(BotError::Upload("Stopped by User!".into()));
                    }
                    let bytes = match payload_opt.take() {
                        Some(b) => b,
                        None => {
                            read_part_from_disk(&worker_path, base_offset, part_index, part_len)
                                .await?
                        }
                    };
                    let req = tl::functions::upload::SaveBigFilePart {
                        file_id,
                        file_part: part_index,
                        file_total_parts: total_parts,
                        bytes,
                    };
                    match client.invoke(&req).await {
                        Ok(true) => {
                            counter_ref.fetch_add(chunk_len_u64, Ordering::Relaxed);
                            break;
                        }
                        Ok(false) => {
                            if attempt >= MAX_PART_RETRIES {
                                return Err(BotError::Upload(
                                    "server rejected uploaded big-file part".into(),
                                ));
                            }
                            attempt += 1;
                            if !sleep_or_cancel(Duration::from_secs(1), &worker_cancel).await {
                                return Err(BotError::Upload("Stopped by User!".into()));
                            }
                        }
                        Err(err) => {
                            let clean = redact_error(&err, &worker_secrets);
                            if attempt >= MAX_PART_RETRIES || !is_retryable_transfer_error(&clean) {
                                return Err(BotError::Upload(format!(
                                    "MTProto part {part_index} upload failed: {clean}"
                                )));
                            }
                            let delay = if let Some(wait_secs) = parse_flood_wait_secs(&clean)
                                && wait_secs <= MAX_PART_FLOOD_WAIT_SECS
                            {
                                flood_wait_delay(wait_secs)
                            } else {
                                Duration::from_secs(u64::try_from(attempt + 1).unwrap_or(1) * 2)
                            };
                            attempt += 1;
                            warn!(
                                part = part_index,
                                attempt,
                                delay_secs = delay.as_secs(),
                                error = %clean,
                                "part upload failed transiently; retrying single part"
                            );
                            if !sleep_or_cancel(delay, &worker_cancel).await {
                                return Err(BotError::Upload("Stopped by User!".into()));
                            }
                        }
                    }
                }
            }
        });
    }

    let mut worker_err: Option<BotError> = None;
    while let Some(res) = worker_set.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                worker_err = Some(e);
                worker_set.abort_all();
                break;
            }
            Err(join_err) => {
                worker_err = Some(BotError::Upload(format!(
                    "upload worker failed: {join_err}"
                )));
                worker_set.abort_all();
                break;
            }
        }
    }

    queue.close(total_workers);
    reader_set.shutdown().await;

    if let Some(err) = worker_err {
        return Err(err);
    }
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }

    Ok(Uploaded {
        raw: tl::types::InputFileBig {
            id: file_id,
            parts: total_parts,
            name: safe_name,
        }
        .into(),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use grammers_session::types::DcOption;

    use super::*;

    #[test]
    fn computes_exact_part_counts_up_to_4gb() {
        assert!(compute_total_parts(0).is_err());
        assert_eq!(compute_total_parts(1).unwrap(), 1);
        assert_eq!(compute_total_parts(512 * 1024).unwrap(), 1);
        assert_eq!(compute_total_parts(512 * 1024 + 1).unwrap(), 2);
        // 2000 MiB = 4000 parts, 4000 MiB = 8000 parts.
        assert_eq!(compute_total_parts(2_097_152_000).unwrap(), 4000);
        assert_eq!(compute_total_parts(4_194_304_000).unwrap(), 8000);
    }

    #[tokio::test]
    async fn bounded_chunk_queue_preserves_order_and_closes_cleanly() {
        let q = Arc::new(BoundedChunkQueue::new(4));
        assert!(
            q.push(Ok(PartChunk {
                index: 0,
                len: 3,
                bytes: vec![1, 2, 3],
            }))
            .await
        );
        assert!(
            q.push(Ok(PartChunk {
                index: 1,
                len: 2,
                bytes: vec![4, 5],
            }))
            .await
        );
        q.close(2);

        let a = q.pop().await.unwrap().unwrap();
        let b = q.pop().await.unwrap().unwrap();
        assert_eq!((a.index, a.bytes), (0, vec![1, 2, 3]));
        assert_eq!((b.index, b.bytes), (1, vec![4, 5]));
        assert!(q.pop().await.is_none());
    }

    #[tokio::test]
    async fn persistent_upload_sockets_open_expected_count_and_shutdown() {
        let mut data = SessionData {
            home_dc: 5,
            ..SessionData::default()
        };
        data.dc_options.insert(
            5,
            DcOption {
                id: 5,
                ipv4: "127.0.0.1:443".parse().unwrap(),
                ipv6: "[::1]:443".parse().unwrap(),
                auth_key: Some([1u8; 256]),
            },
        );
        let cfg = UploadPoolConfig {
            api_id: 12345,
            session_data: data,
            connections: 10,
        };
        let sockets = PersistentUploadSockets::open(&cfg);
        assert_eq!(sockets.clients().len(), 10);
        sockets.shutdown().await;
    }
}
