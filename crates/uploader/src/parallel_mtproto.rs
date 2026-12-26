//! Multi-connection parallel MTProto big-file uploader (`SaveBigFilePart`).
//!
//! Bypasses `grammers-client`'s single-socket / 4-worker bottleneck on files larger than
//! 10 MiB by opening `N` dedicated `SenderPool` connections (`UPLOAD_CONNECTIONS`, default 4,
//! max 8) sharing the active DC `auth_key`, feeding `512 KiB` parts from a 2 MiB `BufReader`
//! pipeline, and retrying individual failed parts on `FLOOD_WAIT` or transient socket drops
//! instead of restarting multi-GB uploads from byte 0.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grammers_client::media::Uploaded;
use grammers_client::{Client, tl};
use grammers_mtsender::{SenderPool, SenderPoolFatHandle};
use grammers_session::storages::MemorySession;
use grammers_session::{Session, SessionData};
use mltb_core::BotError;
use mltb_security::redact_error;
use mltb_telegram::{flood_wait_delay, parse_flood_wait_secs};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinSet;
use tracing::{debug, warn};

/// Telegram maximum MTProto part payload size (`512 KiB`).
pub const MAX_CHUNK_SIZE: usize = 512 * 1024;

/// Telegram threshold above which `SaveBigFilePart` + `InputFileBig` is required (`10 MiB`).
pub const BIG_FILE_THRESHOLD: u64 = 10 * 1024 * 1024;

/// Default dedicated MTProto TCP connections per big-file upload.
pub const DEFAULT_UPLOAD_CONNECTIONS: usize = 4;

/// Hard upper bound on parallel connections per upload to avoid FloodWait storms.
pub const MAX_UPLOAD_CONNECTIONS: usize = 8;

/// Concurrent `SaveBigFilePart` workers pipelined per TCP connection.
const WORKERS_PER_CONNECTION: usize = 4;

/// `BufReader` capacity ahead of chunking (`2 MiB`).
const FILE_READ_BUF_BYTES: usize = 2 * 1024 * 1024;

const MAX_PART_RETRIES: usize = 4;
const MAX_PART_FLOOD_WAIT_SECS: u64 = 120;

static FILE_ID_SEQ: AtomicU64 = AtomicU64::new(1);

/// Snapshot of DC endpoints & auth keys needed to spin up parallel upload sockets
/// without mutating or subscribing to updates on the primary session.
pub struct UploadPoolConfig {
    pub api_id: i32,
    pub session_data: SessionData,
    pub connections: usize,
}

impl Clone for UploadPoolConfig {
    fn clone(&self) -> Self {
        Self {
            api_id: self.api_id,
            session_data: clone_session_data(&self.session_data),
            connections: self.connections,
        }
    }
}

impl std::fmt::Debug for UploadPoolConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadPoolConfig")
            .field("api_id", &self.api_id)
            .field("home_dc", &self.session_data.home_dc)
            .field("connections", &self.connections)
            .finish_non_exhaustive()
    }
}

/// Read `UPLOAD_CONNECTIONS` from env (default `4`, clamped to `1..=8`).
/// Setting `UPLOAD_CONNECTIONS=1` disables extra sockets and falls back to `upload_stream`.
#[must_use]
pub fn upload_connections_from_env() -> usize {
    std::env::var("UPLOAD_CONNECTIONS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_UPLOAD_CONNECTIONS)
        .clamp(1, MAX_UPLOAD_CONNECTIONS)
}

/// Extract DC options (including auth keys) from an existing session into [`SessionData`]
/// suitable for spawning isolated upload-only [`SenderPool`] sockets.
///
/// Returns `None` if `home_dc` has no valid 256-byte `auth_key` yet.
pub fn export_upload_session_data<S: Session>(session: &S) -> Option<SessionData> {
    let home_dc = session.home_dc_id().ok()?;
    let mut dc_options = HashMap::new();
    for dc_id in 1..=5 {
        if let Ok(Some(dc)) = session.dc_option(dc_id) {
            dc_options.insert(dc_id, dc);
        }
    }
    let home_has_key = dc_options
        .get(&home_dc)
        .is_some_and(|dc| dc.auth_key.is_some());
    if !home_has_key {
        return None;
    }
    Some(SessionData {
        home_dc,
        dc_options,
        ..SessionData::default()
    })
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

fn clone_session_data(src: &SessionData) -> SessionData {
    SessionData {
        home_dc: src.home_dc,
        dc_options: src.dc_options.clone(),
        ..SessionData::default()
    }
}

/// Return `true` when an upload chunk error warrants automatic per-part backoff & retry.
fn is_retryable_part_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    parse_flood_wait_secs(msg).is_some()
        || lower.contains("os error 10051")
        || lower.contains("unreachable network")
        || lower.contains("senderpoolrunner was dropped")
        || lower.contains("connection reset")
        || lower.contains("connection aborted")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("timed out")
}

async fn sleep_or_cancel(dur: Duration, cancelled: &AtomicBool) -> bool {
    let deadline = tokio::time::Instant::now() + dur;
    let mut poll = tokio::time::interval(Duration::from_millis(200));
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return false;
        }
        if tokio::time::Instant::now() >= deadline {
            return true;
        }
        poll.tick().await;
    }
}

struct PartChunk {
    index: i32,
    bytes: Vec<u8>,
}

/// Reusable warm MTProto `SenderPool` socket pool held open across multi-part batch uploads
/// so split parts avoid repeating TCP + MTProto handshakes between parts.
pub struct PersistentUploadSockets {
    handles: Vec<SenderPoolFatHandle>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    clients: Vec<Client>,
}

impl PersistentUploadSockets {
    /// Open `pool_cfg.connections` (`1..=8`) warm MTProto sockets sharing `pool_cfg.session_data`.
    #[must_use]
    pub fn open(pool_cfg: &UploadPoolConfig) -> Self {
        let conns = pool_cfg.connections.clamp(1, MAX_UPLOAD_CONNECTIONS);
        let mut handles = Vec::with_capacity(conns);
        let mut tasks = Vec::with_capacity(conns);
        let mut clients = Vec::with_capacity(conns);
        for _ in 0..conns {
            let mem = Arc::new(MemorySession::from(clone_session_data(
                &pool_cfg.session_data,
            )));
            let SenderPool {
                runner,
                updates: _updates,
                handle,
            } = SenderPool::new(mem, pool_cfg.api_id);
            clients.push(Client::new(handle.clone()));
            handles.push(handle);
            tasks.push(tokio::spawn(runner.run()));
        }
        Self {
            handles,
            tasks,
            clients,
        }
    }

    /// Borrow the active pooled `Client` handles.
    #[must_use]
    pub fn clients(&self) -> &[Client] {
        &self.clients
    }

    /// Gracefully close all pooled MTProto connections and await their runner tasks.
    pub async fn shutdown(self) {
        shutdown_pools(self.handles, self.tasks).await;
    }
}

/// Upload `path` (`total_bytes > 10 MiB`) across `pool_cfg.connections` dedicated MTProto
/// connections with a 2 MiB `BufReader` read-ahead pipeline and per-part FloodWait/drop retries.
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
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    let sockets = PersistentUploadSockets::open(pool_cfg);
    let res = upload_big_file_with_sockets(
        sockets.clients(),
        path,
        total_bytes,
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
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    if clients.is_empty() {
        return Err(BotError::Upload(
            "no MTProto upload sockets available".into(),
        ));
    }
    let total_parts = compute_total_parts(total_bytes)?;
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
        total_bytes,
        "starting parallel multi-socket SaveBigFilePart upload"
    );

    let file = File::open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot open file: {e}")))?;

    let queue_cap = (total_workers * 2).max(8);
    let (tx, rx) = mpsc::channel::<Result<PartChunk, BotError>>(queue_cap);
    let rx = Arc::new(Mutex::new(rx));

    // Sequential disk reader feeding exact 512 KiB slices directly without extra zero-fill/copies.
    let reader_cancel = Arc::clone(cancelled);
    let reader_handle = tokio::spawn(async move {
        let mut reader = BufReader::with_capacity(FILE_READ_BUF_BYTES, file);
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
                        let _ = tx
                            .send(Err(BotError::Upload(format!("file read failed: {e}"))))
                            .await;
                        return;
                    }
                }
            }
            if chunk_buf.is_empty() {
                break;
            }
            let is_last = chunk_buf.len() < MAX_CHUNK_SIZE;
            let chunk = PartChunk {
                index: part_idx,
                bytes: chunk_buf,
            };
            part_idx = part_idx.saturating_add(1);
            if tx.send(Ok(chunk)).await.is_err() {
                break;
            }
            if is_last {
                break;
            }
        }
    });

    let mut worker_set = JoinSet::new();
    for worker_idx in 0..total_workers {
        let client = clients[worker_idx % conns].clone();
        let rx_shared = Arc::clone(&rx);
        let worker_cancel = Arc::clone(cancelled);
        let counter_ref = Arc::clone(&counter);
        let worker_secrets = secrets.to_vec();
        worker_set.spawn(async move {
            loop {
                if worker_cancel.load(Ordering::Relaxed) {
                    return Err(BotError::Upload("Stopped by User!".into()));
                }
                let next_item = {
                    let mut guard = rx_shared.lock().await;
                    guard.recv().await
                };
                let Some(chunk_res) = next_item else {
                    return Ok(());
                };
                let chunk = chunk_res?;
                let chunk_len = u64::try_from(chunk.bytes.len()).unwrap_or(0);

                let mut attempt = 0usize;
                loop {
                    if worker_cancel.load(Ordering::Relaxed) {
                        return Err(BotError::Upload("Stopped by User!".into()));
                    }
                    let req = tl::functions::upload::SaveBigFilePart {
                        file_id,
                        file_part: chunk.index,
                        file_total_parts: total_parts,
                        bytes: chunk.bytes.clone(),
                    };
                    match client.invoke(&req).await {
                        Ok(true) => {
                            counter_ref.fetch_add(chunk_len, Ordering::Relaxed);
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
                            if attempt >= MAX_PART_RETRIES || !is_retryable_part_error(&clean) {
                                return Err(BotError::Upload(format!(
                                    "MTProto part {} upload failed: {clean}",
                                    chunk.index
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
                                part = chunk.index,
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

    reader_handle.abort();
    let _ = reader_handle.await;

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

async fn shutdown_pools(
    handles: Vec<SenderPoolFatHandle>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
) {
    for h in handles {
        h.quit();
    }
    for t in tasks {
        let _ = t.await;
    }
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

    #[test]
    fn exports_upload_session_data_only_with_auth_key() {
        let empty = MemorySession::default();
        assert!(export_upload_session_data(&empty).is_none());

        let mut data = SessionData {
            home_dc: 5,
            ..SessionData::default()
        };
        let mut key = [0u8; 256];
        key[0] = 7;
        data.dc_options.insert(
            5,
            DcOption {
                id: 5,
                ipv4: "91.108.56.104:443".parse().unwrap(),
                ipv6: "[2001:b28:f23f:f005::a]:443".parse().unwrap(),
                auth_key: Some(key),
            },
        );
        let ready = MemorySession::from(data);
        let exported = export_upload_session_data(&ready).unwrap();
        assert_eq!(exported.home_dc, 5);
        assert_eq!(exported.dc_options.get(&5).unwrap().auth_key, Some(key));
    }

    #[test]
    fn retryable_part_error_classification() {
        assert!(is_retryable_part_error("rpc 420 FLOOD_WAIT_15"));
        assert!(is_retryable_part_error("Connection reset by peer"));
        assert!(is_retryable_part_error("operation timed out"));
        assert!(!is_retryable_part_error("FILE_PARTS_INVALID"));
        assert!(!is_retryable_part_error("AUTH_KEY_UNREGISTERED"));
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
            connections: 6,
        };
        let sockets = PersistentUploadSockets::open(&cfg);
        assert_eq!(sockets.clients().len(), 6);
        sockets.shutdown().await;
    }
}
