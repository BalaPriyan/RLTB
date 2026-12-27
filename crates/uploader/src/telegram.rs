//! Streaming Telegram MTProto file uploader with atomic byte progress tracking
//! and cooperative cancellation.

use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_client::media::Attribute;
use grammers_client::message::InputMessage;
use grammers_session::types::PeerRef;
use mltb_core::BotError;
use mltb_security::redact_error;
use mltb_telegram::{flood_wait_delay, parse_flood_wait_secs};
use tokio::fs::File;
use tokio::io::{AsyncRead, ReadBuf};

use crate::parallel_mtproto::{
    BIG_FILE_THRESHOLD, UploadPoolConfig, upload_big_file_slice_parallel,
    upload_big_file_slice_with_sockets,
};

/// Snapshot emitted during file upload.
#[derive(Debug, Clone, Copy)]
pub struct UploadProgress {
    pub uploaded: u64,
    pub total: u64,
    pub speed_bps: f64,
    pub eta_secs: Option<f64>,
    pub elapsed: Duration,
}

/// `AsyncRead` wrapper that counts bytes read atomically with zero extra copies.
pub struct ProgressReader<R> {
    inner: R,
    counter: Arc<AtomicU64>,
}

impl<R> ProgressReader<R> {
    /// Wrap `inner` and record transferred bytes into `counter`.
    pub fn new(inner: R, counter: Arc<AtomicU64>) -> Self {
        Self { inner, counter }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for ProgressReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let delta = buf.filled().len().saturating_sub(before);
            if delta > 0 {
                self.counter.fetch_add(delta as u64, Ordering::Relaxed);
            }
        }
        poll
    }
}

/// Target Telegram upload media representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadKind {
    Photo,
    Video,
    File,
}

fn is_image(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "jpg" | "jpeg" | "png" | "webp" | "bmp"
            )
        })
}

fn is_streamable_video(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mp4" | "mkv" | "webm" | "mov" | "m4v" | "avi" | "flv" | "3gp"
            )
        })
}

fn choose_upload_kind(path: &Path, as_document: bool) -> UploadKind {
    if as_document {
        UploadKind::File
    } else if is_image(path) {
        UploadKind::Photo
    } else if is_streamable_video(path) {
        UploadKind::Video
    } else {
        UploadKind::File
    }
}

fn video_mime_type(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("mp4" | "m4v") => "video/mp4",
        Some("mkv") => "video/x-matroska",
        Some("webm") => "video/webm",
        Some("mov") => "video/quicktime",
        Some("avi") => "video/x-msvideo",
        Some("flv") => "video/x-flv",
        Some("3gp") => "video/3gpp",
        _ => "video/mp4",
    }
}

/// Maximum custom thumbnail file size accepted for embedding (5 MiB).
const MAX_THUMBNAIL_BYTES: u64 = 5 * 1024 * 1024;

static FFPROBE_MISSING_LOGGED: std::sync::Once = std::sync::Once::new();

/// Best-effort video metadata probe via `ffprobe`; falls back to `(0s, 0, 0)` if unavailable.
async fn probe_video_meta(path: &Path) -> (Duration, i32, i32) {
    let mut cmd = tokio::process::Command::new("ffprobe");
    cmd.args([
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=width,height,duration",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1",
    ])
    .arg(path)
    .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(10), cmd.output()).await;
    let Ok(Ok(out)) = output else {
        FFPROBE_MISSING_LOGGED.call_once(|| {
            tracing::info!(
                "ffprobe unavailable; video uploads will use default metadata (0s, 0x0)"
            );
        });
        return (Duration::ZERO, 0, 0);
    };
    if !out.status.success() {
        return (Duration::ZERO, 0, 0);
    }
    parse_ffprobe_kv(&String::from_utf8_lossy(&out.stdout))
}

async fn upload_thumbnail_best_effort(
    client: &Client,
    thumb_path: Option<&Path>,
    secrets: &[String],
) -> Option<grammers_client::media::Uploaded> {
    let path = thumb_path?;
    let meta = tokio::fs::metadata(path).await.ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_THUMBNAIL_BYTES {
        return None;
    }
    let bytes = tokio::fs::read(path).await.ok()?;
    let fname = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "thumb.jpg".to_owned());
    let mut cursor = std::io::Cursor::new(&bytes);
    match client.upload_stream(&mut cursor, bytes.len(), fname).await {
        Ok(u) => Some(u),
        Err(e) => {
            tracing::warn!(
                error = %redact_error(&e, secrets),
                "failed to upload custom thumbnail; continuing without it"
            );
            None
        }
    }
}

fn parse_ffprobe_kv(text: &str) -> (Duration, i32, i32) {
    let mut w = 0i32;
    let mut h = 0i32;
    let mut dur_secs = 0.0f64;
    for line in text.lines() {
        let Some((k, v)) = line.trim().split_once('=') else {
            continue;
        };
        let val = v.trim();
        match k.trim() {
            "width" if w == 0 => w = val.parse::<i32>().unwrap_or(0).max(0),
            "height" if h == 0 => h = val.parse::<i32>().unwrap_or(0).max(0),
            "duration" if dur_secs <= 0.0 => {
                if let Ok(d) = val.parse::<f64>()
                    && d.is_finite()
                    && d > 0.0
                {
                    dur_secs = d;
                }
            }
            _ => {}
        }
    }
    (Duration::from_secs_f64(dur_secs), w, h)
}

async fn wait_cancelled(cancelled: Arc<AtomicBool>) {
    let mut poll = tokio::time::interval(Duration::from_millis(200));
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return;
        }
        poll.tick().await;
    }
}

/// Return `true` when Telegram rejects a DM send because the user has not started
/// or has blocked the bot.
#[must_use]
pub fn is_dm_unreachable_error(err: &str) -> bool {
    let upper = err.to_ascii_uppercase();
    upper.contains("USER_IS_BLOCKED")
        || upper.contains("PEER_ID_INVALID")
        || upper.contains("INPUT_USER_DEACTIVATED")
        || upper.contains("YOU_BLOCKED_USER")
        || upper.contains("USER_PRIVACY_RESTRICTED")
}

/// Maximum FloodWait seconds an upload operation will automatically sleep through.
const MAX_UPLOAD_FLOOD_WAIT_SECS: u64 = 120;

/// Maximum automatic retries for transient MTProto / FloodWait failures per RPC or upload attempt.
const MAX_UPLOAD_RPC_RETRIES: usize = 3;

/// Return `true` when an MTProto error string represents a recoverable socket/pool drop.
#[must_use]
pub fn is_transient_upload_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("os error 10051")
        || lower.contains("unreachable network")
        || lower.contains("senderpoolrunner was dropped")
        || lower.contains("connection reset")
        || lower.contains("connection aborted")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("timed out")
}

/// Sleep cooperatively for `dur`, returning `false` immediately if `cancelled` flips.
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

/// Execute an MTProto call, automatically retrying on `FLOOD_WAIT` and transient socket errors
/// unless `cancelled` is set or the error is permanent.
async fn retry_upload_rpc<T, E, F, Fut>(
    cancelled: &AtomicBool,
    secrets: &[String],
    mut op: F,
) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let mut attempt = 0usize;
    loop {
        match op().await {
            Ok(v) => return Ok(v),
            Err(err) => {
                if cancelled.load(Ordering::Relaxed) || attempt >= MAX_UPLOAD_RPC_RETRIES {
                    return Err(err);
                }
                let clean = redact_error(&err, secrets);
                let delay = if let Some(wait_secs) = parse_flood_wait_secs(&clean)
                    && wait_secs <= MAX_UPLOAD_FLOOD_WAIT_SECS
                {
                    flood_wait_delay(wait_secs)
                } else if is_transient_upload_error(&clean) {
                    Duration::from_secs(2 * u64::try_from(attempt + 1).unwrap_or(1))
                } else {
                    return Err(err);
                };
                attempt += 1;
                tracing::warn!(
                    attempt,
                    delay_secs = delay.as_secs(),
                    error = %clean,
                    "recoverable MTProto upload/send error; retrying after backoff"
                );
                if !sleep_or_cancel(delay, cancelled).await {
                    return Err(err);
                }
            }
        }
    }
}

/// Stream `path` onto Telegram using warm sockets or `upload_big_file_parallel` when
/// `total_u64 > 10 MiB` and `conns > 1`, or fallback to `client.upload_stream` with retry on
/// transient MTProto/FloodWait errors.
#[allow(clippy::too_many_arguments)]
async fn upload_path_with_pool(
    client: &Client,
    pool: Option<&UploadPoolConfig>,
    warm_sockets: Option<&[Client]>,
    path: &Path,
    slice_offset: u64,
    total_u64: u64,
    total_usize: usize,
    file_name: &str,
    counter: Arc<AtomicU64>,
    cancelled: &Arc<AtomicBool>,
    secrets: &[String],
) -> Result<grammers_client::media::Uploaded, BotError> {
    if total_u64 > BIG_FILE_THRESHOLD {
        if let Some(clients) = warm_sockets
            && clients.len() > 1
        {
            return upload_big_file_slice_with_sockets(
                clients,
                path,
                slice_offset,
                total_u64,
                file_name,
                counter,
                cancelled,
                secrets,
            )
            .await;
        }
        if let Some(pool_cfg) = pool
            && pool_cfg.connections > 1
        {
            return upload_big_file_slice_parallel(
                pool_cfg,
                path,
                slice_offset,
                total_u64,
                file_name,
                counter,
                cancelled,
                secrets,
            )
            .await;
        }
    }

    let mut upload_attempt = 0usize;
    loop {
        counter.store(0, Ordering::Relaxed);
        let mut file = File::open(path)
            .await
            .map_err(|e| BotError::Upload(format!("cannot open file: {e}")))?;
        if slice_offset > 0 {
            use tokio::io::AsyncSeekExt;
            file.seek(std::io::SeekFrom::Start(slice_offset))
                .await
                .map_err(|e| BotError::Upload(format!("cannot seek file slice: {e}")))?;
        }
        use tokio::io::AsyncReadExt;
        let mut reader = ProgressReader::new(file.take(total_u64), Arc::clone(&counter));
        let attempt_res = tokio::select! {
            res = client.upload_stream(&mut reader, total_usize, file_name.to_owned()) => {
                res.map_err(|e| {
                    BotError::Upload(format!(
                        "MTProto upload failed: {}",
                        redact_error(&e, secrets)
                    ))
                })
            }
            () = wait_cancelled(Arc::clone(cancelled)) => {
                Err(BotError::Upload("Stopped by User!".into()))
            }
        };
        match attempt_res {
            Ok(u) => return Ok(u),
            Err(err) => {
                if cancelled.load(Ordering::Relaxed) || upload_attempt >= MAX_UPLOAD_RPC_RETRIES {
                    return Err(err);
                }
                let err_s = err.to_string();
                let delay = if let Some(wait_secs) = parse_flood_wait_secs(&err_s)
                    && wait_secs <= MAX_UPLOAD_FLOOD_WAIT_SECS
                {
                    flood_wait_delay(wait_secs)
                } else if is_transient_upload_error(&err_s) {
                    Duration::from_secs(2 * u64::try_from(upload_attempt + 1).unwrap_or(1))
                } else {
                    return Err(err);
                };
                upload_attempt += 1;
                tracing::warn!(
                    attempt = upload_attempt,
                    delay_secs = delay.as_secs(),
                    error = %err_s,
                    "recoverable upload_stream failure; retrying"
                );
                if !sleep_or_cancel(delay, cancelled).await {
                    return Err(BotError::Upload("Stopped by User!".into()));
                }
            }
        }
    }
}

/// Configuration for hybrid bot + Premium user-session MTProto uploads (`<= 4000 MiB`).
///
/// Files fitting within `bot_max_bytes` (`2000 MiB`) always upload via `bot`. Larger files
/// upload via `user` into `user_dump_peer` (`LEECH_DUMP_CHAT`), and `bot` fetches those messages
/// by ID to copy server-side media handles (`copy_media`) to the user's DM without re-uploading.
#[derive(Clone)]
pub struct HybridUploadContext {
    pub bot: Client,
    pub user: Option<Client>,
    pub bot_pool: Option<UploadPoolConfig>,
    pub user_pool: Option<UploadPoolConfig>,
    pub bot_sockets: Option<Arc<Vec<Client>>>,
    pub user_sockets: Option<Arc<Vec<Client>>>,
    pub user_dump_peer: Option<PeerRef>,
    pub bot_dump_peer: Option<PeerRef>,
    pub user_is_premium: bool,
    pub bot_max_bytes: u64,
}

/// Return `true` when `file_bytes` exceeds the bot limit and a Premium user session + shared
/// `LEECH_DUMP_CHAT` peer are ready on both accounts.
#[must_use]
pub fn should_use_user_client(
    file_bytes: u64,
    bot_max_bytes: u64,
    user_is_premium: bool,
    has_user_client: bool,
    has_user_dump_peer: bool,
    has_bot_dump_peer: bool,
) -> bool {
    file_bytes > bot_max_bytes
        && user_is_premium
        && has_user_client
        && has_user_dump_peer
        && has_bot_dump_peer
}

impl HybridUploadContext {
    fn select_user_route(&self, max_item_bytes: u64) -> Option<(&Client, PeerRef, PeerRef)> {
        let user = self.user.as_ref()?;
        let user_dump = self.user_dump_peer?;
        let bot_dump = self.bot_dump_peer?;
        if should_use_user_client(
            max_item_bytes,
            self.bot_max_bytes,
            self.user_is_premium,
            true,
            true,
            true,
        ) {
            Some((user, user_dump, bot_dump))
        } else {
            None
        }
    }
}

async fn fetch_reusable_media_by_ids(
    bot: &Client,
    bot_dump_peer: PeerRef,
    msg_ids: &[i32],
    secrets: &[String],
) -> Result<Vec<Option<grammers_client::media::Media>>, BotError> {
    let mut last_err: Option<BotError> = None;
    for attempt in 0u64..3 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(350 * attempt)).await;
        }
        match bot.get_messages_by_id(bot_dump_peer, msg_ids).await {
            Ok(msgs) => {
                let medias: Vec<Option<grammers_client::media::Media>> = msgs
                    .into_iter()
                    .map(|opt| opt.and_then(|m| m.media()))
                    .collect();
                if medias.iter().any(Option::is_some) || attempt == 2 {
                    return Ok(medias);
                }
            }
            Err(e) => {
                last_err = Some(BotError::Upload(format!(
                    "failed to fetch user-uploaded media from dump chat: {}",
                    redact_error(&e, secrets)
                )));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| {
        BotError::Upload("bot could not read user-uploaded message from dump chat".into())
    }))
}

async fn build_single_input_message(
    client: &Client,
    uploaded: grammers_client::media::Uploaded,
    path: &Path,
    caption: &str,
    as_document: bool,
    thumbnail_path: Option<&Path>,
    secrets: &[String],
) -> InputMessage {
    let upload_kind = choose_upload_kind(path, as_document);
    let thumb = if matches!(upload_kind, UploadKind::Video | UploadKind::File) {
        upload_thumbnail_best_effort(client, thumbnail_path, secrets).await
    } else {
        None
    };
    let msg = InputMessage::new().text(caption).link_preview(false);
    match upload_kind {
        UploadKind::Photo => msg.photo(uploaded),
        UploadKind::Video => {
            let (duration, w, h) = probe_video_meta(path).await;
            let mut m = msg
                .mime_type(video_mime_type(path))
                .document(uploaded)
                .attribute(Attribute::Video {
                    round_message: false,
                    supports_streaming: true,
                    duration,
                    w,
                    h,
                });
            if let Some(t) = thumb {
                m = m.thumbnail(t);
            }
            m
        }
        UploadKind::File => {
            let mut m = msg.file(uploaded);
            if let Some(t) = thumb {
                m = m.thumbnail(t);
            }
            m
        }
    }
}

async fn copy_single_media_to_peers(
    bot: &Client,
    media: Option<&grammers_client::media::Media>,
    copy_peers: &[PeerRef],
    caption: &str,
    cancelled: &AtomicBool,
    secrets: &[String],
) -> Vec<Result<(), BotError>> {
    let mut copy_results = Vec::with_capacity(copy_peers.len());
    for &target in copy_peers {
        let Some(m) = media else {
            copy_results.push(Err(BotError::Upload(
                "sent message contained no reusable media handle".into(),
            )));
            continue;
        };
        let res = retry_upload_rpc(cancelled, secrets, || {
            let copy_msg = InputMessage::new()
                .text(caption)
                .link_preview(false)
                .copy_media(m);
            bot.send_message(target, copy_msg)
        })
        .await;
        match res {
            Ok(_) => copy_results.push(Ok(())),
            Err(e) => copy_results.push(Err(BotError::Upload(format!(
                "failed to copy media to target chat: {}",
                redact_error(&e, secrets)
            )))),
        }
    }
    copy_results
}

/// Optional per-upload overrides.
#[derive(Debug, Clone, Default)]
pub struct UploadOptions {
    /// Always upload videos as generic documents (`msg.file`) when `true`.
    pub as_document: bool,
    /// Optional filename sent to Telegram instead of `path`'s basename.
    pub file_name: Option<String>,
    /// Optional fail-fast max single-file byte limit checked before opening/uploading.
    pub max_file_bytes: Option<u64>,
    /// Optional local image path attached as Telegram thumbnail for videos/documents.
    pub thumbnail_path: Option<std::path::PathBuf>,
    /// Starting byte offset inside `path` for zero-copy virtual splitting (`0` = start).
    pub slice_offset: u64,
    /// Optional byte length inside `path` for zero-copy virtual splitting (`None` = whole file).
    pub slice_len: Option<u64>,
}

/// Upload `path` to `peer` using `grammers` MTProto streaming with periodic progress
/// callbacks and immediate cancellation when `cancelled` flips to `true`.
#[allow(clippy::too_many_arguments)]
pub async fn upload_file_with_progress<F, Fut>(
    client: &Client,
    peer: PeerRef,
    path: &Path,
    caption: &str,
    options: UploadOptions,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<u64, BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let (bytes, _) = upload_file_to_targets(
        client,
        peer,
        &[],
        path,
        caption,
        options,
        cancelled,
        secrets,
        on_progress,
    )
    .await?;
    Ok(bytes)
}

/// Upload `path` **once** to `primary_peer`, then copy the sent Telegram media
/// (zero re-upload) to each peer in `copy_peers`.
///
/// Returns `(bytes_uploaded, per_copy_peer_results)`.
#[allow(clippy::too_many_arguments)]
pub async fn upload_file_to_targets<F, Fut>(
    client: &Client,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    path: &Path,
    caption: &str,
    options: UploadOptions,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let (bytes, _, results) = upload_file_to_targets_with_id(
        client,
        primary_peer,
        copy_peers,
        path,
        caption,
        options,
        cancelled,
        secrets,
        on_progress,
    )
    .await?;
    Ok((bytes, results))
}

/// Same as [`upload_file_to_targets_with_id`], automatically routing files above `bot_max_bytes`
/// through `hybrid.user` into `LEECH_DUMP_CHAT` and having `hybrid.bot` copy them to `copy_peers`.
#[allow(clippy::too_many_arguments)]
pub async fn upload_file_hybrid_with_id<F, Fut>(
    hybrid: &HybridUploadContext,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    path: &Path,
    caption: &str,
    options: UploadOptions,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file: {e}")))?;
    let total_u64 = options
        .slice_len
        .unwrap_or_else(|| meta.len().saturating_sub(options.slice_offset));
    let Some((user_client, user_dump_peer, bot_dump_peer)) = hybrid.select_user_route(total_u64)
    else {
        return upload_file_internal(
            &hybrid.bot,
            hybrid.bot_pool.as_ref(),
            hybrid.bot_sockets.as_deref().map(Vec::as_slice),
            primary_peer,
            copy_peers,
            path,
            caption,
            options,
            cancelled,
            secrets,
            on_progress,
        )
        .await;
    };

    // Pass only primary user dump target to upload helper; bot handles copies to user DM below.
    let as_doc = options.as_document;
    let thumb_path = options.thumbnail_path.clone();
    let cancel_copy = Arc::clone(&cancelled);
    let (uploaded_bytes, dump_msg_id, _) = upload_file_internal(
        user_client,
        hybrid.user_pool.as_ref(),
        hybrid.user_sockets.as_deref().map(Vec::as_slice),
        user_dump_peer,
        &[],
        path,
        caption,
        UploadOptions {
            as_document: as_doc,
            file_name: options.file_name,
            max_file_bytes: options.max_file_bytes,
            thumbnail_path: thumb_path,
            slice_offset: options.slice_offset,
            slice_len: options.slice_len,
        },
        cancelled,
        Arc::clone(&secrets),
        on_progress,
    )
    .await?;

    let copy_results = copy_hybrid_dump_single(
        &hybrid.bot,
        bot_dump_peer,
        dump_msg_id,
        copy_peers,
        caption,
        &cancel_copy,
        &secrets,
    )
    .await;

    Ok((uploaded_bytes, dump_msg_id, copy_results))
}

/// Uploaded big/small file payload awaiting sequential `send_message` + `copy_media` finalization.
/// Used by multi-part pipelining to upload part `k+1` concurrently while honoring strict `k, k+1` send order.
pub struct PreparedHybridUpload {
    uploaded: grammers_client::media::Uploaded,
    size_bytes: u64,
    use_user: bool,
    path: std::path::PathBuf,
    caption: String,
    as_document: bool,
    thumbnail_path: Option<std::path::PathBuf>,
}

/// Upload a single file's raw bytes onto Telegram MTProto (reusing `hybrid`'s warm socket pools),
/// updating `counter` for caller-aggregated progress without sending the Telegram message yet.
#[allow(clippy::too_many_arguments)]
pub async fn upload_hybrid_part_bytes(
    hybrid: &HybridUploadContext,
    path: &Path,
    caption: &str,
    options: UploadOptions,
    counter: Arc<AtomicU64>,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
) -> Result<PreparedHybridUpload, BotError> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file: {e}")))?;
    let total_u64 = options
        .slice_len
        .unwrap_or_else(|| meta.len().saturating_sub(options.slice_offset));
    if let Some(max) = options.max_file_bytes
        && total_u64 > max
    {
        return Err(BotError::Upload(format!(
            "file ({total_u64} bytes) exceeds active uploader limit ({max} bytes); enable splitting or lower LEECH_SPLIT_SIZE"
        )));
    }
    let total_usize = usize::try_from(total_u64)
        .map_err(|_| BotError::Upload("file exceeds platform usize limit".into()))?;
    let file_name = options
        .file_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            path.file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| "media.bin".to_owned())
        });

    let use_user = hybrid.select_user_route(total_u64).is_some();
    let (client, pool, warm_sockets) = if use_user {
        let user_client = hybrid
            .user
            .as_ref()
            .ok_or_else(|| BotError::Upload("user session missing for hybrid part".into()))?;
        (
            user_client,
            hybrid.user_pool.as_ref(),
            hybrid.user_sockets.as_deref().map(Vec::as_slice),
        )
    } else {
        (
            &hybrid.bot,
            hybrid.bot_pool.as_ref(),
            hybrid.bot_sockets.as_deref().map(Vec::as_slice),
        )
    };

    let uploaded = upload_path_with_pool(
        client,
        pool,
        warm_sockets,
        path,
        options.slice_offset,
        total_u64,
        total_usize,
        &file_name,
        counter,
        &cancelled,
        &secrets,
    )
    .await?;

    Ok(PreparedHybridUpload {
        uploaded,
        size_bytes: total_u64,
        use_user,
        path: path.to_path_buf(),
        caption: caption.to_owned(),
        as_document: options.as_document,
        thumbnail_path: options.thumbnail_path,
    })
}

/// Commit a [`PreparedHybridUpload`] by sending its Telegram message (and copying to `copy_peers`)
/// strictly in caller order.
pub async fn finalize_hybrid_part_send(
    hybrid: &HybridUploadContext,
    prepared: PreparedHybridUpload,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    cancelled: &AtomicBool,
    secrets: &[String],
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }
    if !prepared.use_user {
        return send_single_to_targets(
            &hybrid.bot,
            primary_peer,
            copy_peers,
            prepared.uploaded,
            &prepared.path,
            &prepared.caption,
            prepared.as_document,
            prepared.thumbnail_path.as_deref(),
            prepared.size_bytes,
            cancelled,
            secrets,
        )
        .await;
    }

    let Some((user_client, user_dump_peer, bot_dump_peer)) =
        hybrid.select_user_route(prepared.size_bytes)
    else {
        return Err(BotError::Upload(
            "user dump route unavailable while finalizing split part".into(),
        ));
    };
    let (uploaded_bytes, dump_msg_id, _) = send_single_to_targets(
        user_client,
        user_dump_peer,
        &[],
        prepared.uploaded,
        &prepared.path,
        &prepared.caption,
        prepared.as_document,
        prepared.thumbnail_path.as_deref(),
        prepared.size_bytes,
        cancelled,
        secrets,
    )
    .await?;

    let copy_results = copy_hybrid_dump_single(
        &hybrid.bot,
        bot_dump_peer,
        dump_msg_id,
        copy_peers,
        &prepared.caption,
        cancelled,
        secrets,
    )
    .await;

    Ok((uploaded_bytes, dump_msg_id, copy_results))
}

async fn copy_hybrid_dump_single(
    bot: &Client,
    bot_dump_peer: PeerRef,
    dump_msg_id: Option<i32>,
    copy_peers: &[PeerRef],
    caption: &str,
    cancelled: &AtomicBool,
    secrets: &[String],
) -> Vec<Result<(), BotError>> {
    if copy_peers.is_empty() {
        return Vec::new();
    }
    let Some(mid) = dump_msg_id else {
        return copy_peers
            .iter()
            .map(|_| {
                Err(BotError::Upload(
                    "user dump upload returned no message id".into(),
                ))
            })
            .collect();
    };
    match fetch_reusable_media_by_ids(bot, bot_dump_peer, &[mid], secrets).await {
        Ok(medias) => {
            let first = medias.first().and_then(|m| m.as_ref());
            copy_single_media_to_peers(bot, first, copy_peers, caption, cancelled, secrets).await
        }
        Err(err) => {
            let msg = err.to_string();
            copy_peers
                .iter()
                .map(|_| Err(BotError::Upload(msg.clone())))
                .collect()
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_single_to_targets(
    client: &Client,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    uploaded: grammers_client::media::Uploaded,
    path: &Path,
    caption: &str,
    as_document: bool,
    thumbnail_path: Option<&Path>,
    size_bytes: u64,
    cancelled: &AtomicBool,
    secrets: &[String],
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }

    let msg = build_single_input_message(
        client,
        uploaded,
        path,
        caption,
        as_document,
        thumbnail_path,
        secrets,
    )
    .await;

    let sent_msg = retry_upload_rpc(cancelled, secrets, || {
        client.send_message(primary_peer, msg.clone())
    })
    .await
    .map_err(|e| {
        BotError::Upload(format!(
            "failed to send uploaded file: {}",
            redact_error(&e, secrets)
        ))
    })?;
    let primary_msg_id = Some(sent_msg.id());

    let copy_results = if copy_peers.is_empty() {
        Vec::new()
    } else {
        let media = sent_msg.media();
        copy_single_media_to_peers(
            client,
            media.as_ref(),
            copy_peers,
            caption,
            cancelled,
            secrets,
        )
        .await
    };

    Ok((size_bytes, primary_msg_id, copy_results))
}

/// Same as [`upload_file_to_targets`], also returning the primary sent Telegram message ID
/// so callers can build a direct `View in Dump` link.
#[allow(clippy::too_many_arguments)]
pub async fn upload_file_to_targets_with_id<F, Fut>(
    client: &Client,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    path: &Path,
    caption: &str,
    options: UploadOptions,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    upload_file_internal(
        client,
        None,
        None,
        primary_peer,
        copy_peers,
        path,
        caption,
        options,
        cancelled,
        secrets,
        on_progress,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn upload_file_internal<F, Fut>(
    client: &Client,
    pool: Option<&UploadPoolConfig>,
    warm_sockets: Option<&[Client]>,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    path: &Path,
    caption: &str,
    options: UploadOptions,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    mut on_progress: F,
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }

    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file: {e}")))?;
    let total_u64 = options
        .slice_len
        .unwrap_or_else(|| meta.len().saturating_sub(options.slice_offset));
    if let Some(max) = options.max_file_bytes
        && total_u64 > max
    {
        return Err(BotError::Upload(format!(
            "file ({total_u64} bytes) exceeds active uploader limit ({max} bytes); enable splitting or lower LEECH_SPLIT_SIZE"
        )));
    }
    let total_usize = usize::try_from(total_u64)
        .map_err(|_| BotError::Upload("file exceeds platform usize limit".into()))?;
    let file_name = options
        .file_name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            path.file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| "media.bin".to_owned())
        });

    let counter = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    let ticker_counter = Arc::clone(&counter);
    let ticker_cancel = Arc::clone(&cancelled);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let reporter = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.tick().await;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                _ = interval.tick() => {
                    if ticker_cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let uploaded = ticker_counter.load(Ordering::Relaxed);
                    let elapsed = start.elapsed();
                    let secs = elapsed.as_secs_f64();
                    let speed_bps = if secs > 0.0 { uploaded as f64 / secs } else { 0.0 };
                    let eta_secs = if speed_bps > 0.0 && total_u64 > uploaded {
                        Some((total_u64 - uploaded) as f64 / speed_bps)
                    } else {
                        None
                    };
                    on_progress(UploadProgress {
                        uploaded,
                        total: total_u64,
                        speed_bps,
                        eta_secs,
                        elapsed,
                    }).await;
                }
            }
        }
    });

    let upload_result = upload_path_with_pool(
        client,
        pool,
        warm_sockets,
        path,
        options.slice_offset,
        total_u64,
        total_usize,
        &file_name,
        Arc::clone(&counter),
        &cancelled,
        &secrets,
    )
    .await;

    let _ = stop_tx.send(());
    let _ = reporter.await;

    let uploaded = upload_result?;
    send_single_to_targets(
        client,
        primary_peer,
        copy_peers,
        uploaded,
        path,
        caption,
        options.as_document,
        options.thumbnail_path.as_deref(),
        total_u64,
        &cancelled,
        &secrets,
    )
    .await
}

/// Maximum items allowed in a single Telegram media album.
pub const MAX_ALBUM_ITEMS: usize = 10;

/// Item descriptor for [`upload_media_group_to_targets`].
pub struct AlbumItem {
    pub path: std::path::PathBuf,
    pub caption: String,
    pub file_name: Option<String>,
    pub as_document: bool,
    pub max_file_bytes: Option<u64>,
    pub thumbnail_path: Option<std::path::PathBuf>,
}

/// Upload a batch of files (up to `10` per Telegram album) once to `primary_peer` via
/// `client.send_album`, then re-send the server-side media handles to each peer in `copy_peers`.
///
/// Returns `(total_bytes_uploaded, per_copy_peer_results)`.
#[allow(clippy::too_many_arguments)]
pub async fn upload_media_group_to_targets<F, Fut>(
    client: &Client,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    items: &[AlbumItem],
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let (bytes, _, results) = upload_media_group_to_targets_with_id(
        client,
        primary_peer,
        copy_peers,
        items,
        cancelled,
        secrets,
        on_progress,
    )
    .await?;
    Ok((bytes, results))
}

/// Same as [`upload_media_group_to_targets_with_id`], automatically routing album batches that
/// contain any item larger than `bot_max_bytes` via `hybrid.user` into `LEECH_DUMP_CHAT` and
/// copying the resulting server-side album handles via `hybrid.bot` to `copy_peers`.
#[allow(clippy::too_many_arguments)]
pub async fn upload_media_group_hybrid_with_id<F, Fut>(
    hybrid: &HybridUploadContext,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    items: &[AlbumItem],
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let mut max_item = 0u64;
    for item in items {
        let meta = tokio::fs::metadata(&item.path)
            .await
            .map_err(|e| BotError::Upload(format!("cannot stat file: {e}")))?;
        max_item = max_item.max(meta.len());
    }
    let Some((user_client, user_dump_peer, bot_dump_peer)) = hybrid.select_user_route(max_item)
    else {
        let cancel_copy = Arc::clone(&cancelled);
        let (total_all, sent_msgs) = upload_media_group_raw(
            &hybrid.bot,
            hybrid.bot_pool.as_ref(),
            hybrid.bot_sockets.as_deref().map(Vec::as_slice),
            primary_peer,
            items,
            cancelled,
            &secrets,
            on_progress,
        )
        .await?;
        let primary_msg_id = sent_msgs.iter().flatten().next().map(|m| m.id());
        let copy_results = if copy_peers.is_empty() {
            Vec::new()
        } else {
            let reusable: Vec<(String, grammers_client::media::Media)> = sent_msgs
                .into_iter()
                .enumerate()
                .filter_map(|(idx, maybe_msg)| {
                    let m = maybe_msg?.media()?;
                    let cap = items
                        .get(idx)
                        .map(|it| it.caption.clone())
                        .unwrap_or_default();
                    Some((cap, m))
                })
                .collect();
            copy_album_to_peers(&hybrid.bot, &reusable, copy_peers, &cancel_copy, &secrets).await
        };
        return Ok((total_all, primary_msg_id, copy_results));
    };

    let cancel_copy = Arc::clone(&cancelled);
    let (total_all, sent_ids) = upload_media_group_send_only(
        user_client,
        hybrid.user_pool.as_ref(),
        hybrid.user_sockets.as_deref().map(Vec::as_slice),
        user_dump_peer,
        items,
        cancelled,
        &secrets,
        on_progress,
    )
    .await?;
    let primary_msg_id = sent_ids.first().copied();
    let copy_results = if copy_peers.is_empty() {
        Vec::new()
    } else if sent_ids.is_empty() {
        copy_peers
            .iter()
            .map(|_| {
                Err(BotError::Upload(
                    "user dump album returned no message ids".into(),
                ))
            })
            .collect()
    } else {
        match fetch_reusable_media_by_ids(&hybrid.bot, bot_dump_peer, &sent_ids, &secrets).await {
            Ok(medias) => {
                let reusable: Vec<(String, grammers_client::media::Media)> = medias
                    .into_iter()
                    .enumerate()
                    .filter_map(|(idx, opt_m)| {
                        let m = opt_m?;
                        let cap = items
                            .get(idx)
                            .map(|it| it.caption.clone())
                            .unwrap_or_default();
                        Some((cap, m))
                    })
                    .collect();
                copy_album_to_peers(&hybrid.bot, &reusable, copy_peers, &cancel_copy, &secrets)
                    .await
            }
            Err(err) => {
                let msg = err.to_string();
                copy_peers
                    .iter()
                    .map(|_| Err(BotError::Upload(msg.clone())))
                    .collect()
            }
        }
    };

    Ok((total_all, primary_msg_id, copy_results))
}

async fn copy_album_to_peers(
    bot: &Client,
    reusable: &[(String, grammers_client::media::Media)],
    copy_peers: &[PeerRef],
    cancelled: &AtomicBool,
    secrets: &[String],
) -> Vec<Result<(), BotError>> {
    use grammers_client::media::InputMedia;

    let mut copy_results = Vec::with_capacity(copy_peers.len());
    for &target in copy_peers {
        if reusable.is_empty() {
            copy_results.push(Err(BotError::Upload(
                "sent album contained no reusable media handles".into(),
            )));
            continue;
        }
        let res = retry_upload_rpc(cancelled, secrets, || {
            let copy_album: Vec<InputMedia> = reusable
                .iter()
                .map(|(cap, m)| InputMedia::new().caption(cap).copy_media(m))
                .collect();
            bot.send_album(target, copy_album)
        })
        .await;
        match res {
            Ok(_) => copy_results.push(Ok(())),
            Err(e) => copy_results.push(Err(BotError::Upload(format!(
                "failed to copy album to target chat: {}",
                redact_error(&e, secrets)
            )))),
        }
    }
    copy_results
}

/// Same as [`upload_media_group_to_targets`], also returning the first sent message ID.
#[allow(clippy::too_many_arguments)]
pub async fn upload_media_group_to_targets_with_id<F, Fut>(
    client: &Client,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    items: &[AlbumItem],
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    on_progress: F,
) -> Result<(u64, Option<i32>, Vec<Result<(), BotError>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    if items.is_empty() {
        return Ok((0, None, Vec::new()));
    }
    let cancel_copy = Arc::clone(&cancelled);
    let (total_all, sent_msgs) = upload_media_group_raw(
        client,
        None,
        None,
        primary_peer,
        items,
        cancelled,
        &secrets,
        on_progress,
    )
    .await?;
    let primary_msg_id = sent_msgs.iter().flatten().next().map(|m| m.id());

    let copy_results = if copy_peers.is_empty() {
        Vec::new()
    } else {
        let reusable: Vec<(String, grammers_client::media::Media)> = sent_msgs
            .into_iter()
            .enumerate()
            .filter_map(|(idx, maybe_msg)| {
                let m = maybe_msg?.media()?;
                let cap = items
                    .get(idx)
                    .map(|it| it.caption.clone())
                    .unwrap_or_default();
                Some((cap, m))
            })
            .collect();
        copy_album_to_peers(client, &reusable, copy_peers, &cancel_copy, &secrets).await
    };

    Ok((total_all, primary_msg_id, copy_results))
}

#[allow(clippy::too_many_arguments)]
async fn upload_media_group_send_only<F, Fut>(
    client: &Client,
    pool: Option<&UploadPoolConfig>,
    warm_sockets: Option<&[Client]>,
    primary_peer: PeerRef,
    items: &[AlbumItem],
    cancelled: Arc<AtomicBool>,
    secrets: &[String],
    on_progress: F,
) -> Result<(u64, Vec<i32>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    if items.is_empty() {
        return Ok((0, Vec::new()));
    }
    let (total_all, sent_msgs) = upload_media_group_raw(
        client,
        pool,
        warm_sockets,
        primary_peer,
        items,
        cancelled,
        secrets,
        on_progress,
    )
    .await?;
    let ids = sent_msgs.into_iter().flatten().map(|m| m.id()).collect();
    Ok((total_all, ids))
}

#[allow(clippy::too_many_arguments)]
async fn upload_media_group_raw<F, Fut>(
    client: &Client,
    pool: Option<&UploadPoolConfig>,
    warm_sockets: Option<&[Client]>,
    primary_peer: PeerRef,
    items: &[AlbumItem],
    cancelled: Arc<AtomicBool>,
    secrets: &[String],
    mut on_progress: F,
) -> Result<(u64, Vec<Option<grammers_client::message::Message>>), BotError>
where
    F: FnMut(UploadProgress) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    use grammers_client::media::InputMedia;
    let mut total_all = 0u64;
    let mut sizes = Vec::with_capacity(items.len());
    for item in items {
        let meta = tokio::fs::metadata(&item.path)
            .await
            .map_err(|e| BotError::Upload(format!("cannot stat file: {e}")))?;
        let sz = meta.len();
        if let Some(max) = item.max_file_bytes
            && sz > max
        {
            return Err(BotError::Upload(format!(
                "album item ({sz} bytes) exceeds active uploader limit ({max} bytes); enable splitting or lower LEECH_SPLIT_SIZE"
            )));
        }
        total_all = total_all.saturating_add(sz);
        sizes.push(sz);
    }

    let start = Instant::now();
    let uploaded_base = Arc::new(AtomicU64::new(0));
    let mut uploaded_so_far = 0u64;

    // Live 1s progress ticker across all album items so multi-GB albums never look frozen at 0%.
    let cur_item_counter: Arc<tokio::sync::RwLock<Arc<AtomicU64>>> =
        Arc::new(tokio::sync::RwLock::new(Arc::new(AtomicU64::new(0))));
    let ticker_base = Arc::clone(&uploaded_base);
    let ticker_cur = Arc::clone(&cur_item_counter);
    let ticker_cancel = Arc::clone(&cancelled);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let reporter = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.tick().await;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                _ = interval.tick() => {
                    if ticker_cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let base = ticker_base.load(Ordering::Relaxed);
                    let cur = ticker_cur.read().await.load(Ordering::Relaxed);
                    let uploaded = base.saturating_add(cur).min(total_all);
                    let elapsed = start.elapsed();
                    let secs = elapsed.as_secs_f64().max(0.001);
                    let speed_bps = uploaded as f64 / secs;
                    let eta_secs = if speed_bps > 0.0 && total_all > uploaded {
                        Some((total_all - uploaded) as f64 / speed_bps)
                    } else {
                        None
                    };
                    on_progress(UploadProgress {
                        uploaded,
                        total: total_all,
                        speed_bps,
                        eta_secs,
                        elapsed,
                    }).await;
                }
            }
        }
    });

    struct PreparedAlbumMedia<'a> {
        item: &'a AlbumItem,
        kind: UploadKind,
        uploaded: grammers_client::media::Uploaded,
        thumb: Option<grammers_client::media::Uploaded>,
        duration: Duration,
        w: i32,
        h: i32,
    }

    let mut prepared: Vec<PreparedAlbumMedia<'_>> = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        if cancelled.load(Ordering::Relaxed) {
            let _ = stop_tx.send(());
            let _ = reporter.await;
            return Err(BotError::Upload("Stopped by User!".into()));
        }
        let sz = sizes[idx];
        let sz_usize = match usize::try_from(sz) {
            Ok(v) => v,
            Err(_) => {
                let _ = stop_tx.send(());
                let _ = reporter.await;
                return Err(BotError::Upload("file exceeds platform usize limit".into()));
            }
        };
        let fname = item
            .file_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                item.path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "media.bin".to_owned())
            });

        let counter = Arc::new(AtomicU64::new(0));
        *cur_item_counter.write().await = Arc::clone(&counter);
        let uploaded = match upload_path_with_pool(
            client,
            pool,
            warm_sockets,
            &item.path,
            0,
            sz,
            sz_usize,
            &fname,
            Arc::clone(&counter),
            &cancelled,
            secrets,
        )
        .await
        {
            Ok(u) => u,
            Err(err) => {
                let _ = stop_tx.send(());
                let _ = reporter.await;
                return Err(err);
            }
        };

        uploaded_so_far = uploaded_so_far.saturating_add(sz);
        uploaded_base.store(uploaded_so_far, Ordering::Relaxed);
        cur_item_counter.read().await.store(0, Ordering::Relaxed);

        let kind = choose_upload_kind(&item.path, item.as_document);
        let thumb = if matches!(kind, UploadKind::Video | UploadKind::File) {
            upload_thumbnail_best_effort(client, item.thumbnail_path.as_deref(), secrets).await
        } else {
            None
        };
        let (duration, w, h) = if kind == UploadKind::Video {
            probe_video_meta(&item.path).await
        } else {
            (Duration::ZERO, 0, 0)
        };
        prepared.push(PreparedAlbumMedia {
            item,
            kind,
            uploaded,
            thumb,
            duration,
            w,
            h,
        });
    }

    let _ = stop_tx.send(());
    let _ = reporter.await;

    let sent_msgs = retry_upload_rpc(&cancelled, secrets, || {
        let medias: Vec<InputMedia> = prepared
            .iter()
            .map(|p| {
                let im = InputMedia::new().caption(&p.item.caption);
                match p.kind {
                    UploadKind::Photo => im.photo(p.uploaded.clone()),
                    UploadKind::Video => {
                        let mut m = im
                            .mime_type(video_mime_type(&p.item.path))
                            .document(p.uploaded.clone())
                            .attribute(Attribute::Video {
                                round_message: false,
                                supports_streaming: true,
                                duration: p.duration,
                                w: p.w,
                                h: p.h,
                            });
                        if let Some(t) = &p.thumb {
                            m = m.thumbnail(t.clone());
                        }
                        m
                    }
                    UploadKind::File => {
                        let mut m = im.file(p.uploaded.clone());
                        if let Some(t) = &p.thumb {
                            m = m.thumbnail(t.clone());
                        }
                        m
                    }
                }
            })
            .collect();
        client.send_album(primary_peer, medias)
    })
    .await
    .map_err(|e| {
        BotError::Upload(format!(
            "failed to send album: {}",
            redact_error(&e, secrets)
        ))
    })?;
    Ok((total_all, sent_msgs))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn progress_reader_counts_all_bytes() {
        let data = vec![7u8; 4096];
        let counter = Arc::new(AtomicU64::new(0));
        let mut reader = ProgressReader::new(std::io::Cursor::new(data), Arc::clone(&counter));
        let mut buf = [0u8; 512];
        let mut total = 0usize;
        loop {
            let n = reader.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
        }
        assert_eq!(total, 4096);
        assert_eq!(counter.load(Ordering::Relaxed), 4096);
    }

    #[test]
    fn video_extension_detection() {
        assert!(is_streamable_video(Path::new("movie.MP4")));
        assert!(is_streamable_video(Path::new("clip.mkv")));
        assert!(is_streamable_video(Path::new("clip.avi")));
        assert!(!is_streamable_video(Path::new("song.m4a")));
        assert!(!is_streamable_video(Path::new("movie.mp4.001")));
    }

    #[test]
    fn chooses_photo_video_or_file_respecting_as_document() {
        assert_eq!(
            choose_upload_kind(Path::new("pic.JPG"), false),
            UploadKind::Photo
        );
        assert_eq!(
            choose_upload_kind(Path::new("pic.png"), true),
            UploadKind::File
        );
        assert_eq!(
            choose_upload_kind(Path::new("clip.mp4"), false),
            UploadKind::Video
        );
        assert_eq!(
            choose_upload_kind(Path::new("clip.mp4"), true),
            UploadKind::File
        );
        assert_eq!(
            choose_upload_kind(Path::new("archive.zip"), false),
            UploadKind::File
        );
        assert_eq!(
            choose_upload_kind(Path::new("movie.mp4.001"), false),
            UploadKind::File
        );
        assert_eq!(video_mime_type(Path::new("clip.MKV")), "video/x-matroska");
        assert_eq!(
            parse_ffprobe_kv("width=1920\nheight=1080\nduration=12.5\n"),
            (Duration::from_secs_f64(12.5), 1920, 1080)
        );
    }

    #[test]
    fn hybrid_route_requires_oversized_file_premium_user_and_dump_peers() {
        let bot_max = 2_097_152_000;
        assert!(!should_use_user_client(
            bot_max, bot_max, true, true, true, true
        ));
        assert!(!should_use_user_client(
            bot_max + 1,
            bot_max,
            false,
            true,
            true,
            true
        ));
        assert!(!should_use_user_client(
            bot_max + 1,
            bot_max,
            true,
            false,
            true,
            true
        ));
        assert!(!should_use_user_client(
            bot_max + 1,
            bot_max,
            true,
            true,
            false,
            true
        ));
        assert!(!should_use_user_client(
            bot_max + 1,
            bot_max,
            true,
            true,
            true,
            false
        ));
        assert!(should_use_user_client(
            bot_max + 1,
            bot_max,
            true,
            true,
            true,
            true
        ));
    }

    #[tokio::test]
    async fn retry_upload_rpc_retries_flood_wait_and_transient_then_stops() {
        use std::sync::atomic::AtomicUsize;

        let cancel = AtomicBool::new(false);
        let calls = AtomicUsize::new(0);
        let ok = retry_upload_rpc(&cancel, &[], || {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            async move { if n == 0 { Err("FLOOD_WAIT_0") } else { Ok(42) } }
        })
        .await
        .unwrap();
        assert_eq!(ok, 42);
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        // Permanent errors must fail immediately without retries.
        let perm_calls = AtomicUsize::new(0);
        let err = retry_upload_rpc(&cancel, &[], || {
            perm_calls.fetch_add(1, Ordering::Relaxed);
            async { Err::<(), &str>("RPC error 400 PEER_ID_INVALID") }
        })
        .await
        .unwrap_err();
        assert!(err.contains("PEER_ID_INVALID"));
        assert_eq!(perm_calls.load(Ordering::Relaxed), 1);

        // Cancelled operations must stop without retrying.
        let cancel_true = AtomicBool::new(true);
        let c_calls = AtomicUsize::new(0);
        assert!(
            retry_upload_rpc(&cancel_true, &[], || {
                c_calls.fetch_add(1, Ordering::Relaxed);
                async { Err::<(), &str>("FLOOD_WAIT_0") }
            })
            .await
            .is_err()
        );
        assert_eq!(c_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn dm_unreachable_error_detection() {
        assert!(is_dm_unreachable_error(
            "failed to send: RPC error 403 USER_IS_BLOCKED"
        ));
        assert!(is_dm_unreachable_error("PEER_ID_INVALID"));
        assert!(!is_dm_unreachable_error("FLOOD_WAIT_10"));
    }

    #[tokio::test]
    async fn wait_cancelled_returns_when_flag_flips() {
        let flag = Arc::new(AtomicBool::new(false));
        let setter = Arc::clone(&flag);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            setter.store(true, Ordering::Relaxed);
        });
        tokio::time::timeout(Duration::from_secs(1), wait_cancelled(flag))
            .await
            .unwrap();
    }
}
