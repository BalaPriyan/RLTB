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
use tokio::fs::File;
use tokio::io::{AsyncRead, ReadBuf};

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
        return (Duration::ZERO, 0, 0);
    };
    if !out.status.success() {
        return (Duration::ZERO, 0, 0);
    }
    parse_ffprobe_kv(&String::from_utf8_lossy(&out.stdout))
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

/// Optional per-upload overrides.
#[derive(Debug, Clone, Default)]
pub struct UploadOptions {
    /// Always upload videos as generic documents (`msg.file`) when `true`.
    pub as_document: bool,
    /// Optional filename sent to Telegram instead of `path`'s basename.
    pub file_name: Option<String>,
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
    mut on_progress: F,
) -> Result<(u64, Vec<Result<(), BotError>>), BotError>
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
    let total_u64 = meta.len();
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

    let file = File::open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot open file: {e}")))?;
    let counter = Arc::new(AtomicU64::new(0));
    let mut reader = ProgressReader::new(file, Arc::clone(&counter));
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

    let upload_result = tokio::select! {
        res = client.upload_stream(&mut reader, total_usize, file_name) => {
            res.map_err(|e| {
                BotError::Upload(format!(
                    "MTProto upload failed: {}",
                    redact_error(&e, &secrets)
                ))
            })
        }
        () = wait_cancelled(Arc::clone(&cancelled)) => {
            Err(BotError::Upload("Stopped by User!".into()))
        }
    };

    let _ = stop_tx.send(());
    let _ = reporter.await;

    let uploaded = upload_result?;
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }

    let upload_kind = choose_upload_kind(path, options.as_document);
    let mut msg = InputMessage::new().text(caption).link_preview(false);
    msg = match upload_kind {
        UploadKind::Photo => msg.photo(uploaded),
        UploadKind::Video => {
            let (duration, w, h) = probe_video_meta(path).await;
            msg.mime_type(video_mime_type(path))
                .document(uploaded)
                .attribute(Attribute::Video {
                    round_message: false,
                    supports_streaming: true,
                    duration,
                    w,
                    h,
                })
        }
        UploadKind::File => msg.file(uploaded),
    };

    let sent_msg = client.send_message(primary_peer, msg).await.map_err(|e| {
        BotError::Upload(format!(
            "failed to send uploaded file: {}",
            redact_error(&e, &secrets)
        ))
    })?;

    let mut copy_results = Vec::with_capacity(copy_peers.len());
    if !copy_peers.is_empty() {
        let media = sent_msg.media();
        for &target in copy_peers {
            let Some(ref m) = media else {
                copy_results.push(Err(BotError::Upload(
                    "sent message contained no reusable media handle".into(),
                )));
                continue;
            };
            let copy_msg = InputMessage::new()
                .text(caption)
                .link_preview(false)
                .copy_media(m);
            match client.send_message(target, copy_msg).await {
                Ok(_) => copy_results.push(Ok(())),
                Err(e) => copy_results.push(Err(BotError::Upload(format!(
                    "failed to copy media to target chat: {}",
                    redact_error(&e, &secrets)
                )))),
            }
        }
    }

    Ok((total_u64, copy_results))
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
