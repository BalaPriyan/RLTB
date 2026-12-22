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

fn is_streamable_video(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "mp4" | "mkv" | "webm" | "mov"
            )
        })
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
    mut on_progress: F,
) -> Result<u64, BotError>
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

    let mut msg = InputMessage::new().text(caption).link_preview(false);
    msg = if !options.as_document && is_streamable_video(path) {
        msg.document(uploaded)
    } else {
        msg.file(uploaded)
    };

    client.send_message(peer, msg).await.map_err(|e| {
        BotError::Upload(format!(
            "failed to send uploaded file: {}",
            redact_error(&e, &secrets)
        ))
    })?;

    Ok(total_u64)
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
        assert!(!is_streamable_video(Path::new("song.m4a")));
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
