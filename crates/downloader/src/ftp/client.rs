//! Async FTP / FTPS streaming downloader backed by `suppaftp` (`tokio-rustls-ring`).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mltb_core::BotError;
use suppaftp::tokio::{
    AsyncFtpStream, AsyncRustlsConnector, AsyncRustlsFtpStream, ImplAsyncFtpStream, TokioTlsStream,
};
use suppaftp::types::FileType;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tracing::info;

use crate::ftp::url::{FtpTarget, parse_ftp_url};
use crate::http::sanitize_filename;

const BUFFER_BYTES: usize = 512 * 1024;
const WRITE_BUF_BYTES: usize = 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);

/// Progress snapshot emitted during FTP / FTPS download.
#[derive(Debug, Clone, Copy)]
pub struct FtpProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
}

/// Final metadata returned once an FTP / FTPS transfer completes.
#[derive(Debug, Clone)]
pub struct FtpDownloadResult {
    pub path: PathBuf,
    pub file_name: String,
    pub size: u64,
    pub elapsed: Duration,
}

/// Download an `ftp://` or `ftps://` URL into `out_dir` with cooperative cancellation.
pub async fn download_ftp<F, Fut>(
    url: &str,
    out_dir: &Path,
    custom_name: Option<&str>,
    cancelled: Arc<AtomicBool>,
    on_progress: F,
) -> Result<FtpDownloadResult, BotError>
where
    F: Fn(FtpProgress) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let target = parse_ftp_url(url)?;
    mltb_security::ensure_public_url(
        url,
        target.port,
        mltb_security::allow_private_urls_from_env(),
    )
    .await
    .map_err(BotError::Download)?;
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Download("Stopped by User!".into()));
    }
    tokio::fs::create_dir_all(out_dir)
        .await
        .map_err(|e| BotError::Download(format!("cannot create download dir: {e}")))?;

    let file_name = custom_name
        .filter(|s| !s.trim().is_empty())
        .map_or_else(|| target.file_name.clone(), sanitize_filename);
    let dest = out_dir.join(&file_name);
    let started = Instant::now();
    let addr = format!("{}:{}", target.host, target.port);

    info!(target = %target.redacted_label(), "starting FTP/FTPS download");

    let size = if target.secure {
        let plain = AsyncRustlsFtpStream::connect(&addr)
            .await
            .map_err(|e| BotError::Download(format!("FTPS connect failed: {e}")))?;
        let tls_cfg = build_rustls_config()?;
        let connector = AsyncRustlsConnector::from(suppaftp::tokio_rustls::TlsConnector::from(
            Arc::new(tls_cfg),
        ));
        let mut ftp = plain
            .into_secure(connector, &target.host)
            .await
            .map_err(|e| BotError::Download(format!("FTPS TLS upgrade failed: {e}")))?;
        run_transfer(&mut ftp, &target, &dest, started, cancelled, on_progress).await?
    } else {
        let mut ftp = AsyncFtpStream::connect(&addr)
            .await
            .map_err(|e| BotError::Download(format!("FTP connect failed: {e}")))?;
        run_transfer(&mut ftp, &target, &dest, started, cancelled, on_progress).await?
    };

    Ok(FtpDownloadResult {
        path: dest,
        file_name,
        size,
        elapsed: started.elapsed(),
    })
}

async fn run_transfer<T, F, Fut>(
    ftp: &mut ImplAsyncFtpStream<T>,
    target: &FtpTarget,
    dest: &Path,
    started: Instant,
    cancelled: Arc<AtomicBool>,
    on_progress: F,
) -> Result<u64, BotError>
where
    T: TokioTlsStream + Send + Unpin + 'static,
    F: Fn(FtpProgress) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    ftp.login(&target.username, &target.password)
        .await
        .map_err(|_| {
            BotError::Download("FTP login failed (invalid credentials or rejected)".into())
        })?;
    ftp.transfer_type(FileType::Binary)
        .await
        .map_err(|e| BotError::Download(format!("FTP binary mode failed: {e}")))?;

    let total = ftp.size(&target.remote_path).await.ok().map(|s| s as u64);
    let mut reader = ftp
        .retr_as_stream(&target.remote_path)
        .await
        .map_err(|e| BotError::Download(format!("FTP RETR failed: {e}")))?;

    let raw_file = tokio::fs::File::create(dest)
        .await
        .map_err(|e| BotError::Download(format!("cannot create FTP output file: {e}")))?;
    let mut file = BufWriter::with_capacity(WRITE_BUF_BYTES, raw_file);

    let mut buf = vec![0u8; BUFFER_BYTES];
    let mut downloaded = 0u64;
    let mut last_emit = Instant::now();

    loop {
        if cancelled.load(Ordering::Relaxed) {
            let _ = file.shutdown().await;
            let _ = tokio::fs::remove_file(dest).await;
            let _ = ftp.quit().await;
            return Err(BotError::Download("Stopped by User!".into()));
        }
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| BotError::Download(format!("FTP read failed: {e}")))?;
        if n == 0 {
            break;
        }
        file.write_all(&buf[..n])
            .await
            .map_err(|e| BotError::Download(format!("FTP disk write failed: {e}")))?;
        downloaded = downloaded.saturating_add(u64::try_from(n).unwrap_or(0));

        if last_emit.elapsed() >= PROGRESS_INTERVAL {
            let elapsed = started.elapsed().as_secs_f64().max(0.001);
            let speed = downloaded as f64 / elapsed;
            let eta = total.and_then(|t| {
                if speed > 1.0 && downloaded < t {
                    Some(((t - downloaded) as f64 / speed) as u64)
                } else {
                    None
                }
            });
            on_progress(FtpProgress {
                downloaded,
                total,
                speed_bps: speed,
                eta_secs: eta,
            })
            .await;
            last_emit = Instant::now();
        }
    }

    file.flush()
        .await
        .map_err(|e| BotError::Download(format!("FTP disk flush failed: {e}")))?;
    drop(file);
    let _ = ftp.quit().await;
    Ok(downloaded)
}

fn build_rustls_config() -> Result<rustls::ClientConfig, BotError> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if root_store.is_empty() {
        return Err(BotError::Download(
            "no TLS root certificates available for FTPS".into(),
        ));
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| BotError::Download(format!("FTPS TLS config error: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth())
}
