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

const BUFFER_BYTES: usize = 2 * 1024 * 1024;
const WRITE_BUF_BYTES: usize = 4 * 1024 * 1024;
const STALL_TIMEOUT: Duration = Duration::from_secs(60);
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
    download_ftp_checked(
        url,
        out_dir,
        custom_name,
        cancelled,
        |_| Ok(()),
        on_progress,
    )
    .await
}

/// Download an `ftp://` or `ftps://` URL, invoking `on_size_check(remote_size)` after `SIZE`
/// and **before** issuing `RETR` or creating the local output file.
pub async fn download_ftp_checked<C, F, Fut>(
    url: &str,
    out_dir: &Path,
    custom_name: Option<&str>,
    cancelled: Arc<AtomicBool>,
    on_size_check: C,
    on_progress: F,
) -> Result<FtpDownloadResult, BotError>
where
    C: FnOnce(Option<u64>) -> Result<(), BotError>,
    F: Fn(FtpProgress) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let target = parse_ftp_url(url)?;
    let addrs = mltb_security::resolve_public_host_port(
        &target.host,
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

    info!(target = %target.redacted_label(), "starting FTP/FTPS download");

    let size = if target.secure {
        let plain = connect_ftps_addrs(&addrs).await?;
        let tls_cfg = build_rustls_config()?;
        let connector = AsyncRustlsConnector::from(suppaftp::tokio_rustls::TlsConnector::from(
            Arc::new(tls_cfg),
        ));
        let mut ftp = plain
            .into_secure(connector, &target.host)
            .await
            .map_err(|e| BotError::Download(format!("FTPS TLS upgrade failed: {e}")))?;
        run_transfer(
            &mut ftp,
            &target,
            &dest,
            started,
            cancelled,
            on_size_check,
            on_progress,
        )
        .await?
    } else {
        let mut ftp = connect_ftp_addrs(&addrs).await?;
        run_transfer(
            &mut ftp,
            &target,
            &dest,
            started,
            cancelled,
            on_size_check,
            on_progress,
        )
        .await?
    };

    Ok(FtpDownloadResult {
        path: dest,
        file_name,
        size,
        elapsed: started.elapsed(),
    })
}

async fn connect_ftp_addrs(addrs: &[std::net::SocketAddr]) -> Result<AsyncFtpStream, BotError> {
    let mut last_err = None;
    for &addr in addrs {
        match AsyncFtpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(BotError::Download(match last_err {
        Some(e) => format!("FTP connect failed: {e}"),
        None => "FTP connect failed: no resolved addresses".to_owned(),
    }))
}

async fn connect_ftps_addrs(
    addrs: &[std::net::SocketAddr],
) -> Result<AsyncRustlsFtpStream, BotError> {
    let mut last_err = None;
    for &addr in addrs {
        match AsyncRustlsFtpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(BotError::Download(match last_err {
        Some(e) => format!("FTPS connect failed: {e}"),
        None => "FTPS connect failed: no resolved addresses".to_owned(),
    }))
}

async fn run_transfer<T, C, F, Fut>(
    ftp: &mut ImplAsyncFtpStream<T>,
    target: &FtpTarget,
    dest: &Path,
    started: Instant,
    cancelled: Arc<AtomicBool>,
    on_size_check: C,
    on_progress: F,
) -> Result<u64, BotError>
where
    T: TokioTlsStream + Send + Unpin + 'static,
    C: FnOnce(Option<u64>) -> Result<(), BotError>,
    F: Fn(FtpProgress) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    // Force PASV data connections to reuse the control socket's validated peer IP.
    ftp.set_passive_nat_workaround(true);

    ftp.login(&target.username, &target.password)
        .await
        .map_err(|_| {
            BotError::Download("FTP login failed (invalid credentials or rejected)".into())
        })?;
    ftp.transfer_type(FileType::Binary)
        .await
        .map_err(|e| BotError::Download(format!("FTP binary mode failed: {e}")))?;

    let total = ftp.size(&target.remote_path).await.ok().map(|s| s as u64);
    if let Err(err) = on_size_check(total) {
        let _ = ftp.quit().await;
        return Err(err);
    }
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
        let n = match tokio::time::timeout(STALL_TIMEOUT, reader.read(&mut buf)).await {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(BotError::Download(format!("FTP read failed: {e}"))),
            Err(_) => {
                let _ = file.flush().await;
                let _ = ftp.quit().await;
                return Err(BotError::Download(
                    "FTP transfer stalled (no data received for 60s)".into(),
                ));
            }
        };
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn download_ftp_rejects_authority_bypass_urls() {
        let dir = std::env::temp_dir().join("mltb-ftp-ssrf-test");
        for url in [
            "ftp://public.com?@127.0.0.1/file",
            "ftp://public.com#@127.0.0.1/file",
            "ftps://public.com?@127.0.0.1/file",
            "ftps://public.com#@127.0.0.1/file",
        ] {
            let res = download_ftp(
                url,
                &dir,
                None,
                Arc::new(AtomicBool::new(false)),
                |_| async {},
            )
            .await;
            assert!(res.is_err(), "expected rejection for {url}");
        }
    }

    #[tokio::test]
    async fn run_transfer_overrides_server_supplied_pasv_ip() {
        let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ctrl_addr = ctrl_listener.local_addr().unwrap();
        let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_port = data_listener.local_addr().unwrap().port();
        let payload = b"hello-from-control-ip";

        let server = tokio::spawn(async move {
            let mut data_listener = Some(data_listener);
            let (ctrl_sock, _) = ctrl_listener.accept().await.unwrap();
            let (read_half, mut write_half) = ctrl_sock.into_split();
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();

            write_half
                .write_all(b"220 mock FTP ready\r\n")
                .await
                .unwrap();
            let mut data_task = None;
            loop {
                line.clear();
                let n = reader.read_line(&mut line).await.unwrap();
                if n == 0 {
                    break;
                }
                let cmd = line.trim();
                if cmd.starts_with("USER ") {
                    write_half
                        .write_all(b"331 password required\r\n")
                        .await
                        .unwrap();
                } else if cmd.starts_with("PASS ") {
                    write_half.write_all(b"230 login ok\r\n").await.unwrap();
                } else if cmd.starts_with("TYPE ") {
                    write_half.write_all(b"200 type ok\r\n").await.unwrap();
                } else if cmd.starts_with("SIZE ") {
                    let msg = format!("213 {}\r\n", payload.len());
                    write_half.write_all(msg.as_bytes()).await.unwrap();
                } else if cmd == "PASV" {
                    let p1 = data_port / 256;
                    let p2 = data_port % 256;
                    // Advertise a decoy non-loopback IP (TEST-NET-1 192.0.2.1).
                    let resp = format!("227 Entering Passive Mode (192,0,2,1,{p1},{p2})\r\n");
                    write_half.write_all(resp.as_bytes()).await.unwrap();
                    let listener = data_listener.take().unwrap();
                    data_task = Some(tokio::spawn(async move {
                        let (mut data_sock, _) = listener.accept().await.unwrap();
                        data_sock.write_all(payload).await.unwrap();
                        data_sock.shutdown().await.unwrap();
                    }));
                } else if cmd.starts_with("RETR ") {
                    write_half.write_all(b"150 opening data\r\n").await.unwrap();
                    if let Some(t) = data_task.take() {
                        t.await.unwrap();
                    }
                    write_half
                        .write_all(b"226 transfer complete\r\n")
                        .await
                        .unwrap();
                } else if cmd == "QUIT" {
                    write_half.write_all(b"221 bye\r\n").await.unwrap();
                    break;
                } else {
                    write_half.write_all(b"502 unsupported\r\n").await.unwrap();
                }
            }
        });

        let dest = std::env::temp_dir().join(format!("mltb-pasv-test-{}.bin", std::process::id()));
        let target = FtpTarget {
            secure: false,
            host: "127.0.0.1".to_owned(),
            port: ctrl_addr.port(),
            username: "anonymous".to_owned(),
            password: "anonymous@".to_owned(),
            remote_path: "/test.bin".to_owned(),
            file_name: "test.bin".to_owned(),
        };
        let mut ftp = AsyncFtpStream::connect(ctrl_addr).await.unwrap();
        let written = run_transfer(
            &mut ftp,
            &target,
            &dest,
            Instant::now(),
            Arc::new(AtomicBool::new(false)),
            |_| Ok(()),
            |_| async {},
        )
        .await
        .unwrap();
        server.await.unwrap();

        let got = tokio::fs::read(&dest).await.unwrap();
        let _ = tokio::fs::remove_file(&dest).await;
        assert_eq!(written, payload.len() as u64);
        assert_eq!(got, payload);
    }
}
