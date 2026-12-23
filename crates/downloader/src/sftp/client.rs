//! Pure-Rust SSH / SFTP streaming downloader backed by `russh` + `russh-sftp`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use mltb_core::BotError;
use russh::client;
use russh_sftp::client::SftpSession;
use russh_sftp::protocol::OpenFlags;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tracing::{info, warn};

use crate::http::sanitize_filename;
use crate::sftp::url::parse_sftp_url;

const BUFFER_BYTES: usize = 512 * 1024;
const WRITE_BUF_BYTES: usize = 1024 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);

/// Progress snapshot emitted during SFTP download.
#[derive(Debug, Clone, Copy)]
pub struct SftpProgress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
}

/// Final metadata returned once an SFTP transfer completes.
#[derive(Debug, Clone)]
pub struct SftpDownloadResult {
    pub path: PathBuf,
    pub file_name: String,
    pub size: u64,
    pub elapsed: Duration,
}

struct SshClientHandler {
    host: String,
    port: u16,
    known_hosts: Option<String>,
}

/// Check whether `server_openssh` (`"<type> <base64>"`) matches `host`/`port` inside OpenSSH `known_hosts`.
#[must_use]
pub fn verify_known_hosts(contents: &str, host: &str, port: u16, server_openssh: &str) -> bool {
    let mut parts = server_openssh.split_whitespace();
    let (Some(srv_algo), Some(srv_b64)) = (parts.next(), parts.next()) else {
        return false;
    };
    let host_port_bracketed = format!("[{host}]:{port}");
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut fields = line.split_whitespace();
        let (Some(hosts_field), Some(algo), Some(b64)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let host_matched = hosts_field.split(',').any(|entry| {
            entry.eq_ignore_ascii_case(host) || entry.eq_ignore_ascii_case(&host_port_bracketed)
        });
        if host_matched && algo == srv_algo && b64 == srv_b64 {
            return true;
        }
    }
    false
}

impl client::Handler for SshClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let Some(ref path) = self.known_hosts else {
            warn!(
                host = %self.host,
                port = self.port,
                "SFTP_KNOWN_HOSTS not set; accepting unpinned SSH host key"
            );
            return Ok(true);
        };
        let Ok(contents) = tokio::fs::read_to_string(path).await else {
            warn!(path = %path, "failed to read SFTP_KNOWN_HOSTS; rejecting SSH connection");
            return Ok(false);
        };
        let Ok(openssh) = server_public_key.public_key().to_openssh() else {
            return Ok(false);
        };
        let ok = verify_known_hosts(&contents, &self.host, self.port, &openssh);
        if !ok {
            warn!(
                host = %self.host,
                port = self.port,
                "SFTP server host key did not match SFTP_KNOWN_HOSTS"
            );
        }
        Ok(ok)
    }
}

/// Download an `sftp://user:pass@host[:port]/path` URL into `out_dir` with cooperative cancellation.
pub async fn download_sftp<F, Fut>(
    url: &str,
    out_dir: &Path,
    custom_name: Option<&str>,
    cancelled: Arc<AtomicBool>,
    on_progress: F,
) -> Result<SftpDownloadResult, BotError>
where
    F: Fn(SftpProgress) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let target = parse_sftp_url(url)?;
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

    info!(target = %target.redacted_label(), "starting SFTP download");

    let config = Arc::new(client::Config {
        inactivity_timeout: Some(Duration::from_secs(60)),
        ..client::Config::default()
    });
    let known_hosts = std::env::var("SFTP_KNOWN_HOSTS")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let mut session = None;
    let mut last_err = None;
    for &addr in &addrs {
        let sh = SshClientHandler {
            host: target.host.clone(),
            port: target.port,
            known_hosts: known_hosts.clone(),
        };
        match client::connect(Arc::clone(&config), addr, sh).await {
            Ok(s) => {
                session = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let Some(mut session) = session else {
        return Err(BotError::Download(match last_err {
            Some(e) => format!("SFTP SSH connect failed: {e}"),
            None => "SFTP SSH connect failed: no resolved addresses".to_owned(),
        }));
    };

    let auth_res = session
        .authenticate_password(&target.username, &target.password)
        .await
        .map_err(|e| BotError::Download(format!("SFTP auth error: {e}")))?;
    if !auth_res.success() {
        return Err(BotError::Download("SFTP authentication failed".into()));
    }

    let channel = session
        .channel_open_session()
        .await
        .map_err(|e| BotError::Download(format!("SFTP channel open failed: {e}")))?;
    channel
        .request_subsystem(true, "sftp")
        .await
        .map_err(|e| BotError::Download(format!("SFTP subsystem request failed: {e}")))?;

    let sftp = SftpSession::new(channel.into_stream())
        .await
        .map_err(|e| BotError::Download(format!("SFTP init failed: {e}")))?;

    let total = sftp
        .metadata(&target.remote_path)
        .await
        .ok()
        .and_then(|m| m.size);

    let mut remote_file = sftp
        .open_with_flags(&target.remote_path, OpenFlags::READ)
        .await
        .map_err(|e| BotError::Download(format!("SFTP open failed: {e}")))?;

    let raw_local = tokio::fs::File::create(&dest)
        .await
        .map_err(|e| BotError::Download(format!("cannot create SFTP output file: {e}")))?;
    let mut local_file = BufWriter::with_capacity(WRITE_BUF_BYTES, raw_local);

    let mut buf = vec![0u8; BUFFER_BYTES];
    let mut downloaded = 0u64;
    let mut last_emit = Instant::now();

    loop {
        if cancelled.load(Ordering::Relaxed) {
            let _ = local_file.shutdown().await;
            let _ = tokio::fs::remove_file(&dest).await;
            let _ = sftp.close().await;
            return Err(BotError::Download("Stopped by User!".into()));
        }
        let n = remote_file
            .read(&mut buf)
            .await
            .map_err(|e| BotError::Download(format!("SFTP read failed: {e}")))?;
        if n == 0 {
            break;
        }
        local_file
            .write_all(&buf[..n])
            .await
            .map_err(|e| BotError::Download(format!("SFTP disk write failed: {e}")))?;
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
            on_progress(SftpProgress {
                downloaded,
                total,
                speed_bps: speed,
                eta_secs: eta,
            })
            .await;
            last_emit = Instant::now();
        }
    }

    local_file
        .flush()
        .await
        .map_err(|e| BotError::Download(format!("SFTP disk flush failed: {e}")))?;
    drop(local_file);
    let _ = remote_file.shutdown().await;
    let _ = sftp.close().await;

    Ok(SftpDownloadResult {
        path: dest,
        file_name,
        size: downloaded,
        elapsed: started.elapsed(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_known_hosts_entries_and_rejects_mismatch() {
        let kh = "# comment\nfiles.example.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest\n[alt.example.com]:2222 ssh-ed25519 AAAAC3Alt\n";
        assert!(verify_known_hosts(
            kh,
            "files.example.com",
            22,
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest comment"
        ));
        assert!(verify_known_hosts(
            kh,
            "alt.example.com",
            2222,
            "ssh-ed25519 AAAAC3Alt"
        ));
        assert!(!verify_known_hosts(
            kh,
            "files.example.com",
            22,
            "ssh-ed25519 AAAAC3Wrong"
        ));
        assert!(!verify_known_hosts(
            kh,
            "unknown.example.com",
            22,
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest"
        ));
    }

    #[tokio::test]
    async fn download_sftp_rejects_authority_bypass_urls() {
        let dir = std::env::temp_dir().join("mltb-sftp-ssrf-test");
        for url in [
            "sftp://public.com?@127.0.0.1/file",
            "sftp://public.com#@127.0.0.1/file",
        ] {
            let res = download_sftp(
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
}
