//! Pure-Rust SSH / SFTP streaming downloader backed by `russh` + `russh-sftp`.

use std::collections::VecDeque;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use mltb_core::BotError;
use russh::client;
use russh_sftp::client::RawSftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::protocol::{FileAttributes, OpenFlags, StatusCode};
use tokio::io::{AsyncWriteExt, BufWriter};
use tracing::{info, warn};

use crate::http::sanitize_filename;
use crate::sftp::url::parse_sftp_url;

/// Number of concurrent `FXP_READ` requests kept in flight over a single SFTP channel.
/// Eliminates the stop-and-wait RTT bottleneck (typically 5x-10x faster on WAN links).
const SFTP_PIPELINE_DEPTH: usize = 16;
const DEFAULT_SFTP_CHUNK_BYTES: u32 = 64 * 1024;
const MAX_SFTP_CHUNK_BYTES: u32 = 256 * 1024;
const WRITE_BUF_BYTES: usize = 4 * 1024 * 1024;
const STALL_TIMEOUT: Duration = Duration::from_secs(60);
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

const REJECT_NONE: u8 = 0;
const REJECT_UNPINNED: u8 = 1;
const REJECT_UNREADABLE: u8 = 2;
const REJECT_MISMATCH: u8 = 3;

/// Return `true` when `SFTP_ALLOW_UNKNOWN_HOSTS` is explicitly enabled (`true`/`1`/`yes`/`on`).
/// Defaults to `false` (fail-closed).
#[must_use]
pub fn allow_unknown_hosts_from_env() -> bool {
    std::env::var("SFTP_ALLOW_UNKNOWN_HOSTS")
        .ok()
        .is_some_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "true" | "1" | "yes" | "on"
            )
        })
}

struct SshClientHandler {
    host: String,
    port: u16,
    known_hosts: Option<String>,
    allow_unknown_hosts: bool,
    reject_reason: Arc<AtomicU8>,
}

/// Check whether `server_openssh` (`"<type> <base64>"`) matches `host`/`port` inside OpenSSH
/// `known_hosts` (supporting both plaintext and hashed `|1|<salt>|<hmac-sha1>` entries).
#[must_use]
pub fn verify_known_hosts(contents: &str, host: &str, port: u16, server_openssh: &str) -> bool {
    let mut parts = server_openssh.split_whitespace();
    let (Some(srv_algo), Some(srv_b64)) = (parts.next(), parts.next()) else {
        return false;
    };
    let host_port_bracketed = format!("[{host}]:{port}");
    let host_lower = host.to_ascii_lowercase();
    let bracketed_lower = host_port_bracketed.to_ascii_lowercase();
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
            if entry.starts_with("|1|") {
                matches_hashed_known_host(entry, host, &host_port_bracketed)
                    || matches_hashed_known_host(entry, &host_lower, &bracketed_lower)
            } else {
                entry.eq_ignore_ascii_case(host) || entry.eq_ignore_ascii_case(&host_port_bracketed)
            }
        });
        if host_matched && algo == srv_algo && b64 == srv_b64 {
            return true;
        }
    }
    false
}

fn matches_hashed_known_host(entry: &str, host: &str, bracketed: &str) -> bool {
    let mut parts = entry.split('|');
    // Format: |1|<base64_salt>|<base64_hmac_sha1>
    let (Some(""), Some("1"), Some(salt_b64), Some(hash_b64), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    let (Some(salt), Some(expected)) = (decode_base64(salt_b64), decode_base64(hash_b64)) else {
        return false;
    };
    if expected.len() != 20 {
        return false;
    }
    let h1 = hmac_sha1(&salt, host.as_bytes());
    let h2 = hmac_sha1(&salt, bracketed.as_bytes());
    ct_eq(&h1, &expected) || ct_eq(&h2, &expected)
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b.is_ascii_whitespace() {
            continue;
        }
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

fn hmac_sha1(key: &[u8], message: &[u8]) -> [u8; 20] {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha1_digest(key);
        key_block[..20].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + message.len());
    for &b in &key_block {
        inner.push(b ^ 0x36);
    }
    inner.extend_from_slice(message);
    let inner_hash = sha1_digest(&inner);

    let mut outer = [0u8; 84];
    for (i, &b) in key_block.iter().enumerate() {
        outer[i] = b ^ 0x5c;
    }
    outer[64..].copy_from_slice(&inner_hash);
    sha1_digest(&outer)
}

/// Pure-Rust FIPS 180-4 SHA-1 used solely for OpenSSH `known_hosts` `|1|` HMAC-SHA1 verification.
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xefcd_ab89;
    let mut h2: u32 = 0x98ba_dcfe;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xc3d2_e1f0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (i, slot) in w.iter_mut().take(16).enumerate() {
            let base = i * 4;
            *slot = u32::from_be_bytes([
                chunk[base],
                chunk[base + 1],
                chunk[base + 2],
                chunk[base + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5a82_7999),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
                _ => (b ^ c ^ d, 0xca62_c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

fn check_host_key_policy(
    known_hosts: Option<&str>,
    allow_unknown_hosts: bool,
    host: &str,
    port: u16,
) -> Result<(), String> {
    if known_hosts.is_none() && !allow_unknown_hosts {
        return Err(format!(
            "SFTP host key verification is required for {host}:{port}. Set SFTP_KNOWN_HOSTS to your OpenSSH known_hosts file (or set SFTP_ALLOW_UNKNOWN_HOSTS=true to allow unpinned hosts)."
        ));
    }
    Ok(())
}

impl client::Handler for SshClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let Some(ref path) = self.known_hosts else {
            if self.allow_unknown_hosts {
                warn!(
                    host = %self.host,
                    port = self.port,
                    "SFTP_ALLOW_UNKNOWN_HOSTS=true; accepting unpinned SSH host key"
                );
                return Ok(true);
            }
            self.reject_reason.store(REJECT_UNPINNED, Ordering::Relaxed);
            warn!(
                host = %self.host,
                port = self.port,
                "SFTP_KNOWN_HOSTS not set and SFTP_ALLOW_UNKNOWN_HOSTS is false; rejecting SSH connection"
            );
            return Ok(false);
        };
        let Ok(contents) = tokio::fs::read_to_string(path).await else {
            self.reject_reason
                .store(REJECT_UNREADABLE, Ordering::Relaxed);
            warn!(path = %path, "failed to read SFTP_KNOWN_HOSTS; rejecting SSH connection");
            return Ok(false);
        };
        let Ok(openssh) = server_public_key.public_key().to_openssh() else {
            self.reject_reason.store(REJECT_MISMATCH, Ordering::Relaxed);
            return Ok(false);
        };
        let ok = verify_known_hosts(&contents, &self.host, self.port, &openssh);
        if !ok {
            self.reject_reason.store(REJECT_MISMATCH, Ordering::Relaxed);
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
    download_sftp_checked(
        url,
        out_dir,
        custom_name,
        cancelled,
        |_| Ok(()),
        on_progress,
    )
    .await
}

/// Download an `sftp://` URL, invoking `on_size_check(remote_size)` after `stat`
/// and **before** opening or reading the remote file.
pub async fn download_sftp_checked<C, F, Fut>(
    url: &str,
    out_dir: &Path,
    custom_name: Option<&str>,
    cancelled: Arc<AtomicBool>,
    on_size_check: C,
    on_progress: F,
) -> Result<SftpDownloadResult, BotError>
where
    C: FnOnce(Option<u64>) -> Result<(), BotError>,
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
    let allow_unknown_hosts = allow_unknown_hosts_from_env();
    check_host_key_policy(
        known_hosts.as_deref(),
        allow_unknown_hosts,
        &target.host,
        target.port,
    )
    .map_err(BotError::Download)?;

    let mut session = None;
    let mut last_err = None;
    let reject_reason = Arc::new(AtomicU8::new(REJECT_NONE));
    for &addr in &addrs {
        reject_reason.store(REJECT_NONE, Ordering::Relaxed);
        let sh = SshClientHandler {
            host: target.host.clone(),
            port: target.port,
            known_hosts: known_hosts.clone(),
            allow_unknown_hosts,
            reject_reason: Arc::clone(&reject_reason),
        };
        match client::connect(Arc::clone(&config), addr, sh).await {
            Ok(s) => {
                session = Some(s);
                break;
            }
            Err(e) => {
                last_err = Some(e);
                if reject_reason.load(Ordering::Relaxed) != REJECT_NONE {
                    break;
                }
            }
        }
    }
    let Some(mut session) = session else {
        let msg = match reject_reason.load(Ordering::Relaxed) {
            REJECT_UNPINNED => format!(
                "SFTP host key verification is required for {}:{}. Set SFTP_KNOWN_HOSTS (or SFTP_ALLOW_UNKNOWN_HOSTS=true).",
                target.host, target.port
            ),
            REJECT_UNREADABLE => {
                "SFTP connection rejected: could not read SFTP_KNOWN_HOSTS file.".to_owned()
            }
            REJECT_MISMATCH => format!(
                "SFTP server host key rejected: key for {}:{} does not match SFTP_KNOWN_HOSTS.",
                target.host, target.port
            ),
            _ => match last_err {
                Some(e) => format!("SFTP SSH connect failed: {e}"),
                None => "SFTP SSH connect failed: no resolved addresses".to_owned(),
            },
        };
        return Err(BotError::Download(msg));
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

    let raw_sftp = Arc::new(RawSftpSession::new(channel.into_stream()));
    raw_sftp.set_timeout(STALL_TIMEOUT.as_secs());
    raw_sftp
        .init()
        .await
        .map_err(|e| BotError::Download(format!("SFTP init failed: {e}")))?;

    let total = raw_sftp
        .stat(&target.remote_path)
        .await
        .ok()
        .and_then(|a| a.attrs.size);
    if let Err(err) = on_size_check(total) {
        let _ = raw_sftp.close_session();
        return Err(err);
    }

    let chunk_size: u32 = raw_sftp
        .limits()
        .await
        .ok()
        .filter(|l| l.max_read_len > 0)
        .and_then(|l| u32::try_from(l.max_read_len).ok())
        .map_or(DEFAULT_SFTP_CHUNK_BYTES, |v| {
            v.clamp(32 * 1024, MAX_SFTP_CHUNK_BYTES)
        });

    let handle_msg = raw_sftp
        .open(
            &target.remote_path,
            OpenFlags::READ,
            FileAttributes::empty(),
        )
        .await
        .map_err(|e| BotError::Download(format!("SFTP open failed: {e}")))?;
    let handle = handle_msg.handle;

    let raw_local = tokio::fs::File::create(&dest)
        .await
        .map_err(|e| BotError::Download(format!("cannot create SFTP output file: {e}")))?;
    let mut local_file = BufWriter::with_capacity(WRITE_BUF_BYTES, raw_local);

    type InFlightRead = (
        u64,
        u32,
        tokio::task::JoinHandle<Result<Vec<u8>, SftpError>>,
    );
    let mut in_flight: VecDeque<InFlightRead> = VecDeque::with_capacity(SFTP_PIPELINE_DEPTH);
    let mut next_offset = 0u64;
    let mut eof_scheduled = false;
    let mut downloaded = 0u64;
    let mut last_emit = Instant::now();

    let queue_reads =
        |queue: &mut VecDeque<InFlightRead>, cursor: &mut u64, eof: &mut bool| {
            while !*eof && queue.len() < SFTP_PIPELINE_DEPTH {
                if let Some(t) = total {
                    if *cursor >= t {
                        *eof = true;
                        break;
                    }
                    let rem = t - *cursor;
                    let req_len = rem.min(u64::from(chunk_size)) as u32;
                    let off = *cursor;
                    *cursor = cursor.saturating_add(u64::from(req_len));
                    let sftp_ref = Arc::clone(&raw_sftp);
                    let h = handle.clone();
                    let jh = tokio::spawn(async move {
                        sftp_ref.read(h, off, req_len).await.map(|d| d.data)
                    });
                    queue.push_back((off, req_len, jh));
                } else {
                    let off = *cursor;
                    let req_len = chunk_size;
                    *cursor = cursor.saturating_add(u64::from(req_len));
                    let sftp_ref = Arc::clone(&raw_sftp);
                    let h = handle.clone();
                    let jh = tokio::spawn(async move {
                        sftp_ref.read(h, off, req_len).await.map(|d| d.data)
                    });
                    queue.push_back((off, req_len, jh));
                }
            }
        };

    queue_reads(&mut in_flight, &mut next_offset, &mut eof_scheduled);

    let mut transfer_err: Option<BotError> = None;
    let mut reached_eof = false;
    while let Some((slot_off, req_len, jh)) = in_flight.pop_front() {
        if cancelled.load(Ordering::Relaxed) {
            jh.abort();
            transfer_err = Some(BotError::Download("Stopped by User!".into()));
            break;
        }
        let data = match tokio::time::timeout(STALL_TIMEOUT, jh).await {
            Ok(Ok(Ok(bytes))) => bytes,
            Ok(Ok(Err(SftpError::Status(st)))) if st.status_code == StatusCode::Eof => {
                break;
            }
            Ok(Ok(Err(e))) => {
                transfer_err = Some(BotError::Download(format!("SFTP read failed: {e}")));
                break;
            }
            Ok(Err(join_err)) => {
                transfer_err = Some(BotError::Download(format!(
                    "SFTP worker failed: {join_err}"
                )));
                break;
            }
            Err(_) => {
                transfer_err = Some(BotError::Download(
                    "SFTP transfer stalled (no data received for 60s)".into(),
                ));
                break;
            }
        };

        if data.is_empty() {
            break;
        }

        if let Err(e) = local_file.write_all(&data).await {
            transfer_err = Some(BotError::Download(format!("SFTP disk write failed: {e}")));
            break;
        }
        let mut written = u64::try_from(data.len()).unwrap_or(0);
        downloaded = downloaded.saturating_add(written);

        // Handle rare short reads from servers whose read cap is below the requested chunk size.
        while written < u64::from(req_len) && !reached_eof {
            if cancelled.load(Ordering::Relaxed) {
                transfer_err = Some(BotError::Download("Stopped by User!".into()));
                break;
            }
            let tail_off = slot_off.saturating_add(written);
            let tail_len = (u64::from(req_len) - written) as u32;
            match tokio::time::timeout(
                STALL_TIMEOUT,
                raw_sftp.read(handle.clone(), tail_off, tail_len),
            )
            .await
            {
                Ok(Ok(d)) if !d.data.is_empty() => {
                    if let Err(e) = local_file.write_all(&d.data).await {
                        transfer_err =
                            Some(BotError::Download(format!("SFTP disk write failed: {e}")));
                        break;
                    }
                    let got = u64::try_from(d.data.len()).unwrap_or(0);
                    written = written.saturating_add(got);
                    downloaded = downloaded.saturating_add(got);
                }
                Ok(Ok(_)) => {
                    reached_eof = true;
                    break;
                }
                Ok(Err(SftpError::Status(st))) if st.status_code == StatusCode::Eof => {
                    reached_eof = true;
                    break;
                }
                Ok(Err(e)) => {
                    transfer_err = Some(BotError::Download(format!("SFTP read failed: {e}")));
                    break;
                }
                Err(_) => {
                    transfer_err = Some(BotError::Download(
                        "SFTP transfer stalled (no data received for 60s)".into(),
                    ));
                    break;
                }
            }
        }
        if transfer_err.is_some() {
            break;
        }

        if !reached_eof {
            queue_reads(&mut in_flight, &mut next_offset, &mut eof_scheduled);
        }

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

    for (_, _, orphan) in in_flight {
        orphan.abort();
    }

    if let Some(err) = transfer_err {
        let _ = local_file.shutdown().await;
        let _ = tokio::fs::remove_file(&dest).await;
        let _ = raw_sftp.close(handle).await;
        let _ = raw_sftp.close_session();
        return Err(err);
    }

    local_file
        .flush()
        .await
        .map_err(|e| BotError::Download(format!("SFTP disk flush failed: {e}")))?;
    drop(local_file);
    let _ = raw_sftp.close(handle).await;
    let _ = raw_sftp.close_session();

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

    #[test]
    fn hmac_sha1_matches_rfc2202_vector() {
        let mac = hmac_sha1(b"Jefe", b"what do ya want for nothing?");
        let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79");
    }

    #[test]
    fn verifies_hashed_known_hosts_entries() {
        let salt: [u8; 20] = [
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
            0x0f, 0x10, 0x11, 0x12, 0x13, 0x14,
        ];
        fn b64_encode(data: &[u8]) -> String {
            const T: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let mut out = String::new();
            for chunk in data.chunks(3) {
                let b0 = chunk[0];
                let b1 = chunk.get(1).copied().unwrap_or(0);
                let b2 = chunk.get(2).copied().unwrap_or(0);
                out.push(T[(b0 >> 2) as usize] as char);
                out.push(T[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
                out.push(if chunk.len() > 1 {
                    T[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char
                } else {
                    '='
                });
                out.push(if chunk.len() > 2 {
                    T[(b2 & 0x3f) as usize] as char
                } else {
                    '='
                });
            }
            out
        }

        let host_mac = hmac_sha1(&salt, b"hashed.example.com");
        let port_mac = hmac_sha1(&salt, b"[alt.example.com]:2222");
        let kh = format!(
            "|1|{}|{} ssh-ed25519 AAAAC3HashedKey\n|1|{}|{} ssh-ed25519 AAAAC3AltHashed\n",
            b64_encode(&salt),
            b64_encode(&host_mac),
            b64_encode(&salt),
            b64_encode(&port_mac),
        );
        assert!(verify_known_hosts(
            &kh,
            "hashed.example.com",
            22,
            "ssh-ed25519 AAAAC3HashedKey"
        ));
        assert!(verify_known_hosts(
            &kh,
            "alt.example.com",
            2222,
            "ssh-ed25519 AAAAC3AltHashed"
        ));
        assert!(!verify_known_hosts(
            &kh,
            "wrong.example.com",
            22,
            "ssh-ed25519 AAAAC3HashedKey"
        ));
        assert!(!verify_known_hosts(
            &kh,
            "hashed.example.com",
            22,
            "ssh-ed25519 AAAAC3WrongKey"
        ));
    }

    #[test]
    fn host_key_policy_rejects_unpinned_by_default_without_leaking_creds() {
        let err = check_host_key_policy(None, false, "files.example.com", 22)
            .err()
            .unwrap_or_default();
        assert!(err.contains("SFTP_KNOWN_HOSTS"));
        assert!(err.contains("SFTP_ALLOW_UNKNOWN_HOSTS"));
        assert!(err.contains("files.example.com:22"));
        assert!(check_host_key_policy(None, true, "files.example.com", 22).is_ok());
        assert!(check_host_key_policy(Some("/path/known_hosts"), false, "h", 22).is_ok());
    }
}
