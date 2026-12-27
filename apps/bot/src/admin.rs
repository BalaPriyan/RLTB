//! Utility and admin commands: `/clean`, `/log`, `/shell`, `/clearlocals` (`/clearloads`),
//! `/stats`, and `/imdb`.
//!
//! All user-facing strings are tokenized in `resources/locales/en.json` via [`mltb_core::ui`].

use std::io::Cursor;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use grammers_client::Client;
use grammers_client::message::{InputMessage, Message as GrMessage};
use grammers_client::update::CallbackQuery;
use mltb_commands::format_duration;
use mltb_core::{BotError, escape_html, ui};
use mltb_downloader::http::{SsrfDnsResolver, ssrf_redirect_policy};
use mltb_scheduler::{format_bytes, format_progress_bar};
use mltb_security::{AccessPolicy, redact_error};
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use mltb_telemetry::SystemStats;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::time::timeout;

use crate::help_ui;
use crate::status_ui::StatusUi;
use crate::ytdl::YtdlManager;

/// Temporary downloads root cleaned by `/clean`.
const DOWNLOAD_ROOT: &str = "downloads";

/// Maximum execution time for `/shell` commands.
const SHELL_TIMEOUT_SECS: u64 = 30;

/// Maximum bytes retained per stream (`stdout` / `stderr`) from `/shell`.
const SHELL_MAX_OUTPUT_BYTES: usize = 256 * 1024;

/// Switch to document upload when `/shell` output exceeds this byte length.
const SHELL_INLINE_LIMIT: usize = 3000;

/// Maximum number of IMDb results shown per search.
const IMDB_MAX_RESULTS: usize = 5;

/// Shared HTTP client for short API calls (`/imdb`, `/speedtest`, `/rss`).
///
/// Enforces SSRF checks on DNS resolution and every redirect hop unless
/// `ALLOW_PRIVATE_URLS=true`.
pub fn create_http_client() -> Result<reqwest::Client, BotError> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let allow_private = mltb_security::allow_private_urls_from_env();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .dns_resolver(Arc::new(SsrfDnsResolver::new(allow_private)))
        .redirect(ssrf_redirect_policy(10, allow_private))
        .user_agent("mltb-rust/0.18")
        .build()
        .map_err(|e| BotError::Config(format!("failed to build HTTP client: {e}")))
}

/// Dedicated high-throughput HTTP client for `rust-http` large-file downloads (10-30 GB+)
/// and MediaFire direct-link resolution.
///
/// Intentionally omits a global request timeout (relying on `connect_timeout` + per-chunk
/// `stall_timeout` inside `HttpDownloader`) so multi-hour downloads never abort at 15s.
/// Enforces SSRF checks on DNS resolution and every redirect hop unless
/// `ALLOW_PRIVATE_URLS=true`.
pub fn create_download_http_client() -> Result<reqwest::Client, BotError> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let allow_private = mltb_security::allow_private_urls_from_env();
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(60))
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Duration::from_secs(90))
        .dns_resolver(Arc::new(SsrfDnsResolver::new(allow_private)))
        .redirect(ssrf_redirect_policy(15, allow_private))
        .user_agent("mltb-rust-http/0.18")
        .build()
        .map_err(|e| BotError::Config(format!("failed to build download HTTP client: {e}")))
}

fn is_owner(access: &AccessPolicy, user_id: Option<i64>) -> bool {
    access.is_owner(user_id)
}

async fn dir_stats(path: &Path) -> (u64, u64) {
    let mut items = 0u64;
    let mut bytes = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(mut rd) = tokio::fs::read_dir(&dir).await else {
            continue;
        };
        while let Ok(Some(entry)) = rd.next_entry().await {
            items += 1;
            let Ok(meta) = entry.metadata().await else {
                continue;
            };
            if meta.is_dir() {
                stack.push(entry.path());
            } else {
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    (items, bytes)
}

/// Entries inside `downloads/` that `/clean` must never remove.
fn should_skip_clean_entry(name: &str, active_gids: &std::collections::HashSet<String>) -> bool {
    name == ".rqbit_session" || active_gids.contains(name)
}

/// Handle `/clean` — remove unused entries inside `downloads/`, skipping active task directories
/// and the shared BitTorrent session directory (`.rqbit_session`).
pub async fn handle_clean(message: &GrMessage, status_ui: &StatusUi, access: &AccessPolicy) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !access.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }

    let active_gids = status_ui.tasks.active_gids().await;
    let root = Path::new(DOWNLOAD_ROOT);
    let mut items = 0u64;
    let mut bytes = 0u64;
    let mut skipped = 0u64;

    if let Err(err) = tokio::fs::create_dir_all(root).await {
        let err_s = escape_html(&err.to_string());
        let text = tpl.render("clean.failed", &[("error", &err_s)]);
        let _ = message.reply(html_message(&text)).await;
        return;
    }

    let mut rd = match tokio::fs::read_dir(root).await {
        Ok(r) => r,
        Err(err) => {
            let err_s = escape_html(&err.to_string());
            let text = tpl.render("clean.failed", &[("error", &err_s)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };

    while let Ok(Some(entry)) = rd.next_entry().await {
        let name = entry.file_name().to_string_lossy().into_owned();
        if should_skip_clean_entry(&name, &active_gids) {
            skipped += 1;
            continue;
        }
        let path = entry.path();
        let Ok(meta) = entry.metadata().await else {
            continue;
        };
        if meta.is_dir() {
            let (sub_items, sub_bytes) = dir_stats(&path).await;
            if tokio::fs::remove_dir_all(&path).await.is_ok() {
                items = items.saturating_add(sub_items + 1);
                bytes = bytes.saturating_add(sub_bytes);
            }
        } else if tokio::fs::remove_file(&path).await.is_ok() {
            items = items.saturating_add(1);
            bytes = bytes.saturating_add(meta.len());
        }
    }

    let items_s = items.to_string();
    let size_s = format_bytes(bytes);
    let skipped_line = if skipped > 0 {
        tpl.render("clean.skipped_line", &[("count", &skipped.to_string())])
    } else {
        String::new()
    };
    let text = tpl.render(
        "clean.done",
        &[
            ("items", &items_s),
            ("size", &size_s),
            ("skipped", &skipped_line),
        ],
    );
    let _ = message.reply(html_message(&text)).await;
}

/// Handle `/log` — upload the configured log file as a Telegram document.
pub async fn handle_log(
    client: &Client,
    message: &GrMessage,
    log_file: &str,
    access: &AccessPolicy,
    secrets: &[String],
) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !access.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }

    let safe_path = escape_html(log_file);
    let path = Path::new(log_file);
    let meta = match tokio::fs::metadata(path).await {
        Ok(m) => m,
        Err(_) => {
            let text = tpl.render("log.missing", &[("path", &safe_path)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };
    if meta.len() == 0 {
        let text = tpl.render("log.empty", &[("path", &safe_path)]);
        let _ = message.reply(html_message(&text)).await;
        return;
    }

    let Ok(Some(peer)) = message.peer_ref().await else {
        let _ = message
            .reply(html_message(tpl.get("common.unknown_peer")))
            .await;
        return;
    };

    let raw_log = match tokio::fs::read_to_string(path).await {
        Ok(s) => s,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };
    let redacted_log = redact_error(&raw_log, secrets);
    let tmp_log = std::env::temp_dir().join(format!(
        "mltb_log_redacted_{}_{}.txt",
        std::process::id(),
        message.id()
    ));
    if let Err(err) = tokio::fs::write(&tmp_log, redacted_log.as_bytes()).await {
        let clean = escape_html(&redact_error(&err, secrets));
        let text = tpl.render("common.error_prefix", &[("error", &clean)]);
        let _ = message.reply(html_message(&text)).await;
        return;
    }

    let upload_res = client.upload_file(&tmp_log).await;
    let _ = tokio::fs::remove_file(&tmp_log).await;
    let uploaded = match upload_res {
        Ok(u) => u,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };

    let caption = tpl.render("log.caption", &[("path", log_file)]);
    let mut bm = ButtonMaker::new();
    bm.data_button(
        tpl.get("buttons.log_display"),
        "ld:show",
        ButtonPosition::Header,
    );
    let msg = InputMessage::new()
        .text(caption)
        .file(uploaded)
        .reply_markup(bm.build_menu(1, 1, 1))
        .link_preview(false);
    if let Err(err) = client.send_message(peer, msg).await {
        let clean = escape_html(&redact_error(&err, secrets));
        let text = tpl.render("common.error_prefix", &[("error", &clean)]);
        let _ = message.reply(html_message(&text)).await;
    }
}

fn truncate_utf8_chars(s: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i >= max_chars {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

/// Handle `ld:show` / `ld:cl` callbacks for the inline `≡ Log Display` button on `/log`.
pub async fn handle_log_display_callback(
    client: &Client,
    query: &CallbackQuery,
    parts: &[&str],
    log_file: &str,
    access: &AccessPolicy,
    secrets: &[String],
) {
    let tpl = ui();
    let user_id = query.sender_id().bot_api_dialog_id();
    let op = parts.get(1).copied().unwrap_or("");
    tracing::info!(op, user_id = ?user_id, "handling log display callback");

    if !access.can_admin(user_id) {
        let _ = query
            .answer()
            .alert(tpl.get("common.owner_only"))
            .send()
            .await;
        return;
    }

    if op == "cl" {
        let _ = query.answer().send().await;
        match query.load_message().await {
            Ok(msg) => {
                if let Err(err) = msg.delete().await {
                    tracing::warn!(error = %redact_error(&err, secrets), "failed to delete log display msg");
                }
            }
            Err(err) => {
                tracing::warn!(error = %redact_error(&err, secrets), "failed to load log display msg for delete");
            }
        }
        return;
    }

    let raw = match tokio::fs::read_to_string(log_file).await {
        Ok(s) => s,
        Err(err) => {
            let clean = redact_error(&err, secrets);
            tracing::warn!(error = %clean, path = log_file, "failed to read log file");
            let alert = truncate_utf8_chars(&clean, 190);
            let _ = query.answer().alert(alert).send().await;
            return;
        }
    };
    if raw.trim().is_empty() {
        let msg_text = tpl.render("log.empty", &[("path", log_file)]);
        let alert = truncate_utf8_chars(&msg_text, 190);
        let _ = query.answer().alert(alert).send().await;
        return;
    }

    let redacted = redact_error(&raw, secrets);
    let tail = tail_utf8(&redacted, 3400).trim_end();
    let safe_path = escape_html(log_file);
    let safe_tail = escape_html(tail);
    let text = tpl.render(
        "log.display_header",
        &[("path", &safe_path), ("content", &safe_tail)],
    );
    let close_markup = || {
        let mut bm = ButtonMaker::new();
        bm.data_button(tpl.get("buttons.close"), "ld:cl", ButtonPosition::Footer);
        bm.build_menu(1, 1, 1)
    };

    // Prefer `query.answer().reply(...)` (avoids `load_message()` / `getMessages` on document msgs).
    if let Err(reply_err) = query
        .answer()
        .reply(html_message(&text).reply_markup(close_markup()))
        .await
    {
        tracing::warn!(
            error = %redact_error(&reply_err, secrets),
            "log display answer.reply failed, falling back to send_message"
        );
        match query.peer_ref().await {
            Ok(Some(peer)) => {
                if let Err(send_err) = client
                    .send_message(peer, html_message(&text).reply_markup(close_markup()))
                    .await
                {
                    tracing::warn!(
                        error = %redact_error(&send_err, secrets),
                        "log display fallback send_message failed"
                    );
                }
            }
            Ok(None) => tracing::warn!("log display could not resolve peer_ref"),
            Err(peer_err) => {
                tracing::warn!(
                    error = %redact_error(&peer_err, secrets),
                    "log display peer_ref lookup failed"
                );
            }
        }
    }
}

fn tail_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut start = input.len() - max_bytes;
    while !input.is_char_boundary(start) && start < input.len() {
        start += 1;
    }
    &input[start..]
}

const SHELL_STRIPPED_ENV_VARS: &[&str] = &[
    "BOT_TOKEN",
    "TELEGRAM_HASH",
    "TELEGRAM_API",
    "DATABASE_URL",
    "USER_SESSION_STRING",
    "SFTP_KNOWN_HOSTS",
];

fn is_secret_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    SHELL_STRIPPED_ENV_VARS.contains(&upper.as_str())
        || upper.contains("TOKEN")
        || upper.contains("SECRET")
        || upper.contains("PASSWORD")
        || upper.contains("API_KEY")
        || upper.ends_with("_HASH")
}

struct ShellOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_truncated: bool,
    stderr_truncated: bool,
}

enum ShellExecError {
    Spawn(std::io::Error),
    TimedOut,
}

async fn read_capped<R: AsyncRead + Unpin>(mut reader: R, max_bytes: usize) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut buf = [0u8; 4096];
    while let Ok(n) = reader.read(&mut buf).await {
        if n == 0 {
            break;
        }
        if out.len() < max_bytes {
            let take = (max_bytes - out.len()).min(n);
            out.extend_from_slice(&buf[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    (out, truncated)
}

async fn kill_process_tree(pid: Option<u32>) {
    let Some(pid) = pid else {
        return;
    };
    #[cfg(unix)]
    {
        let target = format!("-{pid}");
        let _ = Command::new("kill")
            .args(["-KILL", "--", &target])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    #[cfg(windows)]
    {
        let pid_s = pid.to_string();
        let _ = Command::new("taskkill")
            .args(["/F", "/T", "/PID", &pid_s])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
}

async fn run_shell_command(
    cmd: &str,
    timeout_dur: Duration,
    max_bytes: usize,
) -> Result<ShellOutput, ShellExecError> {
    let mut command = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    };
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);

    for (k, _) in std::env::vars_os() {
        if let Some(name) = k.to_str()
            && is_secret_env_key(name)
        {
            command.env_remove(name);
        }
    }

    let mut child = command.spawn().map_err(ShellExecError::Spawn)?;
    let child_pid = child.id();
    let stdout_task = child
        .stdout
        .take()
        .map(|s| tokio::spawn(read_capped(s, max_bytes)));
    let stderr_task = child
        .stderr
        .take()
        .map(|s| tokio::spawn(read_capped(s, max_bytes)));

    if timeout(timeout_dur, child.wait()).await.is_err() {
        kill_process_tree(child_pid).await;
        let _ = child.kill().await;
        let _ = child.wait().await;
        if let Some(t) = stdout_task {
            t.abort();
        }
        if let Some(t) = stderr_task {
            t.abort();
        }
        return Err(ShellExecError::TimedOut);
    }

    let (stdout, stdout_truncated) = match stdout_task {
        Some(t) => t.await.unwrap_or_default(),
        None => (Vec::new(), false),
    };
    let (stderr, stderr_truncated) = match stderr_task {
        Some(t) => t.await.unwrap_or_default(),
        None => (Vec::new(), false),
    };
    Ok(ShellOutput {
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
    })
}

/// Handle `/shell <command>` — strictly restricted to the configured `OWNER_ID`
/// and gated behind `ENABLE_SHELL=true`.
pub async fn handle_shell(
    client: &Client,
    message: &GrMessage,
    args: &str,
    access: &AccessPolicy,
    cmd_suffix: &str,
    enable_shell: bool,
    secrets: &[String],
) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !is_owner(access, user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    if !enable_shell {
        let _ = message
            .reply(html_message(
                "▲ <code>/shell</code> is disabled (set <code>ENABLE_SHELL=true</code> to enable).",
            ))
            .await;
        return;
    }

    let cmd = args.trim();
    if cmd.is_empty() {
        help_ui::send_command_help(message, "shell", cmd_suffix).await;
        return;
    }

    let output = match run_shell_command(
        cmd,
        Duration::from_secs(SHELL_TIMEOUT_SECS),
        SHELL_MAX_OUTPUT_BYTES,
    )
    .await
    {
        Ok(out) => out,
        Err(ShellExecError::Spawn(err)) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
        Err(ShellExecError::TimedOut) => {
            let secs_s = SHELL_TIMEOUT_SECS.to_string();
            let text = tpl.render("shell.timeout", &[("secs", &secs_s)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };

    let stdout_raw = String::from_utf8_lossy(&output.stdout);
    let stderr_raw = String::from_utf8_lossy(&output.stderr);
    let mut stdout = redact_error(&stdout_raw, secrets);
    let mut stderr = redact_error(&stderr_raw, secrets);
    if output.stdout_truncated {
        stdout.push_str("\n... [truncated]");
    }
    if output.stderr_truncated {
        stderr.push_str("\n... [truncated]");
    }

    let mut plain_for_file = String::new();
    let mut html_reply = String::new();
    if !stdout.is_empty() {
        plain_for_file.push_str(&format!("Stdout\n{stdout}\n"));
        html_reply
            .push_str(&tpl.render("shell.stdout_header", &[("output", &escape_html(&stdout))]));
    }
    if !stderr.is_empty() {
        plain_for_file.push_str(&format!("Stderr\n{stderr}"));
        html_reply
            .push_str(&tpl.render("shell.stderr_header", &[("output", &escape_html(&stderr))]));
    }

    if plain_for_file.len() > SHELL_INLINE_LIMIT {
        let Ok(Some(peer)) = message.peer_ref().await else {
            let _ = message
                .reply(html_message(tpl.get("common.unknown_peer")))
                .await;
            return;
        };
        let bytes = plain_for_file.into_bytes();
        let len = bytes.len();
        let mut cursor = Cursor::new(bytes);
        match client
            .upload_stream(&mut cursor, len, "shell_output.txt".to_owned())
            .await
        {
            Ok(uploaded) => {
                let caption = tpl.render("shell.output_caption", &[("cmd", cmd)]);
                let _ = client
                    .send_message(
                        peer,
                        InputMessage::new()
                            .text(caption)
                            .file(uploaded)
                            .link_preview(false),
                    )
                    .await;
            }
            Err(err) => {
                let clean = escape_html(&redact_error(&err, secrets));
                let text = tpl.render("common.error_prefix", &[("error", &clean)]);
                let _ = message.reply(html_message(&text)).await;
            }
        }
    } else if !plain_for_file.trim().is_empty() {
        let _ = message.reply(html_message(&html_reply)).await;
    } else {
        let _ = message.reply(html_message(tpl.get("shell.no_reply"))).await;
    }
}

/// Handle `/clearlocals` (alias `/clearloads`) — clear cached interactive sessions for this chat.
pub async fn handle_clearlocals(message: &GrMessage, ytdl: &YtdlManager, access: &AccessPolicy) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    if !access.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }
    let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
    let count = ytdl.clear_sessions_for_chat(chat_id).await;
    let count_s = count.to_string();
    let text = tpl.render("clearlocals.done", &[("count", &count_s)]);
    let _ = message.reply(html_message(&text)).await;
}

/// Handle `/stats` — report uptime, OS uptime, CPU%, cores, disk, net I/O, RAM, swap, and tool versions.
pub async fn handle_stats(message: &GrMessage, status_ui: &Arc<StatusUi>) {
    let tpl = ui();
    let na = tpl.get("stats.unavailable");
    let stats = SystemStats::collect(status_ui.uptime_secs()).await;

    let fmt_opt_bytes = |v: Option<u64>| v.map(format_bytes).unwrap_or_else(|| na.to_owned());
    let fmt_opt_pct = |v: Option<f64>| {
        v.map(|p| format!("{p:.1}%"))
            .unwrap_or_else(|| na.to_owned())
    };

    let uptime = format_duration(stats.uptime_secs);
    let os_uptime = stats
        .os_uptime_secs
        .map(format_duration)
        .unwrap_or_else(|| na.to_owned());
    let cores = stats.cpu_cores.to_string();
    let cpu_pct = fmt_opt_pct(stats.cpu_pct);
    let cpu_bar = format_progress_bar(stats.cpu_pct.unwrap_or(0.0));
    let disk_total = fmt_opt_bytes(stats.disk_total);
    let disk_used = fmt_opt_bytes(stats.disk_used);
    let disk_free = fmt_opt_bytes(stats.disk_free);
    let disk_pct = fmt_opt_pct(stats.disk_pct);
    let disk_bar = format_progress_bar(stats.disk_pct.unwrap_or(0.0));
    let net_tx = fmt_opt_bytes(stats.net_tx_bytes);
    let net_rx = fmt_opt_bytes(stats.net_rx_bytes);
    let ram_pct = fmt_opt_pct(stats.ram_pct);
    let ram_bar = format_progress_bar(stats.ram_pct.unwrap_or(0.0));
    let mem_total = fmt_opt_bytes(stats.mem_total);
    let mem_free = fmt_opt_bytes(stats.mem_free);
    let mem_used = fmt_opt_bytes(stats.mem_used);
    let swap_total = fmt_opt_bytes(stats.swap_total);
    let swap_pct = fmt_opt_pct(stats.swap_pct);
    let swap_bar = format_progress_bar(stats.swap_pct.unwrap_or(0.0));
    let ffmpeg = stats.ffmpeg_version.as_deref().unwrap_or(na);
    let node = stats.node_version.as_deref().unwrap_or(na);
    let bot_version = env!("CARGO_PKG_VERSION");

    let text = tpl.render(
        "stats.body",
        &[
            ("uptime", &uptime),
            ("os_uptime", &os_uptime),
            ("os", stats.os),
            ("arch", stats.arch),
            ("cores", &cores),
            ("cpu_pct", &cpu_pct),
            ("cpu_bar", &cpu_bar),
            ("disk_total", &disk_total),
            ("disk_used", &disk_used),
            ("disk_free", &disk_free),
            ("disk_pct", &disk_pct),
            ("disk_bar", &disk_bar),
            ("net_tx", &net_tx),
            ("net_rx", &net_rx),
            ("ram_pct", &ram_pct),
            ("ram_bar", &ram_bar),
            ("mem_total", &mem_total),
            ("mem_free", &mem_free),
            ("mem_used", &mem_used),
            ("swap_total", &swap_total),
            ("swap_pct", &swap_pct),
            ("swap_bar", &swap_bar),
            ("bot_version", bot_version),
            ("ffmpeg", ffmpeg),
            ("node", node),
        ],
    );

    let _ = message.reply(html_message(&text)).await;
}

/// Parsed IMDb suggestion item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImdbItem {
    pub id: String,
    pub title: String,
    pub year: Option<u64>,
    pub kind: Option<String>,
    pub rank: Option<u64>,
    pub stars: Option<String>,
    pub poster_url: Option<String>,
}

/// RFC 3986 percent-encoding for URL path segments.
#[must_use]
pub fn encode_path_segment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            let hi = b >> 4;
            let lo = b & 0x0f;
            out.push(hex_upper(hi));
            out.push(hex_upper(lo));
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => '0',
    }
}

/// Parse IMDb suggestion JSON (`https://v3.sg.media-imdb.com/suggestion/x/<query>.json`).
#[must_use]
pub fn parse_imdb_response(body: &serde_json::Value, max_items: usize) -> Vec<ImdbItem> {
    let Some(entries) = body.get("d").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|item| {
            let id = item.get("id").and_then(serde_json::Value::as_str)?;
            if !(id.starts_with("tt")
                && id.len() > 2
                && id[2..].bytes().all(|b| b.is_ascii_digit()))
            {
                return None;
            }
            let title = item.get("l").and_then(serde_json::Value::as_str)?;
            let year = item.get("y").and_then(serde_json::Value::as_u64);
            let kind = item
                .get("qid")
                .or_else(|| item.get("q"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            let rank = item.get("rank").and_then(serde_json::Value::as_u64);
            let stars = item
                .get("s")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned);
            let poster_url = item
                .get("i")
                .and_then(|i| i.get("imageUrl"))
                .and_then(serde_json::Value::as_str)
                .filter(|u| u.starts_with("https://"))
                .map(str::to_owned);
            Some(ImdbItem {
                id: id.to_owned(),
                title: title.to_owned(),
                year,
                kind,
                rank,
                stars,
                poster_url,
            })
        })
        .take(max_items)
        .collect()
}

/// Handle `/imdb <query>` — search titles via the public IMDb suggestion endpoint.
pub async fn handle_imdb(
    http: &reqwest::Client,
    message: &GrMessage,
    args: &str,
    cmd_suffix: &str,
    secrets: &[String],
) {
    let tpl = ui();
    let query = args.trim();
    if query.is_empty() {
        help_ui::send_command_help(message, "imdb", cmd_suffix).await;
        return;
    }

    let encoded = encode_path_segment(query);
    let url = format!("https://v3.sg.media-imdb.com/suggestion/x/{encoded}.json");
    let resp = match http.get(&url).send().await {
        Ok(r) => r,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };
    let resp = match resp.error_for_status() {
        Ok(r) => r,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };
    let json: serde_json::Value = match resp.json().await {
        Ok(v) => v,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }
    };

    let safe_query = escape_html(query);
    let items = parse_imdb_response(&json, IMDB_MAX_RESULTS);
    if items.is_empty() {
        let text = tpl.render("imdb.not_found", &[("query", &safe_query)]);
        let _ = message.reply(html_message(&text)).await;
        return;
    }

    let no_year = tpl.get("imdb.no_year");
    let no_type = tpl.get("imdb.no_type");
    let mut text = tpl.render("imdb.header", &[("query", &safe_query)]);
    let mut bm = ButtonMaker::new();
    for (idx, item) in items.iter().enumerate() {
        let index = (idx + 1).to_string();
        let year = item
            .year
            .map(|y| y.to_string())
            .unwrap_or_else(|| no_year.to_owned());
        let kind = escape_html(item.kind.as_deref().unwrap_or(no_type));
        let rank = item
            .rank
            .map(|r| tpl.render("imdb.rank_suffix", &[("rank", &r.to_string())]))
            .unwrap_or_default();
        let stars = item
            .stars
            .as_deref()
            .map(|s| tpl.render("imdb.stars_prefix", &[("stars", &escape_html(s))]))
            .unwrap_or_default();
        let title = escape_html(&item.title);
        text.push_str(&tpl.render(
            "imdb.item",
            &[
                ("index", &index),
                ("title", &title),
                ("year", &year),
                ("kind", &kind),
                ("rank", &rank),
                ("stars", &stars),
                ("id", &item.id),
            ],
        ));
        if idx == 0 {
            bm.url_button(
                format!("IMDb: {}", item.title),
                format!("https://www.imdb.com/title/{}/", item.id),
                ButtonPosition::Header,
            );
            if let Some(poster) = &item.poster_url {
                bm.url_button("Poster", poster.clone(), ButtonPosition::Header);
            }
        }
    }

    let _ = message
        .reply(html_message(&text).reply_markup(bm.build_menu(2, 2, 2)))
        .await;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn encodes_imdb_query_segment() {
        assert_eq!(
            encode_path_segment("The Matrix 1999"),
            "The%20Matrix%201999"
        );
        assert_eq!(encode_path_segment("a/b?c&d"), "a%2Fb%3Fc%26d");
        assert_eq!(encode_path_segment("dune-part_2.0~"), "dune-part_2.0~");
    }

    #[test]
    fn clean_skips_active_gids_and_rqbit_session() {
        let active: std::collections::HashSet<String> = ["g0001".to_owned()].into_iter().collect();
        assert!(should_skip_clean_entry(".rqbit_session", &active));
        assert!(should_skip_clean_entry("g0001", &active));
        assert!(!should_skip_clean_entry("g0002", &active));
    }

    #[test]
    fn parses_imdb_titles_only() {
        let body = serde_json::json!({
            "d": [
                {
                    "id": "nm0000206",
                    "l": "Keanu Reeves"
                },
                {
                    "id": "tt0133093",
                    "l": "The Matrix",
                    "y": 1999,
                    "qid": "movie",
                    "s": "Keanu Reeves, Laurence Fishburne"
                },
                {
                    "id": "tt0234215",
                    "l": "The Matrix Reloaded",
                    "y": 2003,
                    "q": "feature"
                }
            ]
        });
        let items = parse_imdb_response(&body, 5);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].id, "tt0133093");
        assert_eq!(items[0].title, "The Matrix");
        assert_eq!(items[0].year, Some(1999));
        assert_eq!(items[0].kind.as_deref(), Some("movie"));
        assert_eq!(
            items[0].stars.as_deref(),
            Some("Keanu Reeves, Laurence Fishburne")
        );
        assert_eq!(items[1].id, "tt0234215");
        assert_eq!(items[1].kind.as_deref(), Some("feature"));
        assert!(items[1].stars.is_none());
    }

    #[test]
    fn builds_http_client_without_panic() {
        let _client = create_http_client().unwrap();
        let _dl_client = create_download_http_client().unwrap();
    }

    #[test]
    fn tail_utf8_respects_char_boundaries() {
        assert_eq!(tail_utf8("abc", 10), "abc");
        let text = "a🎬b";
        // "🎬" is 4 bytes; slicing from byte 2 lands mid-emoji and advances safely.
        assert_eq!(tail_utf8(text, 3), "b");
    }

    #[test]
    fn identifies_secret_env_keys_to_strip() {
        for key in [
            "BOT_TOKEN",
            "TELEGRAM_HASH",
            "TELEGRAM_API",
            "DATABASE_URL",
            "USER_SESSION_STRING",
            "SFTP_KNOWN_HOSTS",
            "MY_API_KEY",
            "DB_PASSWORD",
            "CUSTOM_SECRET",
        ] {
            assert!(is_secret_env_key(key), "expected secret key: {key}");
        }
        for safe in ["PATH", "HOME", "TEMP", "USERPROFILE", "RUST_LOG"] {
            assert!(!is_secret_env_key(safe), "expected safe key: {safe}");
        }
    }

    #[tokio::test]
    async fn run_shell_command_caps_output() {
        let cmd = if cfg!(windows) {
            "for /L %i in (1,1,200) do @echo AAAAAAAAAAAAAAAA"
        } else {
            "head -c 4096 /dev/zero | tr '\\0' 'A'"
        };
        let out = run_shell_command(cmd, Duration::from_secs(10), 1024)
            .await
            .ok()
            .unwrap();
        assert_eq!(out.stdout.len(), 1024);
        assert!(out.stdout_truncated);
        assert!(!out.stderr_truncated);
    }

    #[tokio::test]
    async fn run_shell_command_kills_timed_out_child_tree() {
        let marker =
            std::env::temp_dir().join(format!("mltb_shell_timeout_{}.txt", std::process::id()));
        let _ = tokio::fs::remove_file(&marker).await;
        let marker_str = marker.to_string_lossy().into_owned();
        let cmd = if cfg!(windows) {
            format!("for /L %i in (1,1,100) do @(echo x>>{marker_str} & ping -n 2 127.0.0.1 >nul)")
        } else {
            format!("sh -c 'while true; do echo x >> \"{marker_str}\"; sleep 0.1; done'")
        };

        let res =
            run_shell_command(&cmd, Duration::from_millis(1200), SHELL_MAX_OUTPUT_BYTES).await;
        assert!(matches!(res, Err(ShellExecError::TimedOut)));

        // Allow any in-flight flush to settle, confirm the child actually ran,
        // and verify no further writes occur after tree/group termination.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let size_after_kill = tokio::fs::metadata(&marker)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        assert!(size_after_kill > 0, "child process never wrote marker file");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let size_later = tokio::fs::metadata(&marker)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        let _ = tokio::fs::remove_file(&marker).await;
        assert_eq!(
            size_after_kill, size_later,
            "timed-out child process kept writing after kill ({size_after_kill} -> {size_later})"
        );
    }

    #[test]
    fn parse_imdb_response_rejects_malformed_ids_and_truncates_alerts() {
        let body = serde_json::json!({
            "d": [
                { "id": "tt0133093", "l": "The Matrix", "y": 1999 },
                { "id": "tt123\" onclick=\"x", "l": "Bad ID", "y": 2000 },
                { "id": "tt", "l": "Empty Digits", "y": 2001 }
            ]
        });
        let items = parse_imdb_response(&body, 5);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "tt0133093");
        assert_eq!(truncate_utf8_chars("ééééé", 3), "ééé…");
    }
}
