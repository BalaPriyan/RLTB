//! `/leech` (alias `/l`) multi-backend, multi-link leecher matching Python's `mirror_leech.py`:
//! - Bulk / multi-link (`-b`, `-b start:end`, multi-line URLs, replied `.txt` link list)
//! - Direct link resolvers (Pixeldrain, GitHub blob, Dropbox, GDrive public, MediaFire)
//! - `magnet:?` / `.torrent` URL / replied `.torrent` document → `librqbit`
//! - `ftp://` / `ftps://` → `suppaftp` (`tokio-rustls-ring`)
//! - `sftp://` → `russh` + `russh-sftp`
//! - Replied Telegram media (video/document/audio/photo) → `grammers` streaming download
//! - `http://` / `https://` → native `rust-http` engine
//! - Per-task flags: `-n`, `-c`, `-au`, `-ap`, `-h`, `-doc`, `-med`, `-sp`, `-ses`, `-ns`, `-f`, `-fd`, `-fu`

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use grammers_client::Client;
use grammers_client::media::Media;
use grammers_client::message::Message as GrMessage;
use mltb_config::environment::parse_name_substitutions;
use mltb_core::{escape_html, ui};
use mltb_database::MongoDatabase;
use mltb_downloader::common::{
    format_bytes, is_ftp_url, is_magnet, is_sftp_url, is_torrent_url, validate_media_url,
};
use mltb_downloader::direct_links::resolve_direct_link;
use mltb_downloader::ftp::{download_ftp_checked, parse_ftp_url};
use mltb_downloader::http::{
    DEFAULT_CONNECTIONS, DownloadMode, HttpDownloadConfig, HttpDownloader,
};
use mltb_downloader::sftp::{download_sftp_checked, parse_sftp_url};
use mltb_downloader::torrent::{TorrentEngine, TorrentSource};
use mltb_scheduler::{TaskRecord, TaskStatus};
use mltb_security::redact_error;
use mltb_telegram::html_message;
use mltb_uploader::telegram::{
    AlbumItem, HybridUploadContext, MAX_ALBUM_ITEMS, UploadOptions, is_dm_unreachable_error,
    upload_file_hybrid_with_id, upload_media_group_hybrid_with_id,
};
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::help_ui;
use crate::settings_store::SettingsStore;
use crate::status_ui::StatusUi;
use crate::transfer_opts::{
    DiskTracker, QueueLimits, RESERVE_UNKNOWN_TASK_BYTES, apply_name_substitute, apply_prefix,
    check_upload_capability, completion_markup, dm_start_markup, dump_message_link,
    ensure_dm_started, is_extension_allowed, peak_disk_bytes_for_files, render_leech_caption,
    resolve_upload_targets, split_file_if_needed_with_progress,
};
use crate::user_client::UserSessionHandle;

const DOWNLOAD_ROOT: &str = "downloads";
const MAX_BULK_LINKS: usize = 100;
const TG_DL_CHUNK_BYTES: i32 = 512 * 1024;
const TG_DL_MAX_TRANSIENT_RETRIES: usize = 8;

/// Truncate long error strings cleanly on a UTF-8 boundary so HTML replies never exceed
/// Telegram's 4096-character `MESSAGE_TOO_LONG` limit after escaping.
#[must_use]
pub(crate) fn truncate_error_for_telegram(msg: &str, max_bytes: usize) -> &str {
    if msg.len() <= max_bytes {
        return msg;
    }
    let mut idx = max_bytes;
    while idx > 0 && !msg.is_char_boundary(idx) {
        idx -= 1;
    }
    &msg[..idx]
}

/// Reply with a pre-built `InputMessage`, retrying on `FLOOD_WAIT` and transient MTProto
/// socket drops while logging permanently failed deliveries instead of dropping errors.
pub(crate) async fn reply_html_with_retry(
    msg: &GrMessage,
    input: grammers_client::message::InputMessage,
    secrets: &[String],
    context: &str,
) {
    for attempt in 0..5 {
        match msg.reply(input.clone()).await {
            Ok(_) => return,
            Err(err) => {
                let s = redact_error(&err, secrets);
                let delay = if let Some(wait_secs) = mltb_telegram::parse_flood_wait_secs(&s)
                    && wait_secs <= 60
                {
                    mltb_telegram::flood_wait_delay(wait_secs)
                } else if is_transient_mtproto_error(&s) {
                    std::time::Duration::from_secs(2)
                } else {
                    warn!(context, error = %s, "failed to send reply");
                    return;
                };
                if attempt == 4 {
                    warn!(context, error = %s, "exhausted retries sending reply");
                    return;
                }
                tokio::time::sleep(delay).await;
            }
        }
    }
}

/// Return `true` for temporary MTProto/socket disconnects that usually recover in seconds.
pub(crate) fn is_transient_mtproto_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("os error 10051")
        || lower.contains("unreachable network")
        || lower.contains("senderpoolrunner was dropped")
        || lower.contains("connection reset")
        || lower.contains("connection aborted")
        || lower.contains("broken pipe")
        || lower.contains("timed out")
        || lower.contains("unexpected eof")
}

/// Parsed arguments for `/leech <url|magnet> [flags...]`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeechArgs {
    pub url: Option<String>,
    pub custom_name: Option<String>,
    pub connections: usize,
    pub is_bulk: bool,
    pub bulk_start: usize,
    pub bulk_end: usize,
    pub auth_user: Option<String>,
    pub auth_pass: Option<String>,
    pub headers: Vec<(String, String)>,
    pub as_doc: bool,
    pub as_med: bool,
    pub split_size: Option<u64>,
    pub split_ext_suffix: bool,
    pub name_sub: Option<String>,
    pub force_dl: bool,
    pub force_up: bool,
}

/// Download backend chosen from the input target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeechBackend {
    Http,
    TorrentUrl,
    TorrentFile,
    Ftp,
    Sftp,
    TelegramMedia,
}

impl LeechBackend {
    fn tool_name(self) -> &'static str {
        match self {
            Self::Http => "rust-http",
            Self::TorrentUrl | Self::TorrentFile => "librqbit",
            Self::Ftp => "rust-ftp",
            Self::Sftp => "rust-sftp",
            Self::TelegramMedia => "grammers",
        }
    }
}

fn is_flag(tok: &str) -> bool {
    matches!(
        tok,
        "-n" | "-c"
            | "-b"
            | "-au"
            | "-ap"
            | "-h"
            | "-doc"
            | "-med"
            | "-sp"
            | "-ses"
            | "-ns"
            | "-f"
            | "-fd"
            | "-fu"
    )
}

/// Parse Python-parity `/leech` arguments and flags.
#[must_use]
pub fn parse_leech_args(raw: &str) -> LeechArgs {
    let mut out = LeechArgs {
        connections: DEFAULT_CONNECTIONS,
        ..LeechArgs::default()
    };
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    let mut i = 0;
    while i < tokens.len() {
        match tokens[i] {
            "-doc" => {
                out.as_doc = true;
                i += 1;
            }
            "-med" => {
                out.as_med = true;
                i += 1;
            }
            "-ses" => {
                out.split_ext_suffix = true;
                i += 1;
            }
            "-f" => {
                out.force_dl = true;
                out.force_up = true;
                i += 1;
            }
            "-fd" => {
                out.force_dl = true;
                i += 1;
            }
            "-fu" => {
                out.force_up = true;
                i += 1;
            }
            "-b" => {
                out.is_bulk = true;
                if let Some(next) = tokens.get(i + 1)
                    && !is_flag(next)
                    && next.contains(':')
                {
                    let (s_str, e_str) = next.split_once(':').unwrap_or(("", ""));
                    out.bulk_start = s_str.parse::<usize>().unwrap_or(0);
                    out.bulk_end = e_str.parse::<usize>().unwrap_or(0);
                    i += 2;
                } else {
                    i += 1;
                }
            }
            "-c" if i + 1 < tokens.len() => {
                if let Ok(n) = tokens[i + 1].parse::<usize>() {
                    out.connections = n.clamp(1, 16);
                }
                i += 2;
            }
            "-sp" if i + 1 < tokens.len() => {
                if let Some(n) = mltb_config::environment::parse_size_bytes(tokens[i + 1]) {
                    out.split_size = Some(n);
                }
                i += 2;
            }
            "-au" if i + 1 < tokens.len() => {
                out.auth_user = Some(tokens[i + 1].to_owned());
                i += 2;
            }
            "-ap" if i + 1 < tokens.len() => {
                out.auth_pass = Some(tokens[i + 1].to_owned());
                i += 2;
            }
            "-n" | "-h" | "-ns" if i + 1 < tokens.len() => {
                let flag = tokens[i];
                let mut parts = Vec::new();
                i += 1;
                while i < tokens.len() && !is_flag(tokens[i]) {
                    parts.push(tokens[i]);
                    i += 1;
                }
                let joined = parts.join(" ").trim().to_owned();
                if !joined.is_empty() {
                    match flag {
                        "-n" => out.custom_name = Some(joined),
                        "-ns" => out.name_sub = Some(joined),
                        "-h" => {
                            for pair in joined.split('|') {
                                if let Some((k, v)) = pair.split_once(':') {
                                    let key = k.trim();
                                    let val = v.trim();
                                    if !key.is_empty() {
                                        out.headers.push((key.to_owned(), val.to_owned()));
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            tok => {
                if out.url.is_none() {
                    out.url = Some(tok.to_owned());
                }
                i += 1;
            }
        }
    }
    out
}

/// Extract valid links from multi-line text, applying optional 1-based `start:end` slice.
#[must_use]
pub fn extract_bulk_links(raw: &str, start: usize, end: usize) -> Vec<String> {
    let all: Vec<String> = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter(|l| {
            l.starts_with("http://")
                || l.starts_with("https://")
                || is_magnet(l)
                || is_ftp_url(l)
                || is_sftp_url(l)
        })
        .map(str::to_owned)
        .collect();
    let s = start.saturating_sub(1).min(all.len());
    let e = if end == 0 {
        all.len()
    } else {
        end.min(all.len())
    };
    if s >= e {
        return Vec::new();
    }
    all[s..e].iter().take(MAX_BULK_LINKS).cloned().collect()
}

fn encode_basic_auth(user: &str, pass: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let raw = format!("{user}:{pass}");
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    format!("Basic {out}")
}

fn classify_url(url: &str) -> Result<LeechBackend, String> {
    if is_magnet(url) || is_torrent_url(url) {
        Ok(LeechBackend::TorrentUrl)
    } else if is_ftp_url(url) {
        parse_ftp_url(url)
            .map(|_| LeechBackend::Ftp)
            .map_err(|e| e.to_string())
    } else if is_sftp_url(url) {
        parse_sftp_url(url)
            .map(|_| LeechBackend::Sftp)
            .map_err(|e| e.to_string())
    } else {
        validate_media_url(url)
            .map(|_| LeechBackend::Http)
            .map_err(|e| e.to_string())
    }
}

fn task_message_link(chat_id: i64, mid: i32) -> Option<String> {
    const SUPERGROUP_OFFSET: i64 = -1_000_000_000_000;
    if chat_id < SUPERGROUP_OFFSET {
        let internal_id = (-chat_id) - 1_000_000_000_000;
        Some(format!("https://t.me/c/{internal_id}/{mid}"))
    } else {
        None
    }
}

fn media_file_name(media: &Media) -> String {
    match media {
        Media::Document(doc) => doc.name().unwrap_or("telegram_file.bin").to_owned(),
        Media::Photo(_) => "telegram_photo.jpg".to_owned(),
        _ => "telegram_media.bin".to_owned(),
    }
}

fn task_message_link_with_slot(chat_id: i64, mid: i32, bulk_slot: Option<usize>) -> Option<String> {
    let base = task_message_link(chat_id, mid)?;
    match bulk_slot {
        Some(slot) => Some(format!("{base}#bulk-{slot}")),
        None => Some(base),
    }
}

/// Shared manager executing `/leech` transfers across `rust-http`, `librqbit`, `rust-ftp`,
/// `rust-sftp`, and Telegram media downloads.
pub struct LeechManager {
    http_client: reqwest::Client,
    engine: HttpDownloader,
    torrent_engine: Arc<TorrentEngine>,
    status_ui: Arc<StatusUi>,
    settings_store: Arc<SettingsStore>,
    queues: QueueLimits,
    disk_tracker: Arc<DiskTracker>,
    db: Option<Arc<MongoDatabase>>,
    user_session: Option<Arc<UserSessionHandle>>,
    known_peers: RwLock<HashMap<i64, grammers_session::types::PeerRef>>,
    task_db_keys: RwLock<HashMap<u64, String>>,
    secrets: Arc<[String]>,
}

impl LeechManager {
    /// Create a new `/leech` manager with a dedicated high-throughput HTTP client
    /// and a single shared `librqbit` torrent session.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        http: reqwest::Client,
        status_ui: Arc<StatusUi>,
        settings_store: Arc<SettingsStore>,
        queues: QueueLimits,
        disk_tracker: Arc<DiskTracker>,
        db: Option<Arc<MongoDatabase>>,
        user_session: Option<Arc<UserSessionHandle>>,
        secrets: Arc<[String]>,
    ) -> Self {
        Self {
            http_client: http.clone(),
            engine: HttpDownloader::new(http.clone()),
            torrent_engine: Arc::new(TorrentEngine::new(
                PathBuf::from(DOWNLOAD_ROOT).join(".rqbit_session"),
                http,
            )),
            status_ui,
            settings_store,
            queues,
            disk_tracker,
            db,
            user_session,
            known_peers: RwLock::new(HashMap::new()),
            task_db_keys: RwLock::new(HashMap::new()),
            secrets,
        }
    }

    /// Cache a seen `PeerRef` so `LEECH_DUMP_CHAT` and shutdown notices resolve cleanly.
    pub async fn remember_peer(&self, chat_id: i64, peer: grammers_session::types::PeerRef) {
        if chat_id != 0 {
            self.known_peers.write().await.insert(chat_id, peer);
        }
    }

    /// Look up a previously seen `PeerRef` for `chat_id`.
    pub async fn known_peer(&self, chat_id: i64) -> Option<grammers_session::types::PeerRef> {
        self.known_peers.read().await.get(&chat_id).copied()
    }

    async fn read_replied_bytes(
        client: &Client,
        media: &Media,
        limit_bytes: usize,
        label: &str,
    ) -> Result<Vec<u8>, String> {
        let mut bytes = Vec::new();
        let mut stream = client.iter_download(media);
        while let Some(chunk) = stream
            .next()
            .await
            .map_err(|e| format!("failed to download {label}: {e}"))?
        {
            bytes.extend_from_slice(&chunk);
            if bytes.len() > limit_bytes {
                return Err(format!("{label} exceeds safety limit"));
            }
        }
        Ok(bytes)
    }

    /// Handle `/leech` (alias `/l`) including `-b` bulk mode, multi-line URLs,
    /// `.torrent` attachments, and replied Telegram media.
    pub async fn handle_command(
        self: Arc<Self>,
        client: Client,
        message: GrMessage,
        raw_args: &str,
        cmd_suffix: &str,
    ) {
        let lines: Vec<&str> = raw_args
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        let first_line = lines.first().copied().unwrap_or("");
        let base_args = parse_leech_args(first_line);

        // Multi-link mode: either `-b` flag or multiple lines of URLs pasted in command.
        if base_args.is_bulk || lines.len() > 1 {
            let bulk_source = if lines.len() > 1 {
                lines[1..].join("\n")
            } else if let Ok(Some(replied)) = message.get_reply().await {
                if let Some(Media::Document(doc)) = replied.media() {
                    let name = doc.name().unwrap_or_default().to_ascii_lowercase();
                    if name.ends_with(".txt") {
                        match Self::read_replied_bytes(
                            &client,
                            &Media::Document(doc),
                            2 * 1024 * 1024,
                            ".txt bulk file",
                        )
                        .await
                        {
                            Ok(b) => String::from_utf8_lossy(&b).into_owned(),
                            Err(e) => {
                                let _ = message.reply(html_message(&escape_html(&e))).await;
                                return;
                            }
                        }
                    } else {
                        replied.text().to_owned()
                    }
                } else {
                    replied.text().to_owned()
                }
            } else {
                String::new()
            };

            let mut links =
                extract_bulk_links(&bulk_source, base_args.bulk_start, base_args.bulk_end);
            if let Some(first_url) = base_args
                .url
                .as_ref()
                .filter(|u| lines.len() > 1 && classify_url(u).is_ok())
            {
                links.insert(0, first_url.clone());
                links.truncate(MAX_BULK_LINKS);
            }
            if links.is_empty() {
                let _ = message
                    .reply(html_message(ui().get("leech.bulk_empty")))
                    .await;
                return;
            }
            let Some(dm_peer) = ensure_dm_started(&message, &self.settings_store).await else {
                return;
            };
            let count_s = links.len().to_string();
            let dump_suffix = if self
                .settings_store
                .effective_for_user(message.sender_id().and_then(|id| id.bot_api_dialog_id()))
                .await
                .leech_dump_chat
                != 0
            {
                ui().get("leech.bulk_dump_suffix")
            } else {
                ""
            };
            let notice = ui().render(
                "leech.bulk_queued",
                &[("count", &count_s), ("dump_suffix", dump_suffix)],
            );
            let _ = message.reply(html_message(&notice)).await;
            for (idx, link) in links.into_iter().enumerate() {
                let mut child_args = base_args.clone();
                child_args.url = Some(link);
                child_args.custom_name = None;
                child_args.is_bulk = false;
                let this = Arc::clone(&self);
                let cli = client.clone();
                let msg = message.clone();
                let cmd_mid = message.id();
                tokio::spawn(async move {
                    this.run_single(
                        cli,
                        msg,
                        cmd_mid,
                        Some(idx + 1),
                        dm_peer,
                        child_args,
                        None,
                        None,
                    )
                    .await;
                });
            }
            return;
        }

        // Single-task mode: check URL arg, replied `.torrent`, replied media, or replied URL text.
        let mut args = base_args;
        let mut torrent_bytes: Option<(String, Vec<u8>)> = None;
        let mut tg_media: Option<(String, Media)> = None;

        if args.url.is_none()
            && let Ok(Some(replied)) = message.get_reply().await
        {
            if let Some(media) = replied.media() {
                if let Media::Document(doc) = &media
                    && doc
                        .name()
                        .unwrap_or_default()
                        .to_ascii_lowercase()
                        .ends_with(".torrent")
                {
                    let tname = doc.name().unwrap_or("upload.torrent").to_owned();
                    match Self::read_replied_bytes(
                        &client,
                        &media,
                        20 * 1024 * 1024,
                        ".torrent file",
                    )
                    .await
                    {
                        Ok(bytes) => torrent_bytes = Some((tname, bytes)),
                        Err(err) => {
                            let _ = message.reply(html_message(&escape_html(&err))).await;
                            return;
                        }
                    }
                } else {
                    let fname = args
                        .custom_name
                        .clone()
                        .unwrap_or_else(|| media_file_name(&media));
                    tg_media = Some((fname, media));
                }
            } else if let Some(first_line_reply) = replied.text().lines().next() {
                let trimmed = first_line_reply.trim();
                if !trimmed.is_empty() {
                    args.url = Some(trimmed.to_owned());
                }
            }
        }

        if args.url.is_none() && torrent_bytes.is_none() && tg_media.is_none() {
            help_ui::send_command_help(&message, "leech", cmd_suffix).await;
            return;
        }

        let Some(dm_peer) = ensure_dm_started(&message, &self.settings_store).await else {
            return;
        };

        let mid = message.id();
        self.run_single(
            client,
            message,
            mid,
            None,
            dm_peer,
            args,
            torrent_bytes,
            tg_media,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_single(
        self: Arc<Self>,
        client: Client,
        message: GrMessage,
        cmd_mid: i32,
        bulk_slot: Option<usize>,
        dm_peer: grammers_session::types::PeerRef,
        args: LeechArgs,
        torrent_bytes: Option<(String, Vec<u8>)>,
        tg_media: Option<(String, Media)>,
    ) {
        let (backend, url_opt, label) = if let Some((tname, _)) = &torrent_bytes {
            (LeechBackend::TorrentFile, None, tname.clone())
        } else if let Some((mname, _)) = &tg_media {
            (LeechBackend::TelegramMedia, None, mname.clone())
        } else if let Some(raw_url) = args.url.clone() {
            let backend = match classify_url(&raw_url) {
                Ok(b) => b,
                Err(err) => {
                    let _ = message.reply(html_message(&escape_html(&err))).await;
                    return;
                }
            };
            let lbl = match backend {
                LeechBackend::Ftp => parse_ftp_url(&raw_url)
                    .map(|t| t.file_name)
                    .unwrap_or_else(|_| "ftp_file".to_owned()),
                LeechBackend::Sftp => parse_sftp_url(&raw_url)
                    .map(|t| t.file_name)
                    .unwrap_or_else(|_| "sftp_file".to_owned()),
                LeechBackend::TorrentUrl => {
                    if is_magnet(&raw_url) {
                        ui().get("leech.fetching_metadata").to_owned()
                    } else {
                        mltb_downloader::http::filename_from_url(&raw_url)
                            .unwrap_or_else(|| "torrent".to_owned())
                    }
                }
                _ => args.custom_name.clone().unwrap_or_else(|| {
                    mltb_downloader::http::filename_from_url(&raw_url)
                        .unwrap_or_else(|| "download.bin".to_owned())
                }),
            };
            (backend, Some(raw_url), lbl)
        } else {
            return;
        };

        let Ok(Some(peer_ref)) = message.peer_ref().await else {
            let _ = message.reply(ui().get("common.unknown_peer")).await;
            return;
        };

        let owner_uid_check = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        let (user_max, bot_max) = self.settings_store.task_limits().await;
        if bot_max > 0 && self.status_ui.tasks.len().await >= bot_max {
            let _ = message
                .reply(html_message(&format!(
                    "❌ Bot task limit reached (<code>{bot_max}</code> active tasks)."
                )))
                .await;
            return;
        }
        if user_max > 0
            && let Some(uid) = owner_uid_check
            && self.status_ui.tasks.count_for_user(uid).await >= user_max
        {
            let _ = message
                .reply(html_message(&format!(
                    "❌ Your active task limit reached (<code>{user_max}</code>)."
                )))
                .await;
            return;
        }

        // Resolve effective settings early so pre-flight checks know exact split limit BEFORE downloading.
        let has_user_session = self.settings_store.has_user_session();
        let mut effective = self
            .settings_store
            .effective_for_user(owner_uid_check)
            .await;
        if args.as_doc {
            effective.as_document = true;
        } else if args.as_med {
            effective.as_document = false;
        }
        if let Some(sp) = args.split_size {
            effective.leech_split_size =
                mltb_config::resolve_leech_split_size_for(sp, has_user_session);
        }
        if args.split_ext_suffix {
            effective.split_ext_suffix = true;
        }
        if let Some(ref ns) = args.name_sub {
            effective.name_substitute = parse_name_substitutions(ns);
        }

        // Resolve dump peers pre-flight so >2000 MiB hybrid availability is verified before downloading.
        let dump_configured = effective.leech_dump_chat != 0
            && effective.leech_dump_chat != owner_uid_check.unwrap_or(0);
        let pre_bot_dump_peer = self
            .settings_store
            .resolve_dump_peer(effective.leech_dump_chat, &self.known_peers)
            .await;
        let pre_user_dump_peer = match &self.user_session {
            Some(us) if dump_configured && us.is_premium => {
                us.resolve_dump_peer(effective.leech_dump_chat).await
            }
            _ => None,
        };
        let dump_ready =
            dump_configured && pre_bot_dump_peer.is_some() && pre_user_dump_peer.is_some();

        // Initial pre-flight disk check (re-checked with exact file size(s) right before body download).
        let free_now = mltb_telemetry::SystemStats::quick_status().await.disk_free;
        let initial_tg_size = tg_media.as_ref().and_then(|(_, m)| match m {
            Media::Document(doc) => doc.size().and_then(|s| u64::try_from(s).ok()),
            _ => None,
        });
        let initial_peak = initial_tg_size.map_or(RESERVE_UNKNOWN_TASK_BYTES, |sz| {
            peak_disk_bytes_for_files(&[sz], effective.leech_split_size)
        });
        if let Some(sz) = initial_tg_size
            && let Err(err) = check_upload_capability(
                Some(&[sz]),
                effective.leech_split_size,
                has_user_session,
                dump_configured,
                dump_ready,
            )
        {
            let _ = message.reply(html_message(&escape_html(&err))).await;
            return;
        }
        let disk_guard = match self.disk_tracker.try_reserve(
            free_now,
            initial_tg_size.map_or(0, |sz| {
                peak_disk_bytes_for_files(&[sz], effective.leech_split_size)
            }),
            initial_peak,
        ) {
            Ok(g) => Arc::new(std::sync::Mutex::new(g)),
            Err(err) => {
                let text = format!("❌ {}", escape_html(&err));
                let _ = message.reply(html_message(&text)).await;
                return;
            }
        };

        // Build per-task secret list (bot secrets + Basic Auth / FTP / SFTP passwords).
        let mut task_secrets: Vec<String> = self.secrets.iter().cloned().collect();
        if let Some(ref p) = args.auth_pass
            && !p.is_empty()
        {
            task_secrets.push(p.clone());
        }
        if let Some(ref u) = url_opt {
            if backend == LeechBackend::Ftp
                && let Ok(t) = parse_ftp_url(u)
                && !t.password.is_empty()
            {
                task_secrets.push(t.password);
            } else if backend == LeechBackend::Sftp
                && let Ok(t) = parse_sftp_url(u)
                && !t.password.is_empty()
            {
                task_secrets.push(t.password);
            }
        }
        let task_secrets: Arc<[String]> = Arc::from(task_secrets);

        let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
        let owner_uid = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        let (task_id, gid) = self.status_ui.tasks.next_task_id();
        let out_dir = PathBuf::from(DOWNLOAD_ROOT).join(&gid);
        let cancelled = Arc::new(AtomicBool::new(false));
        let initial_status = if !args.force_dl && self.queues.has_download_limit() {
            TaskStatus::QueueDl
        } else {
            TaskStatus::Download
        };
        let task_rec = TaskRecord::new(
            task_id,
            gid.clone(),
            cmd_mid,
            chat_id,
            owner_uid,
            label,
            backend.tool_name(),
            initial_status,
            Arc::clone(&cancelled),
        );
        if args.force_dl {
            task_rec.force_dl.store(true, Ordering::Relaxed);
        }
        if args.force_up {
            task_rec.force_up.store(true, Ordering::Relaxed);
        }
        let force_dl = Arc::clone(&task_rec.force_dl);
        let force_dl_notify = Arc::clone(&task_rec.force_dl_notify);
        let force_up = Arc::clone(&task_rec.force_up);
        let force_up_notify = Arc::clone(&task_rec.force_up_notify);
        self.status_ui.tasks.register(task_rec).await;

        let incomplete_notifier = self.settings_store.incomplete_notifier().await;
        let task_db_key = task_message_link_with_slot(chat_id, cmd_mid, bulk_slot);
        if let Some(ref link) = task_db_key {
            self.task_db_keys
                .write()
                .await
                .insert(task_id, link.clone());
        }
        if incomplete_notifier
            && let Some(db) = &self.db
            && let Some(link) = &task_db_key
        {
            let tag = match owner_uid {
                Some(uid) => format!("<a href='tg://user?id={uid}'>User {uid}</a>"),
                None => "User".to_owned(),
            };
            if let Err(err) = db.add_incomplete_task(chat_id, link, &tag).await {
                warn!(error = %err, "failed to record incomplete leech task in MongoDB");
            }
        }

        self.status_ui
            .send_or_replace_status(chat_id, false, &message)
            .await;

        let dl_permits = match self
            .queues
            .acquire_download(&cancelled, &force_dl, &force_dl_notify)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.finish_error(
                    &message,
                    task_id,
                    cmd_mid,
                    chat_id,
                    &out_dir,
                    &err.to_string(),
                )
                .await;
                return;
            }
        };
        if initial_status == TaskStatus::QueueDl {
            self.status_ui
                .tasks
                .set_status(task_id, TaskStatus::Download, false)
                .await;
            self.status_ui.update_status(chat_id, true).await;
        }

        let prog_tasks = Arc::clone(&self.status_ui.tasks);
        let prog_ui = Arc::clone(&self.status_ui);
        let mut html_warning = false;

        let (display_root_name, engine_badge, downloaded_files): (String, String, Vec<PathBuf>) =
            match backend {
                LeechBackend::Http => {
                    let raw_url = url_opt.unwrap_or_default();
                    let allow_private = mltb_security::allow_private_urls_from_env();
                    let resolved =
                        match resolve_direct_link(&self.http_client, &raw_url, allow_private).await
                        {
                            Ok(r) => r,
                            Err(err) => {
                                let clean = redact_error(&err, &task_secrets);
                                self.finish_error(
                                    &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                                )
                                .await;
                                return;
                            }
                        };
                    if args.custom_name.is_none()
                        && let Some(resolved_name) = resolved
                            .suggested_name
                            .clone()
                            .or_else(|| mltb_downloader::http::filename_from_url(&resolved.url))
                    {
                        self.status_ui.tasks.set_name(task_id, resolved_name).await;
                        self.status_ui.update_status(chat_id, false).await;
                    }
                    let mut headers = args.headers.clone();
                    if let Some(ref user) = args.auth_user {
                        let pass = args.auth_pass.as_deref().unwrap_or("");
                        headers.push(("Authorization".to_owned(), encode_basic_auth(user, pass)));
                    }
                    let cfg = HttpDownloadConfig {
                        connections: args.connections,
                        custom_name: args.custom_name.clone().or(resolved.suggested_name),
                        headers,
                        allow_private_urls: allow_private,
                        ..HttpDownloadConfig::default()
                    };
                    let pre_free = mltb_telemetry::SystemStats::quick_status().await.disk_free;
                    let pre_guard = Arc::clone(&disk_guard);
                    let pre_split = effective.leech_split_size;
                    match self
                        .engine
                        .download_to_dir_checked(
                            &resolved.url,
                            &out_dir,
                            &cfg,
                            Arc::clone(&cancelled),
                            move |total_opt| {
                                let sizes_buf;
                                let sizes = match total_opt {
                                    Some(sz) => {
                                        sizes_buf = [sz];
                                        Some(&sizes_buf[..])
                                    }
                                    None => None,
                                };
                                check_upload_capability(
                                    sizes,
                                    pre_split,
                                    has_user_session,
                                    dump_configured,
                                    dump_ready,
                                )
                                .map_err(mltb_core::BotError::Download)?;
                                if let Some(sz) = total_opt {
                                    let peak = peak_disk_bytes_for_files(&[sz], pre_split);
                                    if let Ok(mut g) = pre_guard.lock() {
                                        g.update_for_files(pre_free, peak)
                                            .map_err(mltb_core::BotError::Download)?;
                                    }
                                }
                                Ok(())
                            },
                            move |p| {
                                let tasks = Arc::clone(&prog_tasks);
                                let ui = Arc::clone(&prog_ui);
                                async move {
                                    tasks
                                        .update_progress(
                                            task_id,
                                            p.downloaded,
                                            p.total,
                                            p.speed_bps,
                                            p.eta_secs.map(|s| s as f64),
                                        )
                                        .await;
                                    ui.update_status(chat_id, false).await;
                                }
                            },
                        )
                        .await
                    {
                        Ok(d) => {
                            let is_html = d
                                .content_type
                                .as_deref()
                                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"));
                            let user_wants_html = args
                                .custom_name
                                .as_deref()
                                .is_some_and(|n| n.to_ascii_lowercase().ends_with(".html"));
                            html_warning = is_html && !user_wants_html;
                            let mode_s = match d.mode {
                                DownloadMode::SingleStream => "single".to_owned(),
                                DownloadMode::Multipart { connections } => {
                                    format!("{connections}x range")
                                }
                            };
                            let label = if resolved.host_label == "direct" {
                                format!("rust-http ({mode_s})")
                            } else {
                                format!("rust-http/{} ({mode_s})", resolved.host_label)
                            };
                            (d.file_name, label, vec![d.path])
                        }
                        Err(err) => {
                            let clean = redact_error(&err, &task_secrets);
                            self.finish_error(
                                &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                            )
                            .await;
                            return;
                        }
                    }
                }
                LeechBackend::TorrentUrl | LeechBackend::TorrentFile => {
                    let source = if let Some((_, bytes)) = torrent_bytes {
                        TorrentSource::Bytes(bytes)
                    } else {
                        TorrentSource::Url(url_opt.unwrap_or_default())
                    };
                    let pre_free = mltb_telemetry::SystemStats::quick_status().await.disk_free;
                    let pre_guard = Arc::clone(&disk_guard);
                    let pre_split = effective.leech_split_size;
                    let name_updated = Arc::new(AtomicBool::new(false));
                    match self
                        .torrent_engine
                        .download_checked(
                            source,
                            &out_dir,
                            Arc::clone(&cancelled),
                            move |file_sizes| {
                                check_upload_capability(
                                    Some(file_sizes),
                                    pre_split,
                                    has_user_session,
                                    dump_configured,
                                    dump_ready,
                                )
                                .map_err(mltb_core::BotError::Download)?;
                                let peak = peak_disk_bytes_for_files(file_sizes, pre_split);
                                if let Ok(mut g) = pre_guard.lock() {
                                    g.update_for_files(pre_free, peak)
                                        .map_err(mltb_core::BotError::Download)?;
                                }
                                Ok(())
                            },
                            move |p| {
                                let tasks = Arc::clone(&prog_tasks);
                                let ui = Arc::clone(&prog_ui);
                                let name_flag = Arc::clone(&name_updated);
                                async move {
                                    if !name_flag.load(Ordering::Relaxed)
                                        && let Some(resolved_name) = p.name
                                        && !resolved_name.is_empty()
                                    {
                                        name_flag.store(true, Ordering::Relaxed);
                                        tasks.set_name(task_id, resolved_name).await;
                                    }
                                    tasks
                                        .update_progress(
                                            task_id,
                                            p.downloaded,
                                            p.total,
                                            p.speed_bps,
                                            p.eta_secs.map(|s| s as f64),
                                        )
                                        .await;
                                    ui.update_status(chat_id, false).await;
                                }
                            },
                        )
                        .await
                    {
                        Ok(d) => (d.name, "librqbit".to_owned(), d.files),
                        Err(err) => {
                            let clean = redact_error(&err, &task_secrets);
                            self.finish_error(
                                &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                            )
                            .await;
                            return;
                        }
                    }
                }
                LeechBackend::Ftp => {
                    let url = url_opt.unwrap_or_default();
                    let pre_free = mltb_telemetry::SystemStats::quick_status().await.disk_free;
                    let pre_guard = Arc::clone(&disk_guard);
                    let pre_split = effective.leech_split_size;
                    match download_ftp_checked(
                        &url,
                        &out_dir,
                        args.custom_name.as_deref(),
                        Arc::clone(&cancelled),
                        move |total_opt| {
                            let sizes_buf;
                            let sizes = match total_opt {
                                Some(sz) => {
                                    sizes_buf = [sz];
                                    Some(&sizes_buf[..])
                                }
                                None => None,
                            };
                            check_upload_capability(
                                sizes,
                                pre_split,
                                has_user_session,
                                dump_configured,
                                dump_ready,
                            )
                            .map_err(mltb_core::BotError::Download)?;
                            if let Some(sz) = total_opt {
                                let peak = peak_disk_bytes_for_files(&[sz], pre_split);
                                if let Ok(mut g) = pre_guard.lock() {
                                    g.update_for_files(pre_free, peak)
                                        .map_err(mltb_core::BotError::Download)?;
                                }
                            }
                            Ok(())
                        },
                        move |p| {
                            let tasks = Arc::clone(&prog_tasks);
                            let ui = Arc::clone(&prog_ui);
                            async move {
                                tasks
                                    .update_progress(
                                        task_id,
                                        p.downloaded,
                                        p.total,
                                        p.speed_bps,
                                        p.eta_secs.map(|s| s as f64),
                                    )
                                    .await;
                                ui.update_status(chat_id, false).await;
                            }
                        },
                    )
                    .await
                    {
                        Ok(d) => (d.file_name, "rust-ftp".to_owned(), vec![d.path]),
                        Err(err) => {
                            let clean = redact_error(&err, &task_secrets);
                            self.finish_error(
                                &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                            )
                            .await;
                            return;
                        }
                    }
                }
                LeechBackend::Sftp => {
                    let url = url_opt.unwrap_or_default();
                    let pre_free = mltb_telemetry::SystemStats::quick_status().await.disk_free;
                    let pre_guard = Arc::clone(&disk_guard);
                    let pre_split = effective.leech_split_size;
                    match download_sftp_checked(
                        &url,
                        &out_dir,
                        args.custom_name.as_deref(),
                        Arc::clone(&cancelled),
                        move |total_opt| {
                            let sizes_buf;
                            let sizes = match total_opt {
                                Some(sz) => {
                                    sizes_buf = [sz];
                                    Some(&sizes_buf[..])
                                }
                                None => None,
                            };
                            check_upload_capability(
                                sizes,
                                pre_split,
                                has_user_session,
                                dump_configured,
                                dump_ready,
                            )
                            .map_err(mltb_core::BotError::Download)?;
                            if let Some(sz) = total_opt {
                                let peak = peak_disk_bytes_for_files(&[sz], pre_split);
                                if let Ok(mut g) = pre_guard.lock() {
                                    g.update_for_files(pre_free, peak)
                                        .map_err(mltb_core::BotError::Download)?;
                                }
                            }
                            Ok(())
                        },
                        move |p| {
                            let tasks = Arc::clone(&prog_tasks);
                            let ui = Arc::clone(&prog_ui);
                            async move {
                                tasks
                                    .update_progress(
                                        task_id,
                                        p.downloaded,
                                        p.total,
                                        p.speed_bps,
                                        p.eta_secs.map(|s| s as f64),
                                    )
                                    .await;
                                ui.update_status(chat_id, false).await;
                            }
                        },
                    )
                    .await
                    {
                        Ok(d) => (d.file_name, "rust-sftp".to_owned(), vec![d.path]),
                        Err(err) => {
                            let clean = redact_error(&err, &task_secrets);
                            self.finish_error(
                                &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                            )
                            .await;
                            return;
                        }
                    }
                }
                LeechBackend::TelegramMedia => {
                    let Some((fname, media)) = tg_media else {
                        return;
                    };
                    let safe = mltb_downloader::http::sanitize_filename(&fname);
                    let dest = out_dir.join(&safe);
                    if let Err(err) = tokio::fs::create_dir_all(&out_dir).await {
                        self.finish_error(
                            &message,
                            task_id,
                            cmd_mid,
                            chat_id,
                            &out_dir,
                            &err.to_string(),
                        )
                        .await;
                        return;
                    }
                    let total_opt = match &media {
                        Media::Document(doc) => doc.size().and_then(|s| u64::try_from(s).ok()),
                        _ => None,
                    };
                    let mut file = match tokio::fs::File::create(&dest).await {
                        Ok(f) => f,
                        Err(err) => {
                            self.finish_error(
                                &message,
                                task_id,
                                cmd_mid,
                                chat_id,
                                &out_dir,
                                &err.to_string(),
                            )
                            .await;
                            return;
                        }
                    };
                    let mut stream = client.iter_download(&media).chunk_size(TG_DL_CHUNK_BYTES);
                    let mut done = 0u64;
                    let mut chunks_done = 0i32;
                    let mut transient_retries = 0usize;
                    let started = Instant::now();
                    let mut last_emit = Instant::now();
                    loop {
                        if cancelled.load(Ordering::Relaxed) {
                            drop(file);
                            self.finish_error(
                                &message,
                                task_id,
                                cmd_mid,
                                chat_id,
                                &out_dir,
                                "Stopped by User!",
                            )
                            .await;
                            return;
                        }
                        match stream.next().await {
                            Ok(Some(chunk)) => {
                                transient_retries = 0;
                                if let Err(err) = file.write_all(&chunk).await {
                                    self.finish_error(
                                        &message,
                                        task_id,
                                        cmd_mid,
                                        chat_id,
                                        &out_dir,
                                        &err.to_string(),
                                    )
                                    .await;
                                    return;
                                }
                                chunks_done = chunks_done.saturating_add(1);
                                done = done.saturating_add(u64::try_from(chunk.len()).unwrap_or(0));
                                if last_emit.elapsed() >= std::time::Duration::from_millis(500) {
                                    let speed =
                                        done as f64 / started.elapsed().as_secs_f64().max(0.001);
                                    let eta = total_opt.and_then(|t| {
                                        if speed > 1.0 && done < t {
                                            Some((t - done) as f64 / speed)
                                        } else {
                                            None
                                        }
                                    });
                                    prog_tasks
                                        .update_progress(task_id, done, total_opt, speed, eta)
                                        .await;
                                    prog_ui.update_status(chat_id, false).await;
                                    last_emit = Instant::now();
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                let clean = redact_error(&err, &task_secrets);
                                if let Some(wait_secs) =
                                    mltb_telegram::parse_flood_wait_secs(&clean)
                                    && wait_secs <= 120
                                    && transient_retries < TG_DL_MAX_TRANSIENT_RETRIES
                                    && !cancelled.load(Ordering::Relaxed)
                                {
                                    transient_retries += 1;
                                    let delay = mltb_telegram::flood_wait_delay(wait_secs);
                                    warn!(
                                        task_id,
                                        attempt = transient_retries,
                                        chunks_done,
                                        delay_secs = delay.as_secs(),
                                        "Telegram FloodWait during download; pausing then resuming"
                                    );
                                    tokio::time::sleep(delay).await;
                                    stream = client
                                        .iter_download(&media)
                                        .chunk_size(TG_DL_CHUNK_BYTES)
                                        .skip_chunks(chunks_done);
                                    continue;
                                }
                                if is_transient_mtproto_error(&clean)
                                    && transient_retries < TG_DL_MAX_TRANSIENT_RETRIES
                                    && !cancelled.load(Ordering::Relaxed)
                                {
                                    transient_retries += 1;
                                    warn!(
                                        task_id,
                                        attempt = transient_retries,
                                        chunks_done,
                                        error = %clean,
                                        "transient MTProto drop during download; resuming from chunk offset"
                                    );
                                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                                    stream = client
                                        .iter_download(&media)
                                        .chunk_size(TG_DL_CHUNK_BYTES)
                                        .skip_chunks(chunks_done);
                                    continue;
                                }
                                self.finish_error(
                                    &message, task_id, cmd_mid, chat_id, &out_dir, &clean,
                                )
                                .await;
                                return;
                            }
                        }
                    }
                    let _ = file.flush().await;
                    (safe, "grammers-dl".to_owned(), vec![dest])
                }
            };
        drop(dl_permits);

        let allowed_files: Vec<PathBuf> = downloaded_files
            .into_iter()
            .filter(|p| {
                is_extension_allowed(
                    p,
                    &effective.included_extensions,
                    &effective.excluded_extensions,
                )
            })
            .collect();
        if allowed_files.is_empty() {
            self.finish_error(
                &message,
                task_id,
                cmd_mid,
                chat_id,
                &out_dir,
                "no files left after extension filtering",
            )
            .await;
            return;
        }

        let mut upload_queue: Vec<(PathBuf, bool)> = Vec::new();
        for fpath in &allowed_files {
            let needs_split = tokio::fs::metadata(fpath)
                .await
                .is_ok_and(|m| m.len() > effective.leech_split_size);
            if needs_split {
                self.status_ui
                    .tasks
                    .set_status(task_id, TaskStatus::Split, true)
                    .await;
                self.status_ui.tasks.set_tool(task_id, "rust-split").await;
                self.status_ui.update_status(chat_id, true).await;
            }
            let sp_tasks = Arc::clone(&self.status_ui.tasks);
            let sp_ui = Arc::clone(&self.status_ui);
            let sp_start = Instant::now();
            match split_file_if_needed_with_progress(
                fpath,
                &out_dir,
                effective.leech_split_size,
                effective.equal_splits,
                effective.split_ext_suffix,
                has_user_session,
                &cancelled,
                move |done, total| {
                    let tasks = Arc::clone(&sp_tasks);
                    let ui = Arc::clone(&sp_ui);
                    async move {
                        let speed = done as f64 / sp_start.elapsed().as_secs_f64().max(0.001);
                        let eta = if speed > 1.0 && total > done {
                            Some((total - done) as f64 / speed)
                        } else {
                            None
                        };
                        tasks
                            .update_progress(task_id, done, Some(total), speed, eta)
                            .await;
                        ui.update_status(chat_id, false).await;
                    }
                },
            )
            .await
            {
                Ok(parts) => {
                    let was_split = parts.len() > 1;
                    upload_queue.extend(parts.into_iter().map(|p| (p, was_split)));
                }
                Err(err) => {
                    self.finish_error(
                        &message,
                        task_id,
                        cmd_mid,
                        chat_id,
                        &out_dir,
                        &err.to_string(),
                    )
                    .await;
                    return;
                }
            }
        }

        let dump_peer = match pre_bot_dump_peer {
            Some(p) => Some(p),
            None => {
                self.settings_store
                    .resolve_dump_peer(effective.leech_dump_chat, &self.known_peers)
                    .await
            }
        };
        let user_dump_peer = match pre_user_dump_peer {
            Some(p) => Some(p),
            None if dump_configured && has_user_session => match &self.user_session {
                Some(us) => us.resolve_dump_peer(effective.leech_dump_chat).await,
                None => None,
            },
            None => None,
        };
        let hybrid_upload_ctx = HybridUploadContext {
            bot: client.clone(),
            user: self.user_session.as_ref().map(|u| u.client.clone()),
            user_dump_peer,
            bot_dump_peer: dump_peer,
            user_is_premium: has_user_session,
            bot_max_bytes: mltb_config::MAX_BOT_UPLOAD_BYTES,
        };
        let active_max_file_bytes = if has_user_session
            && dump_configured
            && dump_peer.is_some()
            && user_dump_peer.is_some()
        {
            mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES
        } else {
            mltb_config::MAX_BOT_UPLOAD_BYTES
        };
        if effective.leech_dump_chat != 0 && dump_peer.is_none() {
            warn!(
                dump_chat = effective.leech_dump_chat,
                "LEECH_DUMP_CHAT peer not resolved yet; sending to user DM only (never group)"
            );
        }
        let (upload_targets, has_dump_target) = resolve_upload_targets(
            effective.leech_dump_chat,
            dump_peer,
            owner_uid.unwrap_or(0),
            dm_peer,
        );
        let Some(&primary_peer) = upload_targets.first() else {
            return;
        };
        let copy_peers = &upload_targets[1..];

        if !args.force_up && self.queues.has_upload_limit() {
            self.status_ui
                .tasks
                .set_status(task_id, TaskStatus::QueueUp, true)
                .await;
            self.status_ui.update_status(chat_id, true).await;
        }
        let _up_permits = match self
            .queues
            .acquire_upload(&cancelled, &force_up, &force_up_notify)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.finish_error(
                    &message,
                    task_id,
                    cmd_mid,
                    chat_id,
                    &out_dir,
                    &err.to_string(),
                )
                .await;
                return;
            }
        };

        self.status_ui
            .tasks
            .set_name(task_id, display_root_name.clone())
            .await;
        self.status_ui
            .tasks
            .set_status(task_id, TaskStatus::Upload, true)
            .await;
        self.status_ui.tasks.set_tool(task_id, "grammers").await;
        self.status_ui.update_status(chat_id, true).await;

        let total_parts = upload_queue.len();
        let mut uploaded_bytes = 0u64;
        let mut first_dump_msg_id: Option<i32> = None;
        let mut upload_err: Option<String> = None;
        let mut dm_unreachable = false;
        let mut dm_copy_err: Option<String> = None;
        let _ = peer_ref;
        if total_parts > 1 && effective.media_group {
            let mut album_items = Vec::with_capacity(total_parts);
            for (idx, (part_path, was_split)) in upload_queue.iter().enumerate() {
                let part_base = part_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "download.bin".to_owned());
                let final_name = apply_prefix(
                    &apply_name_substitute(&part_base, &effective.name_substitute),
                    &effective.leech_filename_prefix,
                );
                let part_size = tokio::fs::metadata(part_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                let caption = render_leech_caption(
                    &effective.leech_caption,
                    &final_name,
                    &format_bytes(part_size),
                    idx + 1,
                    total_parts,
                );
                album_items.push(AlbumItem {
                    path: part_path.clone(),
                    caption,
                    file_name: Some(final_name),
                    // Raw byte-split chunks must always upload as documents so Telegram never re-compresses them.
                    as_document: effective.as_document || *was_split,
                    max_file_bytes: Some(active_max_file_bytes),
                    thumbnail_path: effective.thumbnail_path.clone(),
                });
            }
            for (chunk_idx, chunk) in album_items.chunks(MAX_ALBUM_ITEMS).enumerate() {
                if total_parts > 1 {
                    let cur_part = ((chunk_idx + 1) * MAX_ALBUM_ITEMS).min(total_parts);
                    self.status_ui
                        .tasks
                        .set_parts(task_id, cur_part, total_parts)
                        .await;
                    self.status_ui.update_status(chat_id, true).await;
                }
                let up_tasks = Arc::clone(&self.status_ui.tasks);
                let up_ui = Arc::clone(&self.status_ui);
                match upload_media_group_hybrid_with_id(
                    &hybrid_upload_ctx,
                    primary_peer,
                    copy_peers,
                    chunk,
                    Arc::clone(&cancelled),
                    Arc::clone(&task_secrets),
                    move |p| {
                        let tasks = Arc::clone(&up_tasks);
                        let ui = Arc::clone(&up_ui);
                        async move {
                            tasks
                                .update_progress(
                                    task_id,
                                    p.uploaded,
                                    Some(p.total),
                                    p.speed_bps,
                                    p.eta_secs,
                                )
                                .await;
                            ui.update_status(chat_id, false).await;
                        }
                    },
                )
                .await
                {
                    Ok((n, msg_id, copy_results)) => {
                        if first_dump_msg_id.is_none() {
                            first_dump_msg_id = msg_id;
                        }
                        uploaded_bytes = uploaded_bytes.saturating_add(n);
                        // Reclaim disk immediately as each album batch finishes uploading.
                        for item in chunk {
                            let _ = tokio::fs::remove_file(&item.path).await;
                        }
                        if has_dump_target && let Some(Err(err)) = copy_results.first() {
                            let clean = redact_error(err, &task_secrets);
                            if is_dm_unreachable_error(&clean) {
                                dm_unreachable = true;
                                if let Some(uid) = owner_uid {
                                    self.settings_store.mark_dm_unstarted(uid).await;
                                }
                            }
                            warn!(error = %clean, "failed to copy uploaded album to user DM");
                            dm_copy_err = Some(clean);
                        }
                    }
                    Err(err) => {
                        let clean = redact_error(&err, &task_secrets);
                        if !has_dump_target && is_dm_unreachable_error(&clean) {
                            dm_unreachable = true;
                            if let Some(uid) = owner_uid {
                                self.settings_store.mark_dm_unstarted(uid).await;
                            }
                        }
                        upload_err = Some(clean);
                        break;
                    }
                }
            }
        } else {
            for (idx, (part_path, was_split)) in upload_queue.iter().enumerate() {
                if total_parts > 1 {
                    self.status_ui
                        .tasks
                        .set_parts(task_id, idx + 1, total_parts)
                        .await;
                    self.status_ui.update_status(chat_id, true).await;
                }
                let part_base = part_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "download.bin".to_owned());
                let final_name = apply_prefix(
                    &apply_name_substitute(&part_base, &effective.name_substitute),
                    &effective.leech_filename_prefix,
                );
                let part_size = tokio::fs::metadata(part_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                let caption = render_leech_caption(
                    &effective.leech_caption,
                    &final_name,
                    &format_bytes(part_size),
                    idx + 1,
                    total_parts,
                );
                let up_tasks = Arc::clone(&self.status_ui.tasks);
                let up_ui = Arc::clone(&self.status_ui);
                let opts = UploadOptions {
                    // Raw byte-split chunks must always upload as documents so Telegram never re-compresses them.
                    as_document: effective.as_document || *was_split,
                    file_name: Some(final_name),
                    max_file_bytes: Some(active_max_file_bytes),
                    thumbnail_path: effective.thumbnail_path.clone(),
                };
                match upload_file_hybrid_with_id(
                    &hybrid_upload_ctx,
                    primary_peer,
                    copy_peers,
                    part_path,
                    &caption,
                    opts,
                    Arc::clone(&cancelled),
                    Arc::clone(&task_secrets),
                    move |p| {
                        let tasks = Arc::clone(&up_tasks);
                        let ui = Arc::clone(&up_ui);
                        async move {
                            tasks
                                .update_progress(
                                    task_id,
                                    p.uploaded,
                                    Some(p.total),
                                    p.speed_bps,
                                    p.eta_secs,
                                )
                                .await;
                            ui.update_status(chat_id, false).await;
                        }
                    },
                )
                .await
                {
                    Ok((n, msg_id, copy_results)) => {
                        if first_dump_msg_id.is_none() {
                            first_dump_msg_id = msg_id;
                        }
                        uploaded_bytes = uploaded_bytes.saturating_add(n);
                        // Reclaim disk immediately as each split part finishes uploading (vital for 200 GB+).
                        let _ = tokio::fs::remove_file(part_path).await;
                        if has_dump_target && let Some(Err(err)) = copy_results.first() {
                            let clean = redact_error(err, &task_secrets);
                            if is_dm_unreachable_error(&clean) {
                                dm_unreachable = true;
                                if let Some(uid) = owner_uid {
                                    self.settings_store.mark_dm_unstarted(uid).await;
                                }
                            }
                            warn!(error = %clean, "failed to copy uploaded file to user DM");
                            dm_copy_err = Some(clean);
                        }
                    }
                    Err(err) => {
                        let clean = redact_error(&err, &task_secrets);
                        if !has_dump_target && is_dm_unreachable_error(&clean) {
                            dm_unreachable = true;
                            if let Some(uid) = owner_uid {
                                self.settings_store.mark_dm_unstarted(uid).await;
                            }
                        }
                        upload_err = Some(clean);
                        break;
                    }
                }
            }
        }

        info!(
            gid = %gid,
            engine = %engine_badge,
            files = total_parts,
            uploaded_bytes,
            "leech task completed"
        );
        let preserve_for_restart = upload_err.is_some() && self.status_ui.tasks.is_shutting_down();
        if !preserve_for_restart {
            let _ = tokio::fs::remove_dir_all(&out_dir).await;
        }
        let stored_db_key = self.task_db_keys.write().await.remove(&task_id);
        self.status_ui.tasks.remove(task_id).await;
        if !preserve_for_restart
            && incomplete_notifier
            && let Some(db) = &self.db
            && let Some(link) = stored_db_key.as_deref().or(task_db_key.as_deref())
            && let Err(err) = db.rm_complete_task(link).await
        {
            warn!(link, error = %err, "failed to remove completed leech task from MongoDB");
        }

        let display_name = apply_prefix(
            &apply_name_substitute(&display_root_name, &effective.name_substitute),
            &effective.leech_filename_prefix,
        );
        match upload_err {
            None => {
                let warn_line = if html_warning {
                    ui().get("leech.html_warning")
                } else {
                    ""
                };
                let sent_to = match (has_dump_target, dm_copy_err.is_some()) {
                    (true, false) => ui().get("leech.sent_both"),
                    (true, true) => ui().get("leech.sent_dump_only"),
                    (false, _) => ui().get("leech.sent_dm"),
                };
                let size_s = format_bytes(uploaded_bytes);
                let files_s = total_parts.to_string();
                let text = ui().render(
                    "leech.summary",
                    &[
                        ("name", &escape_html(&display_name)),
                        ("size", &size_s),
                        ("engine", &escape_html(&engine_badge)),
                        ("files", &files_s),
                        ("sent_to", sent_to),
                        ("warn_line", warn_line),
                    ],
                );
                let dump_link = if has_dump_target {
                    first_dump_msg_id
                        .and_then(|id| dump_message_link(effective.leech_dump_chat, id))
                } else {
                    None
                };
                let bot_username = self.settings_store.bot_username().await;
                let dm_label = if dm_unreachable {
                    ui().get("buttons.start_bot_dm")
                } else {
                    ui().get("buttons.open_bot_dm")
                };
                let include_dm = chat_id < 0 || dm_unreachable;
                let msg = match completion_markup(
                    dump_link.as_deref(),
                    &bot_username,
                    include_dm,
                    dm_label,
                ) {
                    Some(m) => html_message(&text).reply_markup(m),
                    None => html_message(&text),
                };
                reply_html_with_retry(&message, msg, &task_secrets, "leech.summary").await;
            }
            Some(clean) => {
                let bot_username = self.settings_store.bot_username().await;
                let truncated = truncate_error_for_telegram(&clean, 1800);
                let text = if dm_unreachable {
                    ui().get("dm.unreachable_error").to_owned()
                } else {
                    ui().render("common.error_prefix", &[("error", &escape_html(truncated))])
                };
                let msg = if dm_unreachable {
                    match dm_start_markup(&bot_username, ui().get("buttons.start_bot_dm")) {
                        Some(m) => html_message(&text).reply_markup(m),
                        None => html_message(&text),
                    }
                } else {
                    html_message(&text)
                };
                reply_html_with_retry(&message, msg, &task_secrets, "leech.upload_error").await;
            }
        }
        self.status_ui.cleanup_if_empty(chat_id).await;
        self.status_ui.update_status(chat_id, true).await;
    }

    async fn finish_error(
        &self,
        cmd_msg: &GrMessage,
        task_id: u64,
        cmd_mid: i32,
        chat_id: i64,
        out_dir: &PathBuf,
        err: &str,
    ) {
        let preserve_for_restart = self.status_ui.tasks.is_shutting_down();
        if preserve_for_restart {
            info!(
                task_id,
                cmd_mid, chat_id, "preserving incomplete leech task record and folder for restart"
            );
            self.task_db_keys.write().await.remove(&task_id);
            self.status_ui.tasks.remove(task_id).await;
            return;
        }
        warn!(task_id, cmd_mid, chat_id, error = %err, "leech task failed");
        let _ = tokio::fs::remove_dir_all(out_dir).await;
        let stored_db_key = self.task_db_keys.write().await.remove(&task_id);
        self.status_ui.tasks.remove(task_id).await;
        if self.settings_store.incomplete_notifier().await
            && let Some(db) = &self.db
            && let Some(link) = stored_db_key.or_else(|| task_message_link(chat_id, cmd_mid))
            && let Err(rm_err) = db.rm_complete_task(&link).await
        {
            warn!(link = %link, error = %rm_err, "failed to remove failed leech task from MongoDB");
        }
        let safe_err = escape_html(truncate_error_for_telegram(err, 1800));
        let text = ui().render("common.error_prefix", &[("error", &safe_err)]);
        reply_html_with_retry(
            cmd_msg,
            html_message(&text),
            &self.secrets,
            "leech.finish_error",
        )
        .await;
        self.status_ui.cleanup_if_empty(chat_id).await;
        self.status_ui.update_status(chat_id, true).await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn truncates_error_on_utf8_boundary() {
        assert_eq!(
            truncate_error_for_telegram("short error", 50),
            "short error"
        );
        let s = "abc🚀def";
        // '🚀' spans bytes 3..7, so max_bytes=5 backs up to byte 3.
        assert_eq!(truncate_error_for_telegram(s, 5), "abc");
        assert!(is_transient_mtproto_error("Connection reset by peer"));
        assert!(is_transient_mtproto_error("connection aborted"));
    }

    #[test]
    fn parses_leech_url_custom_name_connections_and_flags() {
        let a = parse_leech_args(
            "https://example.com/a.zip -n My Archive.zip -c 12 -au alice -ap secret -doc -sp 500000 -ses -f -h Referer: https://ex.com|X-A: 1",
        );
        assert_eq!(a.url.as_deref(), Some("https://example.com/a.zip"));
        assert_eq!(a.custom_name.as_deref(), Some("My Archive.zip"));
        assert_eq!(a.connections, 12);
        assert_eq!(a.auth_user.as_deref(), Some("alice"));
        assert_eq!(a.auth_pass.as_deref(), Some("secret"));
        assert!(a.as_doc);
        assert_eq!(a.split_size, Some(500_000));
        assert!(a.split_ext_suffix);
        assert!(a.force_dl && a.force_up);
        assert_eq!(a.headers.len(), 2);

        let b = parse_leech_args("-b 2:4");
        assert!(b.is_bulk);
        assert_eq!((b.bulk_start, b.bulk_end), (2, 4));

        assert_eq!(
            parse_leech_args("https://example.com/big.mkv -sp 2GB").split_size,
            Some(2 * 1024 * 1024 * 1024)
        );
        assert_eq!(
            parse_leech_args("https://example.com/big.mkv -sp 1900MB").split_size,
            Some(1900 * 1024 * 1024)
        );
        assert_eq!(
            parse_leech_args("https://example.com/big.mkv -sp 0").split_size,
            Some(0)
        );
    }

    #[test]
    fn extracts_and_slices_bulk_links() {
        let raw = "# comment\nhttps://a.com/1.zip\nnot a link\nhttps://b.com/2.zip\nmagnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862\nftp://host/3.bin";
        let all = extract_bulk_links(raw, 0, 0);
        assert_eq!(all.len(), 4);
        let slice = extract_bulk_links(raw, 2, 3);
        assert_eq!(slice.len(), 2);
        assert_eq!(slice[0], "https://b.com/2.zip");
    }

    #[test]
    fn encodes_basic_auth_correctly() {
        assert_eq!(
            encode_basic_auth("Aladdin", "open sesame"),
            "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ=="
        );
    }

    #[test]
    fn routes_all_supported_schemes() {
        assert_eq!(
            classify_url("https://example.com/a.zip").unwrap(),
            LeechBackend::Http
        );
        assert_eq!(
            classify_url("magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap(),
            LeechBackend::TorrentUrl
        );
        assert_eq!(
            classify_url("https://example.com/linux.torrent").unwrap(),
            LeechBackend::TorrentUrl
        );
        assert_eq!(
            classify_url("ftp://user:pass@host/file.bin").unwrap(),
            LeechBackend::Ftp
        );
        assert_eq!(
            classify_url("ftps://host/file.bin").unwrap(),
            LeechBackend::Ftp
        );
        assert_eq!(
            classify_url("sftp://user:pass@host/file.bin").unwrap(),
            LeechBackend::Sftp
        );
    }

    #[test]
    fn task_message_link_with_slot_separates_bulk_children() {
        assert_eq!(
            task_message_link_with_slot(-1_001_234_567_890, 42, None),
            Some("https://t.me/c/1234567890/42".to_owned())
        );
        assert_eq!(
            task_message_link_with_slot(-1_001_234_567_890, 42, Some(1)),
            Some("https://t.me/c/1234567890/42#bulk-1".to_owned())
        );
        assert_eq!(
            task_message_link_with_slot(-1_001_234_567_890, 42, Some(2)),
            Some("https://t.me/c/1234567890/42#bulk-2".to_owned())
        );
    }
}
