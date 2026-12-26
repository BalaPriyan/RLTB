//! Python-parity `/ytdl` (alias `/yt`) selection menus and lifecycle integrated
//! with the shared `/status` dashboard (`StatusUi` + `TaskManager`).
//!
//! All text, toasts, and button labels are loaded from `resources/locales/en.json`
//! via [`mltb_core::ui`].

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use grammers_client::Client;
use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_client::update::CallbackQuery;
use mltb_core::{BotError, escape_html, ui};
use mltb_database::MongoDatabase;
use mltb_downloader::common::{format_bytes, validate_media_url};
use mltb_downloader::rdlp::{
    AUDIO_FORMATS, GroupedFormats, MP3_BITRATES, PLAYLIST_HEIGHTS, SELECTION_TIMEOUT,
    download_format, extract_any, group_formats_from_extracted,
};
use mltb_macros::format_duration_compact;
use mltb_scheduler::{TaskRecord, TaskStatus};
use mltb_security::{AccessPolicy, redact_error};
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use mltb_uploader::telegram::{
    AlbumItem, HybridUploadContext, MAX_ALBUM_ITEMS, UploadOptions, is_dm_unreachable_error,
    upload_file_hybrid_with_id, upload_media_group_hybrid_with_id,
};
use rdlp::Extracted;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio::time::timeout;
use tracing::{info, warn};

use crate::help_ui;
use crate::settings_store::SettingsStore;
use crate::transfer_opts::{
    DiskTracker, QueueLimits, RESERVE_UNKNOWN_TASK_BYTES, apply_name_substitute, apply_prefix,
    check_upload_capability, completion_markup, dm_start_markup, dump_message_link,
    ensure_dm_started, is_extension_allowed, peak_disk_bytes_for_files, render_leech_caption,
    resolve_upload_targets, split_file_if_needed_with_progress,
};
use crate::user_client::UserSessionHandle;

/// Maximum number of concurrent cached format-selection menus.
const MAX_SESSIONS: usize = 100;

/// Build a Telegram supergroup message link (`https://t.me/c/<internal_id>/<mid>`),
/// matching Python's `self.message.link` for `INCOMPLETE_TASK_NOTIFIER`.
#[must_use]
fn task_message_link(chat_id: i64, mid: i32) -> Option<String> {
    const SUPERGROUP_OFFSET: i64 = -1_000_000_000_000;
    if chat_id < SUPERGROUP_OFFSET {
        let internal_id = (-chat_id) - 1_000_000_000_000;
        Some(format!("https://t.me/c/{internal_id}/{mid}"))
    } else {
        None
    }
}

/// Base directory for temporary downloads.
const DOWNLOAD_ROOT: &str = "downloads";

/// Cached selection session keyed by short ID (keeps callback payloads < 64 bytes).
struct YtdlSession {
    owner_user_id: Option<i64>,
    cmd_mid: i32,
    chat_id: i64,
    extracted: Arc<Extracted>,
    grouped: Arc<GroupedFormats>,
    group_keys: Vec<String>,
    started_at: Instant,
    picked: Arc<Notify>,
    selected: Option<String>,
    cancelled: bool,
}

impl YtdlSession {
    fn remaining_text(&self) -> String {
        let elapsed = self.started_at.elapsed();
        let left = SELECTION_TIMEOUT.saturating_sub(elapsed).as_secs();
        format_duration_compact!(left)
    }
}

/// Maximum concurrent OS `rdlp` extraction/download worker threads.
const MAX_RDLP_THREADS: usize = 4;

/// Shared manager for `rdlp`, Python-parity `YtSelection` sub-menus, and transfers.
pub struct YtdlManager {
    rdlp: rdlp::Client,
    rdlp_permits: Arc<tokio::sync::Semaphore>,
    status_ui: Arc<crate::status_ui::StatusUi>,
    settings_store: Arc<SettingsStore>,
    queues: QueueLimits,
    disk_tracker: Arc<DiskTracker>,
    db: Option<Arc<MongoDatabase>>,
    user_session: Option<Arc<UserSessionHandle>>,
    known_peers: RwLock<HashMap<i64, grammers_session::types::PeerRef>>,
    sessions: Mutex<HashMap<String, YtdlSession>>,
    next_id: AtomicU64,
    secrets: Arc<[String]>,
}

impl YtdlManager {
    /// Initialize a new manager backed by a shared `rdlp::Client` and [`StatusUi`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rdlp: rdlp::Client,
        status_ui: Arc<crate::status_ui::StatusUi>,
        settings_store: Arc<SettingsStore>,
        queues: QueueLimits,
        disk_tracker: Arc<DiskTracker>,
        db: Option<Arc<MongoDatabase>>,
        user_session: Option<Arc<UserSessionHandle>>,
        secrets: Arc<[String]>,
    ) -> Self {
        Self {
            rdlp,
            rdlp_permits: Arc::new(tokio::sync::Semaphore::new(MAX_RDLP_THREADS)),
            status_ui,
            settings_store,
            queues,
            disk_tracker,
            db,
            user_session,
            known_peers: RwLock::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            secrets,
        }
    }

    /// Cache a seen `PeerRef` so `LEECH_DUMP_CHAT` can be resolved without `getDialogs`.
    pub async fn remember_peer(&self, chat_id: i64, peer: grammers_session::types::PeerRef) {
        if chat_id != 0 {
            self.known_peers.write().await.insert(chat_id, peer);
        }
    }

    fn alloc_id(&self) -> String {
        let n = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        format!("y{n:x}")
    }

    /// Remove cached interactive format-selection sessions for a specific chat (`/clearlocals`).
    pub async fn clear_sessions_for_chat(&self, chat_id: i64) -> usize {
        let mut map = self.sessions.lock().await;
        let ids: Vec<String> = map
            .iter()
            .filter(|(_, s)| s.chat_id == chat_id)
            .map(|(k, _)| k.clone())
            .collect();
        for id in &ids {
            if let Some(session) = map.remove(id) {
                session.picked.notify_one();
            }
        }
        ids.len()
    }

    fn build_main_menu(sid: &str, session: &YtdlSession) -> (String, ReplyMarkup) {
        let tpl = ui();
        let mut bm = ButtonMaker::new();
        let timeout_str = session.remaining_text();

        if session.grouped.is_playlist {
            for h in PLAYLIST_HEIGHTS {
                bm.data_button(
                    tpl.render("ytdl.playlist_mp4_button", &[("height", h)]),
                    format!("yq:pl:{sid}:{h}|mp4"),
                    ButtonPosition::Body,
                );
                bm.data_button(
                    tpl.render("ytdl.playlist_webm_button", &[("height", h)]),
                    format!("yq:pl:{sid}:{h}|webm"),
                    ButtonPosition::Body,
                );
            }
            bm.data_button(
                tpl.get("buttons.mp3"),
                format!("yq:mp3:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.audio_formats"),
                format!("yq:au:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.best_videos"),
                format!("yq:bv:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.best_audios"),
                format!("yq:ba:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.cancel"),
                format!("yq:cx:{sid}"),
                ButtonPosition::Footer,
            );
            let safe_title = escape_html(&session.grouped.title);
            let msg = tpl.render(
                "ytdl.choose_playlist",
                &[("title", &safe_title), ("timeout", &timeout_str)],
            );
            (msg, bm.build_menu(3, 8, 8))
        } else {
            for (g_idx, key) in session.group_keys.iter().enumerate() {
                if let Some(variants) = session.grouped.groups.get(key) {
                    if variants.len() == 1 {
                        let size_str = format_bytes(variants[0].size);
                        bm.data_button(
                            tpl.render(
                                "ytdl.single_variant_button",
                                &[("key", key), ("size", &size_str)],
                            ),
                            format!("yq:s:{sid}:{g_idx}:0"),
                            ButtonPosition::Body,
                        );
                    } else {
                        bm.data_button(key, format!("yq:d:{sid}:{g_idx}"), ButtonPosition::Body);
                    }
                }
            }
            bm.data_button(
                tpl.get("buttons.mp3"),
                format!("yq:mp3:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.audio_formats"),
                format!("yq:au:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.best_video"),
                format!("yq:bv:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.best_audio"),
                format!("yq:ba:{sid}"),
                ButtonPosition::Body,
            );
            bm.data_button(
                tpl.get("buttons.cancel"),
                format!("yq:cx:{sid}"),
                ButtonPosition::Footer,
            );
            let safe_title = escape_html(&session.grouped.title);
            let msg = tpl.render(
                "ytdl.choose_video",
                &[("title", &safe_title), ("timeout", &timeout_str)],
            );
            (msg, bm.build_menu(2, 8, 8))
        }
    }

    fn build_bitrate_menu(
        sid: &str,
        session: &YtdlSession,
        g_idx: usize,
    ) -> Option<(String, ReplyMarkup)> {
        let tpl = ui();
        let key = session.group_keys.get(g_idx)?;
        let variants = session.grouped.groups.get(key)?;
        let mut bm = ButtonMaker::new();
        for (v_idx, v) in variants.iter().enumerate() {
            let size_str = format_bytes(v.size);
            bm.data_button(
                tpl.render(
                    "ytdl.bitrate_button",
                    &[("tbr", &v.tbr_key), ("size", &size_str)],
                ),
                format!("yq:s:{sid}:{g_idx}:{v_idx}"),
                ButtonPosition::Body,
            );
        }
        bm.data_button(
            tpl.get("buttons.back"),
            format!("yq:bk:{sid}"),
            ButtonPosition::Footer,
        );
        bm.data_button(
            tpl.get("buttons.cancel"),
            format!("yq:cx:{sid}"),
            ButtonPosition::Footer,
        );
        let safe_group = escape_html(key);
        let msg = tpl.render(
            "ytdl.choose_bitrate",
            &[
                ("group", &safe_group),
                ("timeout", &session.remaining_text()),
            ],
        );
        Some((msg, bm.build_menu(2, 8, 8)))
    }

    fn build_mp3_menu(sid: &str, session: &YtdlSession) -> (String, ReplyMarkup) {
        let tpl = ui();
        let plural = if session.grouped.is_playlist { "s" } else { "" };
        let mut bm = ButtonMaker::new();
        for q in MP3_BITRATES {
            let br = q.to_string();
            bm.data_button(
                tpl.render("ytdl.mp3_button", &[("bitrate", &br)]),
                format!("yq:x:{sid}:ba/b-mp3-{q}"),
                ButtonPosition::Body,
            );
        }
        bm.data_button(
            tpl.get("buttons.back"),
            format!("yq:bk:{sid}"),
            ButtonPosition::Footer,
        );
        bm.data_button(
            tpl.get("buttons.cancel"),
            format!("yq:cx:{sid}"),
            ButtonPosition::Footer,
        );
        let msg = tpl.render(
            "ytdl.choose_mp3",
            &[("plural", plural), ("timeout", &session.remaining_text())],
        );
        (msg, bm.build_menu(3, 8, 8))
    }

    fn build_audio_format_menu(sid: &str, session: &YtdlSession) -> (String, ReplyMarkup) {
        let tpl = ui();
        let plural = if session.grouped.is_playlist { "s" } else { "" };
        let mut bm = ButtonMaker::new();
        for fmt in AUDIO_FORMATS {
            bm.data_button(fmt, format!("yq:aq:{sid}:{fmt}"), ButtonPosition::Body);
        }
        bm.data_button(
            tpl.get("buttons.back"),
            format!("yq:bk:{sid}"),
            ButtonPosition::Footer,
        );
        bm.data_button(
            tpl.get("buttons.cancel"),
            format!("yq:cx:{sid}"),
            ButtonPosition::Footer,
        );
        let msg = tpl.render(
            "ytdl.choose_audio_format",
            &[("plural", plural), ("timeout", &session.remaining_text())],
        );
        (msg, bm.build_menu(3, 8, 8))
    }

    fn build_audio_quality_menu(
        sid: &str,
        session: &YtdlSession,
        fmt: &str,
    ) -> (String, ReplyMarkup) {
        let tpl = ui();
        let plural = if session.grouped.is_playlist { "s" } else { "" };
        let mut bm = ButtonMaker::new();
        for q in 0..=10u8 {
            bm.data_button(
                q.to_string(),
                format!("yq:x:{sid}:ba/b-{fmt}-{q}"),
                ButtonPosition::Body,
            );
        }
        bm.data_button(
            tpl.get("buttons.back"),
            format!("yq:au:{sid}"),
            ButtonPosition::Footer,
        );
        bm.data_button(
            tpl.get("buttons.cancel"),
            format!("yq:cx:{sid}"),
            ButtonPosition::Footer,
        );
        let msg = tpl.render(
            "ytdl.choose_audio_quality",
            &[
                ("plural", plural),
                ("format", fmt),
                ("timeout", &session.remaining_text()),
            ],
        );
        (msg, bm.build_menu(5, 8, 8))
    }

    /// Handle `/ytdl <url>` (aliases `/yt`, `/y`) — reads URL from args or replied-to message.
    pub async fn handle_command(
        self: Arc<Self>,
        client: Client,
        message: GrMessage,
        raw_args: &str,
        cmd_suffix: &str,
    ) {
        let tpl = ui();
        let mut url = raw_args.trim().to_owned();
        if url.is_empty()
            && let Ok(Some(replied)) = message.get_reply().await
            && let Some(first_line) = replied.text().lines().next()
        {
            url = first_line.trim().to_owned();
        }
        if url.is_empty() {
            help_ui::send_command_help(&message, "ytdl", cmd_suffix).await;
            return;
        }
        if ensure_dm_started(&message, &self.settings_store)
            .await
            .is_none()
        {
            return;
        }
        if let Err(err) = validate_media_url(&url) {
            let safe_err = escape_html(&err.to_string());
            let _ = message.reply(html_message(&safe_err)).await;
            return;
        }
        if let Err(err) =
            mltb_security::ensure_public_url(&url, 80, mltb_security::allow_private_urls_from_env())
                .await
        {
            let err_s = escape_html(&err);
            let text = tpl.render("common.error_prefix", &[("error", &err_s)]);
            let _ = message.reply(html_message(&text)).await;
            return;
        }

        let extracted = match extract_any(&self.rdlp, &url).await {
            Ok(ex) => ex,
            Err(err) => {
                let err_s = escape_html(&err.to_string());
                let text = tpl.render("common.error_prefix", &[("error", &err_s)]);
                let _ = message.reply(html_message(&text)).await;
                return;
            }
        };

        let has_ffmpeg = self.rdlp.ffmpeg().is_some();
        let grouped = group_formats_from_extracted(&extracted, has_ffmpeg);
        let group_keys: Vec<String> = grouped.groups.keys().cloned().collect();
        let sid = self.alloc_id();
        let notify = Arc::new(Notify::new());
        let owner_user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
        let cmd_mid = message.id();

        let (menu_text, menu_markup) = {
            let mut map = self.sessions.lock().await;
            if map.len() >= MAX_SESSIONS
                && let Some(oldest) = map.keys().next().cloned()
            {
                map.remove(&oldest);
            }
            let session = YtdlSession {
                owner_user_id,
                cmd_mid,
                chat_id,
                extracted: Arc::new(extracted),
                grouped: Arc::new(grouped),
                group_keys,
                started_at: Instant::now(),
                picked: Arc::clone(&notify),
                selected: None,
                cancelled: false,
            };
            let menu = Self::build_main_menu(&sid, &session);
            map.insert(sid.clone(), session);
            menu
        };

        let Ok(selector_msg) = message
            .reply(html_message(&menu_text).reply_markup(menu_markup))
            .await
        else {
            self.sessions.lock().await.remove(&sid);
            return;
        };

        // Wait up to 120 seconds matching Python's YtSelection._event_handler.
        if timeout(SELECTION_TIMEOUT, notify.notified()).await.is_err() {
            self.sessions.lock().await.remove(&sid);
            let _ = selector_msg
                .edit(html_message(tpl.get("ytdl.timed_out")))
                .await;
            return;
        }

        let Some(session) = self.sessions.lock().await.remove(&sid) else {
            return;
        };

        if session.cancelled {
            let _ = selector_msg
                .edit(html_message(tpl.get("ytdl.cancelled")))
                .await;
            return;
        }

        let Some(qual) = session.selected.clone() else {
            return;
        };

        // Match Python: delete the selector message once a format is chosen.
        let _ = selector_msg.delete().await;

        let Ok(Some(peer_ref)) = message.peer_ref().await else {
            let _ = message.reply(tpl.get("common.unknown_peer")).await;
            return;
        };

        self.run_selected(client, peer_ref, message, session, qual)
            .await;
    }

    /// Handle `yq:*` callback queries for Python-parity `YtSelection` menus.
    ///
    /// Quality selection and navigation are restricted to the requester; cancelling (`cx`) is
    /// allowed for the requester, bot owner, or sudo users.
    pub async fn handle_callback(
        &self,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let tpl = ui();
        let op = parts.get(1).copied().unwrap_or("");
        let sid = parts.get(2).copied().unwrap_or("");
        let clicker = query.sender_id().bot_api_dialog_id();

        enum Decision {
            Expired,
            Forbidden,
            Edit(String, ReplyMarkup),
            Done(&'static str),
        }

        let decision = {
            let mut map = self.sessions.lock().await;
            match map.get_mut(sid) {
                None => Decision::Expired,
                Some(session) => {
                    if !can_handle_ytdl_callback(session.owner_user_id, clicker, op, access) {
                        Decision::Forbidden
                    } else {
                        match op {
                            "bk" => {
                                let (t, m) = Self::build_main_menu(sid, session);
                                Decision::Edit(t, m)
                            }
                            "d" => {
                                let g_idx = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                                match Self::build_bitrate_menu(sid, session, g_idx) {
                                    Some((t, m)) => Decision::Edit(t, m),
                                    None => Decision::Expired,
                                }
                            }
                            "mp3" => {
                                let (t, m) = Self::build_mp3_menu(sid, session);
                                Decision::Edit(t, m)
                            }
                            "au" => {
                                let (t, m) = Self::build_audio_format_menu(sid, session);
                                Decision::Edit(t, m)
                            }
                            "aq" => {
                                let fmt = parts.get(3).copied().unwrap_or("mp3");
                                let (t, m) = Self::build_audio_quality_menu(sid, session, fmt);
                                Decision::Edit(t, m)
                            }
                            "cx" => {
                                session.cancelled = true;
                                session.picked.notify_one();
                                Decision::Done("ytdl.toast_cancelled")
                            }
                            "s" => {
                                let g_idx = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
                                let v_idx = parts.get(4).and_then(|s| s.parse().ok()).unwrap_or(0);
                                let sel = session
                                    .group_keys
                                    .get(g_idx)
                                    .and_then(|k| session.grouped.groups.get(k))
                                    .and_then(|vs| vs.get(v_idx))
                                    .map(|v| v.selector.clone());
                                if let Some(s) = sel {
                                    session.selected = Some(s);
                                    session.picked.notify_one();
                                    Decision::Done("ytdl.toast_starting")
                                } else {
                                    Decision::Expired
                                }
                            }
                            "pl" => {
                                let key = parts.get(3).copied().unwrap_or("");
                                if let Some(s) = session.grouped.playlist_selectors.get(key) {
                                    session.selected = Some(s.clone());
                                    session.picked.notify_one();
                                    Decision::Done("ytdl.toast_starting_playlist")
                                } else {
                                    Decision::Expired
                                }
                            }
                            "x" => {
                                let qual = parts.get(3).copied().unwrap_or("ba/b");
                                session.selected = Some(qual.to_owned());
                                session.picked.notify_one();
                                Decision::Done("ytdl.toast_starting_audio")
                            }
                            "bv" => {
                                session.selected = Some("bv*+ba/b".to_owned());
                                session.picked.notify_one();
                                Decision::Done("ytdl.toast_starting_best_video")
                            }
                            "ba" => {
                                session.selected = Some("ba/b".to_owned());
                                session.picked.notify_one();
                                Decision::Done("ytdl.toast_starting_best_audio")
                            }
                            _ => Decision::Done(""),
                        }
                    }
                }
            }
        };

        match decision {
            Decision::Expired => {
                let _ = query
                    .answer()
                    .text(tpl.get("ytdl.toast_expired"))
                    .send()
                    .await;
            }
            Decision::Forbidden => {
                let _ = query
                    .answer()
                    .alert(tpl.get("ytdl.toast_forbidden"))
                    .send()
                    .await;
            }
            Decision::Done(toast_key) => {
                if toast_key.is_empty() {
                    let _ = query.answer().send().await;
                } else {
                    let _ = query.answer().text(tpl.get(toast_key)).send().await;
                }
            }
            Decision::Edit(text, markup) => {
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.edit(html_message(&text).reply_markup(markup)).await;
                }
            }
        }
    }

    async fn run_selected(
        self: &Arc<Self>,
        client: Client,
        peer_ref: grammers_session::types::PeerRef,
        cmd_msg: GrMessage,
        session: YtdlSession,
        qual: String,
    ) {
        let tpl = ui();
        let info = match session.extracted.as_ref() {
            Extracted::Video(i) => i.clone(),
            Extracted::Playlist(pl) => match pl.entries.first() {
                Some(first) => first.clone(),
                None => {
                    let _ = cmd_msg.reply(tpl.get("ytdl.playlist_empty")).await;
                    return;
                }
            },
        };

        let (user_max, bot_max) = self.settings_store.task_limits().await;
        if bot_max > 0 && self.status_ui.tasks.len().await >= bot_max {
            let _ = cmd_msg
                .reply(html_message(&format!(
                    "❌ Bot task limit reached (<code>{bot_max}</code> active tasks)."
                )))
                .await;
            return;
        }
        if user_max > 0
            && let Some(uid) = session.owner_user_id
            && self.status_ui.tasks.count_for_user(uid).await >= user_max
        {
            let _ = cmd_msg
                .reply(html_message(&format!(
                    "❌ Your active task limit reached (<code>{user_max}</code>)."
                )))
                .await;
            return;
        }

        let has_user_session = self.settings_store.has_user_session();
        let effective_settings = self
            .settings_store
            .effective_for_user(session.owner_user_id)
            .await;

        let dump_configured = effective_settings.leech_dump_chat != 0
            && effective_settings.leech_dump_chat != session.owner_user_id.unwrap_or(0);
        let pre_bot_dump_peer = self
            .settings_store
            .resolve_dump_peer(effective_settings.leech_dump_chat, &self.known_peers)
            .await;
        let pre_user_dump_peer = match &self.user_session {
            Some(us) if dump_configured && us.is_premium => {
                us.resolve_dump_peer(effective_settings.leech_dump_chat)
                    .await
            }
            _ => None,
        };
        let dump_ready =
            dump_configured && pre_bot_dump_peer.is_some() && pre_user_dump_peer.is_some();

        // Pre-flight upload capability + disk check BEFORE spawning rdlp download.
        let est_size = estimate_selected_format_size(&info, &qual);
        if let Err(err) = check_upload_capability(
            est_size.as_ref().map(std::slice::from_ref),
            effective_settings.leech_split_size,
            has_user_session,
            dump_configured,
            dump_ready,
        ) {
            let _ = cmd_msg.reply(html_message(&escape_html(&err))).await;
            return;
        }
        let free_now = mltb_telemetry::SystemStats::quick_status().await.disk_free;
        let peak = est_size.map_or(0, |sz| {
            peak_disk_bytes_for_files(&[sz], effective_settings.leech_split_size)
        });
        let reserve = if peak > 0 {
            peak
        } else {
            RESERVE_UNKNOWN_TASK_BYTES
        };
        let _disk_guard = match self.disk_tracker.try_reserve(free_now, peak, reserve) {
            Ok(g) => g,
            Err(err) => {
                let text = format!("❌ {}", escape_html(&err));
                let _ = cmd_msg.reply(html_message(&text)).await;
                return;
            }
        };

        let (task_id, gid) = self.status_ui.tasks.next_task_id();
        let cancelled = Arc::new(AtomicBool::new(false));
        let title = session.grouped.title.clone();
        let out_dir = PathBuf::from(DOWNLOAD_ROOT).join(&gid);
        let mid = session.cmd_mid;
        let chat_id = session.chat_id;

        let initial_status = if self.queues.has_download_limit() {
            TaskStatus::QueueDl
        } else {
            TaskStatus::Download
        };

        let task_rec = TaskRecord::new(
            task_id,
            gid.clone(),
            mid,
            chat_id,
            session.owner_user_id,
            title.clone(),
            "rdlp",
            initial_status,
            Arc::clone(&cancelled),
        );
        let force_dl = Arc::clone(&task_rec.force_dl);
        let force_dl_notify = Arc::clone(&task_rec.force_dl_notify);
        let force_up = Arc::clone(&task_rec.force_up);
        let force_up_notify = Arc::clone(&task_rec.force_up_notify);

        self.status_ui.tasks.register(task_rec).await;

        let incomplete_notifier = self.settings_store.incomplete_notifier().await;
        let task_db_key = task_message_link(chat_id, mid);
        if incomplete_notifier
            && let Some(db) = &self.db
            && let Some(link) = &task_db_key
        {
            let tag = match session.owner_user_id {
                Some(uid) => format!("<a href='tg://user?id={uid}'>User {uid}</a>"),
                None => "User".to_owned(),
            };
            if let Err(err) = db.add_incomplete_task(chat_id, link, &tag).await {
                warn!(error = %err, "failed to record incomplete task in MongoDB");
            }
        }

        self.status_ui
            .send_or_replace_status(chat_id, false, &cmd_msg)
            .await;

        let dl_permits = match self
            .queues
            .acquire_download(&cancelled, &force_dl, &force_dl_notify)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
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

        let tasks_ref = Arc::clone(&self.status_ui.tasks);
        let status_ui_dl = Arc::clone(&self.status_ui);
        let cb_cancelled = Arc::clone(&cancelled);
        let rt_handle = tokio::runtime::Handle::current();
        let cb_start = Instant::now();
        let last_emit_ms = Arc::new(AtomicU64::new(0));
        let cb = mltb_downloader::rdlp::progress_callback(move |p| {
            if cb_cancelled.load(Ordering::Relaxed) {
                return;
            }
            let now_ms = cb_start.elapsed().as_millis() as u64;
            let prev = last_emit_ms.load(Ordering::Relaxed);
            if prev > 0 && now_ms.saturating_sub(prev) < 500 {
                return;
            }
            last_emit_ms.store(now_ms, Ordering::Relaxed);
            let tasks = Arc::clone(&tasks_ref);
            let status_ui = Arc::clone(&status_ui_dl);
            let done = p.downloaded;
            let total = p.total;
            let speed = p.speed;
            let eta = p.eta;
            rt_handle.spawn(async move {
                tasks
                    .update_progress(task_id, done, total, speed, eta)
                    .await;
                status_ui.update_status(chat_id, false).await;
            });
        });

        let _rdlp_permit = match tokio::select! {
            p = Arc::clone(&self.rdlp_permits).acquire_owned() => {
                p.map_err(|_| BotError::Download("rdlp worker semaphore closed".into()))
            }
            () = async {
                let mut tick = tokio::time::interval(std::time::Duration::from_millis(200));
                loop {
                    if cancelled.load(Ordering::Relaxed) {
                        return;
                    }
                    tick.tick().await;
                }
            } => Err(BotError::Download(tpl.get("ytdl.stopped_by_user").to_owned())),
        } {
            Ok(p) => p,
            Err(err) => {
                self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
                    .await;
                return;
            }
        };

        info!(gid = %gid, qual = %qual, title = %title, "starting rdlp download");
        let (dl_tx, dl_rx) = tokio::sync::oneshot::channel();
        let dl_client = self.rdlp.clone();
        let dl_qual = qual.clone();
        let dl_out = out_dir.clone();
        let dl_cancelled = Arc::clone(&cancelled);
        let stopped_msg = tpl.get("ytdl.stopped_by_user").to_owned();
        let spawned = std::thread::Builder::new()
            .name(format!("rdlp-{gid}"))
            .spawn(move || {
                let res = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| BotError::Download(format!("runtime init failed: {e}")))
                    .and_then(|rt| {
                        rt.block_on(async move {
                            let cancel_fut = async move {
                                let mut tick =
                                    tokio::time::interval(std::time::Duration::from_millis(200));
                                loop {
                                    if dl_cancelled.load(Ordering::Relaxed) {
                                        return;
                                    }
                                    tick.tick().await;
                                }
                            };
                            tokio::select! {
                                r = download_format(
                                    &dl_client,
                                    &info,
                                    &dl_qual,
                                    &dl_out,
                                    Some(cb),
                                ) => r,
                                () = cancel_fut => Err(BotError::Download(stopped_msg)),
                            }
                        })
                    });
                let _ = dl_tx.send(res);
            });

        let downloaded = match spawned {
            Err(err) => {
                self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
                    .await;
                return;
            }
            Ok(_) => match dl_rx.await {
                Ok(Ok(done)) => done,
                Ok(Err(err)) => {
                    self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
                        .await;
                    return;
                }
                Err(_) => {
                    self.finish_error(
                        &cmd_msg,
                        task_id,
                        mid,
                        chat_id,
                        &out_dir,
                        tpl.get("ytdl.worker_exited"),
                    )
                    .await;
                    return;
                }
            },
        };

        drop(dl_permits);

        if cancelled.load(Ordering::Relaxed) {
            self.finish_error(
                &cmd_msg,
                task_id,
                mid,
                chat_id,
                &out_dir,
                tpl.get("ytdl.stopped_by_user"),
            )
            .await;
            return;
        }

        if !is_extension_allowed(
            &downloaded.path,
            &effective_settings.included_extensions,
            &effective_settings.excluded_extensions,
        ) {
            let ext = downloaded
                .path
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("unknown");
            self.finish_error(
                &cmd_msg,
                task_id,
                mid,
                chat_id,
                &out_dir,
                &format!("blocked by extension filter: .{ext}"),
            )
            .await;
            return;
        }

        let display_title = apply_prefix(
            &apply_name_substitute(&title, &effective_settings.name_substitute),
            &effective_settings.leech_filename_prefix,
        );
        let needs_split = tokio::fs::metadata(&downloaded.path)
            .await
            .is_ok_and(|m| m.len() > effective_settings.leech_split_size);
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
        let parts = match split_file_if_needed_with_progress(
            &downloaded.path,
            &out_dir,
            effective_settings.leech_split_size,
            effective_settings.equal_splits,
            effective_settings.split_ext_suffix,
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
            Ok(p) => p,
            Err(err) => {
                self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
                    .await;
                return;
            }
        };
        let was_split = parts.len() > 1;

        let dm_peer = match session.owner_user_id {
            Some(uid) => match self.settings_store.dm_peer(uid).await {
                Some(p) => p,
                None if chat_id > 0 => peer_ref,
                None => {
                    self.finish_error(
                        &cmd_msg,
                        task_id,
                        mid,
                        chat_id,
                        &out_dir,
                        "Could not resolve your DM chat. Start the bot in DM and try again.",
                    )
                    .await;
                    return;
                }
            },
            None if chat_id > 0 => peer_ref,
            None => {
                self.finish_error(
                    &cmd_msg,
                    task_id,
                    mid,
                    chat_id,
                    &out_dir,
                    "Cannot deliver files in groups without a user DM.",
                )
                .await;
                return;
            }
        };
        let dump_peer = match pre_bot_dump_peer {
            Some(p) => Some(p),
            None => {
                self.settings_store
                    .resolve_dump_peer(effective_settings.leech_dump_chat, &self.known_peers)
                    .await
            }
        };
        let user_dump_peer = match pre_user_dump_peer {
            Some(p) => Some(p),
            None if dump_configured && has_user_session => match &self.user_session {
                Some(us) => {
                    us.resolve_dump_peer(effective_settings.leech_dump_chat)
                        .await
                }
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
        if effective_settings.leech_dump_chat != 0 && dump_peer.is_none() {
            warn!(
                dump_chat = effective_settings.leech_dump_chat,
                "LEECH_DUMP_CHAT peer not resolved yet; sending to user DM only (never group)"
            );
        }
        let (upload_targets, has_dump_target) = resolve_upload_targets(
            effective_settings.leech_dump_chat,
            dump_peer,
            session.owner_user_id.unwrap_or(0),
            dm_peer,
        );
        let Some(&primary_peer) = upload_targets.first() else {
            return;
        };
        let copy_peers = &upload_targets[1..];
        let _ = peer_ref;

        if self.queues.has_upload_limit() {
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
                self.finish_error(&cmd_msg, task_id, mid, chat_id, &out_dir, &err.to_string())
                    .await;
                return;
            }
        };

        // Transition to Upload inside the shared /status dashboard.
        self.status_ui
            .tasks
            .set_status(task_id, TaskStatus::Upload, true)
            .await;
        self.status_ui.tasks.set_tool(task_id, "grammers").await;
        self.status_ui
            .tasks
            .update_progress(task_id, 0, Some(downloaded.file_size), 0.0, None)
            .await;
        self.status_ui.update_status(chat_id, true).await;

        let total_parts = parts.len();
        let mut uploaded_bytes = 0u64;
        let mut first_dump_msg_id: Option<i32> = None;
        let mut upload_err: Option<String> = None;
        let mut dm_unreachable = false;
        let mut dm_copy_err: Option<String> = None;
        if total_parts > 1 && effective_settings.media_group {
            let mut album_items = Vec::with_capacity(total_parts);
            for (idx, part_path) in parts.iter().enumerate() {
                let part_base = part_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "media.bin".to_owned());
                let final_name = apply_prefix(
                    &apply_name_substitute(&part_base, &effective_settings.name_substitute),
                    &effective_settings.leech_filename_prefix,
                );
                let part_size = tokio::fs::metadata(part_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(downloaded.file_size);
                let size_str = format_bytes(part_size);
                let part_label = format!("{display_title} ({}/{total_parts})", idx + 1);
                let caption = if !effective_settings.leech_caption.trim().is_empty() {
                    render_leech_caption(
                        &effective_settings.leech_caption,
                        &final_name,
                        &size_str,
                        idx + 1,
                        total_parts,
                    )
                } else {
                    tpl.render(
                        "ytdl.upload_caption",
                        &[
                            ("title", &part_label),
                            ("size", &size_str),
                            ("format", &qual),
                        ],
                    )
                };
                album_items.push(AlbumItem {
                    path: part_path.clone(),
                    caption,
                    file_name: Some(final_name),
                    as_document: effective_settings.as_document || was_split,
                    max_file_bytes: Some(active_max_file_bytes),
                    thumbnail_path: effective_settings.thumbnail_path.clone(),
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
                let up_status_ui = Arc::clone(&self.status_ui);
                let up_cancelled = Arc::clone(&cancelled);
                match upload_media_group_hybrid_with_id(
                    &hybrid_upload_ctx,
                    primary_peer,
                    copy_peers,
                    chunk,
                    up_cancelled,
                    Arc::clone(&self.secrets),
                    move |p| {
                        let tasks = Arc::clone(&up_tasks);
                        let status_ui = Arc::clone(&up_status_ui);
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
                            status_ui.update_status(chat_id, false).await;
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
                        for item in chunk {
                            let _ = tokio::fs::remove_file(&item.path).await;
                        }
                        if has_dump_target && let Some(Err(err)) = copy_results.first() {
                            let clean = redact_error(err, &self.secrets);
                            if is_dm_unreachable_error(&clean) {
                                dm_unreachable = true;
                                if let Some(uid) = session.owner_user_id {
                                    self.settings_store.mark_dm_unstarted(uid).await;
                                }
                            }
                            warn!(error = %clean, "failed to copy ytdl album to user DM");
                            dm_copy_err = Some(clean);
                        }
                    }
                    Err(err) => {
                        let clean = redact_error(&err, &self.secrets);
                        if !has_dump_target && is_dm_unreachable_error(&clean) {
                            dm_unreachable = true;
                            if let Some(uid) = session.owner_user_id {
                                self.settings_store.mark_dm_unstarted(uid).await;
                            }
                        }
                        upload_err = Some(clean);
                        break;
                    }
                }
            }
        } else {
            for (idx, part_path) in parts.iter().enumerate() {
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
                    .unwrap_or_else(|| "media.bin".to_owned());
                let final_name = apply_prefix(
                    &apply_name_substitute(&part_base, &effective_settings.name_substitute),
                    &effective_settings.leech_filename_prefix,
                );
                let part_size = tokio::fs::metadata(part_path)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(downloaded.file_size);
                let size_str = format_bytes(part_size);
                let part_label = if total_parts > 1 {
                    format!("{display_title} ({}/{total_parts})", idx + 1)
                } else {
                    display_title.clone()
                };
                let caption = if !effective_settings.leech_caption.trim().is_empty() {
                    render_leech_caption(
                        &effective_settings.leech_caption,
                        &final_name,
                        &size_str,
                        idx + 1,
                        total_parts,
                    )
                } else {
                    tpl.render(
                        "ytdl.upload_caption",
                        &[
                            ("title", &part_label),
                            ("size", &size_str),
                            ("format", &qual),
                        ],
                    )
                };
                let up_tasks = Arc::clone(&self.status_ui.tasks);
                let up_status_ui = Arc::clone(&self.status_ui);
                let up_cancelled = Arc::clone(&cancelled);
                let opts = UploadOptions {
                    as_document: effective_settings.as_document || was_split,
                    file_name: Some(final_name),
                    max_file_bytes: Some(active_max_file_bytes),
                    thumbnail_path: effective_settings.thumbnail_path.clone(),
                };
                match upload_file_hybrid_with_id(
                    &hybrid_upload_ctx,
                    primary_peer,
                    copy_peers,
                    part_path,
                    &caption,
                    opts,
                    up_cancelled,
                    Arc::clone(&self.secrets),
                    move |p| {
                        let tasks = Arc::clone(&up_tasks);
                        let status_ui = Arc::clone(&up_status_ui);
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
                            status_ui.update_status(chat_id, false).await;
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
                        let _ = tokio::fs::remove_file(part_path).await;
                        if has_dump_target && let Some(Err(err)) = copy_results.first() {
                            let clean = redact_error(err, &self.secrets);
                            if is_dm_unreachable_error(&clean) {
                                dm_unreachable = true;
                                if let Some(uid) = session.owner_user_id {
                                    self.settings_store.mark_dm_unstarted(uid).await;
                                }
                            }
                            warn!(error = %clean, "failed to copy ytdl file to user DM");
                            dm_copy_err = Some(clean);
                        }
                    }
                    Err(err) => {
                        let clean = redact_error(&err, &self.secrets);
                        if !has_dump_target && is_dm_unreachable_error(&clean) {
                            dm_unreachable = true;
                            if let Some(uid) = session.owner_user_id {
                                self.settings_store.mark_dm_unstarted(uid).await;
                            }
                        }
                        upload_err = Some(clean);
                        break;
                    }
                }
            }
        }

        let preserve_for_restart = upload_err.is_some() && self.status_ui.tasks.is_shutting_down();
        if !preserve_for_restart {
            let _ = tokio::fs::remove_dir_all(&out_dir).await;
        }
        self.status_ui.tasks.remove(task_id).await;
        if !preserve_for_restart
            && incomplete_notifier
            && let Some(db) = &self.db
            && let Some(link) = &task_db_key
            && let Err(err) = db.rm_complete_task(link).await
        {
            warn!(link, error = %err, "failed to remove completed ytdl task from MongoDB");
        }

        match upload_err {
            None => {
                let final_size = format_bytes(uploaded_bytes);
                let safe_title = escape_html(&display_title);
                let safe_qual = escape_html(&qual);
                let sent_to = match (has_dump_target, dm_copy_err.is_some()) {
                    (true, false) => tpl.get("leech.sent_both"),
                    (true, true) => tpl.get("leech.sent_dump_only"),
                    (false, _) => tpl.get("leech.sent_dm"),
                };
                let text = format!(
                    "{}\n<b>Sent to:</b> {sent_to}",
                    tpl.render(
                        "ytdl.done",
                        &[
                            ("title", &safe_title),
                            ("size", &final_size),
                            ("format", &safe_qual),
                        ],
                    )
                );
                let dump_link = if has_dump_target {
                    first_dump_msg_id
                        .and_then(|id| dump_message_link(effective_settings.leech_dump_chat, id))
                } else {
                    None
                };
                let bot_username = self.settings_store.bot_username().await;
                let dm_label = if dm_unreachable {
                    tpl.get("buttons.start_bot_dm")
                } else {
                    tpl.get("buttons.open_bot_dm")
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
                crate::leech::reply_html_with_retry(&cmd_msg, msg, &self.secrets, "ytdl.summary")
                    .await;
            }
            Some(clean) => {
                let bot_username = self.settings_store.bot_username().await;
                let text = if dm_unreachable {
                    tpl.get("dm.unreachable_error").to_owned()
                } else {
                    let truncated = crate::leech::truncate_error_for_telegram(&clean, 1800);
                    let safe_err = escape_html(truncated);
                    tpl.render("common.error_prefix", &[("error", &safe_err)])
                };
                let msg = if dm_unreachable {
                    match dm_start_markup(&bot_username, tpl.get("buttons.start_bot_dm")) {
                        Some(m) => html_message(&text).reply_markup(m),
                        None => html_message(&text),
                    }
                } else {
                    html_message(&text)
                };
                crate::leech::reply_html_with_retry(
                    &cmd_msg,
                    msg,
                    &self.secrets,
                    "ytdl.upload_error",
                )
                .await;
            }
        }
        self.status_ui.cleanup_if_empty(chat_id).await;
        self.status_ui.update_status(chat_id, true).await;
    }

    async fn finish_error(
        &self,
        cmd_msg: &GrMessage,
        task_id: u64,
        mid: i32,
        chat_id: i64,
        out_dir: &PathBuf,
        err: &str,
    ) {
        let preserve_for_restart = self.status_ui.tasks.is_shutting_down();
        if preserve_for_restart {
            info!(
                task_id,
                mid, chat_id, "preserving incomplete ytdl task record and folder for restart"
            );
            self.status_ui.tasks.remove(task_id).await;
            return;
        }
        warn!(task_id, mid, chat_id, error = %err, "ytdl task failed");
        let _ = tokio::fs::remove_dir_all(out_dir).await;
        self.status_ui.tasks.remove(task_id).await;
        if self.settings_store.incomplete_notifier().await
            && let Some(db) = &self.db
            && let Some(link) = task_message_link(chat_id, mid)
            && let Err(rm_err) = db.rm_complete_task(&link).await
        {
            warn!(link = %link, error = %rm_err, "failed to remove failed ytdl task from MongoDB");
        }
        let safe_err = escape_html(crate::leech::truncate_error_for_telegram(err, 1800));
        let text = ui().render("common.error_prefix", &[("error", &safe_err)]);
        crate::leech::reply_html_with_retry(
            cmd_msg,
            html_message(&text),
            &self.secrets,
            "ytdl.finish_error",
        )
        .await;
        self.status_ui.cleanup_if_empty(chat_id).await;
        self.status_ui.update_status(chat_id, true).await;
    }
}

/// Return whether `clicker` may act on a pending `/ytdl` menu owned by `owner_user_id`.
///
/// Only the exact non-zero requester may browse/pick formats; owner and sudo may also cancel (`cx`).
fn can_handle_ytdl_callback(
    owner_user_id: Option<i64>,
    clicker: Option<i64>,
    op: &str,
    access: &AccessPolicy,
) -> bool {
    if op == "cx" {
        return crate::status_ui::can_control_task(owner_user_id, clicker, access);
    }
    matches!((owner_user_id, clicker), (Some(owner), Some(actor)) if owner == actor && actor != 0)
}

/// Best-effort estimate of total selected format size from extracted `rdlp` metadata
/// so disk space and upload capability can be checked **before** downloading starts.
fn estimate_selected_format_size(info: &rdlp::Info, qual: &str) -> Option<u64> {
    let best_audio = info
        .formats
        .iter()
        .filter(|f| !f.has_video() && f.has_audio())
        .filter_map(|f| f.filesize.or(f.filesize_approx))
        .max();
    if qual == "bv*+ba/b" || qual == "best" {
        let best_video = info
            .formats
            .iter()
            .filter(|f| f.has_video())
            .filter_map(|f| f.filesize.or(f.filesize_approx))
            .max();
        return match (best_video, best_audio) {
            (Some(v), Some(a)) => Some(v.saturating_add(a)),
            (Some(v), None) => Some(v),
            (None, Some(a)) => Some(a),
            (None, None) => None,
        };
    }
    if qual == "ba/b" || qual.starts_with("ba/b-") {
        return best_audio;
    }
    if let Some((vid_id, _)) = qual.split_once('+') {
        let vid = info
            .formats
            .iter()
            .find(|f| f.format_id == vid_id)
            .and_then(|f| f.filesize.or(f.filesize_approx));
        return match (vid, best_audio) {
            (Some(v), Some(a)) => Some(v.saturating_add(a)),
            (Some(v), None) => Some(v),
            _ => None,
        };
    }
    let exact_id = qual.split('/').next().unwrap_or(qual);
    info.formats
        .iter()
        .find(|f| f.format_id == exact_id)
        .and_then(|f| f.filesize.or(f.filesize_approx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ytdl_callback_auth_restricts_selection_and_allows_admin_cancel() {
        let access = AccessPolicy {
            owner_id: 99,
            sudo_users: [88].into_iter().collect(),
            ..AccessPolicy::default()
        };

        // Selection ops: only exact requester.
        assert!(can_handle_ytdl_callback(Some(10), Some(10), "bv", &access));
        assert!(!can_handle_ytdl_callback(Some(10), Some(20), "bv", &access));
        assert!(!can_handle_ytdl_callback(Some(10), Some(99), "bv", &access));
        assert!(!can_handle_ytdl_callback(Some(10), Some(88), "bv", &access));
        assert!(!can_handle_ytdl_callback(None, None, "bv", &access));

        // Cancel op: requester, owner, or sudo only.
        assert!(can_handle_ytdl_callback(Some(10), Some(10), "cx", &access));
        assert!(can_handle_ytdl_callback(Some(10), Some(99), "cx", &access));
        assert!(can_handle_ytdl_callback(Some(10), Some(88), "cx", &access));
        assert!(!can_handle_ytdl_callback(Some(10), Some(20), "cx", &access));
        assert!(!can_handle_ytdl_callback(None, None, "cx", &access));
    }

    #[test]
    fn builds_supergroup_task_message_link_only() {
        assert_eq!(
            task_message_link(-1_001_234_567_890, 42),
            Some("https://t.me/c/1234567890/42".to_owned())
        );
        assert_eq!(task_message_link(6501090288, 10), None);
        assert_eq!(task_message_link(-99999, 10), None);
    }
}
