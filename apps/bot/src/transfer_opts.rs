//! Zero-dependency transfer options: `NAME_SUBSTITUTE`, `LEECH_FILENAME_PREFIX`,
//! `INCLUDED_EXTENSIONS` / `EXCLUDED_EXTENSIONS`, streaming file splitting
//! (`LEECH_SPLIT_SIZE`, `EQUAL_SPLITS`, `SPLIT_EXT_SUFFIX`), and bounded
//! `QUEUE_ALL` / `QUEUE_DOWNLOAD` / `QUEUE_UPLOAD` semaphores.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_session::types::PeerRef;
use mltb_config::{
    MAX_BOT_UPLOAD_BYTES, NameSubRule, max_split_bytes, resolve_leech_split_size_for,
};
use mltb_core::BotError;
use mltb_downloader::common::format_bytes;
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Notify;

use crate::settings_store::SettingsStore;

/// Build an inline URL button opening the bot's DM chat.
#[must_use]
pub fn dm_start_markup(bot_username: &str, label: &str) -> Option<ReplyMarkup> {
    let user = bot_username.trim().trim_start_matches('@');
    if user.is_empty() {
        return None;
    }
    let mut bm = ButtonMaker::new();
    bm.url_button(
        label,
        format!("https://t.me/{user}?start=start"),
        ButtonPosition::Body,
    );
    Some(bm.build_menu(1, 1, 1))
}

/// Ensure the user has started the bot in DM before running `/leech` or `/ytdl` from a group.
///
/// - When sent in DM (`chat_id > 0`), marks the user as started and returns their DM `PeerRef`.
/// - When sent in a group (`chat_id <= 0`), replies with a `Start Bot in DM` button and returns
///   `None` if the user has not yet started the bot in DM.
pub async fn ensure_dm_started(message: &GrMessage, settings: &SettingsStore) -> Option<PeerRef> {
    let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
    if chat_id > 0 {
        let peer_ref = message.peer_ref().await.ok().flatten()?;
        settings.mark_dm_started(chat_id, peer_ref).await;
        return Some(peer_ref);
    }

    let Some(uid) = message.sender_id().and_then(|id| id.bot_api_dialog_id()) else {
        let _ = message
            .reply(html_message(
                mltb_core::ui().get("dm.group_sender_required"),
            ))
            .await;
        return None;
    };

    if !settings.is_dm_started(uid).await {
        let bot_username = settings.bot_username().await;
        let text = mltb_core::ui().get("dm.start_required");
        let label = mltb_core::ui().get("buttons.start_bot_dm");
        let msg = if let Some(markup) = dm_start_markup(&bot_username, label) {
            html_message(text).reply_markup(markup)
        } else {
            html_message(text)
        };
        let _ = message.reply(msg).await;
        return None;
    }

    let dm_peer = settings.dm_peer(uid).await;
    if dm_peer.is_none() {
        let bot_username = settings.bot_username().await;
        let text = mltb_core::ui().get("dm.resolve_failed");
        let label = mltb_core::ui().get("buttons.start_bot_dm");
        let msg = if let Some(markup) = dm_start_markup(&bot_username, label) {
            html_message(text).reply_markup(markup)
        } else {
            html_message(text)
        };
        let _ = message.reply(msg).await;
    }
    dm_peer
}

/// Build a direct Telegram message link for a supergroup/channel dump message.
#[cfg(test)]
#[must_use]
pub fn dump_message_link(dump_chat_id: i64, msg_id: i32) -> Option<String> {
    const SUPERGROUP_OFFSET: i64 = -1_000_000_000_000;
    if dump_chat_id < SUPERGROUP_OFFSET && msg_id > 0 {
        let internal_id = (-dump_chat_id) - 1_000_000_000_000;
        Some(format!("https://t.me/c/{internal_id}/{msg_id}"))
    } else {
        None
    }
}

/// Path where a user's optional custom thumbnail is stored (`private_files/thumb_<uid>.jpg`).
#[must_use]
pub fn user_thumbnail_path(user_id: i64) -> PathBuf {
    PathBuf::from("private_files").join(format!("thumb_{user_id}.jpg"))
}

/// Build an inline keyboard containing an optional `View in Dump` button and DM button.
#[must_use]
pub fn completion_markup(
    dump_url: Option<&str>,
    bot_username: &str,
    include_dm_btn: bool,
    dm_label: &str,
) -> Option<ReplyMarkup> {
    let mut bm = ButtonMaker::new();
    let mut count = 0usize;
    if let Some(url) = dump_url {
        bm.url_button(
            mltb_core::ui().get("buttons.view_in_dump"),
            url.to_owned(),
            ButtonPosition::Body,
        );
        count += 1;
    }
    let user = bot_username.trim().trim_start_matches('@');
    if include_dm_btn && !user.is_empty() {
        bm.url_button(
            dm_label.to_owned(),
            format!("https://t.me/{user}?start=start"),
            ButtonPosition::Body,
        );
        count += 1;
    }
    if count == 0 {
        None
    } else {
        Some(bm.build_menu(2, 1, 1))
    }
}

/// Render a custom `LEECH_CAPTION` template (`{filename}`, `{size}`, `{part}`, `{parts}`)
/// or return the default caption when `template` is blank.
#[must_use]
pub fn render_leech_caption(
    template: &str,
    filename: &str,
    size_text: &str,
    part: usize,
    total_parts: usize,
) -> String {
    let trimmed = template.trim();
    if trimmed.is_empty() {
        return if total_parts > 1 {
            format!("{filename} ({part}/{total_parts})\nSize: {size_text}")
        } else {
            format!("{filename}\nSize: {size_text}")
        };
    }
    trimmed
        .replace("{filename}", filename)
        .replace("{size}", size_text)
        .replace("{part}", &part.to_string())
        .replace("{parts}", &total_parts.to_string())
}

/// Compute deduplicated upload target peers: `leech_dump_chat` (first, if configured & resolved
/// and distinct from `user_id`) and `dm_peer` — **never** the group chat.
///
/// Returns `(targets, sent_to_dump)`.
#[must_use]
pub fn resolve_upload_targets(
    dump_chat_id: i64,
    dump_peer: Option<PeerRef>,
    user_id: i64,
    dm_peer: PeerRef,
) -> (Vec<PeerRef>, bool) {
    if dump_chat_id != 0
        && dump_chat_id != user_id
        && let Some(dp) = dump_peer
    {
        (vec![dp, dm_peer], true)
    } else {
        (vec![dm_peer], false)
    }
}

/// Minimum free disk safety floor kept available beyond active task needs (`512 MiB`).
pub const MIN_FREE_BYTES: u64 = 512 * 1024 * 1024;

/// Initial disk reservation used when a remote file size is not known yet (`128 MiB`).
pub const RESERVE_UNKNOWN_TASK_BYTES: u64 = 128 * 1024 * 1024;

/// Shared atomic disk-space reservation tracker across `/leech` and `/ytdl`.
#[derive(Debug, Default)]
pub struct DiskTracker {
    reserved: std::sync::atomic::AtomicU64,
}

impl DiskTracker {
    /// Construct a new empty disk reservation tracker.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            reserved: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Bytes currently reserved by active tasks.
    #[cfg(test)]
    #[must_use]
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }

    /// Atomically verify `free_bytes` fits `peak_file_bytes + MIN_FREE_BYTES` beyond
    /// existing reservations, then reserve `reserve_bytes`.
    pub fn try_reserve(
        self: &Arc<Self>,
        free_bytes: Option<u64>,
        peak_file_bytes: u64,
        reserve_bytes: u64,
    ) -> Result<DiskReservation, String> {
        let mut cur = self.reserved.load(Ordering::Relaxed);
        loop {
            if let Some(free) = free_bytes {
                let needed = peak_file_bytes.saturating_add(MIN_FREE_BYTES);
                let avail = free.saturating_sub(cur);
                if avail < needed {
                    return Err(format_insufficient_disk(free, cur, peak_file_bytes, needed));
                }
            }
            let next = cur.saturating_add(reserve_bytes);
            match self.reserved.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Ok(DiskReservation {
                        tracker: Arc::clone(self),
                        held: reserve_bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

/// RAII disk reservation released (or adjusted once remote size is known) automatically.
pub struct DiskReservation {
    tracker: Arc<DiskTracker>,
    held: u64,
}

impl DiskReservation {
    /// Adjust this task's reservation once exact file size(s) become known before downloading.
    pub fn update_for_files(
        &mut self,
        free_bytes: Option<u64>,
        peak_file_bytes: u64,
    ) -> Result<(), String> {
        let mut cur = self.tracker.reserved.load(Ordering::Relaxed);
        loop {
            let others = cur.saturating_sub(self.held);
            if let Some(free) = free_bytes {
                let needed = peak_file_bytes.saturating_add(MIN_FREE_BYTES);
                let avail = free.saturating_sub(others);
                if avail < needed {
                    return Err(format_insufficient_disk(
                        free,
                        others,
                        peak_file_bytes,
                        needed,
                    ));
                }
            }
            let next = others.saturating_add(peak_file_bytes);
            match self.tracker.reserved.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.held = peak_file_bytes;
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for DiskReservation {
    fn drop(&mut self) {
        let mut cur = self.tracker.reserved.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(self.held);
            match self.tracker.reserved.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

fn format_insufficient_disk(free: u64, reserved: u64, peak: u64, needed: u64) -> String {
    if peak == 0 {
        format!(
            "Insufficient disk space: {} free ({} reserved by active tasks), need at least {}.",
            format_bytes(free),
            format_bytes(reserved),
            format_bytes(needed),
        )
    } else {
        format!(
            "Insufficient disk space before download: need {} (incl. split headroom + {} safety margin), but only {} free ({} reserved by active tasks).",
            format_bytes(needed),
            format_bytes(MIN_FREE_BYTES),
            format_bytes(free),
            format_bytes(reserved),
        )
    }
}

/// Compute peak disk bytes needed for `file_sizes` using truncate-from-end in-place splitting.
///
/// Only `1 × split_limit` extra headroom is needed for the largest file exceeding `split_limit`
/// (instead of `2 × total_size`).
#[must_use]
pub fn peak_disk_bytes_for_files(file_sizes: &[u64], split_limit: u64) -> u64 {
    let mut total = 0u64;
    let mut extra = 0u64;
    for &sz in file_sizes {
        total = total.saturating_add(sz);
        if split_limit > 0 && sz > split_limit {
            extra = extra.max(split_limit.min(sz));
        }
    }
    total.saturating_add(extra)
}

/// Verify **before downloading** that the active uploader can deliver every resulting part.
///
/// Parts up to `2000 MiB` (`MAX_BOT_UPLOAD_BYTES`) upload via the bot client. Parts above
/// `2000 MiB` (up to `4000 MiB` = `MAX_USER_PREMIUM_UPLOAD_BYTES`) require a connected Telegram
/// Premium user session (`USER_SESSION_STRING`) and a shared `LEECH_DUMP_CHAT` resolved on both
/// accounts so the bot can copy uploaded media to user DMs without re-uploading.
pub fn check_upload_capability(
    known_file_sizes: Option<&[u64]>,
    effective_split: u64,
    user_upload_ready: bool,
    dump_chat_configured: bool,
    dump_ready: bool,
) -> Result<(), String> {
    if effective_split <= MAX_BOT_UPLOAD_BYTES {
        return Ok(());
    }
    let all_fit_bot = known_file_sizes
        .is_some_and(|sizes| !sizes.is_empty() && sizes.iter().all(|&s| s <= MAX_BOT_UPLOAD_BYTES));
    if all_fit_bot {
        return Ok(());
    }
    if !user_upload_ready {
        return Err(format!(
            "Single files over {} aren't enabled yet. Pass -sp 2000MB to split automatically.",
            format_bytes(MAX_BOT_UPLOAD_BYTES),
        ));
    }
    if !dump_chat_configured || !dump_ready {
        return Err(format!(
            "Single files over {} aren't available right now. Pass -sp 2000MB to split automatically.",
            format_bytes(MAX_BOT_UPLOAD_BYTES),
        ));
    }
    Ok(())
}

/// Streaming copy buffer size (1 MiB) so file splitting stays bounded in memory.
const SPLIT_BUF_BYTES: usize = 1024 * 1024;

/// Runtime transfer configuration copied from [`mltb_config::Config`].
#[derive(Debug, Clone, Default)]
pub struct TransferSettings {
    pub as_document: bool,
    pub media_group: bool,
    pub leech_filename_prefix: String,
    pub leech_caption: String,
    pub thumbnail_path: Option<PathBuf>,
    pub leech_dump_chat: i64,
    pub leech_split_size: u64,
    pub equal_splits: bool,
    pub split_ext_suffix: bool,
    pub excluded_extensions: HashSet<String>,
    pub included_extensions: HashSet<String>,
    pub name_substitute: Vec<NameSubRule>,
}

/// Dynamic concurrency slot supporting live limit updates from `/bsetting`.
struct DynamicSlot {
    /// `(limit, active)` — `limit == 0` means unlimited.
    state: std::sync::Mutex<(usize, usize)>,
    notify: Notify,
}

impl DynamicSlot {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new((limit, 0)),
            notify: Notify::new(),
        })
    }

    fn set_limit(&self, limit: usize) {
        if let Ok(mut g) = self.state.lock() {
            g.0 = limit;
        }
        self.notify.notify_waiters();
    }

    fn has_limit(&self) -> bool {
        self.state.lock().is_ok_and(|g| g.0 > 0)
    }

    fn try_acquire(self: &Arc<Self>) -> Option<SlotGuard> {
        let mut g = self.state.lock().ok()?;
        if g.0 == 0 || g.1 < g.0 {
            g.1 += 1;
            Some(SlotGuard(Arc::clone(self)))
        } else {
            None
        }
    }
}

struct SlotGuard(Arc<DynamicSlot>);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.0.state.lock() {
            g.1 = g.1.saturating_sub(1);
        }
        self.0.notify.notify_waiters();
    }
}

/// Live-updatable bounded concurrency limits for `QUEUE_ALL`, `QUEUE_DOWNLOAD`, and `QUEUE_UPLOAD`.
#[derive(Clone)]
pub struct QueueLimits {
    all: Arc<DynamicSlot>,
    download: Arc<DynamicSlot>,
    upload: Arc<DynamicSlot>,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self::new(0, 0, 0)
    }
}

/// Held permits released automatically when a download or upload phase finishes or drops.
pub struct PhasePermits {
    _all: Option<SlotGuard>,
    _phase: Option<SlotGuard>,
}

impl QueueLimits {
    /// Build queue limits (`0` = unlimited for each slot).
    #[must_use]
    pub fn new(queue_all: usize, queue_download: usize, queue_upload: usize) -> Self {
        Self {
            all: DynamicSlot::new(queue_all),
            download: DynamicSlot::new(queue_download),
            upload: DynamicSlot::new(queue_upload),
        }
    }

    /// Update all three queue limits live from `/bsetting`, immediately waking waiting tasks.
    pub fn set_limits(&self, queue_all: usize, queue_download: usize, queue_upload: usize) {
        self.all.set_limit(queue_all);
        self.download.set_limit(queue_download);
        self.upload.set_limit(queue_upload);
    }

    /// True if acquiring a download permit may wait on a limit.
    #[must_use]
    pub fn has_download_limit(&self) -> bool {
        self.all.has_limit() || self.download.has_limit()
    }

    /// True if acquiring an upload permit may wait on a limit.
    #[must_use]
    pub fn has_upload_limit(&self) -> bool {
        self.all.has_limit() || self.upload.has_limit()
    }

    /// Acquire download permits cooperatively, aborting on `cancelled` or bypassing on `force`.
    pub async fn acquire_download(
        &self,
        cancelled: &Arc<AtomicBool>,
        force_flag: &Arc<AtomicBool>,
        force_notify: &Arc<Notify>,
    ) -> Result<PhasePermits, BotError> {
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: None,
                _phase: None,
            });
        }
        let all = acquire_slot(&self.all, cancelled, force_flag, force_notify).await?;
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: all,
                _phase: None,
            });
        }
        let phase = acquire_slot(&self.download, cancelled, force_flag, force_notify).await?;
        Ok(PhasePermits {
            _all: all,
            _phase: phase,
        })
    }

    /// Acquire upload permits cooperatively, aborting on `cancelled` or bypassing on `force`.
    pub async fn acquire_upload(
        &self,
        cancelled: &Arc<AtomicBool>,
        force_flag: &Arc<AtomicBool>,
        force_notify: &Arc<Notify>,
    ) -> Result<PhasePermits, BotError> {
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: None,
                _phase: None,
            });
        }
        let all = acquire_slot(&self.all, cancelled, force_flag, force_notify).await?;
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: all,
                _phase: None,
            });
        }
        let phase = acquire_slot(&self.upload, cancelled, force_flag, force_notify).await?;
        Ok(PhasePermits {
            _all: all,
            _phase: phase,
        })
    }
}

async fn acquire_slot(
    slot: &Arc<DynamicSlot>,
    cancelled: &Arc<AtomicBool>,
    force_flag: &Arc<AtomicBool>,
    force_notify: &Arc<Notify>,
) -> Result<Option<SlotGuard>, BotError> {
    let cancel_fut = async {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return;
            }
            tick.tick().await;
        }
    };
    tokio::pin!(cancel_fut);

    loop {
        if force_flag.load(Ordering::Relaxed) {
            return Ok(None);
        }
        if cancelled.load(Ordering::Relaxed) {
            return Err(BotError::Download("Stopped by User!".into()));
        }
        let notified = slot.notify.notified();
        if let Some(guard) = slot.try_acquire() {
            return Ok(Some(guard));
        }
        tokio::select! {
            () = notified => {}
            () = force_notify.notified() => return Ok(None),
            () = &mut cancel_fut => return Err(BotError::Download("Stopped by User!".into())),
        }
    }
}

/// Replace occurrences of `find` in `input` case-insensitively (literal, no regex crate).
fn replace_ascii_case_insensitive(input: &str, find: &str, replace: &str) -> String {
    if find.is_empty() {
        return input.to_owned();
    }
    let hay = input.to_ascii_lowercase();
    let needle = find.to_ascii_lowercase();
    if hay.len() != input.len() {
        // Fallback for non-ASCII case folding: preserve original safely with exact match.
        return input.replace(find, replace);
    }
    let mut out = String::with_capacity(input.len());
    let mut start = 0usize;
    while let Some(rel) = hay[start..].find(&needle) {
        let abs = start + rel;
        out.push_str(&input[start..abs]);
        out.push_str(replace);
        start = abs + needle.len();
    }
    out.push_str(&input[start..]);
    out
}

/// Apply `NAME_SUBSTITUTE` rules sequentially to `name`.
#[must_use]
pub fn apply_name_substitute(name: &str, rules: &[NameSubRule]) -> String {
    let mut out = name.to_owned();
    for rule in rules {
        out = if rule.case_sensitive {
            out.replace(&rule.find, &rule.replace)
        } else {
            replace_ascii_case_insensitive(&out, &rule.find, &rule.replace)
        };
    }
    out.trim().to_owned()
}

/// Prepend `LEECH_FILENAME_PREFIX` when non-empty (preserves intentional trailing spaces).
#[must_use]
pub fn apply_prefix(name: &str, prefix: &str) -> String {
    if prefix.trim().is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}{name}")
    }
}

/// Return whether `path`'s extension is allowed under `INCLUDED_EXTENSIONS` / `EXCLUDED_EXTENSIONS`.
#[must_use]
pub fn is_extension_allowed(
    path: &Path,
    included: &HashSet<String>,
    excluded: &HashSet<String>,
) -> bool {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if !excluded.is_empty() && excluded.contains(&ext) {
        return false;
    }
    if !included.is_empty() && !included.contains(&ext) {
        return false;
    }
    true
}

/// Compute part sizes for splitting `total_bytes` given `max_part`, `equal_splits`,
/// and `has_user_session`.
///
/// `max_part == 0` selects automatic splitting at [`mltb_config::max_split_bytes`], and
/// values above that limit are clamped down to it.
#[must_use]
pub fn plan_split_sizes_for(
    total_bytes: u64,
    max_part: u64,
    equal_splits: bool,
    has_user_session: bool,
) -> Vec<u64> {
    let limit = resolve_leech_split_size_for(max_part, has_user_session);
    if total_bytes <= limit {
        return vec![total_bytes];
    }
    if equal_splits {
        let count = total_bytes.div_ceil(limit);
        let base = total_bytes / count;
        let rem = total_bytes % count;
        (0..count).map(|i| base + u64::from(i < rem)).collect()
    } else {
        let mut remaining = total_bytes;
        let mut parts = Vec::new();
        while remaining > 0 {
            let take = remaining.min(limit);
            parts.push(take);
            remaining -= take;
        }
        parts
    }
}

/// Compute part sizes for bot-only uploads (`0` -> `MAX_BOT_UPLOAD_BYTES`).
#[cfg(test)]
#[must_use]
pub fn plan_split_sizes(total_bytes: u64, max_part: u64, equal_splits: bool) -> Vec<u64> {
    plan_split_sizes_for(total_bytes, max_part, equal_splits, false)
}

/// Build split part filename matching `SPLIT_EXT_SUFFIX`.
#[must_use]
pub fn split_part_name(file_name: &str, part_num: usize, ext_suffix: bool) -> String {
    if ext_suffix {
        format!("{file_name}.{part_num:03}")
    } else if let Some((stem, ext)) = file_name.rsplit_once('.') {
        format!("{stem}.part{part_num:03}.{ext}")
    } else {
        format!("{file_name}.part{part_num:03}")
    }
}

/// Stream-split `path` into `out_dir` **in place** (cutting from the end back to start and
/// truncating the source file after each part is flushed), so peak extra disk space is only
/// `1 × split_limit` (~2 GiB) instead of `2 × file_size` (vital for 6 GB - 200 GB+ files).
///
/// Emits progress via `on_progress(bytes_copied, total_to_copy)` and aborts promptly when
/// `cancelled` flips to `true`. Returns `[path]` unchanged when splitting is not needed.
/// A zero-copy byte-range view into a source file ready to upload as one split part.
#[derive(Debug, Clone)]
pub struct VirtualSplitPart {
    pub path: PathBuf,
    pub offset: u64,
    pub len: u64,
    pub file_name: String,
    pub was_split: bool,
}

/// Plan zero-copy virtual split slices for `path` without copying or truncating bytes on disk.
///
/// For files at or below the active split limit, returns a single unsplit slice covering the whole file.
pub async fn plan_virtual_splits(
    path: &Path,
    max_part_bytes: u64,
    equal_splits: bool,
    ext_suffix: bool,
    has_user_session: bool,
) -> Result<Vec<VirtualSplitPart>, BotError> {
    let limit = resolve_leech_split_size_for(max_part_bytes, has_user_session);
    if limit > max_split_bytes(has_user_session) {
        return Err(BotError::Upload("split limit exceeds maximum".into()));
    }
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file for split: {e}")))?;
    let total = meta.len();
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file.bin".to_owned());
    if total <= limit {
        return Ok(vec![VirtualSplitPart {
            path: path.to_path_buf(),
            offset: 0,
            len: total,
            file_name,
            was_split: false,
        }]);
    }
    let plan = plan_split_sizes_for(total, limit, equal_splits, has_user_session);
    let mut parts = Vec::with_capacity(plan.len());
    let mut offset = 0u64;
    for (idx, len) in plan.into_iter().enumerate() {
        parts.push(VirtualSplitPart {
            path: path.to_path_buf(),
            offset,
            len,
            file_name: split_part_name(&file_name, idx + 1, ext_suffix),
            was_split: true,
        });
        offset = offset.saturating_add(len);
    }
    Ok(parts)
}

#[allow(clippy::too_many_arguments)]
pub async fn split_file_if_needed_with_progress<F, Fut>(
    path: &Path,
    out_dir: &Path,
    max_part_bytes: u64,
    equal_splits: bool,
    ext_suffix: bool,
    has_user_session: bool,
    cancelled: &Arc<AtomicBool>,
    mut on_progress: F,
) -> Result<Vec<PathBuf>, BotError>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let limit = resolve_leech_split_size_for(max_part_bytes, has_user_session);
    if limit > max_split_bytes(has_user_session) {
        return Err(BotError::Upload("split limit exceeds maximum".into()));
    }
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file for split: {e}")))?;
    let total = meta.len();
    if total <= limit {
        return Ok(vec![path.to_path_buf()]);
    }
    if cancelled.load(Ordering::Relaxed) {
        return Err(BotError::Upload("Stopped by User!".into()));
    }

    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file.bin".to_owned());
    let plan = plan_split_sizes_for(total, limit, equal_splits, has_user_session);
    let mut ranges = Vec::with_capacity(plan.len());
    let mut offset = 0u64;
    for len in plan {
        ranges.push((offset, len));
        offset = offset.saturating_add(len);
    }

    let bytes_to_copy = total.saturating_sub(ranges.first().map_or(0, |r| r.1));
    let mut copied = 0u64;
    let mut last_emit = std::time::Instant::now();
    let mut outputs = vec![PathBuf::new(); ranges.len()];

    let mut src = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot open file for split: {e}")))?;
    let mut buf = vec![0u8; SPLIT_BUF_BYTES];

    // Cut parts from the end down to part 2, shrinking the source after each part is safely flushed.
    for idx in (1..ranges.len()).rev() {
        let (start, part_len) = ranges[idx];
        let part_path = out_dir.join(split_part_name(&file_name, idx + 1, ext_suffix));
        src.seek(std::io::SeekFrom::Start(start))
            .await
            .map_err(|e| BotError::Upload(format!("seek error while splitting: {e}")))?;
        let mut dst = File::create(&part_path)
            .await
            .map_err(|e| BotError::Upload(format!("cannot create split part: {e}")))?;
        let mut left = part_len;
        while left > 0 {
            if cancelled.load(Ordering::Relaxed) {
                drop(dst);
                let _ = tokio::fs::remove_file(&part_path).await;
                return Err(BotError::Upload("Stopped by User!".into()));
            }
            let want = buf.len().min(usize::try_from(left).unwrap_or(buf.len()));
            let n = src
                .read(&mut buf[..want])
                .await
                .map_err(|e| BotError::Upload(format!("read error while splitting: {e}")))?;
            if n == 0 {
                drop(dst);
                let _ = tokio::fs::remove_file(&part_path).await;
                return Err(BotError::Upload("unexpected EOF while splitting".into()));
            }
            dst.write_all(&buf[..n])
                .await
                .map_err(|e| BotError::Upload(format!("write error while splitting: {e}")))?;
            let n_u64 = u64::try_from(n).unwrap_or(0);
            left = left.saturating_sub(n_u64);
            copied = copied.saturating_add(n_u64);
            if last_emit.elapsed() >= Duration::from_millis(500) {
                on_progress(copied, bytes_to_copy).await;
                last_emit = std::time::Instant::now();
            }
        }
        dst.flush()
            .await
            .map_err(|e| BotError::Upload(format!("flush error while splitting: {e}")))?;
        drop(dst);
        // Immediately reclaim disk space before writing the next part.
        src.set_len(start)
            .await
            .map_err(|e| BotError::Upload(format!("truncate error while splitting: {e}")))?;
        outputs[idx] = part_path;
    }

    // Close handle before renaming on Windows so part 1 reuses the remaining bytes with zero copy.
    drop(src);
    let part1_path = out_dir.join(split_part_name(&file_name, 1, ext_suffix));
    if part1_path != path {
        tokio::fs::rename(path, &part1_path)
            .await
            .map_err(|e| BotError::Upload(format!("rename error for first split part: {e}")))?;
    }
    outputs[0] = part1_path;
    on_progress(bytes_to_copy, bytes_to_copy).await;

    Ok(outputs)
}

/// Convenience wrapper without progress callbacks (used in unit tests).
#[cfg(test)]
pub async fn split_file_if_needed(
    path: &Path,
    out_dir: &Path,
    max_part_bytes: u64,
    equal_splits: bool,
    ext_suffix: bool,
) -> Result<Vec<PathBuf>, BotError> {
    let cancel = Arc::new(AtomicBool::new(false));
    split_file_if_needed_with_progress(
        path,
        out_dir,
        max_part_bytes,
        equal_splits,
        ext_suffix,
        false,
        &cancel,
        |_, _| async {},
    )
    .await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn resolve_upload_targets_uses_dump_and_dm_never_group() {
        use grammers_session::types::{PeerAuth, PeerId};
        let dm = PeerRef {
            id: PeerId::user(111).unwrap(),
            auth: PeerAuth::from_hash(1),
        };
        let dump = PeerRef {
            id: PeerId::channel(222).unwrap(),
            auth: PeerAuth::from_hash(2),
        };
        let dump_id = dump.id.bot_api_dialog_id().unwrap();

        let (t, has_dump) = resolve_upload_targets(dump_id, Some(dump), 111, dm);
        assert!(has_dump);
        assert_eq!(t, vec![dump, dm]);

        let (t, has_dump) = resolve_upload_targets(0, None, 111, dm);
        assert!(!has_dump);
        assert_eq!(t, vec![dm]);

        // Deduplicates if dump chat IS the user's own DM.
        let (t, has_dump) = resolve_upload_targets(111, Some(dm), 111, dm);
        assert!(!has_dump);
        assert_eq!(t, vec![dm]);

        // Unresolved dump chat falls back to DM only (never a group).
        let (t, has_dump) = resolve_upload_targets(dump_id, None, 111, dm);
        assert!(!has_dump);
        assert_eq!(t, vec![dm]);
    }

    #[test]
    fn name_substitution_and_prefix() {
        let rules = vec![
            NameSubRule {
                find: "Script".into(),
                replace: "Code".into(),
                case_sensitive: true,
            },
            NameSubRule {
                find: "mirror".into(),
                replace: "leech".into(),
                case_sensitive: false,
            },
        ];
        assert_eq!(
            apply_name_substitute("Script MIRROR script.mp4", &rules),
            "Code leech script.mp4"
        );
        assert_eq!(apply_prefix("video.mp4", "[BOT] "), "[BOT] video.mp4");
        assert_eq!(apply_prefix("video.mp4", ""), "video.mp4");
    }

    #[test]
    fn renders_custom_leech_caption_and_dump_link() {
        assert_eq!(
            render_leech_caption("", "movie.mkv", "1.00GB", 1, 1),
            "movie.mkv\nSize: 1.00GB"
        );
        assert_eq!(
            render_leech_caption("", "movie.part002.mkv", "1.00GB", 2, 3),
            "movie.part002.mkv (2/3)\nSize: 1.00GB"
        );
        assert_eq!(
            render_leech_caption(
                "[{part}/{parts}] {filename} ({size})",
                "movie.mkv",
                "1.50GB",
                2,
                4
            ),
            "[2/4] movie.mkv (1.50GB)"
        );
        assert_eq!(
            dump_message_link(-1_001_234_567_890, 77).as_deref(),
            Some("https://t.me/c/1234567890/77")
        );
        assert_eq!(dump_message_link(6501090288, 77), None);
    }

    #[test]
    fn extension_filtering_rules() {
        let inc: HashSet<String> = ["mp4", "mkv"].into_iter().map(str::to_owned).collect();
        let exc: HashSet<String> = ["nfo", "txt"].into_iter().map(str::to_owned).collect();
        assert!(is_extension_allowed(Path::new("a.MP4"), &inc, &exc));
        assert!(!is_extension_allowed(Path::new("a.avi"), &inc, &exc));
        assert!(!is_extension_allowed(
            Path::new("a.nfo"),
            &HashSet::new(),
            &exc
        ));
    }

    #[test]
    fn split_plan_and_naming() {
        assert_eq!(plan_split_sizes(10, 4, false), vec![4, 4, 2]);
        assert_eq!(plan_split_sizes(10, 4, true), vec![4, 3, 3]);
        assert_eq!(split_part_name("movie.mkv", 1, true), "movie.mkv.001");
        assert_eq!(split_part_name("movie.mkv", 1, false), "movie.part001.mkv");
        assert_eq!(split_part_name("README", 2, false), "README.part002");
    }

    #[test]
    fn split_plan_handles_below_at_and_above_bot_upload_limit() {
        let limit = mltb_config::MAX_BOT_UPLOAD_BYTES;
        assert_eq!(plan_split_sizes(limit - 1, 0, false), vec![limit - 1]);
        assert_eq!(plan_split_sizes(limit, 0, false), vec![limit]);
        assert_eq!(plan_split_sizes(limit + 1, 0, false), vec![limit, 1]);
        assert_eq!(
            plan_split_sizes(limit + 1, 0, true),
            vec![limit / 2 + 1, limit / 2]
        );
        // Oversized configured limit is clamped to MAX_BOT_UPLOAD_BYTES.
        assert_eq!(
            plan_split_sizes(limit + 1, limit + 100, false),
            vec![limit, 1]
        );
    }

    #[tokio::test]
    async fn splits_file_on_disk_and_preserves_bytes() {
        let dir = std::env::temp_dir().join(format!("mltb_split_test_{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let src = dir.join("sample.bin");
        let payload: Vec<u8> = (0u8..100).collect();
        tokio::fs::write(&src, &payload).await.unwrap();

        let parts = split_file_if_needed(&src, &dir, 40, true, true)
            .await
            .unwrap();
        assert_eq!(parts.len(), 3);
        let mut combined = Vec::new();
        for p in &parts {
            combined.extend(tokio::fs::read(p).await.unwrap());
        }
        assert_eq!(combined, payload);
        // Original unsplit file was renamed in place (zero duplicate leftover).
        assert!(!src.exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn plan_virtual_splits_covers_exact_ranges_without_copying() {
        let dir = std::env::temp_dir().join(format!("mltb_vsplit_test_{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let src = dir.join("movie.mkv");
        let payload = vec![7u8; 25_000];
        tokio::fs::write(&src, &payload).await.unwrap();

        let parts = plan_virtual_splits(&src, 10_000, false, false, false)
            .await
            .unwrap();
        assert_eq!(parts.len(), 3);
        assert!(parts.iter().all(|p| p.was_split && p.path == src));
        assert_eq!(parts[0].offset, 0);
        assert_eq!(parts[0].len, 10_000);
        assert_eq!(parts[1].offset, 10_000);
        assert_eq!(parts[1].len, 10_000);
        assert_eq!(parts[2].offset, 20_000);
        assert_eq!(parts[2].len, 5_000);
        assert_eq!(parts[0].file_name, "movie.part001.mkv");
        assert_eq!(parts[2].file_name, "movie.part003.mkv");
        let ext_parts = plan_virtual_splits(&src, 10_000, false, true, false)
            .await
            .unwrap();
        assert_eq!(ext_parts[0].file_name, "movie.mkv.001");
        assert_eq!(ext_parts[2].file_name, "movie.mkv.003");
        let mut count = 0;
        let mut rd = tokio::fs::read_dir(&dir).await.unwrap();
        while let Ok(Some(_)) = rd.next_entry().await {
            count += 1;
        }
        assert_eq!(count, 1);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn split_plan_supports_2gb_bot_and_4gb_user_session_and_200gb_file() {
        let bot_max = mltb_config::MAX_BOT_UPLOAD_BYTES;
        let user_max = mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES;
        let six_gb = 6 * 1024 * 1024 * 1024_u64;
        let two_hundred_gb = 200 * 1024 * 1024 * 1024_u64;

        let p_bot_6 = plan_split_sizes_for(six_gb, 0, false, false);
        assert_eq!(p_bot_6.iter().sum::<u64>(), six_gb);
        assert!(p_bot_6.iter().all(|&s| s <= bot_max));
        assert_eq!(p_bot_6.len(), 4); // 6 GiB / 2000 MiB = 3.072 -> 4 parts

        let p_user_6 = plan_split_sizes_for(six_gb, 0, false, true);
        assert_eq!(p_user_6.iter().sum::<u64>(), six_gb);
        assert!(p_user_6.iter().all(|&s| s <= user_max));
        assert_eq!(p_user_6.len(), 2); // 6 GiB / 4000 MiB -> 2 parts

        let p_bot_200 = plan_split_sizes_for(two_hundred_gb, 0, false, false);
        assert_eq!(p_bot_200.iter().sum::<u64>(), two_hundred_gb);
        assert!(p_bot_200.iter().all(|&s| s <= bot_max));
        assert_eq!(p_bot_200.len(), 103);
    }

    #[test]
    fn preflight_disk_and_upload_capability_checks() {
        let bot_max = mltb_config::MAX_BOT_UPLOAD_BYTES;
        let user_max = mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES;
        let six_gb = 6 * 1024 * 1024 * 1024_u64;
        let two_hundred_gb = 200 * 1024 * 1024 * 1024_u64;

        // Peak disk uses 1x split_limit headroom instead of 2x total file size.
        assert_eq!(peak_disk_bytes_for_files(&[500], bot_max), 500);
        assert_eq!(
            peak_disk_bytes_for_files(&[two_hundred_gb], bot_max),
            two_hundred_gb + bot_max
        );

        // Bot mode (2000 MiB split) always passes upload capability for 6 GB & 200 GB.
        assert!(check_upload_capability(Some(&[six_gb]), bot_max, false, false, false).is_ok());
        assert!(
            check_upload_capability(Some(&[two_hundred_gb]), bot_max, false, false, false).is_ok()
        );

        // Non-premium or missing USER_SESSION_STRING rejects >2000 MiB split early, allows <=2000 MiB files.
        assert!(check_upload_capability(Some(&[1024]), user_max, false, false, false).is_ok());
        let err_no_prem = check_upload_capability(Some(&[six_gb]), user_max, false, true, true)
            .err()
            .unwrap_or_default();
        assert!(
            err_no_prem.contains("-sp 2000MB"),
            "unexpected: {err_no_prem}"
        );

        // Premium user session without LEECH_DUMP_CHAT or unresolved dump peer fails fast before download.
        let err_no_dump = check_upload_capability(Some(&[six_gb]), user_max, true, false, false)
            .err()
            .unwrap_or_default();
        assert!(
            err_no_dump.contains("-sp 2000MB"),
            "unexpected: {err_no_dump}"
        );
        assert!(check_upload_capability(Some(&[six_gb]), user_max, true, true, false).is_err());

        // Premium user session + resolved LEECH_DUMP_CHAT passes up to 4000 MiB split (incl. unknown size).
        assert!(check_upload_capability(Some(&[six_gb]), user_max, true, true, true).is_ok());
        assert!(check_upload_capability(None, user_max, true, true, true).is_ok());

        // Atomic DiskTracker prevents overcommit and releases on drop.
        let tracker = Arc::new(DiskTracker::new());
        let mut r1 = tracker
            .try_reserve(Some(10 * 1024 * 1024 * 1024), 1024, 1024)
            .unwrap();
        let peak_6 = peak_disk_bytes_for_files(&[six_gb], bot_max);
        assert!(
            r1.update_for_files(Some(10 * 1024 * 1024 * 1024), peak_6)
                .is_ok()
        );
        assert!(
            tracker
                .try_reserve(Some(10 * 1024 * 1024 * 1024), peak_6, peak_6)
                .is_err()
        );
        drop(r1);
        assert_eq!(tracker.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn queue_limit_blocks_until_released_or_cancelled() {
        let q = QueueLimits::new(0, 1, 0);
        let c = Arc::new(AtomicBool::new(false));
        let f = Arc::new(AtomicBool::new(false));
        let n = Arc::new(Notify::new());
        let p1 = q.acquire_download(&c, &f, &n).await.unwrap();

        let cancel_flag = Arc::new(AtomicBool::new(false));
        let fl = Arc::clone(&cancel_flag);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            fl.store(true, Ordering::Relaxed);
        });
        assert!(q.acquire_download(&cancel_flag, &f, &n).await.is_err());

        let force_flag = Arc::new(AtomicBool::new(false));
        let force_notify = Arc::new(Notify::new());
        let fn2 = Arc::clone(&force_notify);
        let ff2 = Arc::clone(&force_flag);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            ff2.store(true, Ordering::Relaxed);
            fn2.notify_waiters();
        });
        assert!(
            q.acquire_download(&c, &force_flag, &force_notify)
                .await
                .is_ok()
        );

        drop(p1);
        assert!(q.acquire_download(&c, &f, &n).await.is_ok());

        // Live limit update wakes waiting task immediately.
        let p_hold = q.acquire_download(&c, &f, &n).await.unwrap();
        let q2 = q.clone();
        let waiter = tokio::spawn(async move {
            let c2 = Arc::new(AtomicBool::new(false));
            let f2 = Arc::new(AtomicBool::new(false));
            let n2 = Arc::new(Notify::new());
            q2.acquire_download(&c2, &f2, &n2).await.is_ok()
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        q.set_limits(0, 2, 0);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .unwrap()
                .unwrap()
        );
        drop(p_hold);
    }
}
