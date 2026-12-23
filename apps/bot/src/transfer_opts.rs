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
use mltb_config::{NameSubRule, resolve_leech_split_size};
use mltb_core::BotError;
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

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
                "Please run this command as a regular user (or in bot DM) so I can send your file(s) privately.",
            ))
            .await;
        return None;
    };

    if !settings.is_dm_started(uid).await {
        let bot_username = settings.bot_username().await;
        let text = "Please start me in DM first so I can send your file(s) there (files are never uploaded in groups). Then send your command again.";
        let msg = if let Some(markup) = dm_start_markup(&bot_username, "Start Bot in DM") {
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
        let text = "Could not resolve your DM chat. Please start me in DM and try again.";
        let msg = if let Some(markup) = dm_start_markup(&bot_username, "Start Bot in DM") {
            html_message(text).reply_markup(markup)
        } else {
            html_message(text)
        };
        let _ = message.reply(msg).await;
    }
    dm_peer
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

/// Streaming copy buffer size (1 MiB) so file splitting stays bounded in memory.
const SPLIT_BUF_BYTES: usize = 1024 * 1024;

/// Runtime transfer configuration copied from [`mltb_config::Config`].
#[derive(Debug, Clone, Default)]
pub struct TransferSettings {
    pub as_document: bool,
    pub leech_filename_prefix: String,
    pub leech_dump_chat: i64,
    pub leech_split_size: u64,
    pub equal_splits: bool,
    pub split_ext_suffix: bool,
    pub excluded_extensions: HashSet<String>,
    pub included_extensions: HashSet<String>,
    pub name_substitute: Vec<NameSubRule>,
}

/// Bounded concurrency semaphores for `QUEUE_ALL`, `QUEUE_DOWNLOAD`, and `QUEUE_UPLOAD`.
#[derive(Clone, Default)]
pub struct QueueLimits {
    all: Option<Arc<Semaphore>>,
    download: Option<Arc<Semaphore>>,
    upload: Option<Arc<Semaphore>>,
}

/// Held permits released automatically when a download or upload phase finishes or drops.
pub struct PhasePermits {
    _all: Option<OwnedSemaphorePermit>,
    _phase: Option<OwnedSemaphorePermit>,
}

impl QueueLimits {
    /// Build queue limits (`0` = unlimited for each slot).
    #[must_use]
    pub fn new(queue_all: usize, queue_download: usize, queue_upload: usize) -> Self {
        Self {
            all: (queue_all > 0).then(|| Arc::new(Semaphore::new(queue_all))),
            download: (queue_download > 0).then(|| Arc::new(Semaphore::new(queue_download))),
            upload: (queue_upload > 0).then(|| Arc::new(Semaphore::new(queue_upload))),
        }
    }

    /// True if acquiring a download permit may wait on a semaphore.
    #[must_use]
    pub fn has_download_limit(&self) -> bool {
        self.all.is_some() || self.download.is_some()
    }

    /// True if acquiring an upload permit may wait on a semaphore.
    #[must_use]
    pub fn has_upload_limit(&self) -> bool {
        self.all.is_some() || self.upload.is_some()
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
        let all = acquire_opt(&self.all, cancelled, force_flag, force_notify).await?;
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: all,
                _phase: None,
            });
        }
        let phase = acquire_opt(&self.download, cancelled, force_flag, force_notify).await?;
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
        let all = acquire_opt(&self.all, cancelled, force_flag, force_notify).await?;
        if force_flag.load(Ordering::Relaxed) {
            return Ok(PhasePermits {
                _all: all,
                _phase: None,
            });
        }
        let phase = acquire_opt(&self.upload, cancelled, force_flag, force_notify).await?;
        Ok(PhasePermits {
            _all: all,
            _phase: phase,
        })
    }
}

async fn acquire_opt(
    sem: &Option<Arc<Semaphore>>,
    cancelled: &Arc<AtomicBool>,
    force_flag: &Arc<AtomicBool>,
    force_notify: &Arc<Notify>,
) -> Result<Option<OwnedSemaphorePermit>, BotError> {
    let Some(s) = sem else {
        return Ok(None);
    };
    if force_flag.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let cancel_fut = async {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return;
            }
            tick.tick().await;
        }
    };
    tokio::select! {
        permit = Arc::clone(s).acquire_owned() => {
            permit.map(Some).map_err(|_| BotError::Download("queue semaphore closed".into()))
        }
        () = force_notify.notified() => Ok(None),
        () = cancel_fut => Err(BotError::Download("Stopped by User!".into())),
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

/// Compute part sizes for splitting `total_bytes` given `max_part` and `equal_splits`.
///
/// `max_part == 0` selects automatic splitting at [`mltb_config::MAX_BOT_UPLOAD_BYTES`], and
/// values above the bot upload limit are clamped down to it.
#[must_use]
pub fn plan_split_sizes(total_bytes: u64, max_part: u64, equal_splits: bool) -> Vec<u64> {
    let limit = resolve_leech_split_size(max_part);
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

/// Stream-split `path` into `out_dir` if its size exceeds `max_part_bytes`
/// (`0` = automatic at [`mltb_config::MAX_BOT_UPLOAD_BYTES`]).
///
/// Returns `[path]` unchanged when splitting is not needed.
pub async fn split_file_if_needed(
    path: &Path,
    out_dir: &Path,
    max_part_bytes: u64,
    equal_splits: bool,
    ext_suffix: bool,
) -> Result<Vec<PathBuf>, BotError> {
    let limit = resolve_leech_split_size(max_part_bytes);
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot stat file for split: {e}")))?;
    let total = meta.len();
    if total <= limit {
        return Ok(vec![path.to_path_buf()]);
    }

    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file.bin".to_owned());
    let plan = plan_split_sizes(total, limit, equal_splits);
    let mut src = File::open(path)
        .await
        .map_err(|e| BotError::Upload(format!("cannot open file for split: {e}")))?;
    let mut buf = vec![0u8; SPLIT_BUF_BYTES];
    let mut outputs = Vec::with_capacity(plan.len());

    for (idx, part_len) in plan.into_iter().enumerate() {
        let part_path = out_dir.join(split_part_name(&file_name, idx + 1, ext_suffix));
        let mut dst = File::create(&part_path)
            .await
            .map_err(|e| BotError::Upload(format!("cannot create split part: {e}")))?;
        let mut left = part_len;
        while left > 0 {
            let want = buf.len().min(left as usize);
            let n = src
                .read(&mut buf[..want])
                .await
                .map_err(|e| BotError::Upload(format!("read error while splitting: {e}")))?;
            if n == 0 {
                break;
            }
            dst.write_all(&buf[..n])
                .await
                .map_err(|e| BotError::Upload(format!("write error while splitting: {e}")))?;
            left -= n as u64;
        }
        dst.flush()
            .await
            .map_err(|e| BotError::Upload(format!("flush error while splitting: {e}")))?;
        outputs.push(part_path);
    }

    Ok(outputs)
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
        let _ = tokio::fs::remove_dir_all(&dir).await;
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
    }
}
