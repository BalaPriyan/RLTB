//! Shared hybrid upload execution, dump-peer resolution, `/status` tool-badge labeling,
//! and DM delivery fallback shared between `/leech` and `/ytdl`.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_session::types::PeerRef;
use mltb_core::BotError;
use mltb_security::redact_error;
use mltb_uploader::parallel_mtproto::{BIG_FILE_THRESHOLD, PersistentUploadSockets};
use mltb_uploader::telegram::{
    AlbumItem, HybridUploadContext, MAX_ALBUM_ITEMS, PreparedHybridUpload, UploadOptions,
    finalize_hybrid_part_send, is_dm_unreachable_error, should_use_user_client,
    upload_file_hybrid_with_id, upload_hybrid_part_bytes, upload_media_group_hybrid_with_id,
};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tracing::warn;

use crate::settings_store::SettingsStore;
use crate::status_ui::StatusUi;
use crate::transfer_opts::TransferSettings;
use crate::user_client::UserSessionHandle;

/// Pre-flight and upload-time resolution of `LEECH_DUMP_CHAT` peers for bot and user accounts.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DumpResolution {
    pub dump_configured: bool,
    pub dump_ready: bool,
    pub bot_dump_peer: Option<PeerRef>,
    pub user_dump_peer: Option<PeerRef>,
    pub active_max_file_bytes: u64,
}

/// Resolve `LEECH_DUMP_CHAT` on both the bot client and optional Premium user client.
pub(crate) async fn resolve_dump_peers(
    settings_store: &SettingsStore,
    user_session: Option<&UserSessionHandle>,
    known_peers: &RwLock<HashMap<i64, PeerRef>>,
    dump_chat_id: i64,
    owner_uid: Option<i64>,
    has_user_session: bool,
) -> DumpResolution {
    let dump_configured = dump_chat_id != 0 && dump_chat_id != owner_uid.unwrap_or(0);
    let bot_dump_peer = settings_store
        .resolve_dump_peer(dump_chat_id, known_peers)
        .await;
    let user_dump_peer = match user_session {
        Some(us) if dump_configured && us.is_premium => us.resolve_dump_peer(dump_chat_id).await,
        _ => None,
    };
    let dump_ready = dump_configured && bot_dump_peer.is_some() && user_dump_peer.is_some();
    let active_max_file_bytes = if has_user_session && dump_ready {
        mltb_config::MAX_USER_PREMIUM_UPLOAD_BYTES
    } else {
        mltb_config::MAX_BOT_UPLOAD_BYTES
    };
    DumpResolution {
        dump_configured,
        dump_ready,
        bot_dump_peer,
        user_dump_peer,
        active_max_file_bytes,
    }
}

/// One prepared file/chunk item ready for hybrid single or album upload.
pub(crate) struct PreparedUploadItem {
    pub path: PathBuf,
    pub slice_offset: u64,
    pub slice_len: Option<u64>,
    pub was_split: bool,
    pub caption: String,
    pub file_name: String,
    pub size_bytes: u64,
}

/// Aggregated result from executing an upload queue.
pub(crate) struct UploadRunOutcome {
    pub uploaded_bytes: u64,
    pub first_dump_msg_id: Option<i32>,
    pub upload_err: Option<String>,
    pub dm_unreachable: bool,
    pub dm_copy_err: Option<String>,
}

/// Determine the `/status` `Tool:` badge (`"Cloud+"` when any item routes via user session).
#[must_use]
pub(crate) fn select_upload_tool_label(
    items: &[PreparedUploadItem],
    hybrid: &HybridUploadContext,
) -> &'static str {
    let uses_user = items.iter().any(|item| {
        should_use_user_client(
            item.size_bytes,
            hybrid.bot_max_bytes,
            hybrid.user_is_premium,
            hybrid.user.is_some(),
            hybrid.user_dump_peer.is_some(),
            hybrid.bot_dump_peer.is_some(),
        )
    });
    if uses_user { "Cloud+" } else { "Cloud" }
}

/// Build [`HybridUploadContext`] and run single-file or album uploads across `items`,
/// updating `StatusUi` progress + `Parts:` counts and handling disk cleanup & DM fallback.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_hybrid_upload(
    bot: Client,
    user_session: Option<&UserSessionHandle>,
    dump: DumpResolution,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    has_dump_target: bool,
    owner_uid: Option<i64>,
    effective: &TransferSettings,
    items: &[PreparedUploadItem],
    status_ui: &Arc<StatusUi>,
    settings_store: &SettingsStore,
    task_id: u64,
    chat_id: i64,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    has_user_session: bool,
) -> UploadRunOutcome {
    let bot_pool = settings_store.bot_upload_pool().await;
    let user_pool = match user_session {
        Some(u) => u.upload_pool().await,
        None => None,
    };

    let needs_user_big_pool = items.iter().any(|item| {
        item.size_bytes > BIG_FILE_THRESHOLD
            && should_use_user_client(
                item.size_bytes,
                mltb_config::MAX_BOT_UPLOAD_BYTES,
                has_user_session,
                user_session.is_some(),
                dump.user_dump_peer.is_some(),
                dump.bot_dump_peer.is_some(),
            )
    });
    let needs_bot_big_pool = items.iter().any(|item| {
        item.size_bytes > BIG_FILE_THRESHOLD
            && !should_use_user_client(
                item.size_bytes,
                mltb_config::MAX_BOT_UPLOAD_BYTES,
                has_user_session,
                user_session.is_some(),
                dump.user_dump_peer.is_some(),
                dump.bot_dump_peer.is_some(),
            )
    });

    let warm_bot_sockets = if needs_bot_big_pool
        && let Some(ref cfg) = bot_pool
        && cfg.connections > 1
    {
        Some(PersistentUploadSockets::open(cfg))
    } else {
        None
    };
    let warm_user_sockets = if needs_user_big_pool
        && let Some(ref cfg) = user_pool
        && cfg.connections > 1
    {
        Some(PersistentUploadSockets::open(cfg))
    } else {
        None
    };

    let hybrid_ctx = HybridUploadContext {
        bot,
        user: user_session.map(|u| u.client.clone()),
        bot_pool,
        user_pool,
        bot_sockets: warm_bot_sockets
            .as_ref()
            .map(|s| Arc::new(s.clients().to_vec())),
        user_sockets: warm_user_sockets
            .as_ref()
            .map(|s| Arc::new(s.clients().to_vec())),
        user_dump_peer: dump.user_dump_peer,
        bot_dump_peer: dump.bot_dump_peer,
        user_is_premium: has_user_session,
        bot_max_bytes: mltb_config::MAX_BOT_UPLOAD_BYTES,
    };
    let tool = select_upload_tool_label(items, &hybrid_ctx);
    status_ui.tasks.set_tool(task_id, tool).await;
    status_ui.update_status(chat_id, true).await;

    let total_parts = items.len();
    let mut outcome = UploadRunOutcome {
        uploaded_bytes: 0,
        first_dump_msg_id: None,
        upload_err: None,
        dm_unreachable: false,
        dm_copy_err: None,
    };

    if total_parts > 1 && effective.media_group {
        let album_items: Vec<AlbumItem> = items
            .iter()
            .map(|item| AlbumItem {
                path: item.path.clone(),
                caption: item.caption.clone(),
                file_name: Some(item.file_name.clone()),
                as_document: effective.as_document || item.was_split,
                max_file_bytes: Some(dump.active_max_file_bytes),
                thumbnail_path: effective.thumbnail_path.clone(),
            })
            .collect();
        for (chunk_idx, chunk) in album_items.chunks(MAX_ALBUM_ITEMS).enumerate() {
            if total_parts > 1 {
                let cur_part = ((chunk_idx + 1) * MAX_ALBUM_ITEMS).min(total_parts);
                status_ui
                    .tasks
                    .set_parts(task_id, cur_part, total_parts)
                    .await;
                status_ui.update_status(chat_id, true).await;
            }
            let up_tasks = Arc::clone(&status_ui.tasks);
            let up_ui = Arc::clone(status_ui);
            match upload_media_group_hybrid_with_id(
                &hybrid_ctx,
                primary_peer,
                copy_peers,
                chunk,
                Arc::clone(&cancelled),
                Arc::clone(&secrets),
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
                    if outcome.first_dump_msg_id.is_none() {
                        outcome.first_dump_msg_id = msg_id;
                    }
                    outcome.uploaded_bytes = outcome.uploaded_bytes.saturating_add(n);
                    for item in chunk {
                        let _ = tokio::fs::remove_file(&item.path).await;
                    }
                    if has_dump_target && let Some(Err(err)) = copy_results.first() {
                        let clean = redact_error(err, &secrets);
                        if is_dm_unreachable_error(&clean) {
                            outcome.dm_unreachable = true;
                            if let Some(uid) = owner_uid {
                                settings_store.mark_dm_unstarted(uid).await;
                            }
                        }
                        warn!(error = %clean, "failed to copy uploaded album to user DM");
                        outcome.dm_copy_err = Some(clean);
                    }
                }
                Err(err) => {
                    let clean = redact_error(&err, &secrets);
                    if !has_dump_target && is_dm_unreachable_error(&clean) {
                        outcome.dm_unreachable = true;
                        if let Some(uid) = owner_uid {
                            settings_store.mark_dm_unstarted(uid).await;
                        }
                    }
                    outcome.upload_err = Some(clean);
                    break;
                }
            }
        }
    } else if total_parts > 1 {
        run_pipelined_split_parts(
            &hybrid_ctx,
            &dump,
            primary_peer,
            copy_peers,
            has_dump_target,
            owner_uid,
            effective,
            items,
            status_ui,
            settings_store,
            task_id,
            chat_id,
            cancelled,
            secrets,
            &mut outcome,
        )
        .await;
    } else if let Some(item) = items.first() {
        let up_tasks = Arc::clone(&status_ui.tasks);
        let up_ui = Arc::clone(status_ui);
        let opts = UploadOptions {
            as_document: effective.as_document || item.was_split,
            file_name: Some(item.file_name.clone()),
            max_file_bytes: Some(dump.active_max_file_bytes),
            thumbnail_path: effective.thumbnail_path.clone(),
            slice_offset: item.slice_offset,
            slice_len: item.slice_len,
        };
        match upload_file_hybrid_with_id(
            &hybrid_ctx,
            primary_peer,
            copy_peers,
            &item.path,
            &item.caption,
            opts,
            Arc::clone(&cancelled),
            Arc::clone(&secrets),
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
                apply_part_send_success(
                    item,
                    n,
                    msg_id,
                    &copy_results,
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    &mut outcome,
                )
                .await;
            }
            Err(err) => {
                apply_part_upload_error(
                    &err.to_string(),
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    &mut outcome,
                )
                .await;
            }
        }
    }

    drop(hybrid_ctx);
    if let Some(socks) = warm_bot_sockets {
        socks.shutdown().await;
    }
    if let Some(socks) = warm_user_sockets {
        socks.shutdown().await;
    }
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn apply_part_send_success(
    item: &PreparedUploadItem,
    uploaded_bytes: u64,
    msg_id: Option<i32>,
    copy_results: &[Result<(), BotError>],
    has_dump_target: bool,
    owner_uid: Option<i64>,
    settings_store: &SettingsStore,
    secrets: &[String],
    outcome: &mut UploadRunOutcome,
) {
    if outcome.first_dump_msg_id.is_none() {
        outcome.first_dump_msg_id = msg_id;
    }
    outcome.uploaded_bytes = outcome.uploaded_bytes.saturating_add(uploaded_bytes);
    // Do not unlink a shared source file while sibling virtual-split parts may still be reading it;
    // the caller removes the entire task output directory after all parts complete.
    if item.slice_len.is_none() || !item.was_split {
        let _ = tokio::fs::remove_file(&item.path).await;
    }
    if has_dump_target && let Some(Err(err)) = copy_results.first() {
        let clean = redact_error(err, secrets);
        if is_dm_unreachable_error(&clean) {
            outcome.dm_unreachable = true;
            if let Some(uid) = owner_uid {
                settings_store.mark_dm_unstarted(uid).await;
            }
        }
        warn!(error = %clean, "failed to copy uploaded file to user DM");
        outcome.dm_copy_err = Some(clean);
    }
}

async fn apply_part_upload_error(
    raw_err: &str,
    has_dump_target: bool,
    owner_uid: Option<i64>,
    settings_store: &SettingsStore,
    secrets: &[String],
    outcome: &mut UploadRunOutcome,
) {
    let clean = redact_error(&raw_err, secrets);
    if !has_dump_target && is_dm_unreachable_error(&clean) {
        outcome.dm_unreachable = true;
        if let Some(uid) = owner_uid {
            settings_store.mark_dm_unstarted(uid).await;
        }
    }
    outcome.upload_err = Some(clean);
}

/// Pipeline up to 2 split-part byte streams concurrently across warm MTProto sockets
/// while committing `send_message` + `copy_media` strictly in part order (`0, 1, 2, ...`).
#[allow(clippy::too_many_arguments)]
async fn run_pipelined_split_parts(
    hybrid_ctx: &HybridUploadContext,
    dump: &DumpResolution,
    primary_peer: PeerRef,
    copy_peers: &[PeerRef],
    has_dump_target: bool,
    owner_uid: Option<i64>,
    effective: &TransferSettings,
    items: &[PreparedUploadItem],
    status_ui: &Arc<StatusUi>,
    settings_store: &SettingsStore,
    task_id: u64,
    chat_id: i64,
    cancelled: Arc<AtomicBool>,
    secrets: Arc<[String]>,
    outcome: &mut UploadRunOutcome,
) {
    const PIPELINE_DEPTH: usize = 2;

    let total_parts = items.len();
    let total_all_bytes: u64 = items.iter().map(|i| i.size_bytes).sum();
    let part_counters: Vec<Arc<AtomicU64>> = (0..total_parts)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let ticker_counters = part_counters.clone();
    let ticker_cancel = Arc::clone(&cancelled);
    let ticker_tasks = Arc::clone(&status_ui.tasks);
    let ticker_ui = Arc::clone(status_ui);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let start = Instant::now();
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
                    let uploaded: u64 = ticker_counters
                        .iter()
                        .map(|c| c.load(Ordering::Relaxed))
                        .sum::<u64>()
                        .min(total_all_bytes);
                    let elapsed = start.elapsed();
                    let secs = elapsed.as_secs_f64();
                    let speed_bps = if secs > 0.0 { uploaded as f64 / secs } else { 0.0 };
                    let eta_secs = if speed_bps > 0.0 && total_all_bytes > uploaded {
                        Some((total_all_bytes - uploaded) as f64 / speed_bps)
                    } else {
                        None
                    };
                    ticker_tasks
                        .update_progress(
                            task_id,
                            uploaded,
                            Some(total_all_bytes),
                            speed_bps,
                            eta_secs,
                        )
                        .await;
                    ticker_ui.update_status(chat_id, false).await;
                }
            }
        }
    });

    let mut in_flight: VecDeque<(usize, JoinHandle<Result<PreparedHybridUpload, BotError>>)> =
        VecDeque::with_capacity(PIPELINE_DEPTH);
    let mut next_spawn = 0usize;

    let spawn_part = |idx: usize,
                      in_flight_q: &mut VecDeque<(
        usize,
        JoinHandle<Result<PreparedHybridUpload, BotError>>,
    )>| {
        let item = &items[idx];
        let hybrid_clone = hybrid_ctx.clone();
        let path = item.path.clone();
        let caption = item.caption.clone();
        let opts = UploadOptions {
            as_document: effective.as_document || item.was_split,
            file_name: Some(item.file_name.clone()),
            max_file_bytes: Some(dump.active_max_file_bytes),
            thumbnail_path: effective.thumbnail_path.clone(),
            slice_offset: item.slice_offset,
            slice_len: item.slice_len,
        };
        let counter = Arc::clone(&part_counters[idx]);
        let cancel_flag = Arc::clone(&cancelled);
        let sec = Arc::clone(&secrets);
        let jh = tokio::spawn(async move {
            upload_hybrid_part_bytes(
                &hybrid_clone,
                &path,
                &caption,
                opts,
                counter,
                cancel_flag,
                sec,
            )
            .await
        });
        in_flight_q.push_back((idx, jh));
    };

    while next_spawn < total_parts
        && in_flight.len() < PIPELINE_DEPTH
        && !cancelled.load(Ordering::Relaxed)
    {
        spawn_part(next_spawn, &mut in_flight);
        next_spawn += 1;
    }

    while let Some((part_idx, handle)) = in_flight.pop_front() {
        status_ui
            .tasks
            .set_parts(task_id, part_idx + 1, total_parts)
            .await;
        status_ui.update_status(chat_id, true).await;

        let prepared = match handle.await {
            Ok(Ok(p)) => p,
            Ok(Err(err)) => {
                apply_part_upload_error(
                    &err.to_string(),
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    outcome,
                )
                .await;
                break;
            }
            Err(join_err) => {
                apply_part_upload_error(
                    &format!("upload task panicked: {join_err}"),
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    outcome,
                )
                .await;
                break;
            }
        };

        // Start uploading the subsequent split part immediately while sending/copying this part.
        while next_spawn < total_parts
            && in_flight.len() < PIPELINE_DEPTH
            && !cancelled.load(Ordering::Relaxed)
        {
            spawn_part(next_spawn, &mut in_flight);
            next_spawn += 1;
        }

        match finalize_hybrid_part_send(
            hybrid_ctx,
            prepared,
            primary_peer,
            copy_peers,
            &cancelled,
            &secrets,
        )
        .await
        {
            Ok((n, msg_id, copy_results)) => {
                apply_part_send_success(
                    &items[part_idx],
                    n,
                    msg_id,
                    &copy_results,
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    outcome,
                )
                .await;
            }
            Err(err) => {
                apply_part_upload_error(
                    &err.to_string(),
                    has_dump_target,
                    owner_uid,
                    settings_store,
                    &secrets,
                    outcome,
                )
                .await;
                break;
            }
        }
    }

    for (_, orphan) in in_flight {
        orphan.abort();
        let _ = orphan.await;
    }
    let _ = stop_tx.send(());
    let _ = reporter.await;
}
