//! Shared hybrid upload execution, dump-peer resolution, `/status` tool-badge labeling,
//! and DM delivery fallback shared between `/leech` and `/ytdl`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use grammers_client::Client;
use grammers_session::types::PeerRef;
use mltb_security::redact_error;
use mltb_uploader::telegram::{
    AlbumItem, HybridUploadContext, MAX_ALBUM_ITEMS, UploadOptions, is_dm_unreachable_error,
    should_use_user_client, upload_file_hybrid_with_id, upload_media_group_hybrid_with_id,
};
use tokio::sync::RwLock;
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

/// Determine the `/status` `Tool:` badge (`"grammers (user)"` when any item routes via user session).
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
    if uses_user {
        "grammers (user)"
    } else {
        "grammers"
    }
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
    let hybrid_ctx = HybridUploadContext {
        bot,
        user: user_session.map(|u| u.client.clone()),
        bot_pool: settings_store.bot_upload_pool().await,
        user_pool: user_session.and_then(|u| u.upload_pool.clone()),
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
        return outcome;
    }

    for (idx, item) in items.iter().enumerate() {
        if total_parts > 1 {
            status_ui
                .tasks
                .set_parts(task_id, idx + 1, total_parts)
                .await;
            status_ui.update_status(chat_id, true).await;
        }
        let up_tasks = Arc::clone(&status_ui.tasks);
        let up_ui = Arc::clone(status_ui);
        let opts = UploadOptions {
            as_document: effective.as_document || item.was_split,
            file_name: Some(item.file_name.clone()),
            max_file_bytes: Some(dump.active_max_file_bytes),
            thumbnail_path: effective.thumbnail_path.clone(),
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
                if outcome.first_dump_msg_id.is_none() {
                    outcome.first_dump_msg_id = msg_id;
                }
                outcome.uploaded_bytes = outcome.uploaded_bytes.saturating_add(n);
                let _ = tokio::fs::remove_file(&item.path).await;
                if has_dump_target && let Some(Err(err)) = copy_results.first() {
                    let clean = redact_error(err, &secrets);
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

    outcome
}
