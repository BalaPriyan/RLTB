//! Graceful `/restart` flow, `.restartmsg` boot notification, and startup `downloads/` cleanup.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use grammers_client::Client;
use grammers_client::message::Message as GrMessage;
use grammers_client::update::CallbackQuery;
use grammers_session::types::{PeerAuth, PeerId, PeerRef};
use mltb_core::ui;
use mltb_database::MongoDatabase;
use mltb_security::redact_error;
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::access_store::AccessStore;

const DOWNLOAD_ROOT: &str = "downloads";

/// Place persistent files (`.restartmsg`, `access.json`) alongside `SESSION_FILE`.
#[must_use]
pub fn data_file_path(session_file: &str, name: &str) -> PathBuf {
    let parent = Path::new(session_file)
        .parent()
        .filter(|p| !p.as_os_str().is_empty());
    match parent {
        Some(dir) => dir.join(name),
        None => PathBuf::from(name),
    }
}

/// Remove stale leftovers inside `downloads/` on bot startup.
pub async fn clean_downloads_on_boot() {
    let root = Path::new(DOWNLOAD_ROOT);
    if root.exists()
        && let Err(err) = tokio::fs::remove_dir_all(root).await
    {
        warn!(error = %err, "failed to clean stale downloads dir on boot");
    }
    if let Err(err) = tokio::fs::create_dir_all(root).await {
        warn!(error = %err, "failed to recreate downloads dir on boot");
    }
}

/// Parsed `.restartmsg` marker metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RestartMarker {
    dialog_id: i64,
    auth_hash: i64,
    msg_id: i32,
}

/// Format grouped incomplete tasks into Telegram HTML chunks (<= `max_bytes`),
/// matching Python's `bot/modules/restart.py::restart_notification`.
#[must_use]
pub fn format_incomplete_task_messages(
    header: &str,
    tags: &BTreeMap<String, Vec<String>>,
    max_bytes: usize,
) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut msg = header.to_owned();
    for (tag, links) in tags {
        msg.push_str("\n\n");
        msg.push_str(tag);
        msg.push_str(": ");
        for (idx, link) in links.iter().enumerate() {
            let entry = format!(" <a href='{link}'>{}</a> |", idx + 1);
            msg.push_str(&entry);
            if msg.len() > max_bytes {
                chunks.push(std::mem::take(&mut msg));
            }
        }
    }
    if !msg.is_empty() {
        chunks.push(msg);
    }
    chunks
}

/// Handle `.restartmsg` AND `tasks.<bot_id>` incomplete-task notifications in Python order:
/// read `.restartmsg` first, fetch & drop incomplete tasks, edit/send notifications, then remove marker.
pub async fn send_restart_and_incomplete_notifications(
    client: &Client,
    marker_path: &Path,
    db: Option<&MongoDatabase>,
    incomplete_notifier: bool,
    secrets: &[String],
) {
    let db_marker = if let Some(db_conn) = db {
        match db_conn.take_restart_marker().await {
            Ok(Some((dialog_id, auth_hash, msg_id))) => Some(RestartMarker {
                dialog_id,
                auth_hash,
                msg_id,
            }),
            Ok(None) => None,
            Err(err) => {
                warn!(error = %err, "failed to load restart marker from MongoDB");
                None
            }
        }
    } else {
        None
    };
    let marker = match db_marker {
        Some(m) => Some(m),
        None => match tokio::fs::read_to_string(marker_path).await {
            Ok(raw) => match parse_restart_marker(&raw) {
                Some((dialog_id, auth_hash, msg_id)) => Some(RestartMarker {
                    dialog_id,
                    auth_hash,
                    msg_id,
                }),
                None => {
                    warn!(path = %marker_path.display(), "invalid .restartmsg format");
                    None
                }
            },
            Err(_) => None,
        },
    };
    let restart_chat_id = marker.map_or(0, |m| m.dialog_id);
    let mut marker_edited = false;

    if incomplete_notifier && let Some(db_conn) = db {
        match db_conn.get_and_drop_incomplete_tasks().await {
            Ok(grouped) if !grouped.is_empty() => {
                for (cid, tags) in grouped {
                    let header = if cid == restart_chat_id {
                        ui().get("restart.success")
                    } else {
                        "<b>Bot Restarted!</b>"
                    };
                    let chunks = format_incomplete_task_messages(header, &tags, 4000);
                    for (i, chunk) in chunks.into_iter().enumerate() {
                        if i == 0
                            && let Some(m) = marker
                            && cid == m.dialog_id
                        {
                            if let Some(peer_id) = PeerId::from_bot_api_dialog_id(m.dialog_id) {
                                let peer = PeerRef {
                                    id: peer_id,
                                    auth: PeerAuth::from_hash(m.auth_hash),
                                };
                                match client
                                    .edit_message(peer, m.msg_id, html_message(&chunk))
                                    .await
                                {
                                    Ok(_) => marker_edited = true,
                                    Err(err) => warn!(
                                        error = %redact_error(&err, secrets),
                                        "failed to edit restart message with incomplete tasks"
                                    ),
                                }
                            }
                        } else if let Some(peer_id) = PeerId::from_bot_api_dialog_id(cid) {
                            let auth = marker
                                .filter(|m| m.dialog_id == cid)
                                .map_or_else(PeerAuth::default, |m| {
                                    PeerAuth::from_hash(m.auth_hash)
                                });
                            let peer = PeerRef { id: peer_id, auth };
                            if let Err(err) = client.send_message(peer, html_message(&chunk)).await
                            {
                                warn!(
                                    cid,
                                    error = %redact_error(&err, secrets),
                                    "failed to send incomplete task notification"
                                );
                            }
                        }
                    }
                }
            }
            Ok(_) => {}
            Err(err) => warn!(error = %err, "failed to load incomplete tasks from MongoDB"),
        }
    }

    if let Some(m) = marker {
        if !marker_edited && let Some(peer_id) = PeerId::from_bot_api_dialog_id(m.dialog_id) {
            let peer = PeerRef {
                id: peer_id,
                auth: PeerAuth::from_hash(m.auth_hash),
            };
            let text = ui().get("restart.success");
            if let Err(err) = client
                .edit_message(peer, m.msg_id, html_message(text))
                .await
            {
                warn!(
                    error = %redact_error(&err, secrets),
                    "failed to edit restart confirmation message"
                );
            } else {
                info!(
                    dialog_id = m.dialog_id,
                    msg_id = m.msg_id,
                    "updated .restartmsg on startup"
                );
            }
        }
        let _ = tokio::fs::remove_file(marker_path).await;
    }
}

fn format_restart_marker(dialog_id: i64, auth_hash: i64, msg_id: i32) -> String {
    format!("{dialog_id}\n{auth_hash}\n{msg_id}\n")
}

fn parse_restart_marker(raw: &str) -> Option<(i64, i64, i32)> {
    let mut lines = raw.lines();
    let dialog_id = lines.next()?.trim().parse::<i64>().ok()?;
    let auth_hash = lines.next()?.trim().parse::<i64>().ok()?;
    let msg_id = lines.next()?.trim().parse::<i32>().ok()?;
    Some((dialog_id, auth_hash, msg_id))
}

/// Handle `/restart` — prompt confirmation buttons matching Python `restart.py`.
pub async fn handle_restart_cmd(message: &GrMessage, access: &AccessStore) {
    let tpl = ui();
    let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
    let snap = access.snapshot().await;
    if !snap.can_admin(user_id) {
        let _ = message
            .reply(html_message(tpl.get("common.owner_only")))
            .await;
        return;
    }

    let uid = user_id.unwrap_or(0);
    let mut bm = ButtonMaker::new();
    bm.data_button(
        tpl.get("buttons.yes_bang"),
        format!("rs:ok:{uid}"),
        ButtonPosition::Body,
    );
    bm.data_button(
        tpl.get("buttons.cancel"),
        format!("rs:no:{uid}"),
        ButtonPosition::Body,
    );
    let _ = message
        .reply(html_message(tpl.get("restart.confirm")).reply_markup(bm.build_menu(2, 2, 2)))
        .await;
}

/// Handle `rs:ok:<uid>` / `rs:no:<uid>` restart confirmation callbacks.
pub async fn handle_restart_callback(
    query: &CallbackQuery,
    parts: &[&str],
    access: &AccessStore,
    db: Option<&MongoDatabase>,
    marker_path: &Path,
    restart_tx: &Arc<watch::Sender<bool>>,
    secrets: &[String],
) {
    let tpl = ui();
    let op = parts.get(1).copied().unwrap_or("");
    let clicker = query.sender_id().bot_api_dialog_id();
    let snap = access.snapshot().await;
    if !snap.can_admin(clicker) {
        let _ = query
            .answer()
            .alert(tpl.get("common.owner_only"))
            .send()
            .await;
        return;
    }

    if op == "no" {
        let _ = query.answer().send().await;
        if let Ok(msg) = query.load_message().await {
            let _ = msg.edit(html_message(tpl.get("restart.cancelled"))).await;
        }
        return;
    }

    let _ = query.answer().send().await;
    let sent = match query
        .answer()
        .reply(html_message(tpl.get("restart.restarting")))
        .await
    {
        Ok(m) => Some(m),
        Err(err) => {
            warn!(error = %redact_error(&err, secrets), "failed to send restarting notice");
            None
        }
    };

    if let Some(msg) = sent
        && let Ok(Some(peer_ref)) = msg.peer_ref().await
        && let Some(dialog_id) = peer_ref.id.bot_api_dialog_id()
    {
        let mut saved_in_db = false;
        if let Some(db_conn) = db {
            match db_conn
                .save_restart_marker(dialog_id, peer_ref.auth.hash(), msg.id())
                .await
            {
                Ok(()) => saved_in_db = true,
                Err(err) => warn!(error = %err, "failed to save restart marker in MongoDB"),
            }
        }
        if !saved_in_db {
            let payload = format_restart_marker(dialog_id, peer_ref.auth.hash(), msg.id());
            if let Err(err) = tokio::fs::write(marker_path, payload).await {
                warn!(error = %err, "failed to write .restartmsg marker");
            }
        }
    }

    info!("Restart confirmed; triggering graceful shutdown...");
    let _ = restart_tx.send(true);
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_restart_marker() {
        let encoded = format_restart_marker(-100123456, 987654321, 42);
        assert_eq!(
            parse_restart_marker(&encoded),
            Some((-100123456, 987654321, 42))
        );
        assert_eq!(parse_restart_marker("bad"), None);
    }

    #[test]
    fn data_file_lives_next_to_session_file() {
        assert_eq!(
            data_file_path("/app/data/bot.session", "access.json"),
            PathBuf::from("/app/data/access.json")
        );
        assert_eq!(
            data_file_path("bot.session", ".restartmsg"),
            PathBuf::from(".restartmsg")
        );
    }

    #[test]
    fn formats_and_chunks_incomplete_task_messages() {
        let mut tags = BTreeMap::new();
        tags.insert(
            "<a href='tg://user?id=1'>Alice</a>".to_owned(),
            vec![
                "https://t.me/c/123/10".to_owned(),
                "https://t.me/c/123/11".to_owned(),
            ],
        );
        let chunks = format_incomplete_task_messages("<b>Restarted Successfully!</b>", &tags, 4000);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].contains("<a href='https://t.me/c/123/10'>1</a>"));
        assert!(chunks[0].contains("<a href='https://t.me/c/123/11'>2</a>"));

        let small_chunks = format_incomplete_task_messages("Header", &tags, 50);
        assert!(small_chunks.len() >= 2);
    }
}
