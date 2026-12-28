//! Concurrent MTProto update loop backed by `tokio::task::JoinSet`.

use std::sync::Arc;

use grammers_client::update::Update;
use grammers_mtsender::UpdatesConfiguration;
use mltb_commands::registry::{
    ADDSUDO, AUTH, BSETTING, CANCEL, CANCELALL, CLEAN, CLEARLOCALS, ECHO, FORCESTART, HELP, IMDB,
    LEECH, LOG, RESTART, RMSUDO, RSS, SHELL, SPEEDTEST, STATS, STATUS, UNAUTH, USERS, USETTING,
    YTDL,
};
use mltb_commands::{BotContext, dispatch_message, parse_command};
use mltb_core::{BotError, escape_html};
use mltb_security::redact_error;
use mltb_telegram::{GrammersReplyTarget, extract_incoming, html_message};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::access_store;
use crate::admin;
use crate::bootstrap::Bootstrapped;
use crate::help_ui;
use crate::restart;
use crate::settings_store::PendingKind;
use crate::shutdown;
use crate::speedtest;
use crate::web;

/// Run the MTProto update stream until a shutdown signal or `/restart` is received.
pub async fn run(boot: Bootstrapped) -> Result<(), BotError> {
    let Bootstrapped {
        client,
        handle,
        updates,
        pool_task,
        user_session,
        ctx,
        access_store,
        settings_store,
        rss,
        db,
        restart_marker,
        status_ui,
        leech,
        ytdl,
        http,
        log_file,
        enable_shell,
        web_port,
        secrets,
    } = boot;

    let log_file: Arc<str> = Arc::from(log_file);
    let restart_marker: Arc<std::path::Path> = Arc::from(restart_marker.as_path());
    let (restart_tx, mut restart_rx) = watch::channel(false);
    let restart_tx = Arc::new(restart_tx);

    let (rss_stop_tx, rss_stop_rx) = watch::channel(false);
    let rss_task = Arc::clone(&rss).spawn_monitor(client.clone(), rss_stop_rx);

    let (web_stop_tx, web_stop_rx) = watch::channel(false);
    let web_task = web::spawn_health_server(web_port, ctx.bot_username.clone(), web_stop_rx);

    let mut updates = client
        .stream_updates(updates, UpdatesConfiguration { catch_up: false })
        .await
        .map_err(|e| BotError::MtProto(redact_error(&e, &secrets)))?;
    info!(
        bot_username = %ctx.bot_username,
        cmd_suffix = %ctx.cmd_suffix,
        "Update stream ready."
    );
    let mut handler_tasks = JoinSet::new();

    let shutdown_reason: &'static str;
    loop {
        tokio::select! {
            sig = shutdown::wait_for_signal() => {
                info!(signal = sig, "Shutdown signal received, cancelling active tasks...");
                shutdown_reason = "shutting down";
                break;
            }
            changed = restart_rx.changed() => {
                if changed.is_ok() && *restart_rx.borrow() {
                    info!("Restart requested, cancelling active tasks...");
                    shutdown_reason = "restarting";
                    break;
                }
            }
            next = updates.next() => {
                match next {
                    Ok(Update::NewMessage(message)) if !message.outgoing() => {
                        let ctx = Arc::clone(&ctx);
                        let access_store = Arc::clone(&access_store);
                        let settings_store = Arc::clone(&settings_store);
                        let rss = Arc::clone(&rss);
                        let status_ui = Arc::clone(&status_ui);
                        let leech = Arc::clone(&leech);
                        let ytdl = Arc::clone(&ytdl);
                        let http = http.clone();
                        let log_file = Arc::clone(&log_file);
                        let client = client.clone();
                        let secrets = Arc::clone(&secrets);
                        handler_tasks.spawn(async move {
                            let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
                            let sender_uid =
                                message.sender_id().and_then(|id| id.bot_api_dialog_id());
                            let is_slash = message.text().trim_start().starts_with('/');
                            if is_slash {
                                info!(
                                    chat_id,
                                    sender_uid = ?sender_uid,
                                    "received slash message"
                                );
                            }
                            if let Ok(Some(peer_ref)) = message.peer_ref().await {
                                ytdl.remember_peer(chat_id, peer_ref).await;
                                leech.remember_peer(chat_id, peer_ref).await;
                                if chat_id > 0 && sender_uid == Some(chat_id) {
                                    settings_store.mark_dm_started(chat_id, peer_ref).await;
                                }
                            }
                            let access = access_store.snapshot().await;
                            let parsed = parse_command(
                                message.text(),
                                &ctx.bot_username,
                                &ctx.cmd_suffix,
                            );
                            if is_slash && parsed.is_none() {
                                info!(
                                    chat_id,
                                    sender_uid = ?sender_uid,
                                    cmd_suffix = %ctx.cmd_suffix,
                                    "slash message did not match command parser"
                                );
                            }
                            if parsed.is_none()
                                && let Some(uid) = sender_uid
                                && let Some(pending) = settings_store.take_prompt(chat_id, uid).await
                            {
                                let raw = message.text();
                                let reply_html = match pending {
                                    PendingKind::BotSetting {
                                        key,
                                        page,
                                        menu_msg,
                                    } => {
                                        if !access.can_admin(Some(uid)) {
                                            mltb_core::ui().get("common.owner_only").to_owned()
                                        } else {
                                            let _ = message.delete().await;
                                            match settings_store.apply_bot_setting(&key, raw).await
                                            {
                                                Ok(_) => {
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_bot_vars_page(page, true)
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                    }
                                                    return;
                                                }
                                                Err(e) => {
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_bot_var_editor(
                                                                &key,
                                                                page,
                                                                Some(&e),
                                                            )
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                        settings_store
                                                            .set_prompt(
                                                                chat_id,
                                                                uid,
                                                                PendingKind::BotSetting {
                                                                    key,
                                                                    page,
                                                                    menu_msg: Some(m),
                                                                },
                                                            )
                                                            .await;
                                                        return;
                                                    }
                                                    format!("✕ {}", escape_html(&e))
                                                }
                                            }
                                        }
                                    }
                                    PendingKind::BotPrivateFile { menu_msg } => {
                                        if !access.can_admin(Some(uid)) {
                                            mltb_core::ui().get("common.owner_only").to_owned()
                                        } else {
                                            let res = settings_store
                                                .handle_private_file_input(&client, &message)
                                                .await;
                                            let _ = message.delete().await;
                                            match res {
                                                Ok(_) => {
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_bot_private_files_menu(None)
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                    }
                                                    return;
                                                }
                                                Err(e) => {
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_bot_private_files_menu(Some(&e))
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                        settings_store
                                                            .set_prompt(
                                                                chat_id,
                                                                uid,
                                                                PendingKind::BotPrivateFile {
                                                                    menu_msg: Some(m),
                                                                },
                                                            )
                                                            .await;
                                                        return;
                                                    }
                                                    format!("✕ {}", escape_html(&e))
                                                }
                                            }
                                        }
                                    }
                                    PendingKind::UserSetting {
                                        key,
                                        menu_msg,
                                        prompt_msg,
                                    } => {
                                        if !access.is_authorized(Some(uid), chat_id) {
                                            mltb_core::ui()
                                                .get("common.unauthorized_command")
                                                .to_owned()
                                        } else {
                                            let _ = message.delete().await;
                                            match settings_store
                                                .apply_user_setting(uid, &key, raw)
                                                .await
                                            {
                                                Ok(_) => {
                                                    if let Some(p) = prompt_msg {
                                                        let _ = p.delete().await;
                                                    }
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_user_settings_menu(uid)
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                    }
                                                    return;
                                                }
                                                Err(e) => {
                                                    if let Some(p) = prompt_msg {
                                                        let mut bm =
                                                            mltb_telegram::ButtonMaker::new();
                                                        bm.data_button(
                                                            mltb_core::ui().get("buttons.cancel"),
                                                            format!("us:cx:{uid}"),
                                                            mltb_telegram::ButtonPosition::Body,
                                                        );
                                                        let err_text = format!(
                                                            "<b>{}</b>\n✕ {}\n<i>Try again or send </i><code>-</code><i> to reset (60s).</i>",
                                                            escape_html(&key),
                                                            escape_html(&e)
                                                        );
                                                        let _ = p
                                                            .edit(
                                                                html_message(&err_text)
                                                                    .reply_markup(
                                                                        bm.build_menu(1, 1, 1),
                                                                    ),
                                                            )
                                                            .await;
                                                        settings_store
                                                            .set_prompt(
                                                                chat_id,
                                                                uid,
                                                                PendingKind::UserSetting {
                                                                    key,
                                                                    menu_msg,
                                                                    prompt_msg: Some(p),
                                                                },
                                                            )
                                                            .await;
                                                        return;
                                                    }
                                                    format!("✕ {}", escape_html(&e))
                                                }
                                            }
                                        }
                                    }
                                    PendingKind::UserThumbnail {
                                        menu_msg,
                                        prompt_msg,
                                    } => {
                                        if !access.is_authorized(Some(uid), chat_id) {
                                            mltb_core::ui()
                                                .get("common.unauthorized_command")
                                                .to_owned()
                                        } else {
                                            match settings_store
                                                .handle_user_thumbnail_input(&client, uid, &message)
                                                .await
                                            {
                                                Ok(_) => {
                                                    let _ = message.delete().await;
                                                    if let Some(p) = prompt_msg {
                                                        let _ = p.delete().await;
                                                    }
                                                    if let Some(m) = menu_msg {
                                                        let (text, markup) = settings_store
                                                            .render_user_settings_menu(uid)
                                                            .await;
                                                        let _ = m
                                                            .edit(
                                                                html_message(&text)
                                                                    .reply_markup(markup),
                                                            )
                                                            .await;
                                                    }
                                                    return;
                                                }
                                                Err(e) => format!("✕ {}", escape_html(&e)),
                                            }
                                        }
                                    }
                                    PendingKind::RssSubscribe => {
                                        if !access.is_authorized(Some(uid), chat_id) {
                                            mltb_core::ui()
                                                .get("common.unauthorized_command")
                                                .to_owned()
                                        } else {
                                            match rss.subscribe(uid, chat_id, raw).await {
                                                Ok(msg) => format!("✓ {msg}"),
                                                Err(e) => format!("✕ {}", escape_html(&e)),
                                            }
                                        }
                                    }
                                };
                                let _ = message.reply(html_message(&reply_html)).await;
                                return;
                            }
                            if let Some(cmd) = &parsed {
                                let name = cmd.name;
                                let args = cmd.args.to_owned();
                                if matches!(
                                    name,
                                    HELP | YTDL
                                        | "yt"
                                        | "y"
                                        | STATUS
                                        | CANCEL
                                        | "c"
                                        | CANCELALL
                                        | FORCESTART
                                        | "fs"
                                        | CLEAN
                                        | LOG
                                        | SHELL
                                        | CLEARLOCALS
                                        | "clearloads"
                                        | STATS
                                        | IMDB
                                        | SPEEDTEST
                                        | "sp"
                                        | AUTH
                                        | UNAUTH
                                        | ADDSUDO
                                        | RMSUDO
                                        | RESTART
                                        | BSETTING
                                        | "bs"
                                        | USETTING
                                        | "us"
                                        | USERS
                                        | RSS
                                        | LEECH
                                        | "l"
                                ) {
                                    let user_id =
                                        message.sender_id().and_then(|id| id.bot_api_dialog_id());
                                    if !access.is_authorized(user_id, chat_id) {
                                        let _ = message
                                            .reply(html_message(
                                                mltb_core::ui().get("common.unauthorized_command"),
                                            ))
                                            .await;
                                        return;
                                    }
                                    match name {
                                        HELP => {
                                            help_ui::handle_help_cmd(
                                                &message,
                                                &args,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        YTDL | "yt" | "y" => {
                                            ytdl.handle_command(
                                                client,
                                                message.into_inner(),
                                                &args,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        STATUS => {
                                            status_ui
                                                .handle_status_cmd(
                                                    message.into_inner(),
                                                    &args,
                                                    &ctx.cmd_suffix,
                                                )
                                                .await;
                                        }
                                        CANCEL | "c" => {
                                            status_ui
                                                .handle_cancel_cmd(
                                                    &message,
                                                    &args,
                                                    &access,
                                                    &ctx.cmd_suffix,
                                                )
                                                .await;
                                        }
                                        CANCELALL => {
                                            status_ui
                                                .handle_cancel_all_cmd(
                                                    message.into_inner(),
                                                    &access,
                                                )
                                                .await;
                                        }
                                        FORCESTART | "fs" => {
                                            status_ui
                                                .handle_forcestart_cmd(
                                                    &message,
                                                    &args,
                                                    &access,
                                                    &ctx.cmd_suffix,
                                                )
                                                .await;
                                        }
                                        CLEAN => {
                                            admin::handle_clean(&message, &status_ui, &access)
                                                .await;
                                        }
                                        LOG => {
                                            admin::handle_log(
                                                &client,
                                                &message,
                                                &log_file,
                                                &access,
                                                &secrets,
                                            )
                                            .await;
                                        }
                                        SHELL => {
                                            admin::handle_shell(
                                                &client,
                                                &message,
                                                &args,
                                                &access,
                                                &ctx.cmd_suffix,
                                                enable_shell,
                                                &secrets,
                                            )
                                            .await;
                                        }
                                        CLEARLOCALS | "clearloads" => {
                                            admin::handle_clearlocals(&message, &ytdl, &access)
                                                .await;
                                        }
                                        STATS => {
                                            admin::handle_stats(&message, &status_ui).await;
                                        }
                                        IMDB => {
                                            admin::handle_imdb(
                                                &http,
                                                &message,
                                                &args,
                                                &ctx.cmd_suffix,
                                                &secrets,
                                            )
                                            .await;
                                        }
                                        SPEEDTEST | "sp" => {
                                            speedtest::handle_speedtest(&http, &message, &secrets)
                                                .await;
                                        }
                                        AUTH => {
                                            access_store::handle_auth(
                                                &message,
                                                &args,
                                                &access_store,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        UNAUTH => {
                                            access_store::handle_unauth(
                                                &message,
                                                &args,
                                                &access_store,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        ADDSUDO => {
                                            access_store::handle_addsudo(
                                                &message,
                                                &args,
                                                &access_store,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        RMSUDO => {
                                            access_store::handle_rmsudo(
                                                &message,
                                                &args,
                                                &access_store,
                                                &ctx.cmd_suffix,
                                            )
                                            .await;
                                        }
                                        RESTART => {
                                            restart::handle_restart_cmd(&message, &access_store)
                                                .await;
                                        }
                                        BSETTING | "bs" => {
                                            settings_store
                                                .handle_bsetting_cmd(&message, &access)
                                                .await;
                                        }
                                        USETTING | "us" => {
                                            settings_store.handle_usetting_cmd(&message).await;
                                        }
                                        USERS => {
                                            settings_store
                                                .handle_users_cmd(&client, &message, &access_store)
                                                .await;
                                        }
                                        RSS => {
                                            rss.handle_rss_cmd(&message, &access).await;
                                        }
                                        LEECH | "l" => {
                                            leech
                                                .handle_command(
                                                    client,
                                                    message.into_inner(),
                                                    &args,
                                                    &ctx.cmd_suffix,
                                                )
                                                .await;
                                        }
                                        _ => {}
                                    }
                                    return;
                                }
                            }

                            let need_reply_text = parsed
                                .is_some_and(|cmd| cmd.name == ECHO && cmd.args.trim().is_empty());

                            let incoming = extract_incoming(&message, need_reply_text).await;
                            let target = GrammersReplyTarget::new(message.into_inner(), secrets);
                            let live_ctx = BotContext {
                                access,
                                bot_username: ctx.bot_username.clone(),
                                cmd_suffix: ctx.cmd_suffix.clone(),
                                started_at: ctx.started_at,
                            };
                            if let Err(err) = dispatch_message(&target, &live_ctx, &incoming).await
                            {
                                warn!(
                                    chat_id = incoming.chat.id,
                                    message_id = incoming.message_id,
                                    error = %err,
                                    "failed to handle message"
                                );
                            }
                        });
                    }
                    // Match Python's EditedMessageHandler for `/shell`.
                    Ok(Update::MessageEdited(message)) if !message.outgoing() => {
                        let ctx = Arc::clone(&ctx);
                        let access_store = Arc::clone(&access_store);
                        let client = client.clone();
                        let secrets = Arc::clone(&secrets);
                        handler_tasks.spawn(async move {
                            let parsed = parse_command(
                                message.text(),
                                &ctx.bot_username,
                                &ctx.cmd_suffix,
                            );
                            if let Some(cmd) = parsed
                                && cmd.name == SHELL
                            {
                                let access = access_store.snapshot().await;
                                admin::handle_shell(
                                    &client,
                                    &message,
                                    cmd.args,
                                    &access,
                                    &ctx.cmd_suffix,
                                    enable_shell,
                                    &secrets,
                                )
                                .await;
                            }
                        });
                    }
                    Ok(Update::CallbackQuery(query)) => {
                        let ytdl = Arc::clone(&ytdl);
                        let status_ui = Arc::clone(&status_ui);
                        let ctx = Arc::clone(&ctx);
                        let access_store = Arc::clone(&access_store);
                        let settings_store = Arc::clone(&settings_store);
                        let rss = Arc::clone(&rss);
                        let db = db.clone();
                        let restart_marker = Arc::clone(&restart_marker);
                        let restart_tx = Arc::clone(&restart_tx);
                        let log_file = Arc::clone(&log_file);
                        let secrets = Arc::clone(&secrets);
                        let client = client.clone();
                        handler_tasks.spawn(async move {
                            let owned_parts: Vec<String> = match std::str::from_utf8(query.data()) {
                                Ok(s) => s.split(':').map(str::to_owned).collect(),
                                Err(_) => {
                                    let _ = query.answer().send().await;
                                    return;
                                }
                            };
                            let refs: Vec<&str> = owned_parts.iter().map(String::as_str).collect();
                            let access = access_store.snapshot().await;
                            let clicker = query.sender_id().bot_api_dialog_id();
                            let chat_id = query.peer_id().bot_api_dialog_id().unwrap_or(0);
                            if !access.is_authorized(clicker, chat_id) {
                                let _ = query
                                    .answer()
                                    .alert(mltb_core::ui().get("common.unauthorized_command"))
                                    .send()
                                    .await;
                                return;
                            }
                            info!(
                                data = %owned_parts.join(":"),
                                user_id = ?clicker,
                                "handling callback query"
                            );
                            match refs.first().copied() {
                                Some("hp") => {
                                    help_ui::handle_help_callback(&query, &refs, &ctx.cmd_suffix)
                                        .await;
                                }
                                Some("ld") => {
                                    admin::handle_log_display_callback(
                                        &client,
                                        &query,
                                        &refs,
                                        &log_file,
                                        &access,
                                        &secrets,
                                    )
                                    .await;
                                }
                                Some("rs") => {
                                    restart::handle_restart_callback(
                                        &query,
                                        &refs,
                                        &access_store,
                                        db.as_deref(),
                                        &restart_marker,
                                        &restart_tx,
                                        &secrets,
                                    )
                                    .await;
                                }
                                Some("bs") => {
                                    settings_store
                                        .handle_bsetting_callback(&query, &refs, &access)
                                        .await;
                                }
                                Some("us") => {
                                    settings_store.handle_usetting_callback(&query, &refs).await;
                                }
                                Some("rsf") => {
                                    rss.handle_rss_callback(&query, &refs, &access).await;
                                }
                                Some("fs") => {
                                    status_ui.handle_force_callback(&query, &refs, &access).await;
                                }
                                Some("yq") => ytdl.handle_callback(&query, &refs, &access).await,
                                Some("st") => {
                                    status_ui
                                        .handle_status_callback(&query, &refs, &access)
                                        .await;
                                }
                                Some("cn") | Some("ca") => {
                                    status_ui
                                        .handle_cancel_callback(
                                            &client,
                                            &query,
                                            &refs,
                                            &access,
                                        )
                                        .await;
                                }
                                _ => {
                                    let _ = query.answer().send().await;
                                }
                            }
                        });
                    }
                    Ok(_) => {}
                    Err(err) => {
                        warn!(error = %redact_error(&err, &secrets), "update stream error");
                    }
                }
            }
            Some(res) = handler_tasks.join_next(), if !handler_tasks.is_empty() => {
                if let Err(join_err) = res {
                    if join_err.is_panic() {
                        let panic_val = join_err.into_panic();
                        let panic_msg = panic_val
                            .downcast_ref::<&str>()
                            .copied()
                            .or_else(|| panic_val.downcast_ref::<String>().map(String::as_str))
                            .unwrap_or("non-string panic payload");
                        error!(panic = %redact_error(&panic_msg, &secrets), "command handler task panicked");
                    } else if join_err.is_cancelled() {
                        warn!("command handler task cancelled unexpectedly");
                    }
                }
            }
        }
    }

    let cancelled_tasks = status_ui.tasks.cancel_all_for_shutdown().await;
    if !cancelled_tasks.is_empty() {
        let mut by_chat: std::collections::BTreeMap<i64, usize> = std::collections::BTreeMap::new();
        for task in &cancelled_tasks {
            *by_chat.entry(task.chat_id).or_insert(0) += 1;
        }
        info!(
            tasks = cancelled_tasks.len(),
            chats = by_chat.len(),
            reason = shutdown_reason,
            "Notifying chats of cancelled active tasks"
        );
        for (chat_id, count) in by_chat {
            let Some(peer) = leech.known_peer(chat_id).await else {
                continue;
            };
            let count_s = count.to_string();
            let notice = mltb_core::ui().render(
                "shutdown.cancelled_notice",
                &[("reason", shutdown_reason), ("count", &count_s)],
            );
            match tokio::time::timeout(
                std::time::Duration::from_secs(3),
                client.send_message(peer, html_message(&notice)),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    warn!(chat_id, error = %redact_error(&err, &secrets), "failed to send shutdown notice");
                }
                Err(err) => {
                    warn!(chat_id, error = %err, "timed out sending shutdown notice");
                }
            }
        }
    }

    let _ = rss_stop_tx.send(true);
    let _ = rss_task.await;
    let _ = web_stop_tx.send(true);
    if let Some(wt) = web_task {
        let _ = wt.await;
    }

    let aborted =
        shutdown::drain_join_set(&mut handler_tasks, shutdown::SHUTDOWN_DRAIN_TIMEOUT).await;
    if aborted > 0 {
        warn!(
            aborted,
            "exited shutdown drain with aborted handler task(s)"
        );
    }

    if let Err(err) = updates.sync_update_state().await {
        warn!(error = %redact_error(&err, &secrets), "failed to save Telegram session state");
    } else {
        info!("Saved Telegram session update state.");
    }
    handle.quit();
    let _ = pool_task.await;
    if let Some(us) = user_session {
        us.shutdown().await;
    }

    drop(access_store);
    drop(settings_store);
    drop(rss);
    drop(leech);
    drop(ytdl);
    if let Some(db_conn) = db
        && let Ok(owned) = Arc::try_unwrap(db_conn)
    {
        owned.disconnect().await;
    }
    info!("Bot stopped cleanly.");
    Ok(())
}
