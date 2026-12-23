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

/// Run the MTProto update stream until a shutdown signal or `/restart` is received.
pub async fn run(boot: Bootstrapped) -> Result<(), BotError> {
    let Bootstrapped {
        client,
        handle,
        updates,
        pool_task,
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
        secrets,
    } = boot;

    let log_file: Arc<str> = Arc::from(log_file);
    let restart_marker: Arc<std::path::Path> = Arc::from(restart_marker.as_path());
    let (restart_tx, mut restart_rx) = watch::channel(false);
    let restart_tx = Arc::new(restart_tx);

    Arc::clone(&rss).spawn_monitor(client.clone());

    let mut updates = client
        .stream_updates(updates, UpdatesConfiguration { catch_up: false })
        .await
        .map_err(|e| BotError::MtProto(redact_error(&e, &secrets)))?;
    let mut handler_tasks = JoinSet::new();

    loop {
        tokio::select! {
            () = shutdown::wait_for_signal() => {
                info!("Shutdown signal received, saving session and stopping gracefully...");
                break;
            }
            changed = restart_rx.changed() => {
                if changed.is_ok() && *restart_rx.borrow() {
                    info!("Restart requested, saving session and exiting cleanly...");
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
                            if let Ok(Some(peer_ref)) = message.peer_ref().await {
                                ytdl.remember_peer(chat_id, peer_ref).await;
                                leech.remember_peer(chat_id, peer_ref).await;
                            }
                            let access = access_store.snapshot().await;
                            let sender_uid =
                                message.sender_id().and_then(|id| id.bot_api_dialog_id());
                            let parsed = parse_command(
                                message.text(),
                                &ctx.bot_username,
                                &ctx.cmd_suffix,
                            );
                            if parsed.is_none()
                                && let Some(uid) = sender_uid
                                && let Some(pending) = settings_store.take_prompt(chat_id, uid).await
                            {
                                let raw = message.text();
                                let reply_html = match pending {
                                    PendingKind::BotSetting { key } => {
                                        match settings_store.apply_bot_setting(&key, raw).await {
                                            Ok(v) => format!(
                                                "✅ Updated <code>{key}</code> = <code>{}</code>",
                                                escape_html(&v)
                                            ),
                                            Err(e) => format!("❌ {}", escape_html(&e)),
                                        }
                                    }
                                    PendingKind::BotPrivateFile => {
                                        match settings_store
                                            .handle_private_file_input(&client, &message)
                                            .await
                                        {
                                            Ok(msg) => msg,
                                            Err(e) => format!("❌ {}", escape_html(&e)),
                                        }
                                    }
                                    PendingKind::UserSetting { key } => {
                                        match settings_store.apply_user_setting(uid, &key, raw).await
                                        {
                                            Ok(v) => format!(
                                                "✅ Updated your <code>{key}</code> = <code>{}</code>",
                                                escape_html(&v)
                                            ),
                                            Err(e) => format!("❌ {}", escape_html(&e)),
                                        }
                                    }
                                    PendingKind::RssSubscribe => {
                                        match rss.subscribe(uid, chat_id, raw).await {
                                            Ok(msg) => format!("✅ {msg}"),
                                            Err(e) => format!("❌ {}", escape_html(&e)),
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
                                Some("yq") => ytdl.handle_callback(&query, &refs).await,
                                Some("st") => status_ui.handle_status_callback(&query, &refs).await,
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
                    error!(error = %join_err, "command handler task failed");
                }
            }
        }
    }

    if let Err(err) = updates.sync_update_state().await {
        warn!(error = %redact_error(&err, &secrets), "failed to sync update state");
    }
    handle.quit();
    let _ = pool_task.await;
    while handler_tasks.join_next().await.is_some() {}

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
