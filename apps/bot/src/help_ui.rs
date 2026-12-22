//! Interactive `/help` menu and per-command help cards matching Python's
//! `COMMAND_USAGE` button flow, extended to every command in `mltb-rust`.

use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_client::update::CallbackQuery;
use mltb_commands::help::{HELP_META, render_command_help, render_help_overview, resolve_help_key};
use mltb_core::ui;
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};

fn build_overview_markup() -> ReplyMarkup {
    let mut bm = ButtonMaker::new();
    for meta in HELP_META {
        bm.data_button(
            meta.name,
            format!("hp:c:{}", meta.name),
            ButtonPosition::Body,
        );
    }
    bm.data_button(ui().get("buttons.close"), "hp:cl", ButtonPosition::Footer);
    bm.build_menu(3, 8, 8)
}

fn build_detail_markup() -> ReplyMarkup {
    let tpl = ui();
    let mut bm = ButtonMaker::new();
    bm.data_button(tpl.get("buttons.back"), "hp:ls", ButtonPosition::Footer);
    bm.data_button(tpl.get("buttons.close"), "hp:cl", ButtonPosition::Footer);
    bm.build_menu(2, 8, 8)
}

/// Handle `/help` (interactive button list) or `/help <cmd>` (single command help card).
pub async fn handle_help_cmd(message: &GrMessage, args: &str, cmd_suffix: &str) {
    let query = args.trim();
    if query.is_empty() {
        let text = render_help_overview(cmd_suffix);
        let _ = message
            .reply(html_message(&text).reply_markup(build_overview_markup()))
            .await;
    } else {
        let text = render_command_help(query, cmd_suffix);
        let _ = message
            .reply(html_message(&text).reply_markup(build_detail_markup()))
            .await;
    }
}

/// Send the interactive per-command help card when a command is invoked without required args.
pub async fn send_command_help(message: &GrMessage, cmd_key: &str, cmd_suffix: &str) {
    let text = render_command_help(cmd_key, cmd_suffix);
    let _ = message
        .reply(html_message(&text).reply_markup(build_detail_markup()))
        .await;
}

/// Handle `hp:ls`, `hp:c:<cmd>`, and `hp:cl` callback queries.
pub async fn handle_help_callback(query: &CallbackQuery, parts: &[&str], cmd_suffix: &str) {
    let op = parts.get(1).copied().unwrap_or("");
    let _ = query.answer().send().await;
    let Ok(msg) = query.load_message().await else {
        return;
    };
    match op {
        "cl" => {
            let _ = msg.delete().await;
        }
        "ls" => {
            let text = render_help_overview(cmd_suffix);
            let _ = msg
                .edit(html_message(&text).reply_markup(build_overview_markup()))
                .await;
        }
        "c" => {
            let raw = parts.get(2).copied().unwrap_or("");
            let target = resolve_help_key(raw, cmd_suffix).unwrap_or(raw);
            let text = render_command_help(target, cmd_suffix);
            let _ = msg
                .edit(html_message(&text).reply_markup(build_detail_markup()))
                .await;
        }
        _ => {}
    }
}
