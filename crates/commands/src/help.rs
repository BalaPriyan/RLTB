//! Built-in command handlers and structured per-command help metadata.
//!
//! All user-facing strings and button labels are loaded from
//! `resources/locales/en.json` via [`mltb_core::ui`].

use std::time::Instant;

use mltb_core::constants::{APP_NAME, MAIN_CHANNEL_URL, OWNER_PROFILE_URL};
use mltb_core::{BotError, IncomingMessage, InlineUrlButton, ReplyTarget, escape_html, ui};
use mltb_macros::{
    elapsed_ms_text, format_duration_compact, inline_url_keyboard, reply_text, reply_with_buttons,
};

use crate::dispatcher::BotContext;

/// Structured help metadata for one implemented command.
#[derive(Debug, Clone, Copy)]
pub struct CommandHelpMeta {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub args: &'static str,
    pub owner_only: bool,
    pub summary: &'static str,
}

/// Canonical help metadata for every command implemented in `mltb-rust`.
pub const HELP_META: &[CommandHelpMeta] = &[
    CommandHelpMeta {
        name: "start",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Welcome message & bot status",
    },
    CommandHelpMeta {
        name: "help",
        aliases: &[],
        args: " [cmd]",
        owner_only: false,
        summary: "Interactive command help",
    },
    CommandHelpMeta {
        name: "ping",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Measure MTProto round-trip latency",
    },
    CommandHelpMeta {
        name: "id",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Show User, Chat, and Message IDs",
    },
    CommandHelpMeta {
        name: "echo",
        aliases: &[],
        args: " <text>",
        owner_only: false,
        summary: "Reply with text or replied message",
    },
    CommandHelpMeta {
        name: "uptime",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Show bot uptime",
    },
    CommandHelpMeta {
        name: "ytdl",
        aliases: &["yt", "y"],
        args: " <url>",
        owner_only: false,
        summary: "Download media with quality menus",
    },
    CommandHelpMeta {
        name: "status",
        aliases: &[],
        args: " [me|id]",
        owner_only: false,
        summary: "Active task status dashboard",
    },
    CommandHelpMeta {
        name: "cancel",
        aliases: &["c"],
        args: " [gid]",
        owner_only: false,
        summary: "Cancel task by reply or GID",
    },
    CommandHelpMeta {
        name: "cancelall",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Cancel active tasks by status",
    },
    CommandHelpMeta {
        name: "clean",
        aliases: &[],
        args: "",
        owner_only: true,
        summary: "Clean unused downloads",
    },
    CommandHelpMeta {
        name: "log",
        aliases: &[],
        args: "",
        owner_only: true,
        summary: "Send bot log file",
    },
    CommandHelpMeta {
        name: "shell",
        aliases: &[],
        args: " <cmd>",
        owner_only: true,
        summary: "Run shell command",
    },
    CommandHelpMeta {
        name: "clearlocals",
        aliases: &["clearloads"],
        args: "",
        owner_only: true,
        summary: "Clear cached chat sessions",
    },
    CommandHelpMeta {
        name: "stats",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Host CPU, RAM, disk & tool versions",
    },
    CommandHelpMeta {
        name: "imdb",
        aliases: &[],
        args: " <query>",
        owner_only: false,
        summary: "Search IMDb titles",
    },
    CommandHelpMeta {
        name: "speedtest",
        aliases: &["sp"],
        args: "",
        owner_only: false,
        summary: "Run live internet speedtest",
    },
    CommandHelpMeta {
        name: "forcestart",
        aliases: &["fs"],
        args: " [fd|fu] [gid]",
        owner_only: false,
        summary: "Force start a queued task",
    },
    CommandHelpMeta {
        name: "auth",
        aliases: &[],
        args: " [id|thread]",
        owner_only: true,
        summary: "Authorize a user or chat",
    },
    CommandHelpMeta {
        name: "unauth",
        aliases: &[],
        args: " [id|thread]",
        owner_only: true,
        summary: "Unauthorize a user or chat",
    },
    CommandHelpMeta {
        name: "addsudo",
        aliases: &[],
        args: " <id>",
        owner_only: true,
        summary: "Promote user to sudo",
    },
    CommandHelpMeta {
        name: "rmsudo",
        aliases: &[],
        args: " <id>",
        owner_only: true,
        summary: "Demote sudo user",
    },
    CommandHelpMeta {
        name: "restart",
        aliases: &[],
        args: "",
        owner_only: true,
        summary: "Restart the bot",
    },
    CommandHelpMeta {
        name: "bsetting",
        aliases: &["bs"],
        args: "",
        owner_only: true,
        summary: "Edit bot settings",
    },
    CommandHelpMeta {
        name: "usetting",
        aliases: &["us"],
        args: "",
        owner_only: false,
        summary: "Edit personal user settings",
    },
    CommandHelpMeta {
        name: "users",
        aliases: &[],
        args: "",
        owner_only: true,
        summary: "List users & settings",
    },
    CommandHelpMeta {
        name: "rss",
        aliases: &[],
        args: "",
        owner_only: false,
        summary: "Manage RSS subscriptions",
    },
    CommandHelpMeta {
        name: "leech",
        aliases: &["l"],
        args: " <url> [-n name] [-c conns]",
        owner_only: false,
        summary: "Direct HTTPS leech (rust-http)",
    },
];

/// Resolve a command name or alias (stripping leading `/` and `@bot` mention) to its canonical help key.
#[must_use]
pub fn resolve_help_key(raw: &str, cmd_suffix: &str) -> Option<&'static str> {
    let trimmed = raw.trim().trim_start_matches('/');
    let without_mention = trimmed.split_once('@').map_or(trimmed, |(name, _)| name);
    let base = if !cmd_suffix.is_empty() {
        without_mention
            .strip_suffix(cmd_suffix)
            .unwrap_or(without_mention)
    } else {
        without_mention
    };
    let lower = base.to_ascii_lowercase();
    for meta in HELP_META {
        if meta.name == lower || meta.aliases.iter().any(|a| *a == lower) {
            return Some(meta.name);
        }
    }
    None
}

/// Render the top-level `/help` HTML text listing every command, alias, arg hint, and permission tag.
#[must_use]
pub fn render_help_overview(cmd_suffix: &str) -> String {
    let tpl = ui();
    let mut text = tpl.render("help.header", &[("suffix", cmd_suffix)]);
    for meta in HELP_META {
        let aliases = if meta.aliases.is_empty() {
            String::new()
        } else {
            let joined = meta
                .aliases
                .iter()
                .map(|a| format!("/{a}{cmd_suffix}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!(" ({joined})")
        };
        let args = escape_html(meta.args);
        let tag = if meta.owner_only {
            " <i>(Owner)</i>"
        } else {
            ""
        };
        text.push_str(&tpl.render(
            "help.item",
            &[
                ("cmd", meta.name),
                ("suffix", cmd_suffix),
                ("aliases", &aliases),
                ("args", &args),
                ("tag", tag),
                ("desc", meta.summary),
            ],
        ));
    }
    text
}

/// Render the detailed HTML help card for a single command key.
#[must_use]
pub fn render_command_help(cmd_key: &str, cmd_suffix: &str) -> String {
    let tpl = ui();
    if let Some(canonical) = resolve_help_key(cmd_key, cmd_suffix) {
        let key = format!("help_details.{canonical}");
        tpl.render(&key, &[("suffix", cmd_suffix)])
    } else {
        let safe_cmd = escape_html(cmd_key.trim());
        tpl.render(
            "help.unknown",
            &[("cmd", &safe_cmd), ("suffix", cmd_suffix)],
        )
    }
}

/// Format elapsed seconds into a compact string (e.g. `1d2h3m4s`), matching the reference bot.
#[must_use]
pub fn format_duration(total_secs: u64) -> String {
    format_duration_compact!(total_secs)
}

/// `/start` — welcome reply with inline buttons (mirrors reference `services.start`).
pub async fn handle_start<T: ReplyTarget>(
    target: &T,
    ctx: &BotContext,
    msg: &IncomingMessage,
    authorized: bool,
) -> Result<(), BotError> {
    let tpl = ui();
    let buttons = inline_url_keyboard!(InlineUrlButton::new;
        [
            (tpl.get("buttons.owner_button"), OWNER_PROFILE_URL),
            (tpl.get("buttons.main_button"), MAIN_CHANNEL_URL),
        ],
    );

    let text = if authorized {
        let first_name = msg
            .sender
            .as_ref()
            .map(|u| u.first_name.as_str())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| tpl.get("start.default_name"));
        let safe_name = escape_html(first_name);
        tpl.render(
            "start.authorized",
            &[("first_name", &safe_name), ("suffix", &ctx.cmd_suffix)],
        )
    } else {
        tpl.render("start.unauthorized", &[("app_name", APP_NAME)])
    };

    reply_with_buttons!(target, buttons, "{text}")?;
    Ok(())
}

/// `/help` — fallback plain-trait handler for unit tests and non-callback transports.
pub async fn handle_help<T: ReplyTarget>(target: &T, ctx: &BotContext) -> Result<(), BotError> {
    let text = render_help_overview(&ctx.cmd_suffix);
    reply_text!(target, "{text}")?;
    Ok(())
}

/// `/ping` — reply with `"Starting Ping"` then edit with roundtrip ms (mirrors reference `services.ping`).
pub async fn handle_ping<T: ReplyTarget>(target: &T) -> Result<(), BotError> {
    let tpl = ui();
    let start = Instant::now();
    let sent_id = reply_text!(target, "{}", tpl.get("ping.start"))?;
    let ms = start.elapsed().as_millis().to_string();
    let _ = elapsed_ms_text!(start);
    let result_text = tpl.render("ping.result", &[("ms", &ms)]);
    target.edit_reply(sent_id, &result_text).await
}

/// `/id` — reply with user, chat, and optional replied-to message identifiers.
pub async fn handle_id<T: ReplyTarget>(target: &T, msg: &IncomingMessage) -> Result<(), BotError> {
    let tpl = ui();
    let user_line = match &msg.sender {
        Some(user) => {
            let username = user
                .username
                .as_deref()
                .map(|u| tpl.render("id.username_suffix", &[("username", &escape_html(u))]))
                .unwrap_or_default();
            tpl.render(
                "id.user_line",
                &[
                    ("user_id", &user.id.to_string()),
                    ("first_name", &escape_html(&user.first_name)),
                    ("username", &username),
                ],
            )
        }
        None => tpl.get("id.user_unknown").to_owned(),
    };

    let mut text = tpl.render(
        "id.body",
        &[
            ("user_line", &user_line),
            ("chat_id", &msg.chat.id.to_string()),
            ("chat_type", &msg.chat.chat_type),
            ("message_id", &msg.message_id.to_string()),
        ],
    );

    if let Some(replied_id) = msg.reply_to_message_id {
        text.push_str(&tpl.render(
            "id.replied_line",
            &[("replied_id", &replied_id.to_string())],
        ));
    }

    reply_text!(target, "{text}")?;
    Ok(())
}

/// `/echo` — reply with provided text, or echo the text of the replied-to message.
pub async fn handle_echo<T: ReplyTarget>(
    target: &T,
    ctx: &BotContext,
    msg: &IncomingMessage,
    args: &str,
) -> Result<(), BotError> {
    let trimmed = args.trim();
    let payload = if !trimmed.is_empty() {
        Some(trimmed)
    } else {
        msg.reply_to_text
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };

    match payload {
        Some(content) => {
            reply_text!(target, "{content}")?;
        }
        None => {
            let usage = render_command_help("echo", &ctx.cmd_suffix);
            reply_text!(target, "{usage}")?;
        }
    }
    Ok(())
}

/// `/uptime` — reply with elapsed runtime since startup.
pub async fn handle_uptime<T: ReplyTarget>(target: &T, ctx: &BotContext) -> Result<(), BotError> {
    let uptime = format_duration(ctx.started_at.elapsed().as_secs());
    let text = ui().render("uptime.body", &[("uptime", &uptime)]);
    reply_text!(target, "{text}")?;
    Ok(())
}
