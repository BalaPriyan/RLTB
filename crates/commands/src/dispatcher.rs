//! Command dispatcher and shared runtime context.

use std::time::Instant;

use mltb_core::{BotError, IncomingMessage, ReplyTarget};
use mltb_macros::reply_text;
use mltb_security::AccessPolicy;
use tracing::{debug, info};

use crate::help;
use crate::parser::parse_command;
use crate::registry::{ECHO, HELP, ID, PING, START, UPTIME};

/// Shared runtime state passed to command handlers.
#[derive(Debug, Clone)]
pub struct BotContext {
    /// Owner & authorized chat access rules.
    pub access: AccessPolicy,
    /// Authenticated bot username without leading `@`.
    pub bot_username: String,
    /// Optional command suffix (matches `CMD_SUFFIX`).
    pub cmd_suffix: String,
    /// Bot startup timestamp used for `/uptime`.
    pub started_at: Instant,
}

impl BotContext {
    /// Create a new command context.
    pub fn new(access: AccessPolicy, bot_username: String, cmd_suffix: String) -> Self {
        Self {
            access,
            bot_username,
            cmd_suffix,
            started_at: Instant::now(),
        }
    }
}

/// Dispatch an incoming Telegram message to the matching command handler.
pub async fn dispatch_message<T: ReplyTarget>(
    target: &T,
    ctx: &BotContext,
    msg: &IncomingMessage,
) -> Result<(), BotError> {
    let Some(cmd) = parse_command(&msg.text, &ctx.bot_username, &ctx.cmd_suffix) else {
        return Ok(());
    };

    let user_id = msg.sender.as_ref().map(|u| u.id);
    let authorized = ctx.access.is_authorized(user_id, msg.chat.id);

    info!(
        command = cmd.name,
        chat_id = msg.chat.id,
        user_id = ?user_id,
        authorized,
        "handling command"
    );

    match cmd.name {
        // `/start` works only in private DM so groups stay clean.
        START if msg.chat.id <= 0 => Ok(()),
        START => help::handle_start(target, ctx, msg, authorized).await,
        ID => help::handle_id(target, msg).await,
        HELP | PING | ECHO | UPTIME if !authorized => {
            debug!(
                chat_id = msg.chat.id,
                command = cmd.name,
                "ignoring unauthorized command"
            );
            reply_text!(
                target,
                "{}",
                mltb_core::ui().get("common.unauthorized_command")
            )?;
            Ok(())
        }
        ECHO if !ctx.access.can_admin(user_id) => {
            reply_text!(target, "{}", mltb_core::ui().get("common.owner_only"))?;
            Ok(())
        }
        HELP => help::handle_help(target, ctx).await,
        PING => help::handle_ping(target).await,
        ECHO => help::handle_echo(target, ctx, msg, cmd.args).await,
        UPTIME => help::handle_uptime(target, ctx).await,
        _ => {
            debug!(command = cmd.name, "ignoring unknown command");
            Ok(())
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::{Arc, Mutex};

    use mltb_core::{ChatInfo, InlineUrlButton, SenderInfo};

    use super::*;
    use crate::parser::ParsedCommand;

    #[derive(Debug, Default)]
    struct MockCalls {
        replies: Vec<(String, Vec<Vec<InlineUrlButton>>)>,
        edits: Vec<(i32, String)>,
    }

    #[derive(Clone, Default)]
    struct MockTarget {
        calls: Arc<Mutex<MockCalls>>,
    }

    impl ReplyTarget for MockTarget {
        async fn send_reply(
            &self,
            text: &str,
            buttons: &[Vec<InlineUrlButton>],
        ) -> Result<i32, BotError> {
            let mut calls = self.calls.lock().unwrap();
            calls.replies.push((text.to_owned(), buttons.to_vec()));
            Ok(500)
        }

        async fn edit_reply(&self, message_id: i32, text: &str) -> Result<(), BotError> {
            self.calls
                .lock()
                .unwrap()
                .edits
                .push((message_id, text.to_owned()));
            Ok(())
        }
    }

    fn make_ctx(owner_id: i64, cmd_suffix: &str) -> BotContext {
        BotContext::new(
            AccessPolicy {
                owner_id,
                sudo_users: Default::default(),
                authorized_chats: Default::default(),
                allow_open_mode: owner_id == 0,
            },
            "mltb_test_bot".into(),
            cmd_suffix.into(),
        )
    }

    fn make_msg(user_id: i64, chat_id: i64, msg_id: i32, text: &str) -> IncomingMessage {
        IncomingMessage {
            message_id: msg_id,
            sender: Some(SenderInfo {
                id: user_id,
                first_name: "Alice".into(),
                username: Some("alice".into()),
            }),
            chat: ChatInfo {
                id: chat_id,
                chat_type: "private".into(),
            },
            text: text.into(),
            reply_to_message_id: None,
            reply_to_text: None,
        }
    }

    #[test]
    fn parse_command_handles_mentions_suffix_and_args() {
        assert_eq!(
            parse_command("/start", "mltb_test_bot", ""),
            Some(ParsedCommand {
                name: "start",
                args: ""
            })
        );
        assert_eq!(
            parse_command("/echo@mltb_test_bot hello world", "mltb_test_bot", ""),
            Some(ParsedCommand {
                name: "echo",
                args: "hello world"
            })
        );
        assert_eq!(parse_command("/ping@other_bot", "mltb_test_bot", ""), None);
        assert_eq!(
            parse_command("/ping2 arg1", "mltb_test_bot", "2"),
            Some(ParsedCommand {
                name: "ping",
                args: "arg1"
            })
        );
        assert_eq!(parse_command("/ping", "mltb_test_bot", "2"), None);
        assert_eq!(parse_command("plain text", "mltb_test_bot", ""), None);
    }

    #[test]
    fn duration_formatting_matches_reference() {
        assert_eq!(help::format_duration(0), "0s");
        assert_eq!(help::format_duration(65), "1m5s");
        assert_eq!(help::format_duration(90_061), "1d1h1m1s");
    }

    #[tokio::test]
    async fn start_replies_with_buttons() {
        let target = MockTarget::default();
        let ctx = make_ctx(0, "");

        dispatch_message(&target, &ctx, &make_msg(1, 100, 10, "/start"))
            .await
            .unwrap();

        let calls = target.calls.lock().unwrap();
        assert_eq!(calls.replies.len(), 1);
        assert_eq!(
            calls.replies[0].0,
            "<b>Welcome, Alice!</b>\n\nSend me a link or reply to a file with <code>/leech</code> and I'll deliver it privately to your DM.\n\n<b>Quick Start</b>\n• <code>/leech &lt;link&gt;</code> — Download any file or torrent\n• <code>/ytdl &lt;url&gt;</code> — Download video or audio\n• <code>/status</code> — Check active downloads\n• <code>/usetting</code> — Personal preferences\n• <code>/help</code> — Full command guide"
        );
        assert_eq!(calls.replies[0].1.len(), 1);
        assert_eq!(calls.replies[0].1[0].len(), 2);
        assert_eq!(calls.replies[0].1[0][0].text, "Owner: BalaPriyan");
        assert_eq!(calls.replies[0].1[0][0].url, "https://t.me/KingOfFondness");
        assert_eq!(calls.replies[0].1[0][1].text, "Main");
        assert_eq!(calls.replies[0].1[0][1].url, "https://t.me/TomanBots");
    }

    #[tokio::test]
    async fn ping_sends_reply_and_edits_with_latency() {
        let target = MockTarget::default();
        let ctx = make_ctx(0, "");

        dispatch_message(&target, &ctx, &make_msg(1, 100, 11, "/ping"))
            .await
            .unwrap();

        let calls = target.calls.lock().unwrap();
        assert_eq!(calls.replies.len(), 1);
        assert_eq!(calls.replies[0].0, "<i>Starting Ping..</i>");
        assert_eq!(calls.edits.len(), 1);
        assert_eq!(calls.edits[0].0, 500);
        assert!(calls.edits[0].1.starts_with("<b>Pong</b>"));
        assert!(calls.edits[0].1.ends_with(" ms..</code>"));
    }

    #[tokio::test]
    async fn start_is_ignored_in_groups_and_echo_requires_admin() {
        let target = MockTarget::default();
        let ctx = make_ctx(1, "");

        dispatch_message(&target, &ctx, &make_msg(1, -1001, 50, "/start"))
            .await
            .unwrap();
        assert!(target.calls.lock().unwrap().replies.is_empty());

        let mut auth_ctx = ctx.clone();
        auth_ctx.access.authorized_chats.insert(-1001);
        dispatch_message(&target, &auth_ctx, &make_msg(99, -1001, 51, "/echo hi"))
            .await
            .unwrap();
        assert_eq!(target.calls.lock().unwrap().replies.len(), 1);
        assert!(
            target.calls.lock().unwrap().replies[0]
                .0
                .contains("admins only")
        );
    }

    #[tokio::test]
    async fn echo_replies_with_args_or_replied_message() {
        let target = MockTarget::default();
        let ctx = make_ctx(1, "");

        dispatch_message(&target, &ctx, &make_msg(1, 100, 12, "/echo <hi & bye>"))
            .await
            .unwrap();

        let mut msg_reply = make_msg(1, 100, 13, "/echo");
        msg_reply.reply_to_message_id = Some(5);
        msg_reply.reply_to_text = Some("original text".into());
        dispatch_message(&target, &ctx, &msg_reply).await.unwrap();

        dispatch_message(&target, &ctx, &make_msg(1, 100, 14, "/echo"))
            .await
            .unwrap();

        let calls = target.calls.lock().unwrap();
        assert_eq!(calls.replies[0].0, "<hi & bye>");
        assert_eq!(calls.replies[1].0, "original text");
        assert!(calls.replies[2].0.contains("/echo"));
    }

    #[tokio::test]
    async fn id_help_and_uptime_reply() {
        let target = MockTarget::default();
        let ctx = make_ctx(0, "1");

        dispatch_message(&target, &ctx, &make_msg(42, -1001, 20, "/id1"))
            .await
            .unwrap();
        dispatch_message(&target, &ctx, &make_msg(42, -1001, 21, "/help1"))
            .await
            .unwrap();
        dispatch_message(&target, &ctx, &make_msg(42, -1001, 22, "/uptime1"))
            .await
            .unwrap();

        let calls = target.calls.lock().unwrap();
        assert_eq!(calls.replies.len(), 3);
        assert!(calls.replies[0].0.contains("42"));
        assert!(calls.replies[0].0.contains("-1001"));
        assert!(calls.replies[1].0.contains("/ping1"));
        assert!(calls.replies[2].0.contains("Bot Uptime:"));
    }

    #[tokio::test]
    async fn unauthorized_user_is_blocked_on_restricted_commands() {
        let target = MockTarget::default();
        let ctx = make_ctx(42, "");

        dispatch_message(&target, &ctx, &make_msg(99, 99, 30, "/start"))
            .await
            .unwrap();
        dispatch_message(&target, &ctx, &make_msg(99, 99, 31, "/ping"))
            .await
            .unwrap();

        let calls = target.calls.lock().unwrap();
        assert_eq!(calls.replies.len(), 2);
        assert!(calls.replies[0].0.contains("not authorized"));
        assert!(calls.replies[1].0.contains("not authorized"));
        assert!(calls.edits.is_empty());
    }

    #[test]
    fn help_metadata_and_aliases_resolve_all_commands() {
        for meta in help::HELP_META {
            assert_eq!(help::resolve_help_key(meta.name, ""), Some(meta.name));
            let rendered = help::render_command_help(meta.name, "2");
            assert!(
                !rendered.contains("No help entry found"),
                "missing help_details for {}",
                meta.name
            );
            assert!(rendered.contains(&format!("/{}2", meta.name)));
        }
        assert_eq!(help::resolve_help_key("/y@bot", ""), Some("ytdl"));
        assert_eq!(help::resolve_help_key("yt1", "1"), Some("ytdl"));
        assert_eq!(help::resolve_help_key("c", ""), Some("cancel"));
        assert_eq!(
            help::resolve_help_key("clearloads", ""),
            Some("clearlocals")
        );
        assert_eq!(help::resolve_help_key("nonexistent", ""), None);
    }
}
