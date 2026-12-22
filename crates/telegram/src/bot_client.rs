//! `grammers` MTProto implementation of [`ReplyTarget`].

use std::collections::HashMap;
use std::sync::Arc;

use grammers_client::message::{Button, Message as GrMessage, ReplyMarkup};
use grammers_client::peer::Peer;
use grammers_session::types::PeerKind;
use mltb_core::{BotError, ChatInfo, IncomingMessage, InlineUrlButton, ReplyTarget, SenderInfo};
use mltb_security::redact_error;
use tokio::sync::Mutex;

use crate::html::html_message;

/// Per-message adapter backing [`ReplyTarget`] with a live `grammers` MTProto message.
pub struct GrammersReplyTarget {
    source: GrMessage,
    sent: Mutex<HashMap<i32, GrMessage>>,
    secrets: Arc<[String]>,
}

impl GrammersReplyTarget {
    /// Wrap an incoming `grammers` message for sending and editing replies.
    pub fn new(source: GrMessage, secrets: Arc<[String]>) -> Self {
        Self {
            source,
            sent: Mutex::new(HashMap::new()),
            secrets,
        }
    }

    fn redact(&self, err: impl std::fmt::Display) -> BotError {
        BotError::MtProto(redact_error(&err, &self.secrets))
    }
}

impl ReplyTarget for GrammersReplyTarget {
    async fn send_reply(
        &self,
        text: &str,
        buttons: &[Vec<InlineUrlButton>],
    ) -> Result<i32, BotError> {
        let mut input = html_message(text);
        if !buttons.is_empty() {
            let rows: Vec<Vec<Button>> = buttons
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|btn| Button::url(btn.text.clone(), btn.url.clone()))
                        .collect()
                })
                .collect();
            input = input.reply_markup(ReplyMarkup::from_buttons(&rows));
        }

        let sent_msg = self.source.reply(input).await.map_err(|e| self.redact(e))?;
        let id = sent_msg.id();
        self.sent.lock().await.insert(id, sent_msg);
        Ok(id)
    }

    async fn edit_reply(&self, message_id: i32, text: &str) -> Result<(), BotError> {
        let sent_msg = self.sent.lock().await.remove(&message_id).ok_or_else(|| {
            BotError::MtProto(format!(
                "cannot edit reply {message_id}: message handle not found"
            ))
        })?;
        let input = html_message(text);
        sent_msg.edit(input).await.map_err(|e| self.redact(e))
    }
}

/// Convert a `grammers` message into a lightweight [`IncomingMessage`].
///
/// Only fetches the replied-to message over MTProto when `fetch_reply_text` is true
/// (e.g. for `/echo` invoked without arguments), keeping normal command latency minimal.
pub async fn extract_incoming(msg: &GrMessage, fetch_reply_text: bool) -> IncomingMessage {
    let peer_id = msg.peer_id();
    let chat_id = peer_id.bot_api_dialog_id().unwrap_or(0);
    let chat_type = match peer_id.kind() {
        PeerKind::User => "private",
        PeerKind::Chat => "group",
        PeerKind::Channel => "channel",
    }
    .to_owned();

    let sender = msg.sender().and_then(|peer| match peer {
        Peer::User(user) => {
            let id = user.id().bot_api_dialog_id()?;
            Some(SenderInfo {
                id,
                first_name: user.first_name().unwrap_or("User").to_owned(),
                username: user.username().map(str::to_owned),
            })
        }
        other => {
            let id = other.id().bot_api_dialog_id()?;
            Some(SenderInfo {
                id,
                first_name: other.name().unwrap_or("Channel").to_owned(),
                username: other.username().map(str::to_owned),
            })
        }
    });

    let reply_to_message_id = msg.reply_to_message_id();
    let reply_to_text = if fetch_reply_text && reply_to_message_id.is_some() {
        msg.get_reply()
            .await
            .ok()
            .flatten()
            .map(|replied| replied.text().to_owned())
    } else {
        None
    };

    IncomingMessage {
        message_id: msg.id(),
        sender,
        chat: ChatInfo {
            id: chat_id,
            chat_type,
        },
        text: msg.text().to_owned(),
        reply_to_message_id,
        reply_to_text,
    }
}
