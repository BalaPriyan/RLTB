//! Core trait abstractions separating command logic from Telegram transport.

use std::future::Future;

use crate::error::BotError;
use crate::types::InlineUrlButton;

/// Minimal reply/edit transport abstraction so command handlers stay testable offline.
pub trait ReplyTarget: Send + Sync {
    /// Send a plain-text reply to the current message, optionally attaching inline URL buttons.
    ///
    /// Returns the message ID of the sent reply so callers (e.g. `/ping`) can edit it.
    fn send_reply(
        &self,
        text: &str,
        buttons: &[Vec<InlineUrlButton>],
    ) -> impl Future<Output = Result<i32, BotError>> + Send;

    /// Edit a previously sent reply by its message ID.
    fn edit_reply(
        &self,
        message_id: i32,
        text: &str,
    ) -> impl Future<Output = Result<(), BotError>> + Send;
}
