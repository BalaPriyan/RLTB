//! Minimal transport-agnostic Telegram domain types.

/// Minimal sender metadata extracted from an incoming message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SenderInfo {
    /// Numeric Telegram user or peer identifier.
    pub id: i64,
    /// Display name or channel title.
    pub first_name: String,
    /// Optional public username without leading `@`.
    pub username: Option<String>,
}

/// Minimal chat metadata extracted from an incoming message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatInfo {
    /// Numeric Bot-API-style dialog ID.
    pub id: i64,
    /// Chat kind (`private`, `group`, or `channel`).
    pub chat_type: String,
}

/// Minimal incoming message model shared by command handlers and unit tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessage {
    /// Telegram message identifier within its chat.
    pub message_id: i32,
    /// Sender metadata when available.
    pub sender: Option<SenderInfo>,
    /// Target chat metadata.
    pub chat: ChatInfo,
    /// Plain text content of the message.
    pub text: String,
    /// Message ID being replied to, if any.
    pub reply_to_message_id: Option<i32>,
    /// Text of the replied-to message (fetched on demand when needed).
    pub reply_to_text: Option<String>,
}

/// Inline URL button rendered underneath a bot reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineUrlButton {
    /// Visible button label.
    pub text: String,
    /// Destination URL.
    pub url: String,
}

impl InlineUrlButton {
    /// Create a new inline URL button.
    pub fn new(text: impl Into<String>, url: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            url: url.into(),
        }
    }
}
