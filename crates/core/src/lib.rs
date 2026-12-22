//! Shared core types, errors, constants, and traits for `mltb-rust`.

pub mod constants;
pub mod error;
pub mod traits;
pub mod types;
pub mod ui_text;

pub use error::BotError;
pub use traits::ReplyTarget;
pub use types::{ChatInfo, IncomingMessage, InlineUrlButton, SenderInfo};
pub use ui_text::{UiTemplates, ui};

/// Escape dynamic text for safe insertion into Telegram HTML messages.
#[must_use]
pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}
