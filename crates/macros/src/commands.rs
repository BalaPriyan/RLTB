//! Command definition, inline keyboard, and reply macros.

/// Declare bot commands once as the single source of truth.
///
/// Generates:
/// - `pub const <IDENT>: &str = "<name>";` for each command
/// - `pub const ALL: &[(&str, &str)]` containing `(name, description)` pairs
/// - `pub fn format_help(suffix: &str) -> String` for `/help` output
#[macro_export]
macro_rules! define_commands {
    (
        $(
            $(#[$meta:meta])*
            $ident:ident => $cmd:literal : $desc:literal
        ),+ $(,)?
    ) => {
        $(
            $(#[$meta])*
            pub const $ident: &str = $cmd;
        )+

        /// All declared `(command_name, description)` pairs in display order.
        pub const ALL: &[(&str, &str)] = &[
            $(($cmd, $desc)),+
        ];

        /// Render the `/help` command listing using the configured `CMD_SUFFIX`.
        #[must_use]
        pub fn format_help(suffix: &str) -> ::std::string::String {
            let mut out = ::std::string::String::from("Available Commands\n");
            for (cmd, desc) in ALL {
                out.push_str(&::std::format!("\n/{cmd}{suffix} — {desc}"));
            }
            out
        }
    };
}

/// Build a 2D inline URL button matrix using any `(text, url)` constructor.
#[macro_export]
macro_rules! inline_url_keyboard {
    (
        $ctor:path ;
        $( [ $( ($text:expr, $url:expr $(,)?) ),* $(,)? ] ),* $(,)?
    ) => {
        ::std::vec![
            $(
                ::std::vec![
                    $( $ctor($text, $url) ),*
                ]
            ),*
        ]
    };
}

/// Send a formatted plain-text reply using a `ReplyTarget`.
#[macro_export]
macro_rules! reply_text {
    ($target:expr, $($arg:tt)+) => {{
        let text = ::std::format!($($arg)+);
        $target.send_reply(&text, &[]).await
    }};
}

/// Send a formatted plain-text reply with inline buttons using a `ReplyTarget`.
#[macro_export]
macro_rules! reply_with_buttons {
    ($target:expr, $buttons:expr, $($arg:tt)+) => {{
        let text = ::std::format!($($arg)+);
        $target.send_reply(&text, &$buttons).await
    }};
}

pub use crate::{define_commands, inline_url_keyboard, reply_text, reply_with_buttons};
