//! Security and secret-redaction macros.

/// Redact one or more secret values from a displayable expression.
///
/// Non-empty secrets are replaced with `"<REDACTED>"` so credentials, API
/// hashes, and bot tokens never leak into logs or error strings.
#[macro_export]
macro_rules! redact_secrets {
    ($text:expr $(, $secret:expr)+ $(,)?) => {{
        let mut msg = ::std::string::ToString::to_string(&$text);
        $(
            let secret: &str = $secret;
            if !secret.is_empty() {
                msg = msg.replace(secret, "<REDACTED>");
            }
        )+
        msg
    }};
}

/// Redact every secret contained in a slice of `&str` values from a displayable expression.
#[macro_export]
macro_rules! redact_secret_slice {
    ($text:expr, $secrets:expr $(,)?) => {{
        let mut msg = ::std::string::ToString::to_string(&$text);
        for secret in $secrets {
            let s: &str = ::std::convert::AsRef::<str>::as_ref(secret);
            if !s.is_empty() {
                msg = msg.replace(s, "<REDACTED>");
            }
        }
        msg
    }};
}

pub use crate::{redact_secret_slice, redact_secrets};
