#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use mltb_macros::{
    commands::{inline_url_keyboard, reply_text, reply_with_buttons},
    env::{
        optional_env, optional_env_from, parse_env, parse_env_from, require_env, require_env_from,
        require_parsed_env, require_parsed_env_from,
    },
    formatting::{elapsed_ms_text, format_duration_compact},
    security::{redact_secret_slice, redact_secrets},
};

fn mock_lookup(entries: &[(&str, &str)]) -> impl Fn(&str) -> Result<String, ()> {
    let map: HashMap<String, String> = entries
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |key: &str| map.get(key).cloned().ok_or(())
}

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    match pinned.as_mut().poll(&mut cx) {
        Poll::Ready(val) => val,
        Poll::Pending => unreachable!("mock future is always immediately ready"),
    }
}

#[test]
fn require_env_from_trims_and_rejects_missing_or_blank() {
    let lookup = mock_lookup(&[("TOKEN", "  abc123  "), ("BLANK", "   ")]);

    let ok: Result<String, String> = require_env_from!(lookup, "TOKEN", |m| m);
    assert_eq!(ok.unwrap(), "abc123");

    let blank: Result<String, String> = require_env_from!(lookup, "BLANK", |m| m);
    assert_eq!(blank.unwrap_err(), "BLANK must not be empty");

    let missing: Result<String, String> = require_env_from!(lookup, "MISSING", |m| m);
    assert_eq!(
        missing.unwrap_err(),
        "MISSING environment variable is missing"
    );

    // Ensure the std::env::var wrapper expands and compiles cleanly.
    let res: Result<String, String> = require_env!("MLTB_MACROS_DEFINITELY_UNSET_VAR", |m| m);
    assert!(res.is_err());
}

#[test]
fn optional_env_from_uses_default_when_missing_or_blank() {
    let lookup = mock_lookup(&[("SET", "  bot.session  "), ("EMPTY", "   ")]);

    assert_eq!(
        optional_env_from!(lookup, "SET", "default.session"),
        "bot.session"
    );
    assert_eq!(
        optional_env_from!(lookup, "EMPTY", "default.session"),
        "default.session"
    );
    assert_eq!(
        optional_env_from!(lookup, "MISSING", "default.session"),
        "default.session"
    );
    assert_eq!(
        optional_env!("MLTB_MACROS_DEFINITELY_UNSET_VAR", "fallback"),
        "fallback"
    );
}

#[test]
fn parse_env_from_handles_valid_default_and_invalid_values() {
    let lookup = mock_lookup(&[("PORT", " 8080 "), ("EMPTY", "   "), ("BAD", "xyz")]);

    let port: Result<u16, String> = parse_env_from!(lookup, "PORT", u16, 80, |m| m);
    assert_eq!(port.unwrap(), 8080);

    let empty: Result<u16, String> = parse_env_from!(lookup, "EMPTY", u16, 80, |m| m);
    assert_eq!(empty.unwrap(), 80);

    let missing: Result<u16, String> = parse_env_from!(lookup, "NOPE", u16, 80, |m| m);
    assert_eq!(missing.unwrap(), 80);

    let bad: Result<u16, String> = parse_env_from!(lookup, "BAD", u16, 80, |m| m);
    assert!(bad.unwrap_err().starts_with("invalid BAD:"));

    let env_default: Result<i64, String> =
        parse_env!("MLTB_MACROS_DEFINITELY_UNSET_VAR", i64, 42, |m| m);
    assert_eq!(env_default.unwrap(), 42);
}

#[test]
fn require_parsed_env_from_parses_or_errors() {
    let lookup = mock_lookup(&[("API_ID", " 123456 "), ("BAD_ID", "nan")]);

    let id: Result<i32, String> = require_parsed_env_from!(lookup, "API_ID", i32, |m| m);
    assert_eq!(id.unwrap(), 123456);

    let bad: Result<i32, String> = require_parsed_env_from!(lookup, "BAD_ID", i32, |m| m);
    assert!(bad.unwrap_err().starts_with("invalid BAD_ID:"));

    let missing: Result<i32, String> = require_parsed_env_from!(lookup, "NOPE", i32, |m| m);
    assert!(missing.unwrap_err().contains("missing"));

    let env_missing: Result<i32, String> =
        require_parsed_env!("MLTB_MACROS_DEFINITELY_UNSET_VAR", i32, |m| m);
    assert!(env_missing.is_err());
}

#[test]
fn redact_secrets_and_slice_strip_all_non_empty_secrets() {
    let msg = "error token=sec1 hash=sec2 keep=ok";
    assert_eq!(
        redact_secrets!(msg, "sec1", "", "sec2"),
        "error token=<REDACTED> hash=<REDACTED> keep=ok"
    );

    let slice = ["sec1".to_owned(), String::new(), "sec2".to_owned()];
    assert_eq!(
        redact_secret_slice!(msg, &slice),
        "error token=<REDACTED> hash=<REDACTED> keep=ok"
    );
}

mod sample_cmds {
    use mltb_macros::define_commands;

    define_commands! {
        /// Start command
        START => "start": "Welcome message",
        /// Ping command
        PING => "ping": "Measure latency",
    }
}

#[test]
fn define_commands_generates_constants_list_and_help() {
    assert_eq!(sample_cmds::START, "start");
    assert_eq!(sample_cmds::PING, "ping");
    assert_eq!(sample_cmds::ALL.len(), 2);

    let help = sample_cmds::format_help("2");
    assert!(help.contains("Available Commands"));
    assert!(help.contains("/start2 — Welcome message"));
    assert!(help.contains("/ping2 — Measure latency"));
}

#[derive(Debug, PartialEq, Eq)]
struct Btn {
    text: String,
    url: String,
}

impl Btn {
    fn new(text: impl Into<String>, url: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            url: url.into(),
        }
    }
}

#[test]
fn inline_url_keyboard_builds_button_matrix() {
    let kb = inline_url_keyboard!(Btn::new;
        [("Repo", "https://example.com/repo"), ("Docs", "https://example.com/docs")],
        [("Help", "https://example.com/help")],
    );
    assert_eq!(kb.len(), 2);
    assert_eq!(kb[0].len(), 2);
    assert_eq!(kb[1][0].text, "Help");
    assert_eq!(kb[1][0].url, "https://example.com/help");
}

struct FakeTarget {
    sent: Mutex<Vec<(String, usize)>>,
}

impl FakeTarget {
    fn new() -> Self {
        Self {
            sent: Mutex::new(Vec::new()),
        }
    }

    async fn send_reply(&self, text: &str, buttons: &[Vec<Btn>]) -> Result<i32, ()> {
        self.sent
            .lock()
            .unwrap()
            .push((text.to_owned(), buttons.len()));
        Ok(77)
    }
}

#[test]
fn reply_macros_format_and_dispatch() {
    let target = FakeTarget::new();
    let id1 = block_on_ready(async { reply_text!(target, "hello {}", "world") }).unwrap();
    let buttons = inline_url_keyboard!(Btn::new; [("Open", "https://example.com")]);
    let id2 =
        block_on_ready(async { reply_with_buttons!(target, buttons, "code={}", 42) }).unwrap();

    assert_eq!(id1, 77);
    assert_eq!(id2, 77);

    let recorded = target.sent.lock().unwrap();
    assert_eq!(recorded[0], ("hello world".to_owned(), 0));
    assert_eq!(recorded[1], ("code=42".to_owned(), 1));
}

#[test]
fn formatting_macros_produce_expected_strings() {
    assert_eq!(format_duration_compact!(0), "0s");
    assert_eq!(format_duration_compact!(59), "59s");
    assert_eq!(format_duration_compact!(65), "1m5s");
    assert_eq!(format_duration_compact!(90_061), "1d1h1m1s");

    let start = Instant::now() - Duration::from_millis(25);
    let text = elapsed_ms_text!(start);
    assert!(text.ends_with(" ms"));
    let ms: u128 = text.trim_end_matches(" ms").parse().unwrap();
    assert!(ms >= 20);
}
