# AGENTS.md — mltb-rust

Guidelines for contributors and coding agents working in `mltb-rust/`.

## Architecture
- Standalone Rust **Cargo workspace** (Edition 2024, MSRV `1.89`, `unsafe_code = "forbid"`).
- Strict Clippy lints at workspace level: `unwrap_used`, `expect_used`, `panic`, and `dbg_macro` are denied in production code.
- Telegram transport uses native **MTProto** via `grammers-client` / `grammers-mtsender` / `grammers-session` `0.12.0`.
- The parent Python repository (`anasty17/mirror-leech-telegram-bot`) is strictly a reference — do not modify it from here.

## Active Workspace Members
- `apps/bot` — executable entry point (`mltb-bot`), bootstrap, `SenderPool` runtime, graceful shutdown.
- `crates/macros` — organized declarative macros (`env`, `security`, `commands`, `formatting`).
- `crates/core` — shared `BotError`, `APP_NAME`/`VERSION`, domain message types, and `ReplyTarget` trait.
- `crates/security` — authorization rules and secret-redaction helpers.
- `crates/config` — environment loader and validation (`TELEGRAM_API`, `TELEGRAM_HASH`, `BOT_TOKEN`, `SESSION_FILE`, `OWNER_ID`, `AUTHORIZED_CHATS`, `CMD_SUFFIX`).
- `crates/telemetry` — structured `tracing` initialization.
- `crates/telegram` — `SqliteSession` helper and `grammers` MTProto `ReplyTarget` adapter.
- `crates/commands` — single-source-of-truth command registry, parser, dispatcher, and reply handlers.

## Planned Future Crates (Add Only When Implementing)
`crates/scheduler`, `crates/transfer`, `crates/downloader`, `crates/uploader`, `crates/filesystem`, `crates/archive`, `crates/media`, `crates/database`, `crates/web`, `crates/python-bindings`.

## Rules
- Never commit `.env`, `*.session*`, or credentials in `.env.example`.
- Never add empty placeholder crates or `todo!()` production stubs.
- Redact secrets (`BOT_TOKEN`, `TELEGRAM_HASH`) from all logs and error strings.
- Run before committing:
  - `cargo fmt --all --check`
  - `cargo clippy --workspace --all-targets -- -D warnings`
  - `cargo test --workspace`
