# Architecture — mltb-rust

`mltb-rust` is a modular Cargo workspace structured around clear dependency boundaries so business logic stays decoupled from Telegram transport and executable wiring.

## Dependency Graph

```mermaid
flowchart TD
    bot["apps/bot (mltb-bot)"] --> config["crates/config"]
    bot --> telemetry["crates/telemetry"]
    bot --> telegram["crates/telegram"]
    bot --> commands["crates/commands"]
    bot --> core["crates/core"]
    bot --> macros["crates/macros"]
    commands --> core
    commands --> security["crates/security"]
    commands --> macros
    telegram --> core
    telegram --> macros
    config --> core
    config --> security
    config --> macros
    security --> macros
```

## Active Crates

| Crate | Path | Responsibility |
| --- | --- | --- |
| `mltb-bot` | `apps/bot/` | Entry point, bootstrap, `grammers` `SenderPool` update loop, graceful shutdown. |
| `mltb-macros` | `crates/macros/` | Organized declarative macros (`env`, `security`, `commands`, `formatting`). |
| `mltb-core` | `crates/core/` | Shared `BotError`, constants, domain types, and `ReplyTarget` trait. |
| `mltb-security` | `crates/security/` | Authorization policies (`AccessPolicy`) and secret redaction helpers. |
| `mltb-config` | `crates/config/` | Environment loader and strict validation. |
| `mltb-telemetry` | `crates/telemetry/` | Structured `tracing` subscriber setup. |
| `mltb-telegram` | `crates/telegram/` | `SqliteSession` loader and `grammers` MTProto `ReplyTarget` adapter. |
| `mltb-commands` | `crates/commands/` | Command registry (`define_commands!`), parser, dispatcher, and handlers. |

## Planned Growth

Future subsystems map cleanly to additional crates under `crates/`: `scheduler`, `transfer`, `downloader`, `uploader`, `filesystem`, `archive`, `media`, `database`, `web`, and `python-bindings`. Each crate is added only when real functionality is implemented.

## Reference UI & Workflow Specification

See [PYTHON_REFERENCE.md](PYTHON_REFERENCE.md) for the complete analysis of the parent Python bot's `/ytdl` sub-menus, global `/status` pagination UI, overview screen, `ButtonMaker` layout, cancellation confirmation dialogs, FloodWait rules, and end-to-end task lifecycle.
