# mltb-rust

Standalone, version-controlled Rust Telegram **MTProto** bot built with [`grammers`](https://codeberg.org/Lonami/grammers) (`0.12.0`), using the parent Python repository (`anasty17/mirror-leech-telegram-bot`) strictly as a reference.

## Project Structure

```text
mltb-rust/
├── Cargo.toml
├── Cargo.lock
├── rust-toolchain.toml
├── rustfmt.toml
├── clippy.toml
├── Dockerfile
├── .dockerignore
├── .gitignore
├── .env.example
├── config.example.toml
├── README.md
├── CHANGELOG.md
├── LICENSE
├── AGENTS.md
├── apps/
│   └── bot/                 # mltb-bot executable (main, bootstrap, runtime, shutdown)
├── crates/
│   ├── macros/              # User-defined declarative macros + integration tests
│   ├── core/                # BotError, constants, domain types, ReplyTarget trait
│   ├── security/            # AccessPolicy authorization & secret redaction
│   ├── config/              # Environment loader & validation
│   ├── telemetry/           # Structured tracing initialization
│   ├── telegram/            # SqliteSession + grammers MTProto adapter
│   ├── commands/            # Command registry, parser, dispatcher, reply handlers
│   ├── scheduler/           # TaskManager, /status pagination & overview renderers
│   ├── downloader/          # rdlp-backed extraction & Python-parity quality grouping
│   ├── uploader/            # Streaming MTProto uploader with ProgressReader
│   └── database/            # MongoDB persistence (Python DbManager schema)
├── resources/
│   └── locales/
│       └── en.json
├── scripts/
│   ├── build.sh
│   ├── start.sh
│   └── test.sh
├── docs/
│   ├── ARCHITECTURE.md
│   ├── DEPLOYMENT.md
│   └── SECURITY.md
└── .github/
    └── workflows/
        └── ci.yml
```

Additional crates (`scheduler`, `transfer`, `downloader`, `uploader`, `filesystem`, `archive`, `media`, `database`, `web`, `python-bindings`) will be added under `crates/` as each subsystem is implemented.

## Commands

| Command | Behavior |
| --- | --- |
| `/start` | Replies with a welcome message and inline URL buttons (shows authorization notice if restricted). |
| `/help` (`/help <cmd>`) | Interactive HTML command list with inline buttons for every command, plus `/help <cmd>` detail cards. |
| `/ping` | Replies `"Starting Ping"`, measures round-trip latency, and edits the reply with `<b>N ms</b>`. |
| `/id` | Replies with HTML-formatted User ID, Chat ID, Message ID, and replied-to Message ID (if present). |
| `/echo <text>` | Replies with `<text>`, or echoes the replied-to message (shows per-command help if empty). |
| `/uptime` | Replies with formatted bot uptime (`1d2h3m4s`). |
| `/ytdl <url>` (`/yt`, `/y`) | Reads URL from args or replied message; Python-parity grouped quality selector (`MP3`, `Audio Formats`, bitrate sub-menus, playlist presets, `120s` timeout) integrated with `/status`. Shows command help card if empty. |
| `/status` (`/status me`, `/status <id>`) | Shared auto-refreshing HTML task dashboard with `CPU`/`FREE`/`RAM`/`UPTIME` footer, `STATUS_UPDATE_INTERVAL` (default `3s`), `<<`/`>>`, `♻️`, `📜` overview, filters, and step buttons. |
| `/cancel` (`/c`, `/cancel <GID>`) | Cancels a task by reply or GID; status cancel buttons show `Yes`/`No` confirmation and alert popups. |
| `/cancelall` | Interactive menu to cancel matching active tasks (owner can toggle `All Added Tasks` / `My Tasks`). |
| `/clean` | Removes unused files inside `downloads/` while skipping active task folders (owner restricted when `OWNER_ID` is set). |
| `/log` | Uploads the configured `LOG_FILE` (`log.txt`) as a document (owner restricted when `OWNER_ID` is set). |
| `/shell <cmd>` | Runs a shell command with `30s` timeout, HTML `<pre>` output, and secret redaction; editing the message re-runs it (strictly requires `OWNER_ID`). |
| `/clearlocals` (`/clearloads`) | Clears cached interactive `/ytdl` format-selection sessions for the current chat (owner restricted when `OWNER_ID` is set). |
| `/stats` | Reports bot & OS uptime, CPU%, cores, disk, network TX/RX, RAM, swap, and `mltb-bot`/`ffmpeg`/`node` versions. |
| `/imdb <query>` | Live IMDb suggestion API search (up to 5 titles) with rank, cast, poster button, and IMDb link buttons. |
| `/speedtest` (`/sp`) | Live Ookla HTTP ping, download, and upload speedtest rendered with WZML-style `SPEEDTEST INFO` / `SERVER` / `CLIENT` card. |

## Customizing UI Templates

All bot messages, button labels, progress bar glyphs, toasts, and `/status` templates live in a single editable file:

- [`resources/locales/en.json`](resources/locales/en.json)

Edit that file directly (or point `UI_TEMPLATE_FILE=/path/to/custom.json` at another JSON file). Missing keys automatically fall back to the compiled-in defaults.

## Releases

- `v0.1.0` — Initial HTTP Bot API prototype (`reqwest`)
- `v0.2.0` — Native Telegram MTProto backend (`grammers` `0.12.0`)
- `v0.3.0` — Cargo workspace with `crate/mltb-macros`
- `v0.4.0` — Modular `apps/bot` + `crates/*` workspace layout, Docker, scripts, CI, and docs
- `v0.5.0` — Basic `/ytdl` (`/yt`) media downloader (`rdlp`)
- `v0.6.0` — Python-parity `ButtonMaker`, `FloodWait` retry, grouped `/ytdl` menus (`120s` timeout), `crates/scheduler`, shared `/status` dashboard, `/cancel`, and `/cancelall`
- `v0.7.0` — Single-file tokenized UI templates (`resources/locales/en.json` + `mltb_core::ui()`)
- `v0.8.0` — Faster configurable progress refresh (`3s` interval, `2s` edit throttle, `1s` upload ticker), log file tee, host telemetry, and `/clean`, `/log`, `/shell`, `/clearlocals` (`/clearloads`), `/stats`, `/imdb`
- `v0.9.0` — Zero-dep Telegram HTML entity formatter, interactive `/help` & per-command help cards, `/y` & `/c` aliases, `/ytdl` reply URLs, `/status` CPU/RAM/FREE footer, `/stats` OS uptime/CPU%/net I/O, active-task-safe `/clean`, chat-scoped `/clearlocals`, `/cancelall` owner toggle, and edited `/shell` support
- `v0.10.0` — Live Ookla HTTP `/speedtest` (`/sp`), richer `/imdb` (rank + poster/IMDb buttons), WZML-style templates for implemented commands, and saved `docs/WZML_UI_REFERENCE.md` blueprint
- `v0.11.0` — Startup `SetBotCommands` Telegram `/` menu, `●/◔..●/○` circle progress bar, `TASKS`/`DL`/`UL` status footer, `/log` `📑 Log Display` inline tail button, and extended `WZML_UI_REFERENCE.md` notes
- `v0.12.0` — Zero-dependency config options & live behavior: `SUDO_USERS`, `STATUS_LIMIT`, `AS_DOCUMENT`, `LEECH_FILENAME_PREFIX`, `LEECH_DUMP_CHAT`, `EXCLUDED_EXTENSIONS`/`INCLUDED_EXTENSIONS`, `NAME_SUBSTITUTE`, streaming `LEECH_SPLIT_SIZE`/`EQUAL_SPLITS`/`SPLIT_EXT_SUFFIX`, and `QUEUE_ALL`/`QUEUE_DOWNLOAD`/`QUEUE_UPLOAD`
- `v0.13.0` — `/forcestart` (`/fs`) + queued-task buttons, persistent `/auth`/`/unauth`/`/addsudo`/`/rmsudo` (`access.json`), graceful `/restart` with `.restartmsg` boot edit, and startup `downloads/` cleanup
- `v0.14.0` — MongoDB persistence (`crates/database` / `mongodb 3.11.0`) matching Python's `DbManager` schema (`DATABASE_URL`, `DATABASE_NAME`, `INCOMPLETE_TASK_NOTIFIER`) with `access.json` fallback
- `v0.14.1` — Deep MongoDB audit fixes: string `bot_id`, `settings.deployConfig`/`settings.config` startup sync, `.restartmsg` + grouped incomplete-task notifications, supergroup `t.me/c/` links, `AUTH`/`SUDO` revocation handling, and `thread_ids` support
- `v0.15.0` — Non-mirror feature suite: `/bsetting` (`/bs`), `/usetting` (`/us`), `/users`, and `/rss` (zero-dep RSS 2.0/Atom parser + background poller backed by MongoDB `rss.<bot_id>`), bringing total commands to 27
- `v0.16.0` — Native Rust HTTPS download engine (`crates/downloader/src/http/`, zero new crates) replacing `aria2` for direct links + `/leech` (`/l`) command (28 commands total)
- `v0.17.0` — Native BitTorrent / magnet / `.torrent` (`librqbit 9.1.0`), async FTP / FTPS (`suppaftp 13.1.0`), and pure-Rust SFTP (`russh` + `russh-sftp`) backends unified inside `/leech` (`/l`)
- `v0.18.0` — Large-file & concurrency optimization: dedicated no-timeout download HTTP client (fixed 15s bug!), zero-merge direct positioned writes (1x disk for 10–30 GB+), global 64-socket semaphore, adaptive connections, `512 KiB`/`1 MiB` buffered FTP/SFTP I/O, and shared `TorrentEngine` DHT session
- `v0.18.1` — Security hardening: SSRF guard (`ALLOW_PRIVATE_URLS=false`), optional `SFTP_KNOWN_HOSTS` pinning, pre-flight disk-space guard (`512 MiB`), redacted `/log` uploads, stable RSS callback keys + per-feed pause/resume, and hardened ignore files
- `v0.19.0` — Complete Python-parity `/bsetting` (`/bs`): root menu with MongoDB status, 10/page paginated `Config Variables`, `View`/`Edit` mode toggle, per-var `Default` reset, and `Private Files` manager synced to `settings.files`
- `v0.20.0` — Python-parity multi-link/bulk `/leech` (`/l`) (`-b [start:end]`, multi-line URLs, `.txt` lists, replied Telegram media), pure-Rust direct-link resolvers (Pixeldrain, GitHub blob, Dropbox, GDrive public, MediaFire), per-task flags (`-n`, `-c`, `-au`/`-ap`, `-h`, `-doc`/`-med`, `-sp`, `-ses`, `-ns`, `-f`/`-fd`/`-fu`), and `text/html` warning

## Configuration

Copy `.env.example` to `.env` and fill in your credentials from <https://my.telegram.org> and `@BotFather`.

- `OWNER_ID` is **required** (must be a positive numeric Telegram user ID).
- Access fails closed by default: only `OWNER_ID`, `SUDO_USERS`, and `AUTHORIZED_CHATS` can run restricted commands and callbacks.
- Set `ALLOW_OPEN_MODE=true` to explicitly allow everyone to run **non-admin** commands. Admin/sudo/owner actions (`AccessPolicy::can_admin` / `is_owner`) are **never** open.

## Running & Checks

```powershell
cargo run --bin mltb-bot
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
