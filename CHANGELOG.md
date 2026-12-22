# Changelog

All notable changes to `mltb-rust` are documented in this file.

## [0.20.0] - 2026-12-23

### Added
- **Pure-Rust direct-link resolvers (`crates/downloader/src/direct_links.rs`, zero new crates):**
  - Converts share/blob pages for **Pixeldrain**, **GitHub `/blob/`**, **Dropbox (`dl=1`)**, **Google Drive public files**, and **MediaFire** (HTML scrape with SSRF check) into direct downloadable HTTP(S) URLs.
- **Python-parity multi-link & bulk `/leech` (`/l`) (`apps/bot/src/leech.rs`):**
  - Supports `-b`, `-b start:end` (1-based slice), multi-line pasted URLs, and replied `.txt` link lists (capped at `100` links), spawning independent concurrent tasks with collision-free synthetic IDs (`AtomicI32`).
  - Added full per-task flags: `-n`, `-c 1..16`, `-au`/`-ap` (RFC 4648 Basic Auth with password redaction), `-h "K: V|K2: V2"`, `-doc`, `-med`, `-sp`, `-ses`, `-ns`, `-f`, `-fd`, `-fu`.
  - Added **replied Telegram media downloads** (`grammers` streaming download with live progress & `/cancel`).
  - Added `text/html` content-type warning when downloading web pages without a `.html` custom name.
  - Updated `help_details.leech` in `resources/locales/en.json`.

## [0.19.0] - 2026-12-23

### Added
- **Full Python-parity `/bsetting` (`/bs`) (`apps/bot/src/settings_store.rs`):**
  - Top-level root menu (`Config Variables`, `Private Files`, `Reset All`, `Close`) displaying live MongoDB connection status without ever exposing `DATABASE_URL`, `BOT_TOKEN`, or `TELEGRAM_HASH`.
  - Paginated `Config Variables` (`10` vars/page, footer page buttons `0`, `1`, ...) covering all 17 non-secret editable config vars.
  - **`View` / `Edit` mode toggle** matching `bot/modules/bot_settings.py`: tapping in `View` mode shows an alert popup with the current value; tapping in `Edit` mode opens a dedicated editor with `Toggle` (for booleans), **`Default`** (per-variable reset to `.env` baseline), `Back`, and `Close`.
  - **`Private Files` manager (`settings.files`)** with upload (≤ 5 MiB, traversal/protected-file sanitization blocking `.env`/`access.json`/`*.session*`/`log.txt`/`.restartmsg`), delete by sending filename text, MongoDB `.` ↔ `__` sync, and safe startup restore into `private_files/`.

## [0.18.1] - 2026-12-23

### Security & Hardening
- **SSRF protection (`crates/security/src/url_validation.rs`, zero new crates):** Resolves hostnames via `tokio::net::lookup_host` and blocks loopback, RFC1918 private, link-local metadata, CGNAT, multicast, unspecified, IPv4-mapped IPv6, and IPv6 ULA/link-local addresses across `rust-http` (initial **and** post-redirect URLs), `rust-ftp`, `rust-sftp`, and `/rss` (`ALLOW_PRIVATE_URLS=false` by default).
- **Optional SFTP host-key pinning (`SFTP_KNOWN_HOSTS`):** Verifies SSH server public keys against an OpenSSH `known_hosts` file in `crates/downloader/src/sftp/client.rs` (supports `[host]:port` and rejects mismatches; warns clearly when unpinned).
- **Pre-flight disk free-space guard:** `/leech` rejects starting downloads when fewer than `512 MiB` remain free on disk, protecting SQLite session integrity.
- **Redacted `/log` document upload:** Streams secrets out into a temporary copy before uploading `log.txt` (matching inline `📑 Log Display`), deleting the temp copy immediately after upload.
- **Stable RSS callback keys & per-feed Pause/Resume:** Replaced shifting `BTreeMap` indices in `apps/bot/src/rss.rs` with deterministic FNV-1a 8-hex-char keys and added per-feed Pause/Resume toggle buttons.
- **Ignore-file hardening:** Added `access.json`, `.restartmsg`, and `log.txt` to `.gitignore` and `.dockerignore`, and documented `ALLOW_PRIVATE_URLS` / `SFTP_KNOWN_HOSTS` in `.env.example`.

## [0.18.0] - 2026-12-23

### Optimized
- **Critical bug fix:** Separated `admin::create_download_http_client()` from the 15s API client timeout (`create_http_client()`). Previously, reusing the 15s client killed any download lasting longer than 15 seconds (10 GB–30 GB+ files!). The dedicated client uses `connect_timeout(30s)`, `tcp_nodelay(true)`, `tcp_keepalive(60s)`, `pool_max_idle_per_host(32)`, `pool_idle_timeout(90s)`, and 15 redirects.
- **Zero-merge direct positioned writes in `rust-http`** (`crates/downloader/src/http/{engine,checkpoint}.rs`):
  - Pre-sizes a single `<target>.dl` staging file once (`set_len`) and writes all parallel Range segments directly to their byte offsets via `BufWriter` (`256 KiB` multipart / `1 MiB` single-stream) — **1x peak disk space instead of 2x**, instant O(1) rename finalization, and zero merge copy for 10–30 GB+ files.
  - Added global shared socket semaphore (`DEFAULT_GLOBAL_MAX_CONNECTIONS = 64`) so 10–12 concurrent large downloads share connections smoothly without starving the bot loop or exceeding ~16 MiB worst-case multipart buffer RAM.
  - Added adaptive connection sizing (`adaptive_connections`: 1 / 4 / 8 / 16 based on `Content-Length`).
  - Added `Accept-Encoding: identity` on Range downloads to prevent transparent gzip byte-offset corruption.
  - Flushes per-segment `completed: Vec<u64>` resume checkpoints atomically every `5s` and on failure/cancel.
- **Buffered high-speed I/O in `rust-ftp` & `rust-sftp`:** Upgraded read buffers from `64 KiB` → `512 KiB`, added `1 MiB` `BufWriter` coalescing, and set progress interval to `500ms` across all backends.
- **Shared `TorrentEngine` (`OnceCell<Arc<Session>>`)** in `crates/downloader/src/torrent/engine.rs` so 10–12+ concurrent torrents share a single DHT swarm, port pool, and peer manager instead of spawning one swarm per task.

## [0.17.0] - 2026-12-23

### Added
- **Native Rust BitTorrent / magnet / `.torrent` backend (`crates/downloader/src/torrent/`, `librqbit 9.1.0`, `rust-tls`):**
  - Supports magnet links, HTTP(S) `.torrent` URLs, and replied `.torrent` Telegram documents (20 MiB cap).
  - Isolates session state under `.rqbit_session` and downloaded files under `files/` so metadata is never uploaded to Telegram.
  - Supports live speed/ETA progress, real-time `/cancel` (deletes partial files), and multi-file uploads.
- **Async FTP / FTPS backend (`crates/downloader/src/ftp/`, `suppaftp 13.1.0`, `tokio-rustls-ring` + `webpki-roots`):**
  - Parses `ftp://` and `ftps://` URLs with percent-decoded credentials, binary mode transfer, `SIZE` detection, streaming download, cancellation, and redacted labels/errors.
- **Pure-Rust SSH / SFTP backend (`crates/downloader/src/sftp/`, `russh 0.66.2` + `russh-sftp 4.0.0`):**
  - Parses `sftp://user:pass@host[:port]/path`, streams downloads with metadata size, cancellation, and password redaction.
- **Unified `/leech` (`/l`) routing** across `rust-http`, `librqbit`, `rust-ftp`, and `rust-sftp` with per-task password redaction.

## [0.16.0] - 2026-12-23

### Added
- **Native Rust HTTPS download engine (`crates/downloader/src/http/`, zero new crates)** replacing `aria2` for direct HTTP/HTTPS downloads:
  - `probe.rs` — `HEAD` + fallback `Range: bytes=0-0` `GET` capability probe (`Content-Length`, `Accept-Ranges`, `ETag`, `Last-Modified`, `Content-Disposition`).
  - `filename.rs` — RFC 5987 `filename*=` decoding, URL filename fallback, and traversal-safe sanitization.
  - `checkpoint.rs` — contiguous byte segment planner and atomic JSON resume checkpoints (`.mltb-meta.json`) with validator verification.
  - `retry.rs` — exponential backoff + jitter with `Retry-After` support for transient HTTP failures (`408`/`425`/`429`/`5xx`).
  - `engine.rs` — `HttpDownloader` with streaming single-connection downloads, controlled multipart parallel Range downloads (default `8`, clamped `1..=16`), safe resume, sequential 1 MiB chunk merge deleting each `.partN` immediately, optional `max_bytes` / `bandwidth_limit_bps`, real-time cancellation, and live speed/ETA callbacks.
  - 4 end-to-end TCP mock HTTP server tests + 4 unit tests verifying single-stream, multipart parallel Range, checkpoint resume, `max_bytes`, and cancellation.
- **`/leech` (alias `/l`)** (`apps/bot/src/leech.rs`) supporting `/leech <url> [-n custom name] [-c 1..16]` (or reply URL), live `/status` (`Engine: rust-http` → `grammers`), real-time `/cancel`, queueing + `/forcestart`, live `/bsetting` + `/usetting` overrides, and MongoDB incomplete-task tracking.

## [0.15.0] - 2026-12-23

### Added
- **`/bsetting` (`/bs`)** — Live interactive Bot Settings menu (`apps/bot/src/settings_store.rs`) for all non-secret runtime vars (`STATUS_UPDATE_INTERVAL`, `STATUS_LIMIT`, `AS_DOCUMENT`, `EQUAL_SPLITS`, `SPLIT_EXT_SUFFIX`, `INCOMPLETE_TASK_NOTIFIER`, `LEECH_FILENAME_PREFIX`, `LEECH_DUMP_CHAT`, `LEECH_SPLIT_SIZE`, `EXCLUDED_EXTENSIONS`, `INCLUDED_EXTENSIONS`, `NAME_SUBSTITUTE`, `QUEUE_ALL`/`DOWNLOAD`/`UPLOAD`, `RSS_DELAY`, `RSS_CHAT`), persisted to MongoDB `settings.config`. Never exposes or edits `BOT_TOKEN`, `TELEGRAM_HASH`, or `DATABASE_URL`.
- **`/usetting` (`/us`)** — Live interactive User Settings menu with per-user overrides (`AS_DOCUMENT`, `EQUAL_SPLITS`, `SPLIT_EXT_SUFFIX`, `MEDIA_GROUP`, `LEECH_FILENAME_PREFIX`, `LEECH_DUMP_CHAT`, `LEECH_SPLIT_SIZE`, `EXCLUDED_EXTENSIONS`, `INCLUDED_EXTENSIONS`, `NAME_SUBSTITUTE`) merged live into `/ytdl` and persisted to MongoDB `users` via Python's `$replaceRoot` pipeline (preserving `AUTH`, `SUDO`, `thread_ids`, and binary docs).
- **`/users`** — Owner/sudo listing of users stored in MongoDB (or in-memory state) with `AUTH`/`SUDO` status and override counts (uploads `users.txt` if >3800 bytes).
- **`/rss`** — Interactive RSS 2.0 / Atom subscription manager and background polling monitor (`apps/bot/src/rss.rs`, zero new crates) backed by MongoDB `rss.<bot_id>`, supporting `-inf`/`-exf` filters, `Subscribe`, `List`, `Get`, `Pause All`, `Resume All`, `Delete`, `Delete All`, and `Truncate DB`.
- Added `RSS_DELAY` (default `600s`, clamped `60..=86400`) and `RSS_CHAT` (`0` = subscriber chat) to `mltb-config` and `.env.example`.
- Added live `StatusUi::set_refresh_interval` and `StatusUi::set_status_limit`.

## [0.14.1] - 2026-12-22

### Fixed
- **MongoDB deep audit fixes for Python `db_handler.py` / `startup.py` / `restart.py` / `chat_permission.py` parity:**
  - Changed `MongoDatabase::bot_id` from `i64` to `String` (`bot_id_from_token`, matching Python `TgClient.ID = Config.BOT_TOKEN.split(":", 1)[0]`) so `settings.*` documents share the exact same `_id` between Python and Rust.
  - Wired `settings.deployConfig` + `settings.config` startup sync (`sync_settings_with_db`) matching Python's `load_settings`/`save_settings`, intentionally excluding secrets (`BOT_TOKEN`, `TELEGRAM_HASH`, `DATABASE_URL`).
  - Reordered `.restartmsg` handling so `send_restart_and_incomplete_notifications()` reads `.restartmsg` **before** fetching & dropping `tasks.<bot_id>`, actually edits/sends grouped incomplete-task HTML messages (4000-byte chunks), and only then deletes `.restartmsg`.
  - Updated `YtdlManager` to record real supergroup `https://t.me/c/<internal_id>/<mid>` links and HTML user mentions in `tasks.<bot_id>` (matching Python's `is_super_chat` guard).
  - Extended `UserAccessSnapshot` and `AccessStore` to honor explicit `AUTH: false`/`SUDO: false` revocations and persist/sync `thread_ids` for `/auth <id|thread_id>` and `/unauth <id|thread_id>`.
  - Added `load_deploy_config`, `load_engine_options`, `load_private_files`, `private_file_path_from_db_key`, `load_user_doc`, and `set_auth_threads` to `mltb-database`.

## [0.14.0] - 2026-12-22

### Added
- Added `crates/database` (`mltb-database`) powered by `mongodb 3.11.0` (`ServerApi::v1`, 60s connect & server-selection timeouts) matching Python's `bot/helper/ext_utils/db_handler.py` schema:
  - `settings.{config,deployConfig,files,aria2c,qbittorrent,nzb}` (`.` → `__` key encoding for binary private files, `save_qbit_settings`, `update_nzb_config`)
  - `users` (`AUTH`/`SUDO` flags, binary `THUMBNAIL`/`RCLONE_CONFIG`/`TOKEN_PICKLE` preservation via `$replaceRoot` aggregation pipeline)
  - `tasks.<bot_id>` (grouped `cid -> tag -> [links]` incomplete task tracking)
  - `rss.<bot_id>` (per-user RSS document CRUD + `rss_update_all`)
- Aligned workspace MSRV (`Cargo.toml` and `clippy.toml`) to `1.94.1` required by `mongodb 3.11.0`.
- Added `DATABASE_URL`, `DATABASE_NAME` (default `"mltb"`), and `INCOMPLETE_TASK_NOTIFIER` to `mltb-config` and `.env.example`, and `BotError::Database` to `mltb-core`.
- Redacted `DATABASE_URL` across all errors and logs.
- Wired `AccessStore` to sync `/auth`, `/unauth`, `/addsudo`, `/rmsudo` with MongoDB `users` while retaining local `access.json` fallback when `DATABASE_URL` is unset or unreachable.
- Wired `YtdlManager` to record and clear incomplete tasks in `tasks.<bot_id>` when `INCOMPLETE_TASK_NOTIFIER=true` and read/drop them on startup.

## [0.13.0] - 2026-12-22

### Added
- `/forcestart` (alias `/fs`) matching Python `force_start.py` (`/fs [fd|fu] [gid]` or reply), per-task `force_dl`/`force_up` `Notify` handles on `TaskRecord`, queue bypass in `QueueLimits`, and `⚡` force buttons on queued tasks in `/status`.
- Runtime access management commands (`/auth`, `/unauth`, `/addsudo`, `/rmsudo`) backed by `apps/bot/src/access_store.rs` persisted to `access.json` alongside `SESSION_FILE` (preserving `.env` baseline entries) (+ unit test).
- Graceful `/restart` command with `Yes!`/`Cancel` confirmation, `.restartmsg` persistence alongside `SESSION_FILE`, and `"Restarted Successfully!"` edit on boot (+ 2 unit tests).
- Startup cleanup of stale `downloads/` leftovers in `apps/bot/src/restart.rs`.

## [0.12.0] - 2026-12-22

### Added
- Zero-dependency config options & live behavior (no new crates):
  - `SUDO_USERS` — admin access for `/clean`, `/log`, `/clearlocals`, `/cancel`, `/cancelall` (`/shell` remains strictly `OWNER_ID`-only).
  - `STATUS_LIMIT` — configurable tasks per `/status` page (default `4`, clamped `1..=20`).
  - `AS_DOCUMENT` — force uploading videos as generic documents.
  - `LEECH_FILENAME_PREFIX` — prefix uploaded filenames/captions.
  - `LEECH_DUMP_CHAT` — route uploads to a seen numeric chat ID (falls back to current chat if unseen).
  - `EXCLUDED_EXTENSIONS` / `INCLUDED_EXTENSIONS` — filter uploads by extension before sending.
  - `NAME_SUBSTITUTE` — pure-`std` pipe-separated `find/replace` and `find/replace/s` literal substitutions.
  - `LEECH_SPLIT_SIZE`, `EQUAL_SPLITS`, `SPLIT_EXT_SUFFIX` — bounded 1 MiB streaming file splitter (`name.ext.001` vs `name.part001.ext`) with cleanup.
  - `QUEUE_ALL`, `QUEUE_DOWNLOAD`, `QUEUE_UPLOAD` — Tokio semaphore queueing showing live `QueueDl` / `QueueUp` states in `/status` with cooperative cancellation.
- Added `apps/bot/src/transfer_opts.rs` (+ 5 unit tests), `mltb-config` parsers (+ test), and `mltb-security` sudo/owner helpers.

## [0.11.4] - 2026-12-22

### Added
- Displayed each task's active `Engine` in `/status` (`rdlp` during download, `grammers` during MTProto upload) via `TaskManager::set_tool()` and `status.item_gid` in `resources/locales/en.json`.

## [0.11.3] - 2026-12-22

### Fixed
- Fixed real-time cancellation for `/c <gid>`, `/cancel`, and `/cancelall`:
  - `rdlp::download` now races against the task's `cancelled` flag (`200ms` poll inside `tokio::select!`) so cancelling immediately drops the download future and cleans up `downloads/<gid>`.
  - `upload_file_with_progress` now accepts `cancelled: Arc<AtomicBool>`, immediately aborts `upload_stream`, skips progress updates, and never sends the message after cancel.
  - `TaskManager::get_by_gid` now matches case-insensitively.

## [0.11.2] - 2026-12-22

### Fixed
- Fixed `📑 Log Display` callback (`ld:show`) to answer and reply directly via `query.answer().reply(...)` (with `send_message` fallback) instead of relying on `query.load_message()`.
- Added structured `tracing` logs for callback queries and any `Log Display` read/send errors, plus modal alert feedback if `log.txt` is missing or empty.

## [0.11.1] - 2026-12-22

### Changed
- Removed box-drawing/decorative glyphs (`┠`, `┖`, `┎`, `┃`, `⌬`, `➲`, `⫷`, `⫸`) from `resources/locales/en.json` for a cleaner hybrid layout while keeping HTML formatting, circle progress bars, and all command features.
- Simplified `/status` footer to `CPU | FREE` and `RAM | UPTIME` (removed `Tasks`, `DL/s`, and `UL/s`).

## [0.11.0] - 2026-12-22

### Added
- Automatic Telegram slash-command menu registration on startup (`tl::functions::bots::SetBotCommands` in `apps/bot/src/bootstrap.rs`).
- `📑 Log Display` inline button on `/log` document uploads to view the redacted, HTML-escaped tail of `log.txt` inside Telegram (`ld:show` / `ld:cl`).
- Extended `docs/WZML_UI_REFERENCE.md` with WZML-X `bot_utils.py` and `__main__.py` reference patterns for future milestones.

### Changed
- Upgraded `format_progress_bar` in `crates/scheduler/src/status_render.rs` and `resources/locales/en.json` to WZML-X's 12-cell partial-circle glyphs (`●`, `◔◓◒◑◐◕●`, `○`).
- Added `Tasks`, aggregate `DL/s`, and `UL/s` lines to the `/status` `Bot Stats` footer.

## [0.10.0] - 2026-12-22

### Added
- Live Ookla HTTP `/speedtest` (alias `/sp`) in `apps/bot/src/speedtest.rs` fetching real `speedtest-config.php`, nearest server latency (`latency.txt`), parallel download, and parallel upload measurements (+ 3 unit tests).
- Saved the user-provided `WZMLStyle` blueprint verbatim in `docs/WZML_UI_REFERENCE.md` for future commands.
- Added `rank`, `poster_url`, and inline `IMDb` + `Poster` URL buttons to `/imdb` (confirmed live against `v3.sg.media-imdb.com/suggestion/x/*.json`; neither `imdb` nor `speedtest` exists in the parent Python repo).

### Changed
- Restyled only already-implemented commands in `resources/locales/en.json` to match `WZMLStyle`:
  - `/ping`: `<i>Starting Ping..</i>` -> `<b>Pong</b>\n<code>{ms} ms..</code>`
  - `/stats`: `⌬ BOT VERSION / SYSTEM / ANALYSIS / DATA` with 12-cell progress bars for CPU, RAM, swap, and disk
  - `/status`: `⌬ Bot Stats` footer (`┠` / `┖`) and `⫷` / `⫸` pagination buttons
  - `/ytdl` completion card (`┠ Size`, `┠ Mode`, `┖ Total Files`)
  - `/imdb` WZML card layout

## [0.9.0] - 2026-12-22

### Added
- Zero-dependency UTF-16-accurate Telegram HTML entity parser (`mltb_telegram::html_message` / `parse_html_entities`) + `mltb_core::escape_html()` (+ 3 unit tests).
- Interactive `/help` button menu, `/help <cmd>` lookup (resolving aliases), and `help_details.<cmd>` per-command help cards for all 16 commands in `resources/locales/en.json` via `apps/bot/src/help_ui.rs` (+ unit test verifying every command and alias).
- Linux `/proc/uptime`, `/proc/stat` CPU%, and `/proc/net/dev` network TX/RX parsers plus `SystemStats::quick_status()` in `crates/telemetry/src/system.rs` (+ unit tests).
- `TaskManager::active_gids()` so `/clean` skips directories belonging to active downloads/uploads.
- Python-parity aliases `/y` (for `/ytdl`) and `/c` (for `/cancel`).
- Owner `All Added Tasks` / `My Tasks` toggle in `/cancelall`.
- `Update::MessageEdited` handler for `/shell` (matching Python's `EditedMessageHandler`).

### Changed
- Converted all command replies, status pages, overview, cancel prompts, IMDb results, and `/shell` output (`<b>Stdout</b>\n<pre>...</pre>`) to escaped HTML.
- Empty and active `/status` messages now display Python-parity `CPU`, `FREE`, `RAM`, and `UPTIME` footer, and `/status me` now runs the refresh loop too.
- `/ytdl` reads URLs from replied-to messages when args are empty and opens the per-command help card when no URL is found.
- `/clearlocals` (`/clearloads`) now clears cached `/ytdl` sessions for the current chat only.
- `/cancel` and `/ytdl` permission/expired errors now send modal `alert(true)` popups instead of silent toasts.

## [0.8.0] - 2026-12-22

### Added
- Configurable `STATUS_UPDATE_INTERVAL` (default `3s`, clamped `1..=60`) and `LOG_FILE` (default `log.txt`) in `crates/config` and `.env.example`.
- Plain-text file log tee (`SharedFileWriter`) in `crates/telemetry/src/logging.rs` so `/log` serves live runtime logs without ANSI codes.
- Host telemetry collector `mltb_telemetry::SystemStats` (`crates/telemetry/src/system.rs`) reading CPU cores, `/proc/meminfo`, `df -k /`, and `ffmpeg`/`node` versions (+ 4 unit tests).
- New commands in `apps/bot/src/admin.rs` and `crates/commands/src/registry.rs`: `/clean`, `/log`, `/shell` (strictly `OWNER_ID`-only, `30s` timeout, secret redaction, file fallback > 3000 bytes), `/clearlocals` (alias `/clearloads`), `/stats`, and `/imdb` (public IMDb suggestion JSON API) (+ 3 unit tests).
- Tokenized all new UI strings under `common.owner_only`, `clean.*`, `log.*`, `shell.*`, `clearlocals.*`, `stats.*`, and `imdb.*` in `resources/locales/en.json`.

### Changed
- Lowered `StatusUi` `MIN_EDIT_INTERVAL` from `3s` to `2s`, switched `refresh_loop` to `config.status_update_interval` (`3s` default), lowered upload progress ticker from `2s` to `1s`, and triggered throttled `update_status` directly from download and upload progress callbacks.

## [0.7.0] - 2026-12-22

### Added
- Tokenized **all** UI messages, button labels, progress bar characters, toasts, and status/overview templates into a single editable file: `resources/locales/en.json`.
- Added `mltb_core::ui_text::UiTemplates` loader (`include_str!` embedded defaults overlaid with live disk file at `UI_TEMPLATE_FILE` or `resources/locales/en.json`) (+ 3 unit tests).

### Changed
- Updated `crates/commands`, `crates/scheduler`, `apps/bot/src/ytdl.rs`, `apps/bot/src/status_ui.rs`, and `apps/bot/src/runtime.rs` to render every user-facing string via `mltb_core::ui()`.
- Copied `resources/` into the Docker builder stage so embedded defaults compile cleanly.

## [0.6.0] - 2026-12-22

### Added
- Added `ButtonMaker` (`header`/`body`/`footer` rows) and `retry_on_flood_wait` (`wait * 1.2`) in `crates/telegram` (+ 4 unit tests).
- Added `crates/scheduler` (`mltb-scheduler`) with authoritative `TaskManager`, Python-parity `TaskStatus` (all 14 states), `/status` page renderer (`STATUS_LIMIT = 4`, wrapping `<<`/`>>`, `p // 8` 12-cell bar, step/filter buttons), and overview renderer (`DL/UP/SD/...` + `ODLS/OULS/OSDS`) (+ 4 unit tests).
- Added shared auto-refreshing `/status` dashboard (`15s` interval, `3s` edit throttle, auto-delete empty status after `60s`), `/cancel <GID>` / reply `/cancel` with `Yes`/`No` confirmation dialog, and `/cancelall` in `apps/bot/src/status_ui.rs`.
- Documented the Python reference bot process & UI in `docs/PYTHON_REFERENCE.md`.

### Changed
- Upgraded `/ytdl` (`/yt`) to Python-parity `YtSelection`: formats grouped by `<height>p<fps>-<ext>` / `<acodec>-<ext>` with bitrate sub-menus (`dict`/`sub`/`back`), `MP3` (`64/128/320K`), `Audio Formats` (`0..10` quality), playlist presets (`144..2160` `mp4`/`webm`), `120s` timeout, selector auto-delete on pick, and integration with the shared `/status` dashboard.

## [0.5.0] - 2026-12-22

### Added
- Added `crates/downloader` (`mltb-downloader`) powered by `rdlp = "0.1.0"` (`default-features = false`) with URL validation, metadata extraction, format sorting/filtering (auto-filtering video-only formats when `ffmpeg` is absent), paginated format views, progress bar/byte formatting, and download helpers.
- Added `crates/uploader` (`mltb-uploader`) with zero-copy `ProgressReader` and throttled streaming MTProto uploads via `grammers`.
- Added `/ytdl <url>` (and `/yt <url>` alias) in `apps/bot/src/ytdl.rs` with metadata display, paginated inline format buttons (`« Prev` / `Next »`), `⭐ Best`, `✖ Cancel`, live download progress edits, live upload progress edits, and automatic cleanup of `downloads/<sid>/`.
- Added `BotError::Download` and `BotError::Upload` variants and registered `YTDL` in `crates/commands/src/registry.rs`.
- Ignored `downloads/` in `.gitignore`.

## [0.4.0] - 2026-12-22

### Changed
- Restructured `mltb-rust` into the modular workspace layout:
  - `apps/bot` (`mltb-bot` binary: `main.rs`, `bootstrap.rs`, `runtime.rs`, `shutdown.rs`)
  - `crates/macros` (moved from `crate/mltb-macros`)
  - `crates/core`, `crates/security`, `crates/config`, `crates/telemetry`, `crates/telegram`, `crates/commands`
- Added `rustfmt.toml`, `clippy.toml`, `Dockerfile`, `.dockerignore`, `config.example.toml`, `AGENTS.md`, `resources/locales/en.json`, `scripts/{build,start,test}.sh`, `docs/{ARCHITECTURE,DEPLOYMENT,SECURITY}.md`, and `.github/workflows/ci.yml`.

## [0.3.0] - 2026-12-22

### Added
- Converted `mltb-rust` into a Cargo workspace and added `crate/mltb-macros` containing organized user-defined declarative macros across `env`, `security`, `commands`, and `formatting` modules.
- Added integration tests covering every user-defined macro.

## [0.2.0] - 2026-12-22

### Changed
- Replaced HTTP Bot API (`reqwest`) with native Telegram MTProto using `grammers-client`, `grammers-mtsender`, and `grammers-session` `0.12.0`.
- Added SQLite session persistence (`SqliteSession`) and graceful `SenderPool` shutdown on `Ctrl+C`.

## [0.1.0] - 2026-12-22

### Added
- Standalone Git-versioned Rust project with basic commands and replies (`/start`, `/help`, `/ping`, `/id`, `/echo`, `/uptime`).
