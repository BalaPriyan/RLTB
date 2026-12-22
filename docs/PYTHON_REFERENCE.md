# Python Bot Reference Guide (Process & Full UI)

Reference captured directly from the parent Python repository (`anasty17/mirror-leech-telegram-bot`, commit `bdbf0d0`) so future `mltb-rust` iterations can match behavior and UI quickly and accurately.

> **Short answer:** Our current `mltb-rust` (`v0.5.0`) `/ytdl` is an intentionally **minimal single-task prototype**, whereas the Python bot uses a **grouped quality/sub-menu selector**, a **single shared paginated `/status` dashboard** across all tasks, **global queues**, **confirmation dialogs for cancel**, and **post-processing stages**.

---

## 1. Side-by-Side Comparison (`Python MLTB` vs `mltb-rust v0.5.0`)

| Area | Python Bot (`bot/`) | `mltb-rust` (`v0.5.0`) |
| --- | --- | --- |
| **yt-dlp command** | `/ytdl` (mirror) & `/ytdlleech` (leech) with rich flags (`-s`, `-z`, `-n`, `-up`, `-m`, `-i`, `-b`, `-sp`, `-opt`, `-t`, `-ca`, `-cv`, `-ns`, `-ss`, `-sv`, `-ff`, `-doc`, `-med`, `-ut`, `-bt`, `-hl`, `-f`, `-fd`, `-fu`) | `/ytdl <url>` (alias `/yt <url>`) only; always leeches to Telegram |
| **Format picker UI** | Grouped sub-menus (`<height>p<fps>-<ext>` -> bitrate sub-menu), plus `MP3` (`64/128/320K`), `Audio Formats` (`aac/alac/flac/m4a/opus/vorbis/wav` -> quality `0..10`), `Best Video`, `Best Audio`, `Cancel`. **120s timeout.** Deletes picker after selection | Flat list of formats (`6` per page) with `« Prev` / `Next »`, `⭐ Best`, `✖ Cancel`. No timeout, edits same message into progress card |
| **Playlist handling** | Detects `"entries"` -> preset buttons `144..2160` (`mp4` / `webm`), `MP3`, `Audio Formats`, `Best Videos`, `Best Audios` | Extracts first entry only |
| **Download progress UI** | Registers `YtDlpStatus` in global `task_dict` and sends/updates the shared **Status message** (`STATUS_UPDATE_INTERVAL = 15s`, min throttle `3s`) | Edits its own reply message every `2s` |
| **Upload progress UI** | Registers `TelegramStatus` in global `task_dict`; supports `as_doc` vs media, thumbnails, `LEECH_FILENAME_PREFIX`, `MEDIA_GROUP`, `FILES_LINKS`, splitting (`2GB` / `4GB`), FloodWait retry | Streams via `ProgressReader` + `upload_stream`, edits its own reply every `2s`, auto-chooses `.document()` vs `.file()` by extension |
| **Cancellation** | `/cancel GID`, reply `/cancel`, `/cancelall`, and status `Cancel` -> **Yes/No confirmation** (`cancel canconf <gid>`) auto-deleted after 60s | Inline `✖ Cancel` button (`yt:cx:<sid>`) only; stops before/after download (no mid-download abort yet in `rdlp`) |
| **FloodWait handling** | Catches `FloodWait` / `FloodPremiumWait`, sleeps `f.value * 1.2` and retries | Logs warning on edit failure; no automatic backoff retry yet |
| **System stats footer** | `CPU: X% | FREE: Y | RAM: Z% | UPTIME: T` on every status message | Separate `/uptime` command only |
| **Message auto-cleanup** | Deletes command messages for `/status`, auto-deletes empty `/status` & cancel confirmations after **60s** | Keeps all messages |

---

## 2. How `/ytdl` Selection UI Works in Python (`bot/modules/ytdlp.py`)

### Callback Protocol (`^ytq`, filtered to `listener.user_id`)
1. `ytq dict <b_name>` -> opens **Bitrate sub-menu** (`qual_subbuttons`) showing `<tbr>K (<size>)` buttons + `Back` / `Cancel` footer.
2. `ytq sub <b_name> <tbr>` -> selects exact format string from `self.formats[b_name][tbr][1]`.
3. `ytq mp3` -> opens **MP3 bitrate sub-menu**: `64K-mp3`, `128K-mp3`, `320K-mp3` (3 columns) + `Back` / `Cancel`.
4. `ytq audio` -> opens **Audio format sub-menu**: `aac`, `alac`, `flac`, `m4a`, `opus`, `vorbis`, `wav` (3 columns) + `Back` / `Cancel`.
5. `ytq aq ba/b-<fmt>-` -> opens **Audio quality `0..10`** (5 columns, `0` = best, `10` = worst) + `Back` (`ytq aq back`) / `Cancel`.
6. `ytq back` -> returns to main quality menu (`_main_buttons`).
7. `ytq cancel` -> edits message to `"Task has been cancelled."`, sets `listener.is_cancelled = True`.
8. Direct format picks: `ytq bv*+ba/b` (`Best Video`), `ytq ba/b` (`Best Audio`), `ytq <i|mp4>` / `ytq <i|webm>` (playlist).

### Format Grouping Rules (`YtSelection.get_quality`)
- Only includes formats with a truthy `tbr`.
- Computes size as `filesize` or `filesize_approx` or `0`.
- Audio-only formats group under key `"{acodec or format_id}-{ext}"`; tracks `_is_m4a` if `audio_ext == "m4a"`.
- Video formats with `height` group under key `"{height}p{fps}-{ext}"`, producing selector `"{format_id}+ba[ext=m4a]/b[height=?{height}]"` (when `_is_m4a` and `ext == "mp4"`).
- **Single-bitrate groups** render directly as `"{b_name} ({size})"` (`ytq sub ...`).
- **Multi-bitrate groups** render as `"{b_name}"` (`ytq dict ...`) leading to the bitrate sub-menu.
- Layout: **2 columns** for single videos, **3 columns** for playlists, with `Cancel` in the footer.
- **Timeout:** `120s` via `asyncio.wait_for(event.wait(), 120)`. Displays remaining time (`Timeout: ...`).
- **Cleanup:** Deletes the selector message once a format is chosen (`if not is_cancelled: await delete_message(_reply_to)`).

---

## 3. Global Status UI & Pagination (`bot/helper/ext_utils/status_utils.py`, `bot/modules/status.py`)

Python MLTB does **not** edit a separate progress message per download — it maintains a **single auto-refreshing status message per chat** (or per user when `/status me` is sent).

### Status Card Layout (per task, `STATUS_LIMIT = 4` per page)
```text
1.Download: <escaped task name>
[■■■■■□□□□□□□] 42.5%
Processed: 42.50MB
Size: 100.00MB
Speed: 5.10MB/s
ETA: 11s
Fn: [Cancel] | [Select] | [ForceRun] | [ForceDl] | [ForceUp]
```
- **Progress bar:** 12 characters (`■` filled, `□` empty), `cFull = int(p // 8)`.
- **Seeding card:** Shows `Size`, `Speed`, `Uploaded`, `Ratio | Time` (no progress bar).
- **Inline task buttons:** Rendered inline inside rich HTML via `<tg-button>` (`Cancel`, plus `Select` for torrents/NZB, and `ForceRun`/`ForceDl`/`ForceUp` when queues are enabled).
- **Sub-task line:** Shows `subname`, `Processed: X/subsize`, `Count: proceed/total` during archive/extract/ffmpeg/split.

### Pagination & Filter Controls (`callback_data = "status <sid> <op> [arg]"`)
- **Header row:**
  - `📜` (`status <sid> ov`) — **Overview screen** (global counts + aggregate speeds)
  - `<<` (`status <sid> pre`) / `>>` (`status <sid> nex`) — page navigation (wraps around!)
  - `♻️` (`status <sid> ref`, green) — force refresh
- **Page info line (when `tasks > STATUS_LIMIT`):**
  `Page: {page_no}/{pages} | Tasks: {tasks_no} | Step: {page_step}`
- **Footer step buttons (when `tasks > 30`):**
  `1`, `2`, `4`, `6`, `8`, `10`, `15` (`status <sid> ps <i>`)
- **Status filter buttons (when `status != "All"` or `tasks > 20`, 8 columns):**
  `ALL`, `DL`, `UP`, `QD`, `QU`, `AR`, `EX`, `SD`, `CL`, `CM`, `SP`, `SV`, `FF`, `PA`, `CK` (`status <sid> st <value>`)
- **Footer system stats (always shown):**
  ```text
  CPU: {cpu}% | FREE: {disk_free}
  RAM: {ram}% | UPTIME: {bot_uptime}
  ```

### Overview Screen (`status <sid> ov`)
Shows counts for all 14 task states + overall speeds:
```text
DL: x | UP: x | SD: x | AR: x
EX: x | SP: x | QD: x | QU: x
CL: x | CK: x | PA: x | SV: x
CM: x | FF: x

ODLS: <overall download speed>/s
OULS: <overall upload speed>/s
OSDS: <overall seed speed>/s
```
With a single `Back` button (`status <sid> ref`).

### Status Message Refresh Rules (`message_utils.py`)
- Periodic refresh via `SetInterval(Config.STATUS_UPDATE_INTERVAL, update_status_message, sid)` (default `15s`).
- Throttles non-forced updates to **>= 3 seconds** between edits.
- Skips edit when text hasn't changed.
- Deletes old status message and sends a new one at the bottom when `/status` is re-invoked.
- When `tasks == 0`, sends `"No Active Tasks!"` + CPU/FREE/RAM/UPTIME and **auto-deletes both command & reply after 60s**.

---

## 4. ButtonMaker Layout Pattern (`bot/helper/telegram_helper/button_build.py`)

Three independent lists combined by `build_menu(b_cols=1, h_cols=8, f_cols=8)`:
1. `header_buttons` — chunked by `h_cols`, placed at top.
2. `body_buttons` — chunked by `b_cols`, middle.
3. `footer_buttons` — chunked by `f_cols`, placed at bottom.

This exact pattern is worth adding to `crates/macros` or `crates/telegram` so every menu (`ytq`, `status`, `cancel`, `settings`, `rss`) stays clean and consistent.

---

## 5. End-to-End Task Lifecycle (`bot/helper/listeners/task_listener.py`)

```mermaid
flowchart TD
    A["Command (/ytdl, /mirror, /leech, ...)"] --> B["Arg parse + auth + before_start"]
    B --> C["Optional selector UI (YtSelection, 120s timeout)"]
    C --> D["Download queue check (QUEUE_ALL / QUEUE_DOWNLOAD)"]
    D --> E["Download into /app/downloads/<mid>/<folder>"]
    E --> F["same_dir merge (if multi-link)"]
    F --> G["Remove excluded / keep included extensions"]
    G --> H["Post-process: join -> extract -> ffmpeg -> name_sub -> screenshots -> convert -> sample -> compress -> split"]
    H --> I["Upload queue check (QUEUE_ALL / QUEUE_UPLOAD)"]
    I --> J["Upload: Telegram / BuzzHeavier / GoFile / Direct Host / GDrive / Rclone"]
    J --> K["Send completion summary + file links/buttons"]
    K --> L["Cleanup downloads/<mid>/ & start_from_queued()"]
```

---

## 6. Recommended Fast-Development Roadmap for `mltb-rust`

| Milestone | Scope | Crates Involved |
| --- | --- | --- |
| **`v0.6.0`** | **UX parity for `/ytdl`:** grouped resolution/bitrate sub-menus (`dict`/`sub`/`back`), `120s` timeout, delete picker on pick, FloodWait backoff helper (`sleep * 1.2`), `ButtonMaker` (`header`/`body`/`footer`) | `crates/telegram`, `crates/downloader`, `apps/bot` |
| **`v0.7.0`** | **Central Task Registry & Shared `/status` UI:** single authoritative `TaskManager` (`task_id`, `gid`, state, progress, speed, ETA, cancel token), shared paginated `/status` message (`STATUS_LIMIT`, `<<`/`>>`/`♻️`/`📜`), overview screen, CPU/RAM/FREE/UPTIME footer | `crates/scheduler`, `crates/telemetry`, `crates/commands`, `apps/bot` |
| **`v0.8.0`** | **Cancellation & Queueing:** `/cancel GID`, reply `/cancel`, confirmation dialog (`Yes`/`No` auto-delete 60s), `/cancelall`, bounded download/upload queues with backpressure | `crates/scheduler`, `crates/commands`, `apps/bot` |
| **`v0.9.0`** | **Completion & Upload Parity:** `as_doc` vs media, caption/prefix formatting, thumbnails (`ffmpeg`), splitting (`2GB`/`4GB`), `MEDIA_GROUP`, `FILES_LINKS` | `crates/uploader`, `crates/filesystem`, `crates/media` |
| **`v1.0.0`** | **Additional Engines & Storage:** Aria2/qBittorrent/Rclone/HTTP downloaders, MongoDB/Postgres persistence, Axum web selector | `crates/downloader`, `crates/database`, `crates/web` |
