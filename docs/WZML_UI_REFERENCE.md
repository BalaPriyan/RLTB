# WZML-Style UI Reference (`WZMLStyle` & `/speedtest`)

Saved directly from the user-provided UI example for future command implementations.
Only styles matching **already-implemented** commands are applied in `resources/locales/en.json` today; the remaining sections (`ON_DOWNLOAD_START`, `COUNT`, `LIST`, `USER_SETTING`, `RESTART`, `STOP_DUPLICATE`, etc.) are kept here as a blueprint for when those commands are added.

## Implementation Status

| Section | Status in `mltb-rust` |
| --- | --- |
| `speedtest` | **Implemented** in `v0.10.0` (`apps/bot/src/speedtest.rs`, live Ookla HTTP tests) |
| `PING` / `PING_VALUE` | **Applied** in `v0.10.0` |
| `STATS` | **Applied** in `v0.10.0` (uses real `/proc/*`, `df -k /`, `ffmpeg`, `node`, progress bars) |
| `STATUS` / `NO_ACTIVE_DL` / `PREVIOUS` / `NEXT` | **Applied** in `v0.10.0`–`v0.11.0` (`⫷` / `⫸`, `⌬ Bot Stats`, `┠` / `┖`, `DL`/`UL` speeds, `TASKS`) |
| `get_progress_bar_string` (`●/◔◓◒◑◐◕/○`) | **Applied** in `v0.11.0` (`crates/scheduler/src/status_render.rs` + `en.json`) |
| `set_commands` (Telegram `/` menu) | **Applied** in `v0.11.0` (`apps/bot/src/bootstrap.rs` via `SetBotCommands`) |
| `/log` `📑 Log Display` button | **Applied** in `v0.11.0` (`apps/bot/src/admin.rs` + `runtime.rs`) |
| `onUploadComplete` (subset for `/ytdl`) | **Applied** in `v0.10.0` (`Name`, `Size`, `Mode`, `Total Files`) |
| `START` (`ST_MSG`, `ST_BN*`) | Saved (kept user's custom greeting in `resources/locales/en.json`) |
| `RESTART*`, `LINKS_*`, `PM_START`, `L_LOG_START` | Saved for future implementation |
| `STOP_DUPLICATE`, `COUNT_*`, `LIST_*` | Saved for future implementation |
| `USER_SETTING`, `UNIVERSAL`, `MIRROR`, `LEECH` | Saved for future implementation |
| `EngineStatus`, `bt_selection_buttons`, `telegraph_list`, `arg_parser`, `TOKEN_TIMEOUT`/`login`, `search_images` | Saved below for future implementation |

## Verbatim `WZMLStyle` Blueprint

```python
#!/usr/bin/env python3
class WZMLStyle:
    # ----------------------
    # async def start(client, message) ---> __main__.py
    ST_BN1_NAME = 'Repo'
    ST_BN1_URL = 'https://www.github.com/BalaPriyan'
    ST_BN2_NAME = 'Doubts'
    ST_BN2_URL = 'https://t.me/KingOfFondness'
    ST_MSG = '''<i>This bot can mirror all your links|files|torrents to Google Drive or any rclone cloud or to telegram or to ddl servers.</i>
<b>Type {help_command} to get a list of available commands</b>'''
    ST_DMMODE = '''<i>Now, This bot will send all your files and links here. Start Using ...</i>'''
    ST_UNAUTH = '''<i>You Are not authorized user! Deploy your own HMLTB Mirror-Leech bot</i>'''
    # ---------------------

    # async def stats(client, message):
    STATS = '''⌬ <b><i>BOT VERSION :</i></b>
┠ <b>Bot Updated :</b> {last_commit}
┠ <b>Bot Version :</b> {bot_version}
┖ <b>Last ChangeLog :</b> {commit_details}

⌬ <b><i>BOT SYSTEM :</i></b>
┠ <b>Bot Uptime :</b> {bot_uptime}
┠ <b>OS Uptime :</b> {os_uptime}
┖ <b>OS Arch :</b> {os_arch}

⌬ <b><i>BOT ANALYSIS :</i></b>
┎ <b>CPU :</b>
┃ {cpu_bar} {cpu}%
┠ <b>CPU Frequency :</b> {cpu_freq}
┖ <b>P-Core(s) :</b> {p_core} | <b>V-Core(s) :</b> {v_core} ( <b>T :</b> {total_core} )

┎ <b><i>RAM ( MEMORY ) :</i></b>
┃ {ram_bar} {ram}%
┖ <b>U :</b> {ram_u} | <b>F :</b> {ram_f} | <b>T :</b> {ram_t}

┎ <b><i>SWAP MEMORY :</i></b>
┃ {swap_bar} {swap}%
┖ <b>U :</b> {swap_u} | <b>F :</b> {swap_f} | <b>T :</b> {swap_t}

┎ <b><i>Disk Storage :</i></b>
┃ {disk_bar} {disk}%
┖ <b>U :</b> {disk_u} | <b>F :</b> {disk_f} | <b>T :</b> {disk_t}

⌬ <b><i>BOT DATA :</i></b>
┖ <b>UP Data:</b> {up_data} | <b>DL Data:</b> {dl_data}'''
    # ---------------------

    # async def restart(client, message): ---> __main__.py
    RESTARTING = '<i>Restarting...</i>'
    # ---------------------

    # async def restart_notification(): ---> __main__.py
    RESTART_SUCCESS = '''⌬ <b><i>Restarted Successfully!</i></b>
┠ <b>Date:</b> {date}
┠ <b>Time:</b> {time}
┠ <b>TimeZone:</b> {timz}
┖ <b>Version:</b> {version}'''
    RESTARTED = '''⌬ <b><i>Bot Restarted!</i></b>'''
    # ---------------------

    # async def ping(client, message): ---> __main__.py
    PING = '<i>Starting Ping..</i>'
    PING_VALUE = '<b>Pong</b>\n<code>{value} ms..</code>'
    # ---------------------

    # async def onDownloadStart(self): --> tasks_listener.py
    LINKS_START = """<b><i>Task Started</i></b>
┠ <b>Mode:</b> {Mode}
┖ <b>By:</b> {Tag}\n\n"""
    LINKS_SOURCE = """➲ <b>Source:</b>
┖ <b>Added On:</b> {On}
------------------------------------------
{Source}
------------------------------------------\n\n"""

    # async def __msg_to_reply(self): ---> pyrogramEngine.py
    PM_START = "➲ <b><u>Task Started :</u></b>\n┃\n┖ <b>Link:</b> <a href='{msg_link}'>Click Here</a>"
    L_LOG_START = "➲ <b><u>Leech Started :</u></b>\n┃\n┠ <b>User :</b> {mention} ( #ID{uid} )\n┖ <b>Source :</b> <a href='{msg_link}'>Click Here</a>"

    # async def onUploadComplete(): ---> tasks_listener.py
    NAME = '<b><i>{Name}</i></b>\n┃\n'
    SIZE = '┠ <b>Size: </b>{Size}\n'
    ELAPSE = '┠ <b>Elapsed: </b>{Time}\n'
    MODE = '┠ <b>Mode: </b>{Mode}\n'

    # ----- LEECH -------
    L_TOTAL_FILES = '┠ <b>Total Files: </b>{Files}\n'
    L_CORRUPTED_FILES = '┠ <b>Corrupted Files: </b>{Corrupt}\n'
    L_CC = '┖ <b>By: </b>{Tag}\n\n'
    PM_BOT_MSG = '➲ <b><i>File(s) have been Sent above</i></b>'
    L_BOT_MSG = '➲ <b><i>File(s) have been Sent to Bot PM (Private)</i></b>'
    L_LL_MSG = '➲ <b><i>File(s) have been Sent. Access via Links...</i></b>'

    # ----- MIRROR -------
    M_TYPE = '┠ <b>Type: </b>{Mimetype}\n'
    M_SUBFOLD = '┠ <b>SubFolders: </b>{Folder}\n'
    TOTAL_FILES = '┠ <b>Files: </b>{Files}\n'
    RCPATH = '┠ <b>Path: </b><code>{RCpath}</code>\n'
    M_CC = '┖ <b>By: </b>{Tag}\n\n'
    M_BOT_MSG = '➲ <b><i>Link(s) have been Sent to Bot PM (Private)</i></b>'

    # ----- BUTTONS -------
    CLOUD_LINK = '☁️ Cloud Link'
    SAVE_MSG = '📨 Save Message'
    RCLONE_LINK = '♻️ RClone Link'
    DDL_LINK = '📎 {Serv} Link'
    SOURCE_URL = '🔐 Source Link'
    INDEX_LINK = '⚡ Index Link'
    VIEW_LINK = '🌐 View Link'
    CHECK_PM = '📥 View in Bot PM'
    CHECK_LL = '🖇 View in Links Log'
    MEDIAINFO_LINK = '📃 MediaInfo'
    # ---------------------

    # def get_readable_message(): ---> bot_utilis.py
    STATUS_NAME = '<b><i>{Name}</i></b>'
    BAR = '\n┃ {Bar}'
    PROCESSED = '\n┠ <b>Processed:</b> {Processed}'
    STATUS = '\n┠ <b>Status:</b> <a href="{Url}">{Status}</a>'
    ETA = ' | <b>ETA:</b> {Eta}'
    SPEED = '\n┠ <b>Speed:</b> {Speed}'
    ELAPSED = ' | <b>Elapsed:</b> {Elapsed}'
    ENGINE = '\n┠ <b>Engine:</b> {Engine}'
    STA_MODE = '\n┠ <b>Mode:</b> {Mode}'
    SEEDERS = '\n┠ <b>Seeders:</b> {Seeders} | '
    LEECHERS = '<b>Leechers:</b> {Leechers}'

    SEED_SIZE = '\n┠ <b>Size: </b>{Size}'
    SEED_SPEED = '\n┠ <b>Speed: </b> {Speed} | '
    UPLOADED = '<b>Uploaded: </b> {Upload}'
    RATIO = '\n┠ <b>Ratio: </b> {Ratio} | '
    TIME = '<b>Time: </b> {Time}'
    SEED_ENGINE = '\n┠ <b>Engine:</b> {Engine}'

    STATUS_SIZE = '\n┠ <b>Size: </b>{Size}'
    NON_ENGINE = '\n┠ <b>Engine:</b> {Engine}'

    USER = '\n┠ <b>User:</b> <code>{User}</code> | '
    ID = '<b>ID:</b> <code>{Id}</code>'
    BTSEL = '\n┠ <b>Select:</b> {Btsel}'
    CANCEL = '\n┖ {Cancel}\n\n'

    FOOTER = '⌬ <b><i>Bot Stats</i></b>\n'
    TASKS = '┠ <b>Tasks:</b> {Tasks}\n'
    BOT_TASKS = '┠ <b>Tasks:</b> {Tasks}/{Ttask} | <b>AVL:</b> {Free}\n'
    Cpu = '┠ <b>CPU:</b> {cpu}% | '
    DISK = '<b>F:</b> {free} [{free_p}%]'
    Ram = '\n┠ <b>RAM:</b> {ram}% | '
    uptime = '<b>UPTIME:</b> {uptime}'
    DL = '\n┖ <b>DL:</b> {DL}/s | '
    UL = '<b>UL:</b> {UL}/s'

    PREVIOUS = '⫷'
    REFRESH = 'ᴘᴀɢᴇs\n{Page}'
    NEXT = '⫸'
    # ---------------------

    STOP_DUPLICATE = 'File/Folder is already available in Drive.\nHere are {content} list results:'

    COUNT_MSG = '<b>Counting:</b> <code>{LINK}</code>'
    COUNT_NAME = '<b><i>{COUNT_NAME}</i></b>\n┃\n'
    COUNT_SIZE = '┠ <b>Size: </b>{COUNT_SIZE}\n'
    COUNT_TYPE = '┠ <b>Type: </b>{COUNT_TYPE}\n'
    COUNT_SUB = '┠ <b>SubFolders: </b>{COUNT_SUB}\n'
    COUNT_FILE = '┠ <b>Files: </b>{COUNT_FILE}\n'
    COUNT_CC = '┖ <b>By: </b>{COUNT_CC}\n'

    LIST_SEARCHING = '<b>Searching for <i>{NAME}</i></b>'
    LIST_FOUND = '<b>Found {NO} result for <i>{NAME}</i></b>'
    LIST_NOT_FOUND = 'No result found for <i>{NAME}</i>'

    NO_ACTIVE_DL = '''<i>No Active Downloads!</i>

⌬ <b><i>Bot Stats</i></b>
┠ <b>CPU:</b> {cpu}% | <b>F:</b> {free} [{free_p}%]
┖ <b>RAM:</b> {ram} | <b>UPTIME:</b> {uptime}
'''

    USER_SETTING = '''㊂ <b><u>User Settings :</u></b>

┎<b> Name :</b> {NAME} ( <code>{ID}</code> )
┠<b> Username :</b> {USERNAME}
┠<b> Telegram DC :</b> {DC}
┖<b> Language :</b> {LANG}'''

    UNIVERSAL = '''㊂ <b><u>Universal Settings : {NAME}</u></b>

┎<b> YT-DLP Options :</b> <b><code>{YT}</code></b>
┠<b> Daily Tasks :</b> <code>{DT}</code> per day
┠<b> Last Bot Used :</b> <code>{LAST_USED}</code>
┠<b> MediaInfo Mode :</b> <code>{MEDIAINFO}</code>
┖<b> User Bot PM :</b> <code>{BOT_PM}</code>'''

    MIRROR = '''㊂ <b><u>Mirror/Clone Settings : {NAME}</u></b>

┎<b> RClone Config :</b> <i>{RCLONE}</i>
┠<b> Mirror Prefix :</b> <code>{MPREFIX}</code>
┠<b> Mirror Suffix :</b> <code>{MSUFFIX}</code>
┠<b> Mirror Remname :</b> <code>{MREMNAME}</code>
┠<b> DDL Server(s) :</b> <i>{DDL_SERVER}</i>
┖<b> Daily Mirror :</b> <code>{DM}</code> per day'''

    LEECH = '''㊂ <b><u>Leech Settings for {NAME}</u></b>

┎<b> Daily Leech : </b><code>{DL}</code> per day
┠<b> Leech Type :</b> <i>{LTYPE}</i>
┠<b> Custom Thumbnail :</b> <i>{THUMB}</i>
┠<b> Leech Split Size :</b> <code>{SPLIT_SIZE}</code>
┠<b> Equal Splits :</b> <i>{EQUAL_SPLIT}</i>
┠<b> Media Group :</b> <i>{MEDIA_GROUP}</i>
┠<b> Leech Caption :</b> <code>{LCAPTION}</code>
┠<b> Leech Prefix :</b> <code>{LPREFIX}</code>
┠<b> Leech Suffix :</b> <code>{LSUFFIX}</code>
┠<b> Leech Dump :</b> <code>{LDUMP}</code>
┖<b> Leech Remname :</b> <code>{LREMNAME}</code>'''
```

## Speedtest Reference

Sends `"<i>Initializing Speedtest...</i>"`, runs Ookla `get_best_server()`, `download()`, `upload()`, and renders:

- `SPEEDTEST INFO` (Upload, Download, Ping, Time, Data Sent, Data Received)
- `SPEEDTEST SERVER` (Name, Country/CC, Sponsor, Latency, Lat, Lon)
- `CLIENT DETAILS` (IP Address, Lat, Lon, Country, ISP, ISP Rating)

## Additional WZML-X Reference (`bot_utils.py` & `__main__.py`)

Saved from the user-provided snippets for future Rust milestones:

- **Partial-circle progress bar**: `cFull = int(p // 8)`, `cPart = int(p % 8 - 1)`, filled `●`, partials `['◔', '◓', '◒', '◑', '◐', '◕', '●']`, empty `○` (12 cells wide).
- **Telegram command menu (`set_commands`)**: Calls `set_bot_commands` on startup for all active commands + optional extra zip/unzip commands (`SHOW_EXTRA_CMDS`).
- **Log Display button**: `/log` attaches `📑 Log Display` callback button to view the tail of `log.txt` inside Telegram.
- **EngineStatus labels**: `Aria2`, `Google-API`, `MegaSDK`, `Pyrogram`, `qBit`, `yt-dlp`, `pExtract v2`, `ffmpeg`, `p7zip`, `Sleep v0`, `RClone`.
- **Status footer extras**: `TASKS` (`{Tasks}/{Ttask} | AVL: {Free}`), `CPU`, `F: {free} [{free_p}%]`, `RAM`, `UPTIME`, `DL: {DL}/s | UL: {UL}/s`.
- **Torrent file selection (`bt_selection_buttons`)**: `Select Files` URL (`{BASE_URL}/app/files/{id_}`), optional `Pincode` callback, `Cancel`, `Done Selecting`.
- **Telegraph search results (`get_telegraph_list`)**: Multi-page `graph.org` output with `🔎 VIEW` button + extra buttons.
- **Flag parser (`arg_parser`)**: Supports bool flags (`-b/-bulk`, `-e/-uz/-unzip`, `-z/-zip`, `-s/-select`, `-j/-join`, `-d/-seed`) and value flags mixed before/after links.
- **Categorized `/help` sections**: Mirror, qBit, yt-dlp, Leech, G-Drive, Cancel Tasks, Torrent/Drive Search, Bot Settings, Authentication, Bot Stats, Maintenance, Extras, RSS Feed.
- **Auth/Login extras**: `TOKEN_TIMEOUT` temporary token flow (`pass <token>`) and permanent `LOGIN_PASS` (`/login`).
- **Wallpapers (`search_images`)**: Fetches wallpaper URLs into `IMAGES` and lowers `STATUS_LIMIT = 2` when photos are enabled.
- **Restart notifier**: Writes `.restartmsg` (`chat_id`, `msg_id`) and edits it on boot with `RESTART_SUCCESS` + incomplete-task notifications from DB.
