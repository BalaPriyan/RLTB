//! Single-source-of-truth command registry built with [`mltb_macros::define_commands!`].

use mltb_macros::define_commands;

define_commands! {
    /// Start command constant.
    START => "start": "Check bot status and welcome message",
    /// Help command constant.
    HELP => "help": "Show this help message",
    /// Ping command constant.
    PING => "ping": "Measure MTProto send/edit latency",
    /// ID command constant.
    ID => "id": "Show your User ID, Chat ID, and replied message ID",
    /// Echo command constant.
    ECHO => "echo": "Reply with the given text (or replied message)",
    /// Uptime command constant.
    UPTIME => "uptime": "Show bot uptime",
    /// Media download command constant.
    YTDL => "ytdl": "Fetch media info & download with Python-parity quality menu",
    /// Global status dashboard command constant.
    STATUS => "status": "Show active tasks dashboard (/status me for yours)",
    /// Cancel single task command constant.
    CANCEL => "cancel": "Cancel a task by reply or /cancel <GID>",
    /// Cancel multiple tasks command constant.
    CANCELALL => "cancelall": "Cancel active tasks by status",
    /// Clean downloads directory command constant.
    CLEAN => "clean": "Clean temporary downloads directory",
    /// Send bot log file command constant.
    LOG => "log": "Send bot log file",
    /// Owner shell command constant.
    SHELL => "shell": "Execute a shell command (owner only)",
    /// Clear cached interactive sessions command constant.
    CLEARLOCALS => "clearlocals": "Clear cached local sessions (alias: /clearloads)",
    /// Host & bot statistics command constant.
    STATS => "stats": "Show host CPU, RAM, disk, and tool versions",
    /// IMDb title search command constant.
    IMDB => "imdb": "Search IMDb titles",
    /// Live internet speedtest command constant.
    SPEEDTEST => "speedtest": "Run live Ookla speedtest (alias: /sp)",
    /// Force start a queued task command constant.
    FORCESTART => "forcestart": "Force start a queued task (alias: /fs)",
    /// Authorize a user or chat command constant.
    AUTH => "auth": "Authorize a user or chat ID",
    /// Unauthorize a user or chat command constant.
    UNAUTH => "unauth": "Remove an authorized user or chat ID",
    /// Add sudo user command constant.
    ADDSUDO => "addsudo": "Promote a user to sudo (owner only)",
    /// Remove sudo user command constant.
    RMSUDO => "rmsudo": "Demote a sudo user (owner only)",
    /// Restart bot command constant.
    RESTART => "restart": "Restart the bot gracefully",
    /// Bot settings interactive menu constant.
    BSETTING => "bsetting": "Edit bot settings (alias: /bs)",
    /// User settings interactive menu constant.
    USETTING => "usetting": "Edit your personal settings (alias: /us)",
    /// List users stored in DB constant.
    USERS => "users": "Show users and their settings (owner/sudo)",
    /// RSS subscription menu constant.
    RSS => "rss": "Manage RSS feed subscriptions",
    /// Direct HTTPS leech command powered by native rust-http engine.
    LEECH => "leech": "Leech direct HTTP/HTTPS link (alias: /l)",
}
