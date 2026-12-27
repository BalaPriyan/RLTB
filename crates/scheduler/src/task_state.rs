//! Task lifecycle states matching Python's `MirrorStatus`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

/// All task states tracked by the global `/status` dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskStatus {
    Download,
    Upload,
    Seed,
    Archive,
    Extract,
    Split,
    QueueDl,
    QueueUp,
    Clone,
    CheckUp,
    Pause,
    SamVid,
    Convert,
    FFmpeg,
}

impl TaskStatus {
    /// Exact label matching Python's `MirrorStatus`.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Download => "Download",
            Self::Upload => "Upload",
            Self::Seed => "Seed",
            Self::Archive => "Archive",
            Self::Extract => "Extract",
            Self::Split => "Split",
            Self::QueueDl => "QueueDl",
            Self::QueueUp => "QueueUp",
            Self::Clone => "Clone",
            Self::CheckUp => "CheckUp",
            Self::Pause => "Pause",
            Self::SamVid => "SamVid",
            Self::Convert => "Convert",
            Self::FFmpeg => "FFmpeg",
        }
    }

    /// Short filter code matching Python's `STATUSES`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Download => "DL",
            Self::Upload => "UP",
            Self::Seed => "SD",
            Self::Archive => "AR",
            Self::Extract => "EX",
            Self::Split => "SP",
            Self::QueueDl => "QD",
            Self::QueueUp => "QU",
            Self::Clone => "CL",
            Self::CheckUp => "CK",
            Self::Pause => "PA",
            Self::SamVid => "SV",
            Self::Convert => "CM",
            Self::FFmpeg => "FF",
        }
    }

    /// Parse from short code or label (`"All"` returns `None`).
    #[must_use]
    pub fn from_filter(filter: &str) -> Option<Self> {
        match filter {
            "DL" | "Download" => Some(Self::Download),
            "UP" | "Upload" => Some(Self::Upload),
            "SD" | "Seed" => Some(Self::Seed),
            "AR" | "Archive" => Some(Self::Archive),
            "EX" | "Extract" => Some(Self::Extract),
            "SP" | "Split" => Some(Self::Split),
            "QD" | "QueueDl" => Some(Self::QueueDl),
            "QU" | "QueueUp" => Some(Self::QueueUp),
            "CL" | "Clone" => Some(Self::Clone),
            "CK" | "CheckUp" => Some(Self::CheckUp),
            "PA" | "Pause" => Some(Self::Pause),
            "SV" | "SamVid" => Some(Self::SamVid),
            "CM" | "Convert" => Some(Self::Convert),
            "FF" | "FFmpeg" => Some(Self::FFmpeg),
            _ => None,
        }
    }
}

/// Authoritative snapshot of a single active task.
#[derive(Debug, Clone)]
pub struct TaskRecord {
    /// Unique internal monotonic task ID (map key in `TaskManager`).
    pub id: u64,
    /// Short unique ID used in `/cancel <gid>`, callback buttons, and download folders.
    pub gid: String,
    /// Telegram command message ID used by reply `/cancel` and DB links.
    pub mid: i32,
    /// Telegram chat ID where the task originated.
    pub chat_id: i64,
    /// Originating Telegram user ID (`None` for anonymous admins/channels).
    pub user_id: Option<i64>,
    /// Display name (file or media title).
    pub name: String,
    /// Tool identifier (`rdlp`, `telegram`, etc.).
    pub tool: &'static str,
    /// Current lifecycle state.
    pub status: TaskStatus,
    /// Bytes transferred so far.
    pub processed_bytes: u64,
    /// Total expected bytes (`None` if unknown).
    pub total_bytes: Option<u64>,
    /// Current transfer rate in bytes/second.
    pub speed_bps: f64,
    /// Estimated remaining seconds.
    pub eta_secs: Option<f64>,
    /// Current part number (1-based) when uploading a multi-part file (`0` if single file).
    pub parts_current: usize,
    /// Total parts when uploading a multi-part file (`0` or `1` hides the Parts line).
    pub parts_total: usize,
    /// Active connected peers count (shown on `/status` for swarm downloads).
    pub peers_live: Option<u32>,
    /// Active connected seeders count (shown on `/status` for swarm downloads).
    pub seeders_live: Option<u32>,
    /// Shared cooperative cancellation flag.
    pub cancelled: Arc<AtomicBool>,
    /// Flag set when `/forcestart` bypasses the download queue.
    pub force_dl: Arc<AtomicBool>,
    /// Flag set when `/forcestart` bypasses the upload queue.
    pub force_up: Arc<AtomicBool>,
    /// Wakes a queued download task immediately on `/forcestart`.
    pub force_dl_notify: Arc<Notify>,
    /// Wakes a queued upload task immediately on `/forcestart`.
    pub force_up_notify: Arc<Notify>,
}

impl TaskRecord {
    /// Create a new task record.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: u64,
        gid: String,
        mid: i32,
        chat_id: i64,
        user_id: Option<i64>,
        name: String,
        tool: &'static str,
        status: TaskStatus,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            id,
            gid,
            mid,
            chat_id,
            user_id,
            name,
            tool,
            status,
            processed_bytes: 0,
            total_bytes: None,
            speed_bps: 0.0,
            eta_secs: None,
            parts_current: 0,
            parts_total: 0,
            peers_live: None,
            seeders_live: None,
            cancelled,
            force_dl: Arc::new(AtomicBool::new(false)),
            force_up: Arc::new(AtomicBool::new(false)),
            force_dl_notify: Arc::new(Notify::new()),
            force_up_notify: Arc::new(Notify::new()),
        }
    }

    /// Trigger immediate bypass of the download queue.
    pub fn trigger_force_dl(&self) {
        self.force_dl.store(true, Ordering::Relaxed);
        self.force_dl_notify.notify_waiters();
    }

    /// Trigger immediate bypass of the upload queue.
    pub fn trigger_force_up(&self) {
        self.force_up.store(true, Ordering::Relaxed);
        self.force_up_notify.notify_waiters();
    }

    /// Completion percentage clamped to `0.0..=100.0`.
    #[must_use]
    pub fn progress_pct(&self) -> f64 {
        match self.total_bytes {
            Some(total) if total > 0 => {
                ((self.processed_bytes as f64 / total as f64) * 100.0).clamp(0.0, 100.0)
            }
            _ => 0.0,
        }
    }

    /// Mark the task cancelled.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    /// Check whether cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
}
