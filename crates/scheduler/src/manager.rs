//! Single authoritative owner for active tasks, lookup, and cancellation.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::RwLock;

use crate::task_state::{TaskRecord, TaskStatus};

/// Aggregated task counts and overall speeds for Python-style overview screen.
#[derive(Debug, Default, Clone)]
pub struct OverviewStats {
    pub download: usize,
    pub upload: usize,
    pub seed: usize,
    pub archive: usize,
    pub extract: usize,
    pub split: usize,
    pub queue_dl: usize,
    pub queue_up: usize,
    pub clone: usize,
    pub check_up: usize,
    pub pause: usize,
    pub sam_vid: usize,
    pub convert: usize,
    pub ffmpeg: usize,
    pub dl_speed_bps: f64,
    pub up_speed_bps: f64,
    pub seed_speed_bps: f64,
}

/// Thread-safe registry of all active tasks.
#[derive(Default)]
pub struct TaskManager {
    tasks: RwLock<BTreeMap<u64, TaskRecord>>,
    next_id: AtomicU64,
    shutting_down: AtomicBool,
}

impl TaskManager {
    /// Create an empty task manager.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocate a unique internal task ID and matching short GID for folders/buttons.
    pub fn next_task_id(&self) -> (u64, String) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        (id, format!("g{id:04x}"))
    }

    /// Allocate a short unique GID suitable for Telegram callback payloads.
    pub fn next_gid(&self) -> String {
        self.next_task_id().1
    }

    /// Register a new active task.
    pub async fn register(&self, record: TaskRecord) {
        self.tasks.write().await.insert(record.id, record);
    }

    /// Update live transfer progress for a task.
    pub async fn update_progress(
        &self,
        id: u64,
        processed_bytes: u64,
        total_bytes: Option<u64>,
        speed_bps: f64,
        eta_secs: Option<f64>,
    ) {
        if let Some(task) = self.tasks.write().await.get_mut(&id) {
            task.processed_bytes = processed_bytes;
            if total_bytes.is_some() {
                task.total_bytes = total_bytes;
            }
            task.speed_bps = speed_bps;
            task.eta_secs = eta_secs;
        }
    }

    /// Transition a task's status (and optionally reset progress counters).
    pub async fn set_status(&self, id: u64, status: TaskStatus, reset_progress: bool) {
        if let Some(task) = self.tasks.write().await.get_mut(&id) {
            task.status = status;
            if reset_progress {
                task.processed_bytes = 0;
                task.speed_bps = 0.0;
                task.eta_secs = None;
                task.parts_current = 0;
                task.parts_total = 0;
            }
        }
    }

    /// Update current/total part counts shown in `/status` for multi-part uploads.
    pub async fn set_parts(&self, id: u64, current: usize, total: usize) {
        if let Some(task) = self.tasks.write().await.get_mut(&id) {
            task.parts_current = current;
            task.parts_total = total;
        }
    }

    /// Update live peer/seeder counts shown on `/status` for swarm downloads.
    pub async fn set_peers(&self, id: u64, peers_live: Option<u32>, seeders_live: Option<u32>) {
        if let Some(task) = self.tasks.write().await.get_mut(&id) {
            task.peers_live = peers_live;
            task.seeders_live = seeders_live;
        }
    }

    /// Update the active engine/tool label displayed in `/status`.
    pub async fn set_tool(&self, id: u64, tool: &'static str) {
        if let Some(task) = self.tasks.write().await.get_mut(&id) {
            task.tool = tool;
        }
    }

    /// Update the task display name shown in `/status` (e.g. after resolving a share URL).
    pub async fn set_name(&self, id: u64, name: String) {
        if !name.trim().is_empty()
            && let Some(task) = self.tasks.write().await.get_mut(&id)
            && task.name != name
        {
            task.name = name;
        }
    }

    /// Remove a finished or cancelled task.
    pub async fn remove(&self, id: u64) -> Option<TaskRecord> {
        self.tasks.write().await.remove(&id)
    }

    /// Return `true` if any active task originated in `chat_id`.
    pub async fn has_tasks_in_chat(&self, chat_id: i64) -> bool {
        self.tasks
            .read()
            .await
            .values()
            .any(|t| t.chat_id == chat_id)
    }

    /// Count active tasks owned by `user_id`.
    pub async fn count_for_user(&self, user_id: i64) -> usize {
        self.tasks
            .read()
            .await
            .values()
            .filter(|t| t.user_id == Some(user_id))
            .count()
    }

    /// Total number of active tasks.
    pub async fn len(&self) -> usize {
        self.tasks.read().await.len()
    }

    /// True when no tasks are active.
    pub async fn is_empty(&self) -> bool {
        self.tasks.read().await.is_empty()
    }

    /// Return the set of GIDs for all currently active tasks.
    pub async fn active_gids(&self) -> std::collections::HashSet<String> {
        self.tasks
            .read()
            .await
            .values()
            .map(|t| t.gid.clone())
            .collect()
    }

    /// Fetch a snapshot of a task by unique internal task ID.
    pub async fn get_by_id(&self, id: u64) -> Option<TaskRecord> {
        self.tasks.read().await.get(&id).cloned()
    }

    /// Fetch a snapshot of a task by Telegram `(chat_id, message_id)`.
    pub async fn get_by_mid(&self, chat_id: i64, mid: i32) -> Option<TaskRecord> {
        self.tasks
            .read()
            .await
            .values()
            .find(|t| t.chat_id == chat_id && t.mid == mid)
            .cloned()
    }

    /// Fetch a snapshot of a task by GID (case-insensitive).
    pub async fn get_by_gid(&self, gid: &str) -> Option<TaskRecord> {
        self.tasks
            .read()
            .await
            .values()
            .find(|t| t.gid.eq_ignore_ascii_case(gid))
            .cloned()
    }

    /// Snapshot tasks filtered by optional user ID and optional status filter (`"All"` = all).
    pub async fn list_filtered(
        &self,
        user_id: Option<i64>,
        status_filter: &str,
    ) -> Vec<TaskRecord> {
        let wanted = if status_filter.eq_ignore_ascii_case("all") {
            None
        } else {
            TaskStatus::from_filter(status_filter)
        };
        self.tasks
            .read()
            .await
            .values()
            .filter(|t| user_id.is_none_or(|uid| t.user_id == Some(uid)))
            .filter(|t| wanted.is_none_or(|s| t.status == s))
            .cloned()
            .collect()
    }

    /// Cancel a task by GID, returning the cancelled record if found.
    pub async fn cancel_gid(&self, gid: &str) -> Option<TaskRecord> {
        let task = self.get_by_gid(gid).await?;
        task.cancel();
        Some(task)
    }

    /// Cancel all matching tasks for an optional user and optional status filter.
    pub async fn cancel_all(&self, user_id: Option<i64>, status_filter: &str) -> usize {
        let matches = self.list_filtered(user_id, status_filter).await;
        for task in &matches {
            task.cancel();
        }
        matches.len()
    }

    /// True once graceful shutdown or `/restart` cancellation has started.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }

    /// Mark shutting down, cooperatively cancel every active task, and return their snapshots.
    pub async fn cancel_all_for_shutdown(&self) -> Vec<TaskRecord> {
        self.shutting_down.store(true, Ordering::Relaxed);
        let all: Vec<TaskRecord> = self.tasks.read().await.values().cloned().collect();
        for task in &all {
            task.cancel();
        }
        all
    }

    /// Trigger force-start on a task by GID (`mode`: `"fd"`, `"fu"`, or `""` for both).
    pub async fn force_start_gid(&self, gid: &str, mode: &str) -> Option<TaskRecord> {
        let task = self.get_by_gid(gid).await?;
        match mode {
            "fd" => task.trigger_force_dl(),
            "fu" => task.trigger_force_up(),
            _ => {
                task.trigger_force_dl();
                task.trigger_force_up();
            }
        }
        Some(task)
    }

    /// Aggregate task counts and speeds across all active tasks.
    pub async fn overview(&self) -> OverviewStats {
        let mut stats = OverviewStats::default();
        for task in self.tasks.read().await.values() {
            match task.status {
                TaskStatus::Download => {
                    stats.download += 1;
                    stats.dl_speed_bps += task.speed_bps.max(0.0);
                }
                TaskStatus::Upload => {
                    stats.upload += 1;
                    stats.up_speed_bps += task.speed_bps.max(0.0);
                }
                TaskStatus::Seed => {
                    stats.seed += 1;
                    stats.seed_speed_bps += task.speed_bps.max(0.0);
                }
                TaskStatus::Archive => stats.archive += 1,
                TaskStatus::Extract => stats.extract += 1,
                TaskStatus::Split => stats.split += 1,
                TaskStatus::QueueDl => stats.queue_dl += 1,
                TaskStatus::QueueUp => stats.queue_up += 1,
                TaskStatus::Clone => stats.clone += 1,
                TaskStatus::CheckUp => stats.check_up += 1,
                TaskStatus::Pause => stats.pause += 1,
                TaskStatus::SamVid => stats.sam_vid += 1,
                TaskStatus::Convert => stats.convert += 1,
                TaskStatus::FFmpeg => stats.ffmpeg += 1,
            }
        }
        stats
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::*;

    fn sample(
        id: u64,
        mid: i32,
        chat_id: i64,
        gid: &str,
        uid: i64,
        status: TaskStatus,
        speed: f64,
    ) -> TaskRecord {
        let mut t = TaskRecord::new(
            id,
            gid.into(),
            mid,
            chat_id,
            Some(uid),
            format!("item-{id}.mp4"),
            "rdlp",
            status,
            Arc::new(AtomicBool::new(false)),
        );
        t.total_bytes = Some(1000);
        t.processed_bytes = 500;
        t.speed_bps = speed;
        t
    }

    #[tokio::test]
    async fn registers_filters_overviews_and_cancels() {
        let mgr = TaskManager::new();
        mgr.register(sample(1, 1, 100, "g0001", 10, TaskStatus::Download, 100.0))
            .await;
        mgr.register(sample(2, 2, 100, "g0002", 20, TaskStatus::Upload, 50.0))
            .await;

        assert_eq!(mgr.len().await, 2);
        mgr.set_name(1, "resolved-file.zip".into()).await;
        assert_eq!(
            mgr.get_by_gid("g0001").await.unwrap().name,
            "resolved-file.zip"
        );
        assert_eq!(mgr.list_filtered(Some(10), "All").await.len(), 1);
        assert_eq!(mgr.list_filtered(None, "UP").await.len(), 1);

        let ov = mgr.overview().await;
        assert_eq!(ov.download, 1);
        assert_eq!(ov.upload, 1);
        assert_eq!(ov.dl_speed_bps, 100.0);
        assert_eq!(ov.up_speed_bps, 50.0);

        let cancelled = mgr.cancel_gid("g0001").await.unwrap();
        assert!(cancelled.is_cancelled());
        assert!(!mgr.get_by_gid("g0002").await.unwrap().is_cancelled());
        assert_eq!(mgr.cancel_all(None, "All").await, 2);
        assert!(mgr.get_by_gid("g0002").await.unwrap().is_cancelled());
    }

    #[tokio::test]
    async fn two_chats_with_same_message_id_do_not_collide() {
        let mgr = TaskManager::new();
        let (id_a, gid_a) = mgr.next_task_id();
        let (id_b, gid_b) = mgr.next_task_id();
        assert_ne!(id_a, id_b);
        assert_ne!(gid_a, gid_b);

        let chat_a = -1_001_111_111_111;
        let chat_b = -1_002_222_222_222;
        let shared_mid = 42;

        mgr.register(sample(
            id_a,
            shared_mid,
            chat_a,
            &gid_a,
            10,
            TaskStatus::Download,
            10.0,
        ))
        .await;
        mgr.register(sample(
            id_b,
            shared_mid,
            chat_b,
            &gid_b,
            20,
            TaskStatus::Download,
            20.0,
        ))
        .await;

        assert_eq!(mgr.len().await, 2);

        mgr.set_name(id_a, "chat-a.mkv".into()).await;
        mgr.set_name(id_b, "chat-b.mkv".into()).await;
        mgr.update_progress(id_a, 750, Some(1000), 15.0, Some(16.0))
            .await;

        let got_a = mgr.get_by_mid(chat_a, shared_mid).await.unwrap();
        let got_b = mgr.get_by_mid(chat_b, shared_mid).await.unwrap();
        assert_eq!(got_a.id, id_a);
        assert_eq!(got_a.gid, gid_a);
        assert_eq!(got_a.name, "chat-a.mkv");
        assert_eq!(got_a.processed_bytes, 750);
        assert_eq!(got_b.id, id_b);
        assert_eq!(got_b.gid, gid_b);
        assert_eq!(got_b.name, "chat-b.mkv");
        assert_eq!(got_b.processed_bytes, 500);
        assert!(
            mgr.get_by_mid(-1_003_333_333_333, shared_mid)
                .await
                .is_none()
        );

        mgr.cancel_gid(&gid_a).await.unwrap();
        assert!(mgr.get_by_id(id_a).await.unwrap().is_cancelled());
        assert!(!mgr.get_by_id(id_b).await.unwrap().is_cancelled());

        assert_eq!(mgr.remove(id_a).await.unwrap().gid, gid_a);
        assert_eq!(mgr.len().await, 1);
        assert_eq!(mgr.get_by_mid(chat_b, shared_mid).await.unwrap().id, id_b);
    }

    #[tokio::test]
    async fn cancel_all_for_shutdown_sets_flag_and_cancels_all() {
        let mgr = TaskManager::new();
        assert!(!mgr.is_shutting_down());
        mgr.register(sample(1, 10, -100, "g0001", 1, TaskStatus::Download, 10.0))
            .await;
        mgr.register(sample(2, 11, -200, "g0002", 2, TaskStatus::Upload, 20.0))
            .await;

        let cancelled = mgr.cancel_all_for_shutdown().await;
        assert!(mgr.is_shutting_down());
        assert_eq!(cancelled.len(), 2);
        assert!(mgr.get_by_id(1).await.unwrap().is_cancelled());
        assert!(mgr.get_by_id(2).await.unwrap().is_cancelled());
    }

    #[tokio::test]
    async fn counts_tasks_per_user_and_chat() {
        let mgr = TaskManager::new();
        mgr.register(sample(1, 10, -100, "g0001", 1, TaskStatus::Download, 10.0))
            .await;
        mgr.register(sample(2, 11, -100, "g0002", 1, TaskStatus::Upload, 10.0))
            .await;
        assert!(mgr.has_tasks_in_chat(-100).await);
        assert!(!mgr.has_tasks_in_chat(-200).await);
        assert_eq!(mgr.count_for_user(1).await, 2);
        assert_eq!(mgr.count_for_user(2).await, 0);
    }
}
