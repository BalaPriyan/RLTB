//! Shared `/status` dashboard, auto-refresh loop, and `/cancel` / `/cancelall` UI
//! matching Python's `bot/modules/status.py`, `cancel_task.py`, and `message_utils.py`.
//!
//! All text, toasts, and button labels are loaded from `resources/locales/en.json`
//! via [`mltb_core::ui`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_client::update::CallbackQuery;
use mltb_core::{escape_html, ui};
use mltb_scheduler::{
    STATUS_FILTER_BUTTONS, StatusFooter, TaskManager, format_bytes, format_empty_status,
    format_overview, render_status_page,
};
use mltb_security::{AccessPolicy, redact_error};
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message, retry_on_flood_wait};
use mltb_telemetry::SystemStats;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tracing::warn;

use crate::help_ui;

/// Minimum delay between non-forced status edits (lowered from 3s to 2s for snappier updates).
const MIN_EDIT_INTERVAL: Duration = Duration::from_secs(2);

/// Delay before auto-deleting empty status & cancel confirmations matching Python (60s).
const AUTO_DELETE_DELAY: Duration = Duration::from_secs(60);

struct StatusEntry {
    message: GrMessage,
    last_edit: Instant,
    last_text: String,
    page_no: isize,
    page_step: usize,
    status_filter: String,
    is_user: bool,
    overview_mode: bool,
    generation: u64,
    loop_handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for StatusEntry {
    fn drop(&mut self) {
        if let Some(h) = self.loop_handle.take() {
            h.abort();
        }
    }
}

/// Return whether `actor_id` may control (cancel or force-start) a task owned by `task_user_id`.
///
/// Owners and sudo users may control any task; otherwise only the exact user who added it may
/// (`Some(uid)` matching `Some(uid)` with non-zero ID). Unknown senders never match unknown tasks.
pub(crate) fn can_control_task(
    task_user_id: Option<i64>,
    actor_id: Option<i64>,
    access: &AccessPolicy,
) -> bool {
    access.can_admin(actor_id)
        || matches!((task_user_id, actor_id), (Some(owner), Some(actor)) if owner == actor && actor != 0)
}

/// Check whether `clicker` in `chat_id` is allowed to manipulate the status entry for `sid`.
fn can_control_status(
    sid: i64,
    is_user: bool,
    chat_id: i64,
    clicker: Option<i64>,
    access: &AccessPolicy,
) -> bool {
    if access.can_admin(clicker) {
        return true;
    }
    if is_user {
        clicker == Some(sid)
    } else {
        chat_id == sid
    }
}

/// Manages per-chat (and `/status me` per-user) shared status messages.
pub struct StatusUi {
    pub tasks: Arc<TaskManager>,
    entries: Mutex<HashMap<i64, StatusEntry>>,
    next_gen: AtomicU64,
    started_at: Instant,
    status_update_interval_secs: AtomicU64,
    status_limit: AtomicUsize,
    secrets: Arc<[String]>,
}

impl StatusUi {
    /// Create a new status UI controller bound to `tasks`.
    pub fn new(
        tasks: Arc<TaskManager>,
        started_at: Instant,
        status_update_interval: Duration,
        status_limit: usize,
        secrets: Arc<[String]>,
    ) -> Self {
        Self {
            tasks,
            entries: Mutex::new(HashMap::new()),
            next_gen: AtomicU64::new(1),
            started_at,
            status_update_interval_secs: AtomicU64::new(status_update_interval.as_secs().max(1)),
            status_limit: AtomicUsize::new(status_limit.max(1)),
            secrets,
        }
    }

    /// Update `/status` refresh interval live from `/bsetting`.
    pub fn set_refresh_interval(&self, secs: u64) {
        self.status_update_interval_secs
            .store(secs.clamp(1, 60), Ordering::Relaxed);
    }

    /// Update `/status` page size live from `/bsetting`.
    pub fn set_status_limit(&self, limit: usize) {
        self.status_limit
            .store(limit.clamp(1, 20), Ordering::Relaxed);
    }

    /// Current `/status` page size.
    #[must_use]
    pub fn status_limit(&self) -> usize {
        self.status_limit.load(Ordering::Relaxed)
    }

    /// Current `/status` refresh interval.
    #[must_use]
    pub fn refresh_interval(&self) -> Duration {
        Duration::from_secs(self.status_update_interval_secs.load(Ordering::Relaxed))
    }

    /// Return elapsed bot uptime in whole seconds.
    #[must_use]
    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    async fn collect_footer() -> (String, String, String) {
        let na = ui().get("stats.unavailable");
        let q = SystemStats::quick_status().await;
        let cpu = q
            .cpu_pct
            .map(|p| format!("{p:.1}%"))
            .unwrap_or_else(|| na.to_owned());
        let free = q
            .disk_free
            .map(format_bytes)
            .unwrap_or_else(|| na.to_owned());
        let ram = q
            .ram_pct
            .map(|p| format!("{p:.1}%"))
            .unwrap_or_else(|| na.to_owned());
        (cpu, free, ram)
    }

    fn build_status_markup(
        sid: i64,
        is_user: bool,
        view: &mltb_scheduler::StatusPageView,
        current_filter: &str,
        status_limit: usize,
    ) -> ReplyMarkup {
        let tpl = ui();
        let mut bm = ButtonMaker::new();
        if !is_user {
            bm.data_button(
                tpl.get("buttons.status_overview"),
                format!("st:{sid}:ov"),
                ButtonPosition::Header,
            );
        }
        if view.total_tasks > status_limit {
            bm.data_button(
                tpl.get("buttons.status_prev"),
                format!("st:{sid}:pre"),
                ButtonPosition::Header,
            );
            bm.data_button(
                tpl.get("buttons.status_next"),
                format!("st:{sid}:nex"),
                ButtonPosition::Header,
            );
        }
        bm.data_button(
            tpl.get("buttons.status_refresh"),
            format!("st:{sid}:ref"),
            ButtonPosition::Header,
        );

        let cancel_prefix = tpl.get("buttons.status_cancel_prefix");
        let force_prefix = tpl.get("buttons.status_force_prefix");
        for (gid, label) in &view.visible_gids {
            bm.data_button(
                format!("{cancel_prefix}{label}"),
                format!("cn:cf:{gid}"),
                ButtonPosition::Body,
            );
            if label.ends_with("QD") || label.ends_with("QU") {
                bm.data_button(
                    format!("{force_prefix}{label}"),
                    format!("fs:run:{gid}"),
                    ButtonPosition::Body,
                );
            }
        }

        if view.show_step_buttons {
            for step in [1, 2, 4, 6, 8, 10, 15] {
                bm.data_button(
                    step.to_string(),
                    format!("st:{sid}:ps:{step}"),
                    ButtonPosition::Footer,
                );
            }
        }
        if view.show_filter_buttons {
            for (code, value) in STATUS_FILTER_BUTTONS {
                if !value.eq_ignore_ascii_case(current_filter) {
                    bm.data_button(code, format!("st:{sid}:st:{code}"), ButtonPosition::Footer);
                }
            }
        }
        bm.build_menu(2, 8, 8)
    }

    fn build_overview_markup(sid: i64) -> ReplyMarkup {
        let mut bm = ButtonMaker::new();
        bm.data_button(
            ui().get("buttons.back"),
            format!("st:{sid}:ref"),
            ButtonPosition::Footer,
        );
        bm.build_menu(1, 8, 8)
    }

    fn spawn_auto_delete(cmd_msg: Option<GrMessage>, bot_msg: GrMessage) {
        tokio::spawn(async move {
            sleep(AUTO_DELETE_DELAY).await;
            if let Some(m) = cmd_msg {
                let _ = m.delete().await;
            }
            let _ = bot_msg.delete().await;
        });
    }

    /// Handle `/status` (or `/status me` / `/status <user_id>`).
    pub async fn handle_status_cmd(
        self: Arc<Self>,
        message: GrMessage,
        args: &str,
        cmd_suffix: &str,
    ) {
        if self.tasks.is_empty().await {
            let (cpu, free, ram) = Self::collect_footer().await;
            let text = format_empty_status(
                self.started_at.elapsed().as_secs(),
                cmd_suffix,
                StatusFooter {
                    cpu: &cpu,
                    free: &free,
                    ram: &ram,
                },
            );
            if let Ok(reply) = message.reply(html_message(&text)).await {
                Self::spawn_auto_delete(Some(message), reply);
            }
            return;
        }

        let trimmed = args.trim();
        let (sid, is_user) = if trimmed.eq_ignore_ascii_case("me") {
            let uid = message
                .sender_id()
                .and_then(|id| id.bot_api_dialog_id())
                .unwrap_or(0);
            (uid, true)
        } else if let Ok(uid) = trimmed.parse::<i64>() {
            (uid, true)
        } else {
            (message.peer_id().bot_api_dialog_id().unwrap_or(0), false)
        };

        self.send_or_replace_status(sid, is_user, &message).await;
        let _ = message.delete().await;
    }

    /// Send or relocate the shared status message for `sid` (used when a task starts).
    pub async fn send_or_replace_status(
        self: &Arc<Self>,
        sid: i64,
        is_user: bool,
        anchor: &GrMessage,
    ) {
        let user_filter = is_user.then_some(sid);
        let tasks = self.tasks.list_filtered(user_filter, "All").await;
        let (cpu, free, ram) = Self::collect_footer().await;
        let Some(view) = render_status_page(
            &tasks,
            1,
            1,
            "All",
            self.status_limit(),
            self.started_at.elapsed().as_secs(),
            StatusFooter {
                cpu: &cpu,
                free: &free,
                ram: &ram,
            },
        ) else {
            return;
        };

        let text = view.text.clone();
        let limit = self.status_limit();
        let Ok(sent) = retry_on_flood_wait(2, || {
            let input = html_message(&text)
                .reply_markup(Self::build_status_markup(sid, is_user, &view, "All", limit));
            anchor.reply(input)
        })
        .await
        else {
            warn!(sid, "failed to send status message");
            return;
        };

        let generation = self.next_gen.fetch_add(1, Ordering::Relaxed);
        let ui_ref = Arc::clone(self);
        let loop_handle = tokio::spawn(async move {
            ui_ref.refresh_loop(sid, generation).await;
        });

        let old_msg = {
            let mut map = self.entries.lock().await;
            let prev = map.insert(
                sid,
                StatusEntry {
                    message: sent,
                    last_edit: Instant::now(),
                    last_text: view.text,
                    page_no: 1,
                    page_step: 1,
                    status_filter: "All".to_owned(),
                    is_user,
                    overview_mode: false,
                    generation,
                    loop_handle: Some(loop_handle),
                },
            );
            prev.map(|mut e| {
                if let Some(h) = e.loop_handle.take() {
                    h.abort();
                }
                e.message.clone()
            })
        };

        if let Some(old) = old_msg {
            let _ = old.delete().await;
        }
    }

    async fn refresh_loop(self: Arc<Self>, sid: i64, generation: u64) {
        loop {
            sleep(self.refresh_interval()).await;
            let active = self
                .entries
                .lock()
                .await
                .get(&sid)
                .is_some_and(|e| e.generation == generation);
            if !active {
                break;
            }
            self.update_status(sid, false).await;
        }
    }

    /// Refresh the shared status message for `sid` (honoring 2s throttle unless `force = true`).
    pub async fn update_status(&self, sid: i64, force: bool) {
        let (is_user, page_no, page_step, status_filter, overview_mode, last_edit, last_text, msg) = {
            let map = self.entries.lock().await;
            let Some(entry) = map.get(&sid) else {
                return;
            };
            (
                entry.is_user,
                entry.page_no,
                entry.page_step,
                entry.status_filter.clone(),
                entry.overview_mode,
                entry.last_edit,
                entry.last_text.clone(),
                entry.message.clone(),
            )
        };

        if !force && last_edit.elapsed() < MIN_EDIT_INTERVAL {
            return;
        }

        let (text, markup, new_page) = if overview_mode {
            let stats = self.tasks.overview().await;
            (
                format_overview(&stats),
                Self::build_overview_markup(sid),
                page_no,
            )
        } else {
            let user_filter = is_user.then_some(sid);
            let tasks = self.tasks.list_filtered(user_filter, &status_filter).await;
            let (cpu, free, ram) = Self::collect_footer().await;
            let Some(view) = render_status_page(
                &tasks,
                page_no,
                page_step,
                &status_filter,
                self.status_limit(),
                self.started_at.elapsed().as_secs(),
                StatusFooter {
                    cpu: &cpu,
                    free: &free,
                    ram: &ram,
                },
            ) else {
                if let Some(removed) = self.entries.lock().await.remove(&sid) {
                    let _ = removed.message.delete().await;
                }
                return;
            };
            let markup =
                Self::build_status_markup(sid, is_user, &view, &status_filter, self.status_limit());
            (view.text, markup, view.page_no as isize)
        };

        if text == last_text && !force {
            return;
        }

        if let Err(err) = msg.edit(html_message(&text).reply_markup(markup)).await {
            let msg_str = redact_error(&err, &self.secrets);
            if msg_str.contains("MESSAGE_ID_INVALID") || msg_str.contains("MESSAGE_DELETE") {
                self.entries.lock().await.remove(&sid);
            } else if !msg_str.contains("MESSAGE_NOT_MODIFIED") {
                warn!(sid, error = %msg_str, "failed to update status message");
            }
            return;
        }

        if let Some(entry) = self.entries.lock().await.get_mut(&sid) {
            entry.last_edit = Instant::now();
            entry.last_text = text;
            entry.page_no = new_page;
        }
    }

    /// Delete status entry for `sid` if no active tasks remain for that scope (chat or user).
    pub async fn cleanup_if_empty(&self, sid: i64) {
        let is_user = {
            let map = self.entries.lock().await;
            let Some(entry) = map.get(&sid) else {
                return;
            };
            entry.is_user
        };
        let empty = if is_user {
            self.tasks.list_filtered(Some(sid), "All").await.is_empty()
        } else {
            !self.tasks.has_tasks_in_chat(sid).await
        };
        if empty && let Some(removed) = self.entries.lock().await.remove(&sid) {
            let _ = removed.message.delete().await;
        }
    }

    /// Handle `st:<sid>:<op>[:<arg>]` callback queries.
    pub async fn handle_status_callback(
        &self,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let Some(sid) = parts.get(1).and_then(|s| s.parse::<i64>().ok()) else {
            let _ = query.answer().send().await;
            return;
        };
        let clicker = query.sender_id().bot_api_dialog_id();
        let chat_id = query.peer_id().bot_api_dialog_id().unwrap_or(0);
        let op = parts.get(2).copied().unwrap_or("");
        let arg = parts.get(3).copied().unwrap_or("");

        let allowed = {
            let mut map = self.entries.lock().await;
            if let Some(entry) = map.get_mut(&sid) {
                if !can_control_status(sid, entry.is_user, chat_id, clicker, access) {
                    false
                } else {
                    match op {
                        "ref" => entry.overview_mode = false,
                        "nex" => {
                            entry.overview_mode = false;
                            entry.page_no += entry.page_step as isize;
                        }
                        "pre" => {
                            entry.overview_mode = false;
                            entry.page_no -= entry.page_step as isize;
                        }
                        "ps" => {
                            if let Ok(step) = arg.parse::<usize>() {
                                entry.page_step = step.max(1);
                            }
                        }
                        "st" => {
                            let valid_filter = if arg == "ALL" {
                                Some("All")
                            } else {
                                STATUS_FILTER_BUTTONS
                                    .iter()
                                    .find(|(code, _)| *code == arg)
                                    .map(|(code, _)| *code)
                            };
                            if let Some(f) = valid_filter {
                                entry.overview_mode = false;
                                entry.page_no = 1;
                                entry.status_filter = f.to_owned();
                            }
                        }
                        "ov" => entry.overview_mode = true,
                        _ => {}
                    }
                    true
                }
            } else {
                true
            }
        };
        if !allowed {
            let _ = query
                .answer()
                .alert(ui().get("common.not_yours"))
                .send()
                .await;
            return;
        }
        let _ = query.answer().send().await;
        self.update_status(sid, true).await;
    }

    /// Handle `/cancel <GID>` (alias `/c`) or reply `/cancel` matching Python `cancel_task.py`.
    pub async fn handle_cancel_cmd(
        &self,
        message: &GrMessage,
        args: &str,
        access: &AccessPolicy,
        cmd_suffix: &str,
    ) {
        let tpl = ui();
        let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        let gid = args.trim();

        let task = if !gid.is_empty() {
            match self.tasks.get_by_gid(gid).await {
                Some(t) => t,
                None => {
                    let safe_gid = escape_html(gid);
                    let text = tpl.render("cancel.not_found", &[("gid", &safe_gid)]);
                    let _ = message.reply(html_message(&text)).await;
                    return;
                }
            }
        } else if let Some(reply_id) = message.reply_to_message_id() {
            let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
            match self.tasks.get_by_mid(chat_id, reply_id).await {
                Some(t) => t,
                None => {
                    let _ = message
                        .reply(html_message(tpl.get("cancel.not_active")))
                        .await;
                    return;
                }
            }
        } else {
            help_ui::send_command_help(message, "cancel", cmd_suffix).await;
            return;
        };

        if !can_control_task(task.user_id, user_id, access) {
            let _ = message
                .reply(html_message(tpl.get("cancel.not_for_you")))
                .await;
            return;
        }
        task.cancel();
        tracing::info!(id = task.id, gid = %task.gid, mid = task.mid, name = %task.name, "task cancellation requested");
        let safe_name = escape_html(&task.name);
        let text = tpl.render("cancel.cancelling", &[("name", &safe_name)]);
        let _ = message.reply(html_message(&text)).await;
    }

    /// Handle `/forcestart [fd|fu] [gid]` (alias `/fs`) matching Python `force_start.py`.
    pub async fn handle_forcestart_cmd(
        &self,
        message: &GrMessage,
        args: &str,
        access: &AccessPolicy,
        cmd_suffix: &str,
    ) {
        let tpl = ui();
        let user_id = message.sender_id().and_then(|id| id.bot_api_dialog_id());
        let tokens: Vec<&str> = args.split_whitespace().collect();
        let (mode, gid_opt) = match tokens.as_slice() {
            [] => ("", None),
            ["fd"] => ("fd", None),
            ["fu"] => ("fu", None),
            ["fd", g, ..] => ("fd", Some(*g)),
            ["fu", g, ..] => ("fu", Some(*g)),
            [g, ..] => ("", Some(*g)),
        };

        let task = if let Some(gid) = gid_opt {
            match self.tasks.get_by_gid(gid).await {
                Some(t) => t,
                None => {
                    let safe_gid = escape_html(gid);
                    let text = tpl.render("cancel.not_found", &[("gid", &safe_gid)]);
                    let _ = message.reply(html_message(&text)).await;
                    return;
                }
            }
        } else if let Some(reply_id) = message.reply_to_message_id() {
            let chat_id = message.peer_id().bot_api_dialog_id().unwrap_or(0);
            match self.tasks.get_by_mid(chat_id, reply_id).await {
                Some(t) => t,
                None => {
                    let _ = message
                        .reply(html_message(tpl.get("cancel.not_active")))
                        .await;
                    return;
                }
            }
        } else {
            help_ui::send_command_help(message, "forcestart", cmd_suffix).await;
            return;
        };

        if !can_control_task(task.user_id, user_id, access) {
            let _ = message
                .reply(html_message(tpl.get("cancel.not_for_you")))
                .await;
            return;
        }

        let key = match self.tasks.force_start_gid(&task.gid, mode).await {
            Some(_) => match mode {
                "fd" => "force.started_dl",
                "fu" => "force.started_up",
                _ => "force.started_both",
            },
            None => "cancel.not_active",
        };
        let safe_name = escape_html(&task.name);
        let text = tpl.render(key, &[("name", &safe_name)]);
        let _ = message.reply(html_message(&text)).await;
    }

    /// Handle `fs:run:<gid>` callback from `/status` queued-task buttons.
    pub async fn handle_force_callback(
        &self,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let tpl = ui();
        let gid = parts.get(2).copied().unwrap_or("");
        let clicker = query.sender_id().bot_api_dialog_id();
        let Some(task) = self.tasks.get_by_gid(gid).await else {
            let _ = query
                .answer()
                .alert(tpl.get("cancel.toast_already_done"))
                .send()
                .await;
            return;
        };
        if !can_control_task(task.user_id, clicker, access) {
            let _ = query
                .answer()
                .alert(tpl.get("common.not_yours"))
                .send()
                .await;
            return;
        }
        let _ = self.tasks.force_start_gid(gid, "").await;
        let _ = query
            .answer()
            .text(tpl.get("force.toast_started"))
            .send()
            .await;
    }

    /// Handle `/cancelall` matching Python `cancel_all_buttons`.
    pub async fn handle_cancel_all_cmd(&self, message: GrMessage, access: &AccessPolicy) {
        let tpl = ui();
        if self.tasks.is_empty().await {
            let _ = message
                .reply(html_message(tpl.get("cancel.no_active_tasks")))
                .await;
            return;
        }
        let Some(user_id) = message
            .sender_id()
            .and_then(|id| id.bot_api_dialog_id())
            .filter(|&uid| uid != 0)
        else {
            let _ = message
                .reply(html_message(tpl.get("cancel.not_for_you")))
                .await;
            return;
        };
        let is_admin = access.can_admin(Some(user_id));
        let markup = Self::build_cancel_all_markup(is_admin, user_id);
        if let Ok(reply) = message
            .reply(html_message(tpl.get("cancel.choose_tasks")).reply_markup(markup))
            .await
        {
            Self::spawn_auto_delete(Some(message), reply);
        }
    }

    fn build_cancel_all_markup(is_owner: bool, scope_uid: i64) -> ReplyMarkup {
        let tpl = ui();
        let mut bm = ButtonMaker::new();
        for (code, label_key) in [
            ("DL", "cancel.label_downloading"),
            ("UP", "cancel.label_uploading"),
            ("QD", "cancel.label_queued_dl"),
            ("QU", "cancel.label_queued_up"),
            ("ALL", "cancel.label_all"),
        ] {
            bm.data_button(
                tpl.get(label_key),
                format!("ca:ms:{code}:{scope_uid}"),
                ButtonPosition::Body,
            );
        }
        if is_owner {
            if scope_uid != 0 {
                bm.data_button(
                    tpl.get("buttons.all_added_tasks"),
                    "ca:bt:0:0",
                    ButtonPosition::Footer,
                );
            } else {
                bm.data_button(
                    tpl.get("buttons.my_tasks"),
                    "ca:me:0:0",
                    ButtonPosition::Footer,
                );
            }
        }
        bm.data_button(
            tpl.get("buttons.close"),
            format!("ca:cl:0:{scope_uid}"),
            ButtonPosition::Footer,
        );
        bm.build_menu(2, 8, 8)
    }

    /// Handle `cn:*` (cancel confirmation) and `ca:*` (cancelall) callbacks.
    pub async fn handle_cancel_callback(
        &self,
        _client: &Client,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let tpl = ui();
        let prefix = parts.first().copied().unwrap_or("");
        let clicker = query.sender_id().bot_api_dialog_id();
        let is_owner = access.can_admin(clicker);

        if prefix == "cn" {
            let op = parts.get(1).copied().unwrap_or("");
            if op == "no" {
                let allowed = match parts.get(2).copied().filter(|g| !g.is_empty()) {
                    Some(gid) => match self.tasks.get_by_gid(gid).await {
                        Some(task) => can_control_task(task.user_id, clicker, access),
                        None => true,
                    },
                    None => is_owner,
                };
                if !allowed {
                    let _ = query
                        .answer()
                        .alert(tpl.get("common.not_yours"))
                        .send()
                        .await;
                    return;
                }
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
                return;
            }
            let gid = parts.get(2).copied().unwrap_or("");
            let Some(task) = self.tasks.get_by_gid(gid).await else {
                let _ = query
                    .answer()
                    .alert(tpl.get("cancel.toast_already_done"))
                    .send()
                    .await;
                return;
            };
            if !can_control_task(task.user_id, clicker, access) {
                let _ = query
                    .answer()
                    .alert(tpl.get("common.not_yours"))
                    .send()
                    .await;
                return;
            }
            if op == "cf" {
                let _ = query.answer().send().await;
                let mut bm = ButtonMaker::new();
                bm.data_button(
                    tpl.get("buttons.yes"),
                    format!("cn:ok:{gid}"),
                    ButtonPosition::Body,
                );
                bm.data_button(
                    tpl.get("buttons.no"),
                    format!("cn:no:{gid}"),
                    ButtonPosition::Body,
                );
                if let Ok(msg) = query.load_message().await
                    && let Ok(confirm) = msg
                        .reply(
                            html_message(tpl.get("cancel.confirm_single"))
                                .reply_markup(bm.build_menu(2, 8, 8)),
                        )
                        .await
                {
                    Self::spawn_auto_delete(None, confirm);
                }
            } else if op == "ok" {
                task.cancel();
                let _ = query
                    .answer()
                    .text(tpl.get("cancel.toast_cancelling"))
                    .send()
                    .await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            return;
        }

        if prefix == "ca" {
            let op = parts.get(1).copied().unwrap_or("");
            let arg = parts.get(2).copied().unwrap_or("ALL");
            let uid = parts
                .get(3)
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            if !is_owner && (uid == 0 || clicker != Some(uid) || matches!(op, "bt" | "me")) {
                let _ = query
                    .answer()
                    .alert(tpl.get("common.not_yours"))
                    .send()
                    .await;
                return;
            }
            let _ = query.answer().send().await;
            let Ok(msg) = query.load_message().await else {
                return;
            };
            match op {
                "cl" => {
                    let _ = msg.delete().await;
                }
                "bt" => {
                    let _ = msg
                        .edit(
                            html_message(tpl.get("cancel.choose_tasks"))
                                .reply_markup(Self::build_cancel_all_markup(is_owner, 0)),
                        )
                        .await;
                }
                "me" => {
                    let me = clicker.unwrap_or(0);
                    let _ = msg
                        .edit(
                            html_message(tpl.get("cancel.choose_tasks"))
                                .reply_markup(Self::build_cancel_all_markup(is_owner, me)),
                        )
                        .await;
                }
                "ms" => {
                    if !matches!(arg, "DL" | "UP" | "QD" | "QU" | "ALL") {
                        return;
                    }
                    let mut bm = ButtonMaker::new();
                    bm.data_button(
                        tpl.get("buttons.yes_bang"),
                        format!("ca:ok:{arg}:{uid}"),
                        ButtonPosition::Body,
                    );
                    bm.data_button(
                        tpl.get("buttons.back"),
                        format!("ca:bk:0:{uid}"),
                        ButtonPosition::Body,
                    );
                    bm.data_button(
                        tpl.get("buttons.close"),
                        format!("ca:cl:0:{uid}"),
                        ButtonPosition::Footer,
                    );
                    let confirm_text = tpl.render("cancel.confirm_all", &[("filter", arg)]);
                    let _ = msg
                        .edit(html_message(&confirm_text).reply_markup(bm.build_menu(2, 8, 8)))
                        .await;
                }
                "bk" => {
                    let _ = msg
                        .edit(
                            html_message(tpl.get("cancel.choose_tasks"))
                                .reply_markup(Self::build_cancel_all_markup(is_owner, uid)),
                        )
                        .await;
                }
                "ok" => {
                    if !matches!(arg, "DL" | "UP" | "QD" | "QU" | "ALL") {
                        return;
                    }
                    let filter_user = (uid != 0).then_some(uid);
                    let count = self.tasks.cancel_all(filter_user, arg).await;
                    let count_str = count.to_string();
                    let text = tpl.render("cancel.cancelled_count", &[("count", &count_str)]);
                    let _ = msg.edit(html_message(&text)).await;
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn can_control_task_allows_creator_owner_sudo_only() {
        let access = AccessPolicy {
            owner_id: 99,
            sudo_users: [88].into_iter().collect(),
            authorized_chats: [-1001, 10, 20].into_iter().collect(),
            allow_open_mode: false,
        };

        // Creator can cancel their own task; other authorized users cannot.
        assert!(can_control_task(Some(10), Some(10), &access));
        assert!(!can_control_task(Some(10), Some(20), &access));
        assert!(!can_control_task(Some(10), None, &access));

        // Owner and sudo can cancel anyone's task (including unknown-owner tasks).
        assert!(can_control_task(Some(10), Some(99), &access));
        assert!(can_control_task(Some(10), Some(88), &access));
        assert!(can_control_task(None, Some(99), &access));
        assert!(can_control_task(None, Some(88), &access));

        // Anonymous senders must never match unknown-owner or zero-id tasks.
        assert!(!can_control_task(None, None, &access));
        assert!(!can_control_task(Some(0), Some(0), &access));
    }

    #[test]
    fn can_control_status_enforces_scope() {
        let access = AccessPolicy {
            owner_id: 99,
            ..AccessPolicy::default()
        };
        // Chat status: same chat allowed, other chat rejected, admin allowed.
        assert!(can_control_status(-1001, false, -1001, Some(10), &access));
        assert!(!can_control_status(-1001, false, -1002, Some(10), &access));
        assert!(can_control_status(-1001, false, -1002, Some(99), &access));

        // User status: same user allowed, other user rejected, admin allowed.
        assert!(can_control_status(42, true, -1001, Some(42), &access));
        assert!(!can_control_status(42, true, -1001, Some(43), &access));
        assert!(can_control_status(42, true, -1001, Some(99), &access));
    }
}
