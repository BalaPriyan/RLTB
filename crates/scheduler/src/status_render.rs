//! Python-parity `/status` dashboard, pagination, and overview renderers.
//!
//! All text templates and progress-bar characters are loaded from
//! `resources/locales/en.json` via [`mltb_core::ui`].

use mltb_core::{escape_html, ui};
use mltb_macros::format_duration_compact;

use crate::manager::OverviewStats;
use crate::task_state::{TaskRecord, TaskStatus};

/// Default tasks per `/status` page matching Python's `Config.STATUS_LIMIT`.
pub const STATUS_LIMIT: usize = 4;

/// Size unit suffixes matching Python's `SIZE_UNITS`.
const SIZE_UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];

/// Filter button definitions matching Python's `STATUSES`.
pub const STATUS_FILTER_BUTTONS: [(&str, &str); 15] = [
    ("ALL", "All"),
    ("DL", "Download"),
    ("UP", "Upload"),
    ("QD", "QueueDl"),
    ("QU", "QueueUp"),
    ("AR", "Archive"),
    ("EX", "Extract"),
    ("SD", "Seed"),
    ("CL", "Clone"),
    ("CM", "Convert"),
    ("SP", "Split"),
    ("SV", "SamVid"),
    ("FF", "FFmpeg"),
    ("PA", "Pause"),
    ("CK", "CheckUp"),
];

/// Host resource values displayed in the `/status` footer matching Python.
#[derive(Debug, Clone, Copy, Default)]
pub struct StatusFooter<'a> {
    pub cpu: &'a str,
    pub free: &'a str,
    pub ram: &'a str,
}

impl StatusFooter<'_> {
    /// Default placeholder values when host telemetry is unavailable.
    #[must_use]
    pub const fn unavailable() -> Self {
        Self {
            cpu: "N/A",
            free: "N/A",
            ram: "N/A",
        }
    }
}

/// Rendered `/status` page text plus metadata for button construction.
#[derive(Debug, Clone)]
pub struct StatusPageView {
    pub text: String,
    pub page_no: usize,
    pub total_pages: usize,
    pub total_tasks: usize,
    pub visible_gids: Vec<(String, String)>,
    pub show_step_buttons: bool,
    pub show_filter_buttons: bool,
}

/// Format bytes into `0B`, `1.23KB`, `45.67MB`, etc.
#[must_use]
pub fn format_bytes(bytes: u64) -> String {
    if bytes == 0 {
        return "0B".into();
    }
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < SIZE_UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    format!("{val:.2}{}", SIZE_UNITS[idx])
}

/// 12-cell progress bar matching WZML-X's `get_progress_bar_string` (`●`, `◔..●`, `○`).
#[must_use]
pub fn format_progress_bar(pct: f64) -> String {
    let clamped = if pct.is_finite() {
        pct.clamp(0.0, 100.0)
    } else {
        0.0
    };
    let full = ((clamped / 8.0) as usize).min(12);
    let part_idx = (clamped % 8.0) as i32 - 1;
    let tpl = ui();
    let filled_ch = tpl.get("status.bar_filled");
    let empty_ch = tpl.get("status.bar_empty");
    let partials: Vec<&str> = tpl.get("status.bar_partials").split(',').collect();

    let mut bar = filled_ch.repeat(full);
    if full < 12 {
        if part_idx >= 0
            && let Some(p_ch) = partials.get(part_idx as usize)
        {
            bar.push_str(p_ch);
            bar.push_str(&empty_ch.repeat(11 - full));
        } else {
            bar.push_str(&empty_ch.repeat(12 - full));
        }
    }
    format!("[{bar}]")
}

/// Render Python's empty `/status` message with CPU/FREE/RAM/UPTIME footer.
#[must_use]
pub fn format_empty_status(
    uptime_secs: u64,
    status_cmd_suffix: &str,
    footer: StatusFooter<'_>,
) -> String {
    let uptime = format_duration_compact!(uptime_secs);
    ui().render(
        "status.empty",
        &[
            ("suffix", status_cmd_suffix),
            ("cpu", footer.cpu),
            ("free", footer.free),
            ("ram", footer.ram),
            ("uptime", &uptime),
        ],
    )
}

/// Wrap `page_no` (1-indexed) into `1..=pages` matching Python's wrapping semantics.
#[must_use]
pub fn wrap_page(page_no: isize, pages: usize) -> usize {
    if pages <= 1 {
        return 1;
    }
    let p = pages as isize;
    if page_no > p {
        ((page_no - 1) % p + 1) as usize
    } else if page_no < 1 {
        (p - (page_no.unsigned_abs() as isize % p)) as usize
    } else {
        page_no as usize
    }
}

/// Render a single `/status` page matching Python's `get_readable_message`.
#[must_use]
pub fn render_status_page(
    tasks: &[TaskRecord],
    page_no: isize,
    page_step: usize,
    status_filter: &str,
    status_limit: usize,
    uptime_secs: u64,
    footer: StatusFooter<'_>,
) -> Option<StatusPageView> {
    let tpl = ui();
    let limit = status_limit.max(1);
    let total_tasks = tasks.len();
    let total_pages = total_tasks.max(1).div_ceil(limit);
    let current_page = wrap_page(page_no, total_pages);
    let start = (current_page - 1) * limit;

    let mut text = String::new();
    let mut visible_gids = Vec::new();

    if total_tasks == 0 {
        if status_filter.eq_ignore_ascii_case("all") {
            return None;
        }
        let safe_filter = escape_html(status_filter);
        text.push_str(&tpl.render("status.empty_filtered", &[("filter", &safe_filter)]));
    } else {
        for (offset, task) in tasks.iter().skip(start).take(limit).enumerate() {
            let idx = start + offset + 1;
            let idx_str = idx.to_string();
            let pct = task.progress_pct();
            let pct_str = format!("{pct:.2}");
            let processed = format_bytes(task.processed_bytes);
            let total = task
                .total_bytes
                .map(format_bytes)
                .unwrap_or_else(|| "?".into());
            let speed = if task.speed_bps.is_finite() && task.speed_bps > 0.0 {
                format!("{}/s", format_bytes(task.speed_bps as u64))
            } else {
                "0B/s".into()
            };
            let eta = task
                .eta_secs
                .filter(|e| e.is_finite() && *e >= 0.0)
                .map(|e| format_duration_compact!(e.round() as u64))
                .unwrap_or_else(|| "-".into());
            let safe_name = escape_html(&task.name);

            text.push_str(&tpl.render(
                "status.item_header",
                &[
                    ("index", &idx_str),
                    ("status", task.status.as_label()),
                    ("name", &safe_name),
                ],
            ));
            if !matches!(task.status, TaskStatus::Seed | TaskStatus::QueueUp) {
                let bar = format_progress_bar(pct);
                let parts_line = if task.parts_total > 1 {
                    let cur_s = task.parts_current.to_string();
                    let tot_s = task.parts_total.to_string();
                    tpl.render(
                        "status.item_parts",
                        &[("current", &cur_s), ("total", &tot_s)],
                    )
                } else {
                    String::new()
                };
                text.push_str(&tpl.render(
                    "status.item_transfer",
                    &[
                        ("bar", &bar),
                        ("pct", &pct_str),
                        ("processed", &processed),
                        ("total", &total),
                        ("parts_line", &parts_line),
                        ("speed", &speed),
                        ("eta", &eta),
                    ],
                ));
            } else {
                text.push_str(&tpl.render("status.item_simple", &[("total", &total)]));
            }
            let engine_display = if task.status == TaskStatus::Download
                && let Some(peers) = task.peers_live
            {
                let seeders = task.seeders_live.unwrap_or(0);
                format!("{} ({seeders}S · {peers}P)", escape_html(task.tool))
            } else {
                escape_html(task.tool)
            };
            text.push_str(&tpl.render(
                "status.item_gid",
                &[("engine", &engine_display), ("gid", &task.gid)],
            ));
            visible_gids.push((task.gid.clone(), format!("{idx}. {}", task.status.code())));
        }
    }

    if total_tasks > limit {
        text.push_str(&tpl.render(
            "status.page_info",
            &[
                ("page", &current_page.to_string()),
                ("total_pages", &total_pages.to_string()),
                ("total_tasks", &total_tasks.to_string()),
                ("step", &page_step.to_string()),
            ],
        ));
    }

    let mut dl_bps = 0.0f64;
    let mut ul_bps = 0.0f64;
    for task in tasks {
        match task.status {
            TaskStatus::Download => dl_bps += task.speed_bps.max(0.0),
            TaskStatus::Upload | TaskStatus::Seed => ul_bps += task.speed_bps.max(0.0),
            _ => {}
        }
    }
    let dl_speed = format_bytes(dl_bps as u64);
    let ul_speed = format_bytes(ul_bps as u64);
    let tasks_str = total_tasks.to_string();
    let uptime = format_duration_compact!(uptime_secs);
    text.push_str(&tpl.render(
        "status.footer",
        &[
            ("tasks", &tasks_str),
            ("cpu", footer.cpu),
            ("free", footer.free),
            ("ram", footer.ram),
            ("uptime", &uptime),
            ("dl", &dl_speed),
            ("ul", &ul_speed),
        ],
    ));

    Some(StatusPageView {
        text,
        page_no: current_page,
        total_pages,
        total_tasks,
        visible_gids,
        show_step_buttons: total_tasks > 30,
        show_filter_buttons: !status_filter.eq_ignore_ascii_case("all") || total_tasks > 20,
    })
}

/// Render the overview screen matching Python's `status <sid> ov`.
#[must_use]
pub fn format_overview(stats: &OverviewStats) -> String {
    let dl = stats.download.to_string();
    let up = stats.upload.to_string();
    let sd = stats.seed.to_string();
    let ar = stats.archive.to_string();
    let ex = stats.extract.to_string();
    let sp = stats.split.to_string();
    let qd = stats.queue_dl.to_string();
    let qu = stats.queue_up.to_string();
    let cl = stats.clone.to_string();
    let ck = stats.check_up.to_string();
    let pa = stats.pause.to_string();
    let sv = stats.sam_vid.to_string();
    let cm = stats.convert.to_string();
    let ff = stats.ffmpeg.to_string();
    let dl_speed = format_bytes(stats.dl_speed_bps.max(0.0) as u64);
    let up_speed = format_bytes(stats.up_speed_bps.max(0.0) as u64);
    let seed_speed = format_bytes(stats.seed_speed_bps.max(0.0) as u64);

    ui().render(
        "status.overview",
        &[
            ("dl", &dl),
            ("up", &up),
            ("sd", &sd),
            ("ar", &ar),
            ("ex", &ex),
            ("sp", &sp),
            ("qd", &qd),
            ("qu", &qu),
            ("cl", &cl),
            ("ck", &ck),
            ("pa", &pa),
            ("sv", &sv),
            ("cm", &cm),
            ("ff", &ff),
            ("dl_speed", &dl_speed),
            ("up_speed", &up_speed),
            ("seed_speed", &seed_speed),
        ],
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::*;

    fn mk(i: i32) -> TaskRecord {
        let mut t = TaskRecord::new(
            i as u64,
            format!("g{i:04}"),
            i,
            100,
            Some(1),
            format!("video_{i}.mp4"),
            "Stream",
            TaskStatus::Download,
            Arc::new(AtomicBool::new(false)),
        );
        t.processed_bytes = 50;
        t.total_bytes = Some(100);
        t.speed_bps = 10.0;
        t.eta_secs = Some(5.0);
        t
    }

    #[test]
    fn wrap_page_wraps_both_directions() {
        assert_eq!(wrap_page(1, 3), 1);
        assert_eq!(wrap_page(4, 3), 1);
        assert_eq!(wrap_page(0, 3), 3);
        assert_eq!(wrap_page(-1, 3), 2);
    }

    #[test]
    fn renders_status_pages_and_empty_filter() {
        let footer = StatusFooter {
            cpu: "12.5%",
            free: "20.00GB",
            ram: "41.2%",
        };
        assert!(render_status_page(&[], 1, 1, "All", 4, 60, footer).is_none());
        let empty_filtered = render_status_page(&[], 1, 1, "Upload", 4, 60, footer).unwrap();
        assert!(
            empty_filtered
                .text
                .contains("<b>No Active Upload Tasks</b>")
        );

        let tasks: Vec<TaskRecord> = (1..=6).map(mk).collect();
        let page1 = render_status_page(&tasks, 1, 1, "All", 4, 125, footer).unwrap();
        assert_eq!(page1.total_pages, 2);
        assert_eq!(page1.visible_gids.len(), 4);
        assert!(
            page1
                .text
                .contains("<b>Page:</b> 1/2 · <b>Tasks:</b> 6 · <b>Step:</b> 1")
        );
        assert!(
            page1
                .text
                .contains("<b>CPU:</b> 12.5% · <b>FREE:</b> 20.00GB")
        );
        assert!(page1.text.contains("<b>RAM:</b> 41.2% · <b>UP:</b> 2m5s"));
        assert!(page1.text.contains("<b>Mode:</b> Stream · <b>ID:</b>"));
        assert!(!page1.text.contains("<b>DL:</b>"));
        assert!(!page1.text.contains("<b>UL:</b>"));
    }

    #[test]
    fn renders_parts_line_only_for_multi_part_tasks() {
        let footer = StatusFooter {
            cpu: "10%",
            free: "10.00GB",
            ram: "20%",
        };
        let mut single = mk(1);
        single.parts_current = 1;
        single.parts_total = 1;
        let single_page = render_status_page(&[single], 1, 1, "All", 4, 10, footer).unwrap();
        assert!(!single_page.text.contains("<b>Parts:</b>"));

        let mut multi = mk(2);
        multi.parts_current = 2;
        multi.parts_total = 4;
        let multi_page = render_status_page(&[multi], 1, 1, "All", 4, 10, footer).unwrap();
        assert!(
            multi_page
                .text
                .contains("<b>Done:</b> 50.00B / 100.00B\n<b>Parts:</b> 2/4\n<b>Speed:</b>")
        );
    }

    #[test]
    fn progress_bar_matches_wzml_circles() {
        assert_eq!(format_progress_bar(0.0), "[○○○○○○○○○○○○]");
        assert_eq!(format_progress_bar(50.0), "[●●●●●●◓○○○○○]");
        assert_eq!(format_progress_bar(100.0), "[●●●●●●●●●●●●]");
    }

    #[test]
    fn escapes_html_in_status_filter_label() {
        let footer = StatusFooter::unavailable();
        let page = render_status_page(&[], 1, 1, "<b>XSS</b>", 4, 10, footer).unwrap();
        assert!(!page.text.contains("<b>XSS</b>"));
        assert!(page.text.contains("&lt;b&gt;XSS&lt;/b&gt;"));
    }

    #[test]
    fn renders_peer_counts_only_for_active_swarm_downloads() {
        let footer = StatusFooter::unavailable();
        let mut t = mk(1);
        t.tool = "Swarm";
        t.peers_live = Some(42);
        t.seeders_live = Some(15);
        let dl_page = render_status_page(&[t.clone()], 1, 1, "All", 4, 10, footer).unwrap();
        assert!(dl_page.text.contains("<b>Mode:</b> Swarm (15S · 42P)"));

        t.status = TaskStatus::Upload;
        let up_page = render_status_page(&[t], 1, 1, "All", 4, 10, footer).unwrap();
        assert!(!up_page.text.contains("15S · 42P"));
    }
}
