//! Central task registry, shared `/status` dashboard rendering, and cancellation helpers.

pub mod manager;
pub mod status_render;
pub mod task_state;

pub use manager::{OverviewStats, TaskManager};
pub use status_render::{
    STATUS_FILTER_BUTTONS, STATUS_LIMIT, StatusFooter, StatusPageView, format_bytes,
    format_empty_status, format_overview, format_progress_bar, render_status_page,
};
pub use task_state::{TaskRecord, TaskStatus};
