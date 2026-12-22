//! Structured logging and host telemetry for `mltb-rust`.

pub mod logging;
pub mod system;

pub use logging::init_logging;
pub use system::{QuickStatus, SystemStats};
