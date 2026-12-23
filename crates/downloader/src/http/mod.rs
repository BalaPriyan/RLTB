//! Native Rust HTTPS/HTTP download engine (`rust-http`) replacing `aria2`
//! for direct HTTP/HTTPS downloads (optimized for 10-12+ concurrent 10-30 GB+ files).

pub mod checkpoint;
pub mod config;
pub mod engine;
pub mod filename;
pub mod probe;
pub mod retry;
pub mod ssrf;

pub use checkpoint::{CheckpointMeta, Segment, checkpoint_path, plan_segments, staging_path};
pub use config::{
    DEFAULT_CONNECTIONS, DEFAULT_GLOBAL_MAX_CONNECTIONS, DEFAULT_MAX_RETRIES,
    DEFAULT_MULTIPART_THRESHOLD, HttpDownloadConfig,
};
pub use engine::{DownloadMode, HttpDownloadResult, HttpDownloader, HttpProgress};
pub use filename::{filename_from_url, parse_content_disposition, sanitize_filename};
pub use probe::{ProbeResult, parse_content_range_total, probe_url};
pub use retry::{backoff_delay, is_retryable_status, parse_retry_after_secs};
pub use ssrf::{SsrfDnsResolver, ssrf_redirect_policy};
