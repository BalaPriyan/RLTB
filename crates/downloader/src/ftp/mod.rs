//! Async FTP / FTPS download backend powered by `suppaftp` (`tokio-rustls-ring`).

pub mod client;
pub mod url;

pub use client::{FtpDownloadResult, FtpProgress, download_ftp, download_ftp_checked};
pub use url::{FtpTarget, parse_ftp_url};
