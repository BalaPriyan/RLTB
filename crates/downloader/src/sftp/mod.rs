//! Pure-Rust SSH / SFTP download backend powered by `russh` + `russh-sftp`.

pub mod client;
pub mod url;

pub use client::{SftpDownloadResult, SftpProgress, download_sftp, download_sftp_checked};
pub use url::{SftpTarget, parse_sftp_url};
