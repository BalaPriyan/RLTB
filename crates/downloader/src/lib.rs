//! Media downloaders organized one subfolder per backend.
//!
//! Current backends:
//! - [`direct_links`] — Pure-Rust share-link resolvers (Pixeldrain, GitHub blob, Dropbox, GDrive, MediaFire)
//! - [`http`] — Native Rust HTTPS/HTTP streaming & multipart Range download engine
//! - [`torrent`] — Native Rust BitTorrent / magnet / `.torrent` engine (`librqbit`)
//! - [`ftp`] — Async FTP / FTPS client (`suppaftp` + `tokio-rustls-ring`)
//! - [`sftp`] — Pure-Rust SSH/SFTP client (`russh` + `russh-sftp`)
//! - [`rdlp`] — YouTube, TikTok, Instagram, Facebook, X, Threads, Pinterest, Vidio
//!
//! Shared helpers live in [`common`].

pub mod common;
pub mod direct_links;
pub mod ftp;
pub mod http;
pub mod rdlp;
pub mod sftp;
pub mod torrent;
