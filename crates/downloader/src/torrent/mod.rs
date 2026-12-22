//! Native Rust BitTorrent / magnet / `.torrent` engine powered by `librqbit`.

pub mod engine;

pub use engine::{TorrentDownloadResult, TorrentEngine, TorrentProgress, TorrentSource};
