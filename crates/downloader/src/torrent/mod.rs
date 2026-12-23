//! Native Rust BitTorrent / magnet / `.torrent` engine powered by `librqbit`.

pub mod engine;

pub use engine::{
    MAX_TORRENT_BYTES, TorrentDownloadResult, TorrentEngine, TorrentProgress, TorrentSource,
    fetch_torrent_bytes, filter_magnet_trackers,
};
