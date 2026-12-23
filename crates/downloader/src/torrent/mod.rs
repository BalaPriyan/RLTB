//! Native Rust BitTorrent / magnet / `.torrent` engine powered by `librqbit`.

pub mod engine;

pub use engine::{
    DEFAULT_METADATA_TIMEOUT, DEFAULT_STALL_TIMEOUT, MAX_TORRENT_BYTES, TorrentDownloadResult,
    TorrentEngine, TorrentProgress, TorrentSource, TorrentTimeouts, fetch_torrent_bytes,
    filter_magnet_trackers,
};
