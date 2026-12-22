//! `rdlp` media downloader (YouTube, TikTok, Instagram, Facebook, X, Threads, etc.).

pub mod client;
pub mod formats;

pub use client::{create_client, download_format, extract_any, progress_callback};
pub use formats::{
    AUDIO_FORMATS, FormatVariant, GroupedFormats, MP3_BITRATES, PLAYLIST_HEIGHTS,
    SELECTION_TIMEOUT, group_formats_from_extracted,
};
