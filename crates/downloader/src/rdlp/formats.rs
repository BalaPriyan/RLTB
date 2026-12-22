//! Python-parity `YtSelection` format grouping for `rdlp` results.

use std::collections::BTreeMap;
use std::time::Duration;

use ::rdlp::{Extracted, Info};

/// Selection timeout matching Python's `YtSelection._timeout = 120`.
pub const SELECTION_TIMEOUT: Duration = Duration::from_secs(120);

/// Preset heights shown for playlist selections matching Python `bot/modules/ytdlp.py`.
pub const PLAYLIST_HEIGHTS: [&str; 8] = ["144", "240", "360", "480", "720", "1080", "1440", "2160"];

/// MP3 bitrate presets matching Python's `mp3_subbuttons`.
pub const MP3_BITRATES: [u32; 3] = [64, 128, 320];

/// Audio format presets matching Python's `audio_format`.
pub const AUDIO_FORMATS: [&str; 7] = ["aac", "alac", "flac", "m4a", "opus", "vorbis", "wav"];

/// A single bitrate variant inside a grouped resolution/codec bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatVariant {
    /// Display key such as `"128"` or `"2450"`.
    pub tbr_key: String,
    /// Approximate or exact size in bytes (`0` if unknown).
    pub size: u64,
    /// Exact `rdlp` format selector string.
    pub selector: String,
}

/// Grouped formats keyed by Python-style button label (e.g. `720p30-mp4`, `mp4a-m4a`).
#[derive(Debug, Clone)]
pub struct GroupedFormats {
    pub title: String,
    pub is_playlist: bool,
    pub has_ffmpeg: bool,
    /// Ordered map of `group_name -> variants`.
    pub groups: BTreeMap<String, Vec<FormatVariant>>,
    /// Playlist preset selectors keyed by `"{height}|{ext}"`.
    pub playlist_selectors: BTreeMap<String, String>,
}

/// Group formats exactly like Python's `YtSelection.get_quality`.
#[must_use]
pub fn group_formats_from_extracted(extracted: &Extracted, has_ffmpeg: bool) -> GroupedFormats {
    match extracted {
        Extracted::Playlist(pl) => {
            let mut playlist_selectors = BTreeMap::new();
            for h in PLAYLIST_HEIGHTS {
                playlist_selectors.insert(
                    format!("{h}|mp4"),
                    format!("bv*[height<=?{h}][ext=mp4]+ba[ext=m4a]/b[height<=?{h}]"),
                );
                playlist_selectors.insert(
                    format!("{h}|webm"),
                    format!("bv*[height<=?{h}][ext=webm]+ba/b[height<=?{h}]"),
                );
            }
            GroupedFormats {
                title: pl.title.clone().unwrap_or_else(|| pl.id.clone()),
                is_playlist: true,
                has_ffmpeg,
                groups: BTreeMap::new(),
                playlist_selectors,
            }
        }
        Extracted::Video(info) => group_single_info(info, has_ffmpeg),
    }
}

fn group_single_info(info: &Info, has_ffmpeg: bool) -> GroupedFormats {
    let mut is_m4a = false;
    let mut groups: BTreeMap<String, Vec<FormatVariant>> = BTreeMap::new();

    for fmt in &info.formats {
        if fmt.url.trim().is_empty() || fmt.format_id.trim().is_empty() {
            continue;
        }
        let Some(tbr) = fmt.tbr.filter(|t| t.is_finite() && *t > 0.0) else {
            continue;
        };
        let ext = fmt.ext().to_owned();
        if ext == "mhtml" {
            continue;
        }
        let size = fmt.filesize.or(fmt.filesize_approx).unwrap_or(0);
        let tbr_key = if (tbr - tbr.round()).abs() < 0.05 {
            format!("{}", tbr.round() as u64)
        } else {
            format!("{tbr:.1}")
        };

        let (group_name, selector) = if !fmt.has_video() && fmt.has_audio() {
            if ext == "m4a" {
                is_m4a = true;
            }
            let acodec = fmt
                .acodec
                .as_deref()
                .filter(|c| !c.is_empty() && *c != "none")
                .unwrap_or(&fmt.format_id);
            (format!("{acodec}-{ext}"), fmt.format_id.clone())
        } else if let Some(height) = fmt.height {
            let fps_str = fmt
                .fps
                .filter(|f| f.is_finite() && *f > 0.0)
                .map(|f| {
                    if (f - f.round()).abs() < 0.05 {
                        format!("{}", f.round() as u32)
                    } else {
                        format!("{f:.0}")
                    }
                })
                .unwrap_or_default();
            let ba_ext = if is_m4a && ext == "mp4" {
                "[ext=m4a]"
            } else {
                ""
            };
            let selector = if has_ffmpeg {
                format!("{}+ba{ba_ext}/b[height=?{height}]", fmt.format_id)
            } else if fmt.has_audio() {
                fmt.format_id.clone()
            } else {
                format!("b[height<=?{height}]/b")
            };
            (format!("{height}p{fps_str}-{ext}"), selector)
        } else {
            continue;
        };

        let variants = groups.entry(group_name).or_default();
        if !variants.iter().any(|v| v.tbr_key == tbr_key) {
            variants.push(FormatVariant {
                tbr_key,
                size,
                selector,
            });
        }
    }

    GroupedFormats {
        title: if info.title.trim().is_empty() {
            info.id.clone()
        } else {
            info.title.trim().to_owned()
        },
        is_playlist: false,
        has_ffmpeg,
        groups,
        playlist_selectors: BTreeMap::new(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use ::rdlp::{Format, Playlist};

    #[allow(clippy::too_many_arguments)]
    fn fmt(
        id: &str,
        ext: &str,
        h: Option<u32>,
        fps: Option<f64>,
        tbr: f64,
        v: &str,
        a: &str,
        size: u64,
    ) -> Format {
        Format {
            format_id: id.into(),
            url: format!("https://example.com/{id}"),
            ext: Some(ext.into()),
            height: h,
            fps,
            tbr: Some(tbr),
            vcodec: Some(v.into()),
            acodec: Some(a.into()),
            filesize: Some(size),
            ..Format::default()
        }
    }

    #[test]
    fn groups_single_video_formats_like_python() {
        let info = Info {
            id: "v1".into(),
            title: "Demo".into(),
            formats: vec![
                fmt("140", "m4a", None, None, 128.0, "none", "mp4a", 2_000_000),
                fmt(
                    "22",
                    "mp4",
                    Some(720),
                    Some(30.0),
                    1200.0,
                    "avc1",
                    "mp4a",
                    20_000_000,
                ),
                fmt(
                    "136",
                    "mp4",
                    Some(720),
                    Some(30.0),
                    900.0,
                    "avc1",
                    "none",
                    15_000_000,
                ),
            ],
            ..Info::default()
        };

        let grouped = group_formats_from_extracted(&Extracted::Video(info), true);
        assert!(!grouped.is_playlist);
        assert_eq!(grouped.groups["mp4a-m4a"].len(), 1);
        assert_eq!(grouped.groups["720p30-mp4"].len(), 2);
        assert_eq!(
            grouped.groups["720p30-mp4"][0].selector,
            "22+ba[ext=m4a]/b[height=?720]"
        );
    }

    #[test]
    fn builds_playlist_presets_like_python() {
        let pl = Playlist {
            id: "pl1".into(),
            title: Some("My List".into()),
            entries: vec![],
            ..Playlist::default()
        };
        let grouped = group_formats_from_extracted(&Extracted::Playlist(pl), true);
        assert!(grouped.is_playlist);
        assert_eq!(grouped.playlist_selectors.len(), PLAYLIST_HEIGHTS.len() * 2);
        assert_eq!(
            grouped.playlist_selectors["720|mp4"],
            "bv*[height<=?720][ext=mp4]+ba[ext=m4a]/b[height<=?720]"
        );
    }
}
