//! Segment planning and atomic JSON resume checkpoints (`.mltb-meta.json`)
//! supporting zero-merge direct positioned writes into a single pre-sized `.dl` file.

use std::path::{Path, PathBuf};

use mltb_core::BotError;
use serde_json::{Value, json};

use crate::http::probe::ProbeResult;

/// Inclusive byte range `[start, end]` assigned to one multipart worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Segment {
    pub index: usize,
    pub start: u64,
    pub end: u64,
}

impl Segment {
    /// Total expected bytes in this segment.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.end - self.start + 1
    }

    /// Always `false` for valid inclusive segments.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }
}

/// Partition `total_size` bytes into up to `connections` contiguous inclusive segments.
#[must_use]
pub fn plan_segments(total_size: u64, connections: usize) -> Vec<Segment> {
    if total_size == 0 {
        return Vec::new();
    }
    let count = u64::try_from(connections.max(1))
        .unwrap_or(1)
        .min(total_size);
    let base = total_size / count;
    let rem = total_size % count;
    let mut segments = Vec::with_capacity(usize::try_from(count).unwrap_or(1));
    let mut cursor = 0u64;
    for idx in 0..count {
        let extra = u64::from(idx < rem);
        let size = base + extra;
        let end = cursor + size - 1;
        segments.push(Segment {
            index: usize::try_from(idx).unwrap_or(0),
            start: cursor,
            end,
        });
        cursor = end + 1;
    }
    segments
}

/// Target size per dynamic work-stealing HTTP range chunk (`16 MiB`).
pub const DYNAMIC_CHUNK_TARGET_BYTES: u64 = 16 * 1024 * 1024;

/// Maximum number of dynamic segments planned for a single multipart download.
pub const MAX_DYNAMIC_SEGMENTS: usize = 128;

/// Partition `total_size` bytes into `connections..=MAX_DYNAMIC_SEGMENTS` contiguous segments
/// targeting `DYNAMIC_CHUNK_TARGET_BYTES` each so fast workers steal work from slow ones
/// instead of stalling on a congested tail segment.
#[must_use]
pub fn plan_dynamic_segments(total_size: u64, connections: usize) -> Vec<Segment> {
    if total_size == 0 {
        return Vec::new();
    }
    let min_segs = connections.max(1);
    let target_segs = usize::try_from(total_size.div_ceil(DYNAMIC_CHUNK_TARGET_BYTES))
        .unwrap_or(MAX_DYNAMIC_SEGMENTS);
    let count = target_segs.max(min_segs).min(MAX_DYNAMIC_SEGMENTS);
    plan_segments(total_size, count)
}

/// Path to the JSON resume checkpoint for `target`.
#[must_use]
pub fn checkpoint_path(target: &Path) -> PathBuf {
    let mut s = target.as_os_str().to_os_string();
    s.push(".mltb-meta.json");
    PathBuf::from(s)
}

/// Path to the single pre-sized staging file written directly in parallel (1× disk usage).
#[must_use]
pub fn staging_path(target: &Path) -> PathBuf {
    let mut s = target.as_os_str().to_os_string();
    s.push(".dl");
    PathBuf::from(s)
}

/// Persisted checkpoint metadata validating safe resume across retries/restarts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointMeta {
    pub url: String,
    pub total_size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub segments: usize,
    /// Exact bytes written per segment inside `<target>.dl`.
    pub completed: Vec<u64>,
}

impl CheckpointMeta {
    /// Return `true` when the remote resource still matches the checkpoint validators.
    #[must_use]
    pub fn matches_probe(&self, probe: &ProbeResult, expected_segments: usize) -> bool {
        if probe.total_size != Some(self.total_size)
            || self.segments != expected_segments
            || self.completed.len() != expected_segments
        {
            return false;
        }
        if let Some(ref prev_etag) = self.etag
            && probe.etag.as_deref() != Some(prev_etag.as_str())
        {
            return false;
        }
        if let Some(ref prev_lm) = self.last_modified
            && probe.last_modified.as_deref() != Some(prev_lm.as_str())
        {
            return false;
        }
        let sanitized = mltb_security::sanitize_url_for_log(&probe.final_url);
        !(self.etag.is_none()
            && self.last_modified.is_none()
            && self.url != sanitized
            && self.url != probe.final_url)
    }

    /// Encode metadata to JSON.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "url": self.url,
            "total_size": self.total_size,
            "etag": self.etag,
            "last_modified": self.last_modified,
            "segments": self.segments,
            "completed": self.completed,
        })
    }

    /// Decode metadata from JSON.
    #[must_use]
    pub fn from_json(v: &Value) -> Option<Self> {
        let segments = usize::try_from(v.get("segments")?.as_u64()?).ok()?;
        let completed = v
            .get("completed")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(Value::as_u64).collect::<Vec<_>>())
            .unwrap_or_else(|| vec![0; segments]);
        Some(Self {
            url: v.get("url")?.as_str()?.to_owned(),
            total_size: v.get("total_size")?.as_u64()?,
            etag: v.get("etag").and_then(Value::as_str).map(str::to_owned),
            last_modified: v
                .get("last_modified")
                .and_then(Value::as_str)
                .map(str::to_owned),
            segments,
            completed,
        })
    }
}

/// Read checkpoint metadata if present and valid.
pub async fn load_checkpoint(path: &Path) -> Option<CheckpointMeta> {
    let raw = tokio::fs::read_to_string(path).await.ok()?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    CheckpointMeta::from_json(&val)
}

/// Atomically persist checkpoint JSON via temp file + rename.
pub async fn save_checkpoint(path: &Path, meta: &CheckpointMeta) -> Result<(), BotError> {
    let bytes = serde_json::to_vec_pretty(&meta.to_json())
        .map_err(|e| BotError::Download(format!("checkpoint encode failed: {e}")))?;
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp = PathBuf::from(tmp_os);
    tokio::fs::write(&tmp, bytes)
        .await
        .map_err(|e| BotError::Download(format!("checkpoint write failed: {e}")))?;
    tokio::fs::rename(&tmp, path)
        .await
        .map_err(|e| BotError::Download(format!("checkpoint rename failed: {e}")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn plans_exact_contiguous_segments() {
        let segs = plan_segments(10, 3);
        assert_eq!(segs.len(), 3);
        assert_eq!((segs[0].start, segs[0].end, segs[0].len()), (0, 3, 4));
        assert_eq!((segs[1].start, segs[1].end, segs[1].len()), (4, 6, 3));
        assert_eq!((segs[2].start, segs[2].end, segs[2].len()), (7, 9, 3));
        let total: u64 = segs.iter().map(Segment::len).sum();
        assert_eq!(total, 10);
    }

    #[test]
    fn plans_dynamic_segments_with_work_stealing_bounds() {
        // Small file keeps exact worker count (zero extra round-trips).
        let small = plan_dynamic_segments(100_000, 4);
        assert_eq!(small.len(), 4);
        assert_eq!(small.iter().map(Segment::len).sum::<u64>(), 100_000);

        // Large file splits into ~16 MiB chunks capped at MAX_DYNAMIC_SEGMENTS.
        let large_size = 512 * 1024 * 1024u64;
        let large = plan_dynamic_segments(large_size, 8);
        assert_eq!(large.len(), 32);
        assert_eq!(large.iter().map(Segment::len).sum::<u64>(), large_size);

        let huge_size = 10 * 1024 * 1024 * 1024u64;
        let huge = plan_dynamic_segments(huge_size, 8);
        assert_eq!(huge.len(), MAX_DYNAMIC_SEGMENTS);
        assert_eq!(huge.iter().map(Segment::len).sum::<u64>(), huge_size);
    }

    #[test]
    fn checkpoint_roundtrips_and_validates_etag() {
        let meta = CheckpointMeta {
            url: mltb_security::sanitize_url_for_log("https://u:pw@example.com/a.bin?tok=1"),
            total_size: 1000,
            etag: Some("\"abc\"".into()),
            last_modified: None,
            segments: 4,
            completed: vec![250, 120, 0, 0],
        };
        assert!(!meta.url.contains("pw"));
        assert!(!meta.url.contains("tok=1"));
        let decoded = CheckpointMeta::from_json(&meta.to_json()).unwrap();
        assert_eq!(decoded, meta);

        let matching = ProbeResult {
            final_url: "https://u:pw@example.com/a.bin?tok=1".into(),
            total_size: Some(1000),
            accept_ranges: true,
            etag: Some("\"abc\"".into()),
            last_modified: None,
            content_type: None,
            suggested_name: "a.bin".into(),
        };
        assert!(meta.matches_probe(&matching, 4));
        assert!(!meta.matches_probe(&matching, 2));

        let no_etag = CheckpointMeta {
            etag: None,
            ..meta.clone()
        };
        assert!(no_etag.matches_probe(&matching, 4));

        let changed = ProbeResult {
            etag: Some("\"xyz\"".into()),
            ..matching
        };
        assert!(!meta.matches_probe(&changed, 4));
    }
}
