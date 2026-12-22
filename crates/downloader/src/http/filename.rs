//! Safe filename extraction (`Content-Disposition`, URL path) and sanitization.

const FALLBACK_NAME: &str = "download.bin";
const MAX_FILENAME_BYTES: usize = 200;

/// Extract a filename from an HTTP `Content-Disposition` header, preferring RFC 5987 `filename*=`.
#[must_use]
pub fn parse_content_disposition(header_value: &str) -> Option<String> {
    let mut plain: Option<String> = None;
    for part in header_value.split(';') {
        let trimmed = part.trim();
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        let key = raw_key.trim().to_ascii_lowercase();
        let val = raw_val.trim();
        if key == "filename*" {
            let encoded = val
                .strip_prefix("UTF-8''")
                .or_else(|| val.strip_prefix("utf-8''"))
                .unwrap_or_else(|| val.split_once("''").map_or(val, |(_, rest)| rest));
            let decoded = percent_decode(encoded);
            let clean = sanitize_filename(&decoded);
            if !clean.is_empty() && clean != FALLBACK_NAME {
                return Some(clean);
            }
        } else if key == "filename" {
            let unquoted = val.trim_matches('"').trim_matches('\'');
            let clean = sanitize_filename(unquoted);
            if !clean.is_empty() && clean != FALLBACK_NAME {
                plain = Some(clean);
            }
        }
    }
    plain
}

/// Extract a sanitized filename from the path segment of a URL.
#[must_use]
pub fn filename_from_url(url: &str) -> Option<String> {
    let without_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    let path_only = without_scheme
        .split(['?', '#'])
        .next()
        .unwrap_or(without_scheme);
    let (_, after_host) = path_only.split_once('/')?;
    let last = after_host.rsplit('/').next()?.trim();
    if last.is_empty() {
        return None;
    }
    let decoded = percent_decode(last);
    let clean = sanitize_filename(&decoded);
    if clean == FALLBACK_NAME {
        None
    } else {
        Some(clean)
    }
}

/// Sanitize a filename to prevent path traversal, control chars, and invalid OS characters.
#[must_use]
pub fn sanitize_filename(raw: &str) -> String {
    // Keep only the final path component across both POSIX and Windows separators.
    let leaf = raw.rsplit(['/', '\\']).next().unwrap_or(raw).trim();
    let mut out = String::with_capacity(leaf.len());
    for ch in leaf.chars() {
        if ch.is_control() || matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim_matches([' ', '.']).to_owned();
    if trimmed.is_empty() || trimmed == ".." || trimmed == "." {
        return FALLBACK_NAME.to_owned();
    }
    truncate_preserving_ext(&trimmed, MAX_FILENAME_BYTES)
}

fn truncate_preserving_ext(name: &str, max_bytes: usize) -> String {
    if name.len() <= max_bytes {
        return name.to_owned();
    }
    let (stem, ext) = match name.rfind('.') {
        Some(pos) if pos > 0 && name.len() - pos <= 16 => (&name[..pos], &name[pos..]),
        _ => (name, ""),
    };
    let budget = max_bytes.saturating_sub(ext.len());
    let mut end = budget.min(stem.len());
    while end > 0 && !stem.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ext}", &stem[..end])
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_disposition_plain_and_rfc5987() {
        assert_eq!(
            parse_content_disposition(r#"attachment; filename="movie.mp4""#).as_deref(),
            Some("movie.mp4")
        );
        assert_eq!(
            parse_content_disposition(
                r#"attachment; filename="fallback.bin"; filename*=UTF-8''hello%20world%20%F0%9F%9A%80.zip"#
            )
            .as_deref(),
            Some("hello world 🚀.zip")
        );
    }

    #[test]
    fn sanitizes_traversal_and_invalid_chars() {
        assert_eq!(sanitize_filename("../../etc/passwd"), "passwd");
        assert_eq!(
            sanitize_filename("..\\..\\evil:file?.mp4"),
            "evil_file_.mp4"
        );
        assert_eq!(sanitize_filename("..."), "download.bin");
        assert_eq!(
            filename_from_url("https://cdn.example.com/files/my%20video.mkv?token=abc").as_deref(),
            Some("my video.mkv")
        );
        assert_eq!(filename_from_url("https://example.com/"), None);
    }
}
