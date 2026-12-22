//! Pure-Rust direct link resolvers for popular file-hosting share pages
//! (zero extra crates), converting share URLs into direct HTTP(S) download URLs.

use mltb_core::BotError;
use reqwest::Client;

/// Resolution outcome for a user-supplied HTTP(S) URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedDirectLink {
    pub url: String,
    pub host_label: &'static str,
    pub suggested_name: Option<String>,
}

/// Resolve supported share/blob URLs into direct downloadable HTTP(S) URLs.
///
/// Unrecognized URLs are returned unchanged.
pub async fn resolve_direct_link(
    client: &Client,
    raw_url: &str,
    allow_private: bool,
) -> Result<ResolvedDirectLink, BotError> {
    let trimmed = raw_url.trim();
    let lower = trimmed.to_ascii_lowercase();

    // Pixeldrain: https://pixeldrain.com/u/<id> -> https://pixeldrain.com/api/file/<id>?download
    if let Some(id) = extract_pixeldrain_id(trimmed) {
        return Ok(ResolvedDirectLink {
            url: format!("https://pixeldrain.com/api/file/{id}?download"),
            host_label: "pixeldrain",
            suggested_name: None,
        });
    }

    // GitHub blob page -> raw.githubusercontent.com
    if let Some(raw_gh) = rewrite_github_blob_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: raw_gh,
            host_label: "github-raw",
            suggested_name: None,
        });
    }

    // Dropbox share link -> force dl=1
    if lower.contains("dropbox.com/") {
        return Ok(ResolvedDirectLink {
            url: rewrite_dropbox_url(trimmed),
            host_label: "dropbox",
            suggested_name: None,
        });
    }

    // Google Drive public file link -> drive.usercontent direct endpoint
    if let Some(gd_id) = extract_gdrive_file_id(trimmed) {
        return Ok(ResolvedDirectLink {
            url: format!(
                "https://drive.usercontent.google.com/download?id={gd_id}&export=download&confirm=t"
            ),
            host_label: "gdrive-direct",
            suggested_name: None,
        });
    }

    // MediaFire share page -> fetch HTML & extract direct `download*.mediafire.com` link
    if lower.contains("mediafire.com/file/") || lower.contains("mediafire.com/?") {
        mltb_security::ensure_public_url(trimmed, 443, allow_private)
            .await
            .map_err(BotError::Download)?;
        let resp = client
            .get(trimmed)
            .header("User-Agent", "Mozilla/5.0 (compatible; mltb-rust/0.20)")
            .send()
            .await
            .map_err(|e| BotError::Download(format!("MediaFire lookup failed: {e}")))?;
        mltb_security::ensure_public_url(resp.url().as_str(), 443, allow_private)
            .await
            .map_err(BotError::Download)?;
        let html = resp
            .text()
            .await
            .map_err(|e| BotError::Download(format!("MediaFire body read failed: {e}")))?;
        let direct = extract_mediafire_direct_url(&html).ok_or_else(|| {
            BotError::Download(
                "Could not extract direct MediaFire link (file may be removed or protected)".into(),
            )
        })?;
        return Ok(ResolvedDirectLink {
            url: direct,
            host_label: "mediafire",
            suggested_name: None,
        });
    }

    // Passthrough for all normal direct HTTP/HTTPS URLs.
    Ok(ResolvedDirectLink {
        url: trimmed.to_owned(),
        host_label: "direct",
        suggested_name: None,
    })
}

/// Extract Pixeldrain file ID from `https://pixeldrain.com/u/<id>`.
#[must_use]
pub fn extract_pixeldrain_id(url: &str) -> Option<&str> {
    let lower = url.to_ascii_lowercase();
    let idx = lower.find("pixeldrain.com/u/")?;
    let after = &url[idx + "pixeldrain.com/u/".len()..];
    let id = after.split(['/', '?', '#']).next()?.trim();
    if id.is_empty()
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    Some(id)
}

/// Rewrite `https://github.com/<owner>/<repo>/blob/<ref>/<path>` to `raw.githubusercontent.com`.
#[must_use]
pub fn rewrite_github_blob_url(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://github.com/")
        .or_else(|| url.strip_prefix("http://github.com/"))?;
    let (owner_repo, after_blob) = rest.split_once("/blob/")?;
    let path_clean = after_blob.split(['?', '#']).next().unwrap_or(after_blob);
    Some(format!(
        "https://raw.githubusercontent.com/{owner_repo}/{path_clean}"
    ))
}

/// Rewrite a Dropbox share URL so it returns the raw file (`dl=1`).
#[must_use]
pub fn rewrite_dropbox_url(url: &str) -> String {
    if url.contains("dl=0") {
        url.replace("dl=0", "dl=1")
    } else if url.contains("dl=1") {
        url.to_owned()
    } else if url.contains('?') {
        format!("{url}&dl=1")
    } else {
        format!("{url}?dl=1")
    }
}

/// Extract Google Drive file ID from `/file/d/<id>/...` or `open?id=<id>` / `uc?id=<id>`.
#[must_use]
pub fn extract_gdrive_file_id(url: &str) -> Option<&str> {
    let lower = url.to_ascii_lowercase();
    if !lower.contains("drive.google.com/") {
        return None;
    }
    if let Some(idx) = url.find("/file/d/") {
        let after = &url[idx + "/file/d/".len()..];
        let id = after.split(['/', '?', '#']).next()?.trim();
        if !id.is_empty() {
            return Some(id);
        }
    }
    for key in ["?id=", "&id="] {
        if let Some(idx) = url.find(key) {
            let after = &url[idx + key.len()..];
            let id = after.split(['&', '#']).next()?.trim();
            if !id.is_empty() {
                return Some(id);
            }
        }
    }
    None
}

/// Extract direct `https://download*.mediafire.com/...` URL from a MediaFire share page HTML.
#[must_use]
pub fn extract_mediafire_direct_url(html: &str) -> Option<String> {
    for prefix in ["https://download", "http://download"] {
        let mut rest = html;
        while let Some(pos) = rest.find(prefix) {
            let slice = &rest[pos..];
            let end = slice
                .find(['"', '\'', '<', '>', ' ', '\n', '\r'])
                .unwrap_or(slice.len());
            let candidate = &slice[..end];
            if candidate.contains(".mediafire.com/") {
                return Some(candidate.replace("&amp;", "&"));
            }
            rest = &slice[prefix.len()..];
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_pixeldrain_github_dropbox_gdrive_and_mediafire() {
        assert_eq!(
            extract_pixeldrain_id("https://pixeldrain.com/u/AbC123?embed"),
            Some("AbC123")
        );
        assert_eq!(
            rewrite_github_blob_url("https://github.com/rust-lang/rust/blob/master/README.md")
                .as_deref(),
            Some("https://raw.githubusercontent.com/rust-lang/rust/master/README.md")
        );
        assert_eq!(
            rewrite_dropbox_url("https://www.dropbox.com/s/abc/file.zip?dl=0"),
            "https://www.dropbox.com/s/abc/file.zip?dl=1"
        );
        assert_eq!(
            extract_gdrive_file_id("https://drive.google.com/file/d/1AbCdEfGhIj/view?usp=sharing"),
            Some("1AbCdEfGhIj")
        );
        let sample_html = r#"<a id="downloadButton" href="https://download1234.mediafire.com/abc/xyz/test.zip">Download</a>"#;
        assert_eq!(
            extract_mediafire_direct_url(sample_html).as_deref(),
            Some("https://download1234.mediafire.com/abc/xyz/test.zip")
        );
    }
}
