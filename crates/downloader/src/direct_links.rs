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

    // HuggingFace blob -> resolve direct download
    if let Some(hf) = rewrite_huggingface_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: hf,
            host_label: "huggingface",
            suggested_name: None,
        });
    }

    // GitLab blob -> raw
    if let Some(gl) = rewrite_gitlab_blob_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: gl,
            host_label: "gitlab-raw",
            suggested_name: None,
        });
    }

    // Codeberg src -> raw
    if let Some(cb) = rewrite_codeberg_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: cb,
            host_label: "codeberg-raw",
            suggested_name: None,
        });
    }

    // SourceForge project download -> autoselect direct mirror
    if let Some(sf) = rewrite_sourceforge_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: sf,
            host_label: "sourceforge",
            suggested_name: None,
        });
    }

    // OneDrive / SharePoint share link -> force download=1
    if let Some(od) = rewrite_onedrive_url(trimmed) {
        return Ok(ResolvedDirectLink {
            url: od,
            host_label: "onedrive",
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

    // MediaFire share page -> fetch HTML & extract direct download link
    if is_mediafire_share_url(&lower) {
        mltb_security::ensure_public_url(trimmed, 443, allow_private)
            .await
            .map_err(BotError::Download)?;
        let resp = client
            .get(trimmed)
            .header(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            )
            .header(
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .header("Accept-Language", "en-US,en;q=0.9")
            .send()
            .await
            .map_err(|e| BotError::Download(format!("MediaFire lookup failed: {e}")))?;
        mltb_security::ensure_public_url(resp.url().as_str(), 443, allow_private)
            .await
            .map_err(BotError::Download)?;
        let status = resp.status();
        if !status.is_success() {
            return Err(BotError::Download(format!(
                "MediaFire returned HTTP {status} (file may be removed, rate-limited, or challenged)"
            )));
        }
        let html = resp
            .text()
            .await
            .map_err(|e| BotError::Download(format!("MediaFire body read failed: {e}")))?;
        let direct = extract_mediafire_direct_url(&html).ok_or_else(|| {
            if has_password_prompt_div(&html) {
                BotError::Download(
                    "MediaFire link is password-protected (not supported yet)".into(),
                )
            } else if html.contains("cf-browser-verification")
                || html.contains("Just a moment...")
                || html.contains("challenge-platform")
            {
                BotError::Download(
                    "MediaFire blocked the request with a bot challenge (HTTP 200)".into(),
                )
            } else {
                BotError::Download(format!(
                    "Could not extract direct MediaFire link (file may be removed or protected; html={}B)",
                    html.len()
                ))
            }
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

/// Rewrite HuggingFace `/blob/` URLs to `/resolve/` direct download endpoints.
#[must_use]
pub fn rewrite_huggingface_url(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    if !lower.starts_with("https://huggingface.co/") && !lower.starts_with("http://huggingface.co/")
    {
        return None;
    }
    let idx = lower.find("/blob/")?;
    let prefix = &url[..idx];
    let suffix = &url[idx + "/blob/".len()..];
    let clean = suffix.split('#').next().unwrap_or(suffix);
    Some(format!("{prefix}/resolve/{clean}"))
}

/// Rewrite GitLab `/-/blob/` URLs to `/-/raw/`.
#[must_use]
pub fn rewrite_gitlab_blob_url(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    if !lower.starts_with("https://gitlab.com/") && !lower.starts_with("http://gitlab.com/") {
        return None;
    }
    let idx = lower.find("/-/blob/")?;
    let prefix = &url[..idx];
    let suffix = &url[idx + "/-/blob/".len()..];
    let clean = suffix.split(['?', '#']).next().unwrap_or(suffix);
    Some(format!("{prefix}/-/raw/{clean}"))
}

/// Rewrite Codeberg `/src/branch/` or `/src/tag/` URLs to `/raw/...`.
#[must_use]
pub fn rewrite_codeberg_url(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    if !lower.starts_with("https://codeberg.org/") && !lower.starts_with("http://codeberg.org/") {
        return None;
    }
    for marker in ["/src/branch/", "/src/tag/"] {
        if let Some(idx) = lower.find(marker) {
            let prefix = &url[..idx];
            let kind = &marker["/src/".len()..];
            let suffix = &url[idx + marker.len()..];
            let clean = suffix.split(['?', '#']).next().unwrap_or(suffix);
            return Some(format!("{prefix}/raw/{kind}{clean}"));
        }
    }
    None
}

/// Rewrite SourceForge project file `/download` URLs to `downloads.sourceforge.net` autoselect.
#[must_use]
pub fn rewrite_sourceforge_url(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://sourceforge.net/projects/")
        .or_else(|| url.strip_prefix("http://sourceforge.net/projects/"))?;
    let (project, after_files) = rest.split_once("/files/")?;
    if project.is_empty() || after_files.is_empty() {
        return None;
    }
    let clean = after_files.split(['?', '#']).next().unwrap_or(after_files);
    let file_path = clean.strip_suffix("/download").unwrap_or(clean);
    if file_path.is_empty() {
        return None;
    }
    Some(format!(
        "https://downloads.sourceforge.net/project/{project}/{file_path}?use_mirror=autoselect"
    ))
}

/// Append `download=1` to OneDrive / SharePoint share links.
#[must_use]
pub fn rewrite_onedrive_url(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    let is_od = lower.starts_with("https://1drv.ms/")
        || lower.starts_with("http://1drv.ms/")
        || lower.contains(".sharepoint.com/");
    if !is_od {
        return None;
    }
    if lower.contains("download=1") {
        return Some(url.to_owned());
    }
    let base = url.split('#').next().unwrap_or(url);
    if base.contains('?') {
        Some(format!("{base}&download=1"))
    } else {
        Some(format!("{base}?download=1"))
    }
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

fn has_password_prompt_div(html: &str) -> bool {
    // Only match an actual `<div ... class="passwordPrompt" ...>` element,
    // not CSS rules (`.passwordPrompt { ... }`) or JS strings embedded in normal pages.
    let mut rest = html;
    while let Some(pos) = rest.find("passwordPrompt") {
        let before = &rest[..pos];
        if let Some(tag_start) = before.rfind("<div") {
            let between = &before[tag_start..];
            if !between.contains('>') && between.contains("class=") {
                return true;
            }
        }
        rest = &rest[pos + "passwordPrompt".len()..];
    }
    false
}

fn is_mediafire_share_url(lower: &str) -> bool {
    if let Some((_, rest)) = lower.split_once("://")
        && let Some(host) = rest.split(['/', '?', '#']).next()
        && host.starts_with("download")
        && host.ends_with(".mediafire.com")
    {
        return false;
    }
    lower.contains("mediafire.com/file/")
        || lower.contains("mediafire.com/file_premium/")
        || lower.contains("mediafire.com/download/")
        || lower.contains("mediafire.com/?")
}

/// Extract the direct download URL from a MediaFire share page HTML.
///
/// Matches Python's `mediafire.py` strategies in order:
/// 1. Base64-encoded `data-scrambled-url` attribute on the download button.
/// 2. `href` on `<a ... id="downloadButton">` or `<a ... aria-label="Download file">`.
/// 3. Literal `http(s)://download*.mediafire.com/...` URL anywhere in the HTML.
#[must_use]
pub fn extract_mediafire_direct_url(html: &str) -> Option<String> {
    if let Some(scrambled) = extract_attr_in_anchor(html, "downloadButton", "data-scrambled-url")
        && let Some(decoded) = decode_base64_utf8(&scrambled)
        && let Some(url) = normalize_http_url(&decoded)
    {
        return Some(url);
    }

    for marker in ["aria-label=\"Download file\"", "id=\"downloadButton\""] {
        if let Some(href) = extract_attr_in_anchor(html, marker, "href")
            && let Some(url) = normalize_http_url(&href)
        {
            return Some(url);
        }
    }

    for prefix in ["https://download", "http://download", "//download"] {
        let mut rest = html;
        while let Some(pos) = rest.find(prefix) {
            let slice = &rest[pos..];
            let end = slice
                .find(['"', '\'', '<', '>', ' ', '\n', '\r'])
                .unwrap_or(slice.len());
            let candidate = &slice[..end];
            if candidate.contains(".mediafire.com/")
                && let Some(url) = normalize_http_url(candidate)
            {
                return Some(url);
            }
            rest = &slice[prefix.len()..];
        }
    }
    None
}

fn extract_attr_in_anchor(html: &str, marker: &str, attr_name: &str) -> Option<String> {
    let marker_pos = html.find(marker)?;
    let tag_start = html[..marker_pos].rfind("<a")?;
    let tag_end_rel = html[marker_pos..].find('>')?;
    let tag = &html[tag_start..marker_pos + tag_end_rel + 1];
    let needle = format!("{attr_name}=\"");
    if let Some(pos) = tag.find(&needle) {
        let val_start = pos + needle.len();
        let val_end = tag[val_start..].find('"')?;
        return Some(tag[val_start..val_start + val_end].to_owned());
    }
    let needle_sq = format!("{attr_name}='");
    let pos = tag.find(&needle_sq)?;
    let val_start = pos + needle_sq.len();
    let val_end = tag[val_start..].find('\'')?;
    Some(tag[val_start..val_start + val_end].to_owned())
}

fn normalize_http_url(raw: &str) -> Option<String> {
    let unescaped = raw.trim().replace("&amp;", "&");
    if unescaped.starts_with("https://") || unescaped.starts_with("http://") {
        Some(unescaped)
    } else {
        unescaped
            .strip_prefix("//")
            .map(|rest| format!("https://{rest}"))
    }
}

fn decode_base64_utf8(input: &str) -> Option<String> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b.is_ascii_whitespace() {
            continue;
        }
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    String::from_utf8(out).ok()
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

        // data-scrambled-url base64 for "https://download99.mediafire.com/tok/file.bin"
        let scrambled_html = r##"<a id="downloadButton" href="#" data-scrambled-url="aHR0cHM6Ly9kb3dubG9hZDk5Lm1lZGlhZmlyZS5jb20vdG9rL2ZpbGUuYmlu">Download</a>"##;
        assert_eq!(
            extract_mediafire_direct_url(scrambled_html).as_deref(),
            Some("https://download99.mediafire.com/tok/file.bin")
        );

        // aria-label="Download file" with protocol-relative non-download* host
        let aria_html = r#"<a class="input popsok" aria-label="Download file" href="//cdn.example.net/abc/file.bin?a=1&amp;b=2">Download</a>"#;
        assert_eq!(
            extract_mediafire_direct_url(aria_html).as_deref(),
            Some("https://cdn.example.net/abc/file.bin?a=1&b=2")
        );

        assert!(is_mediafire_share_url(
            "https://www.mediafire.com/file/abc/x.zip/file"
        ));
        assert!(is_mediafire_share_url(
            "https://www.mediafire.com/file_premium/abc/x.zip/file"
        ));
        assert!(is_mediafire_share_url(
            "https://www.mediafire.com/download/abc"
        ));
        assert!(!is_mediafire_share_url(
            "https://download1234.mediafire.com/abc/xyz/test.zip"
        ));

        // CSS `.passwordPrompt` on a normal page must NOT be flagged as password-protected.
        let css_only = r#"<style>.passwordPrompt { display: none; }</style><a id="downloadButton" href="https://download55.mediafire.com/x/y/z.zip">DL</a>"#;
        assert!(!has_password_prompt_div(css_only));
        assert_eq!(
            extract_mediafire_direct_url(css_only).as_deref(),
            Some("https://download55.mediafire.com/x/y/z.zip")
        );
        let real_prompt = r#"<div class="passwordPrompt"><form></form></div>"#;
        assert!(has_password_prompt_div(real_prompt));

        assert_eq!(
            rewrite_huggingface_url("https://huggingface.co/org/repo/blob/main/model.bin")
                .as_deref(),
            Some("https://huggingface.co/org/repo/resolve/main/model.bin")
        );
        assert_eq!(
            rewrite_gitlab_blob_url("https://gitlab.com/group/proj/-/blob/main/app.tar.gz")
                .as_deref(),
            Some("https://gitlab.com/group/proj/-/raw/main/app.tar.gz")
        );
        assert_eq!(
            rewrite_codeberg_url("https://codeberg.org/user/repo/src/branch/main/file.zip")
                .as_deref(),
            Some("https://codeberg.org/user/repo/raw/branch/main/file.zip")
        );
        assert_eq!(
            rewrite_sourceforge_url(
                "https://sourceforge.net/projects/foo/files/v1/app.zip/download"
            )
            .as_deref(),
            Some("https://downloads.sourceforge.net/project/foo/v1/app.zip?use_mirror=autoselect")
        );
        assert_eq!(
            rewrite_onedrive_url("https://1drv.ms/u/s!abc?e=xyz").as_deref(),
            Some("https://1drv.ms/u/s!abc?e=xyz&download=1")
        );
        assert_eq!(
            rewrite_onedrive_url("https://tenant.sharepoint.com/:u:/g/personal/a").as_deref(),
            Some("https://tenant.sharepoint.com/:u:/g/personal/a?download=1")
        );
    }
}
