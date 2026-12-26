//! HTTP server capability probing (`HEAD` with fallback `Range: bytes=0-0` `GET`).

use mltb_core::BotError;
use reqwest::Client;
use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, LAST_MODIFIED, RANGE, USER_AGENT,
};

use crate::http::config::HttpDownloadConfig;
use crate::http::filename::{filename_from_url, parse_content_disposition, sanitize_filename};

/// Metadata discovered before starting a streaming or multipart download.
#[derive(Debug, Clone)]
pub struct ProbeResult {
    pub final_url: String,
    pub total_size: Option<u64>,
    pub accept_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub suggested_name: String,
}

/// Apply common `User-Agent`, `Accept: */*`, `Accept-Encoding: identity`
/// (so byte ranges are never gzip-corrupted), and custom headers to a `reqwest::RequestBuilder`.
pub(crate) fn apply_headers(
    mut req: reqwest::RequestBuilder,
    cfg: &HttpDownloadConfig,
) -> reqwest::RequestBuilder {
    req = req.header(ACCEPT_ENCODING, "identity");
    if !cfg
        .headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("accept"))
    {
        req = req.header(ACCEPT, "*/*");
    }
    if !cfg.user_agent.is_empty() {
        req = req.header(USER_AGENT, &cfg.user_agent);
    }
    for (k, v) in &cfg.headers {
        req = req.header(k.as_str(), v.as_str());
    }
    req
}

/// Parse total file length from a `Content-Range` header (e.g. `bytes 0-0/12345`).
#[must_use]
pub fn parse_content_range_total(header_value: &str) -> Option<u64> {
    let (_, total) = header_value.rsplit_once('/')?;
    let trimmed = total.trim();
    if trimmed == "*" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

/// Probe remote server capabilities (`Content-Length`, `Accept-Ranges`, validators, filename).
pub async fn probe_url(
    client: &Client,
    url: &str,
    cfg: &HttpDownloadConfig,
) -> Result<ProbeResult, BotError> {
    let head_resp = apply_headers(client.head(url), cfg)
        .timeout(cfg.connect_timeout)
        .send()
        .await;

    if let Ok(resp) = head_resp
        && resp.status().is_success()
    {
        let headers = resp.headers();
        let total_size = headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let accept_ranges = headers
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.eq_ignore_ascii_case("bytes"));
        let etag = header_str(headers, ETAG);
        let last_modified = header_str(headers, LAST_MODIFIED);
        let content_type = header_str(headers, CONTENT_TYPE);
        let final_url = resp.url().to_string();
        let suggested_name = pick_filename(cfg, headers, &final_url);

        if total_size.is_some() && accept_ranges {
            return Ok(ProbeResult {
                final_url,
                total_size,
                accept_ranges,
                etag,
                last_modified,
                content_type,
                suggested_name,
            });
        }

        // Some servers omit Accept-Ranges/Content-Length on HEAD; double-check with Range GET.
        if let Ok(ranged) = probe_via_range_get(client, &final_url, cfg).await {
            return Ok(ProbeResult {
                total_size: ranged.total_size.or(total_size),
                accept_ranges: ranged.accept_ranges || accept_ranges,
                etag: ranged.etag.or(etag),
                last_modified: ranged.last_modified.or(last_modified),
                content_type: ranged.content_type.or(content_type),
                suggested_name: if cfg.custom_name.is_some() {
                    suggested_name
                } else {
                    ranged.suggested_name
                },
                final_url: ranged.final_url,
            });
        }

        return Ok(ProbeResult {
            final_url,
            total_size,
            accept_ranges,
            etag,
            last_modified,
            content_type,
            suggested_name,
        });
    }

    // Fallback when HEAD is blocked (403/405/501) or fails.
    probe_via_range_get(client, url, cfg).await
}

async fn probe_via_range_get(
    client: &Client,
    url: &str,
    cfg: &HttpDownloadConfig,
) -> Result<ProbeResult, BotError> {
    let resp = apply_headers(client.get(url).header(RANGE, "bytes=0-0"), cfg)
        .timeout(cfg.connect_timeout)
        .send()
        .await
        .map_err(|e| BotError::Download(format!("HTTP probe failed: {e}")))?;

    let status = resp.status();
    if !status.is_success() {
        return Err(BotError::Download(format!("HTTP server returned {status}")));
    }

    let headers = resp.headers();
    let final_url = resp.url().to_string();
    let accept_ranges = status == reqwest::StatusCode::PARTIAL_CONTENT;
    let total_size = if accept_ranges {
        headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range_total)
    } else {
        headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
    };

    Ok(ProbeResult {
        suggested_name: pick_filename(cfg, headers, &final_url),
        final_url,
        total_size,
        accept_ranges,
        etag: header_str(headers, ETAG),
        last_modified: header_str(headers, LAST_MODIFIED),
        content_type: header_str(headers, CONTENT_TYPE),
    })
}

fn header_str(
    headers: &reqwest::header::HeaderMap,
    name: reqwest::header::HeaderName,
) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn pick_filename(
    cfg: &HttpDownloadConfig,
    headers: &reqwest::header::HeaderMap,
    final_url: &str,
) -> String {
    if let Some(ref custom) = cfg.custom_name
        && !custom.trim().is_empty()
    {
        return sanitize_filename(custom);
    }
    if let Some(cd) = headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        && let Some(name) = parse_content_disposition(cd)
    {
        return name;
    }
    filename_from_url(final_url).unwrap_or_else(|| "download.bin".to_owned())
}
