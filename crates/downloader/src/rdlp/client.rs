//! `rdlp`-backed media extraction and download implementation.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ::rdlp::download::ProgressFn;
use ::rdlp::{Client, DownloadOptions, Downloaded, Extracted, Info};
use mltb_core::BotError;

use crate::common::validate_media_url;

/// Create a reusable `rdlp` HTTP/extractor client.
pub fn create_client() -> Result<Client, BotError> {
    Client::new(::rdlp::Options {
        quiet: true,
        timeout: Duration::from_secs(30),
        ..::rdlp::Options::default()
    })
    .map_err(|e| BotError::Download(format!("failed to initialize rdlp client: {e}")))
}

/// Extract metadata (single video or playlist) via `rdlp`.
pub async fn extract_any(client: &Client, url: &str) -> Result<Extracted, BotError> {
    let valid_url = validate_media_url(url)?;
    mltb_security::ensure_public_url(valid_url, 80, mltb_security::allow_private_urls_from_env())
        .await
        .map_err(BotError::Download)?;
    client
        .extract(valid_url)
        .await
        .map_err(|e| BotError::Download(format!("extract failed: {e}")))
}

/// Download a selected format selector into `out_dir` using `rdlp`.
pub async fn download_format(
    client: &Client,
    info: &Info,
    format_spec: &str,
    out_dir: &Path,
    progress: Option<ProgressFn>,
) -> Result<Downloaded, BotError> {
    tokio::fs::create_dir_all(out_dir)
        .await
        .map_err(|e| BotError::Download(format!("cannot create download dir: {e}")))?;

    // Map Python's `ba/b-<codec>-<quality>` audio extraction selector safely.
    let effective_spec = if format_spec.starts_with("ba/b-") {
        "ba/b"
    } else if format_spec == "best" {
        "bv*+ba/b"
    } else {
        format_spec
    };

    let out_template = out_dir
        .join("%(title).80s [%(id)s].%(ext)s")
        .to_string_lossy()
        .into_owned();

    let opts = DownloadOptions {
        format: effective_spec.to_owned(),
        output: out_template,
        overwrite: true,
        progress,
        on_event: None,
        merge_output_format: None,
    };

    ::rdlp::download(client, info, &opts)
        .await
        .map_err(|e| BotError::Download(format!("download failed: {e}")))
}

/// Wrap a closure into `rdlp::download::ProgressFn`.
pub fn progress_callback<F>(f: F) -> ProgressFn
where
    F: Fn(&::rdlp::Progress) + Send + Sync + 'static,
{
    Arc::new(f)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn extract_any_rejects_loopback_and_localhost() {
        let client = create_client().unwrap();
        for url in [
            "http://127.0.0.1:8080/video",
            "http://localhost/video",
            "https://169.254.169.254/latest/meta-data/",
        ] {
            let err = extract_any(&client, url).await.unwrap_err().to_string();
            assert!(err.contains("SSRF"), "expected SSRF error for {url}: {err}");
        }
    }
}
