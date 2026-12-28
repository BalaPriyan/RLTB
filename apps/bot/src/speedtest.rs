//! Live Ookla HTTP speedtest runner for `/speedtest` (alias `/sp`).
//!
//! Performs real HTTP requests against `speedtest.net` config/server APIs and
//! the lowest-latency server's `latency.txt`, download payload, and `upload.php`.
//! No simulated values or mock URLs are produced.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use grammers_client::message::Message as GrMessage;
use mltb_core::{BotError, escape_html, ui};
use mltb_scheduler::format_bytes;
use mltb_security::redact_error;
use mltb_telegram::html_message;
use tokio::task::JoinSet;

const CONFIG_URL: &str = "https://www.speedtest.net/speedtest-config.php";
const SERVERS_URL: &str = "https://www.speedtest.net/api/js/servers?engine=js&limit=10";
const CF_DOWN_URL: &str = "https://speed.cloudflare.com/__down?bytes=25000000";
const CF_PING_URL: &str = "https://speed.cloudflare.com/__down?bytes=0";
const CF_UP_URL: &str = "https://speed.cloudflare.com/__up";
const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// Upload payload chunk size (1 MiB) posted per concurrent request.
const UPLOAD_CHUNK_BYTES: usize = 1024 * 1024;
/// Number of parallel HTTP requests per download/upload phase.
const PARALLEL_STREAMS: usize = 4;
/// Total per-phase deadline so `/speedtest` always finishes promptly.
const PHASE_BUDGET: Duration = Duration::from_secs(10);

/// Client metadata returned by `speedtest-config.php`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientInfo {
    pub ip: String,
    pub lat: String,
    pub lon: String,
    pub country: String,
    pub isp: String,
    pub isprating: String,
}

/// Candidate server returned by `speedtest.net/api/js/servers`.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerInfo {
    pub upload_url: String,
    pub name: String,
    pub country: String,
    pub cc: String,
    pub sponsor: String,
    pub lat: String,
    pub lon: String,
    pub latency_ms: f64,
}

/// Completed real speedtest measurement.
#[derive(Debug, Clone)]
pub struct SpeedtestResult {
    pub upload_bps: f64,
    pub download_bps: f64,
    pub ping_ms: f64,
    pub timestamp_utc: String,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub server: ServerInfo,
    pub client: ClientInfo,
}

/// Parse an XML attribute like `key="value"` from a single tag string.
#[must_use]
pub fn xml_attr<'a>(tag: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}=\"");
    let idx = tag.find(&needle)?;
    let rest = &tag[idx + needle.len()..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

/// Parse the `<client ... />` line from `speedtest-config.php`.
#[must_use]
pub fn parse_client_config(xml: &str) -> Option<ClientInfo> {
    let start = xml.find("<client ")?;
    let rest = &xml[start..];
    let end = rest.find('>')?;
    let tag = &rest[..=end];
    Some(ClientInfo {
        ip: xml_attr(tag, "ip").unwrap_or("N/A").to_owned(),
        lat: xml_attr(tag, "lat").unwrap_or("N/A").to_owned(),
        lon: xml_attr(tag, "lon").unwrap_or("N/A").to_owned(),
        country: xml_attr(tag, "country").unwrap_or("N/A").to_owned(),
        isp: xml_attr(tag, "isp").unwrap_or("N/A").to_owned(),
        isprating: xml_attr(tag, "isprating").unwrap_or("N/A").to_owned(),
    })
}

/// Parse candidate servers from `speedtest.net/api/js/servers?engine=js`.
#[must_use]
pub fn parse_servers_json(val: &serde_json::Value) -> Vec<ServerInfo> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            let mut url = item
                .get("url")
                .and_then(serde_json::Value::as_str)?
                .to_owned();
            if item
                .get("https_functional")
                .and_then(serde_json::Value::as_u64)
                == Some(1)
                && let Some(stripped) = url.strip_prefix("http://")
            {
                url = format!("https://{stripped}");
            }
            Some(ServerInfo {
                upload_url: url,
                name: item
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("Unknown")
                    .to_owned(),
                country: item
                    .get("country")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("Unknown")
                    .to_owned(),
                cc: item
                    .get("cc")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                sponsor: item
                    .get("sponsor")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("Unknown")
                    .to_owned(),
                lat: item
                    .get("lat")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("N/A")
                    .to_owned(),
                lon: item
                    .get("lon")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("N/A")
                    .to_owned(),
                latency_ms: f64::MAX,
            })
        })
        .collect()
}

/// Derive a sibling URL (e.g. `latency.txt` or `random1500x1500.jpg`) from `upload_url`.
#[must_use]
pub fn sibling_url(upload_url: &str, filename: &str) -> String {
    match upload_url.rsplit_once('/') {
        Some((base, _)) => format!("{base}/{filename}"),
        None => format!("{upload_url}/{filename}"),
    }
}

fn utc_timestamp_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Civil date conversion (Howard Hinnant's algorithm) — zero dependencies.
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn candidate_upload_urls(raw_url: &str) -> Vec<String> {
    let mut urls = vec![raw_url.to_owned()];
    if let Some(rest) = raw_url.strip_prefix("https://")
        && let Some((host_port, path)) = rest.split_once('/')
        && let Some(host) = host_port.strip_suffix(":8080")
    {
        urls.push(format!("https://{host}/{path}"));
        urls.push(format!("http://{host_port}/{path}"));
    }
    urls
}

async fn measure_latency(http: &reqwest::Client, server: &mut ServerInfo) -> Option<f64> {
    for candidate_url in candidate_upload_urls(&server.upload_url) {
        let url = sibling_url(&candidate_url, "latency.txt");
        let mut best: Option<f64> = None;
        for _ in 0..2 {
            let start = Instant::now();
            let resp = tokio::time::timeout(
                Duration::from_secs(4),
                http.get(&url).header("User-Agent", BROWSER_UA).send(),
            )
            .await
            .ok()
            .and_then(Result::ok);
            if let Some(r) = resp
                && r.status().is_success()
            {
                let ms = start.elapsed().as_secs_f64() * 1000.0;
                best = Some(best.map_or(ms, |b| b.min(ms)));
            }
        }
        if let Some(ms) = best {
            server.upload_url = candidate_url;
            return Some(ms);
        }
    }
    None
}

async fn run_download_phase(http: &reqwest::Client, upload_url: &str) -> (u64, f64) {
    let start = Instant::now();
    let candidates = [
        sibling_url(upload_url, "random1500x1500.jpg"),
        sibling_url(upload_url, "random1000x1000.jpg"),
        sibling_url(upload_url, "random750x750.jpg"),
    ];
    let mut chosen = candidates[0].clone();
    for url in &candidates {
        if let Ok(Ok(resp)) = tokio::time::timeout(
            Duration::from_secs(4),
            http.head(url).header("User-Agent", BROWSER_UA).send(),
        )
        .await
            && resp.status().is_success()
        {
            chosen = url.clone();
            break;
        }
    }

    let deadline = Instant::now() + PHASE_BUDGET;
    let mut total_bytes = 0u64;
    let mut set = JoinSet::new();

    for i in 0..PARALLEL_STREAMS {
        let c = http.clone();
        let u = format!("{chosen}?x={i}");
        set.spawn(async move {
            let mut got = 0u64;
            while Instant::now() < deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(
                    remaining,
                    c.get(&u).header("User-Agent", BROWSER_UA).send(),
                )
                .await
                {
                    Ok(Ok(mut resp)) if resp.status().is_success() => {
                        let mut stream_ok = true;
                        while Instant::now() < deadline {
                            let rem = deadline.saturating_duration_since(Instant::now());
                            if rem.is_zero() {
                                break;
                            }
                            match tokio::time::timeout(rem, resp.chunk()).await {
                                Ok(Ok(Some(chunk))) => {
                                    got = got.saturating_add(chunk.len() as u64);
                                    if got >= 32 * 1024 * 1024 {
                                        break;
                                    }
                                }
                                Ok(Ok(None)) => break,
                                _ => {
                                    stream_ok = false;
                                    break;
                                }
                            }
                        }
                        if !stream_ok || got >= 32 * 1024 * 1024 {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            got
        });
    }

    while let Some(res) = set.join_next().await {
        if let Ok(n) = res {
            total_bytes = total_bytes.saturating_add(n);
        }
    }

    let elapsed = start.elapsed().as_secs_f64().max(0.001);
    (total_bytes, total_bytes as f64 / elapsed)
}

/// Static zero-copy upload payload buffer (1 MiB) shared across all POST streams.
static UPLOAD_BUF: [u8; UPLOAD_CHUNK_BYTES] = [b'0'; UPLOAD_CHUNK_BYTES];

async fn run_upload_phase(http: &reqwest::Client, upload_url: &str) -> (u64, f64) {
    let start = Instant::now();
    let deadline = Instant::now() + PHASE_BUDGET;
    let mut total_sent = 0u64;
    let mut set = JoinSet::new();

    for _ in 0..PARALLEL_STREAMS {
        let c = http.clone();
        let u = upload_url.to_owned();
        set.spawn(async move {
            let mut sent = 0u64;
            while Instant::now() < deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let body = reqwest::Body::from(&UPLOAD_BUF[..]);
                match tokio::time::timeout(
                    remaining,
                    c.post(&u)
                        .header("User-Agent", BROWSER_UA)
                        .body(body)
                        .send(),
                )
                .await
                {
                    Ok(Ok(resp)) if resp.status().is_success() => {
                        sent = sent.saturating_add(UPLOAD_CHUNK_BYTES as u64);
                        if sent >= 16 * 1024 * 1024 {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            sent
        });
    }

    while let Some(res) = set.join_next().await {
        if let Ok(n) = res {
            total_sent = total_sent.saturating_add(n);
        }
    }

    let elapsed = start.elapsed().as_secs_f64().max(0.001);
    (total_sent, total_sent as f64 / elapsed)
}

fn default_client_info() -> ClientInfo {
    ClientInfo {
        ip: "N/A".to_owned(),
        lat: "N/A".to_owned(),
        lon: "N/A".to_owned(),
        country: "N/A".to_owned(),
        isp: "Unknown".to_owned(),
        isprating: "N/A".to_owned(),
    }
}

async fn run_ookla_speedtest(http: &reqwest::Client) -> Result<SpeedtestResult, BotError> {
    let client = match http
        .get(CONFIG_URL)
        .header("User-Agent", BROWSER_UA)
        .header("Accept", "application/xml,text/xml,*/*")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => resp
            .text()
            .await
            .ok()
            .and_then(|xml| parse_client_config(&xml))
            .unwrap_or_else(default_client_info),
        _ => default_client_info(),
    };

    let servers_json: serde_json::Value = http
        .get(SERVERS_URL)
        .header("User-Agent", BROWSER_UA)
        .header("Accept", "application/json,*/*")
        .header("Referer", "https://www.speedtest.net/")
        .send()
        .await
        .map_err(|e| BotError::Download(format!("speedtest servers request failed: {e}")))?
        .error_for_status()
        .map_err(|e| BotError::Download(format!("speedtest servers HTTP error: {e}")))?
        .json()
        .await
        .map_err(|e| BotError::Download(format!("speedtest servers JSON error: {e}")))?;

    let candidates = parse_servers_json(&servers_json);
    if candidates.is_empty() {
        return Err(BotError::Download(
            "no speedtest servers returned by speedtest.net".into(),
        ));
    }

    let mut best_server: Option<ServerInfo> = None;
    for mut s in candidates {
        if let Some(lat_ms) = measure_latency(http, &mut s).await {
            s.latency_ms = lat_ms;
            let is_better = best_server
                .as_ref()
                .is_none_or(|cur| s.latency_ms < cur.latency_ms);
            if is_better {
                best_server = Some(s);
            }
        }
    }

    let server = best_server
        .ok_or_else(|| BotError::Download("could not reach any nearby speedtest server".into()))?;

    let (bytes_received, download_bps) = run_download_phase(http, &server.upload_url).await;
    let (bytes_sent, upload_bps) = run_upload_phase(http, &server.upload_url).await;
    if bytes_received == 0 && bytes_sent == 0 {
        return Err(BotError::Download(
            "speedtest server returned zero bytes".into(),
        ));
    }

    Ok(SpeedtestResult {
        upload_bps,
        download_bps,
        ping_ms: server.latency_ms,
        timestamp_utc: utc_timestamp_now(),
        bytes_sent,
        bytes_received,
        server,
        client,
    })
}

/// Fallback speedtest using Cloudflare's public edge speed endpoints when Ookla is blocked.
async fn run_cloudflare_speedtest(http: &reqwest::Client) -> Result<SpeedtestResult, BotError> {
    let mut ping_ms: Option<f64> = None;
    for _ in 0..2 {
        let start = Instant::now();
        if let Ok(Ok(resp)) = tokio::time::timeout(
            Duration::from_secs(4),
            http.get(CF_PING_URL)
                .header("User-Agent", BROWSER_UA)
                .send(),
        )
        .await
            && resp.status().is_success()
        {
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            ping_ms = Some(ping_ms.map_or(ms, |b| b.min(ms)));
        }
    }
    let ping = ping_ms
        .ok_or_else(|| BotError::Download("could not reach Cloudflare speedtest edge".into()))?;

    let dl_start = Instant::now();
    let dl_deadline = Instant::now() + PHASE_BUDGET;
    let mut bytes_received = 0u64;
    let mut dl_set = JoinSet::new();
    for _ in 0..PARALLEL_STREAMS {
        let c = http.clone();
        dl_set.spawn(async move {
            let mut got = 0u64;
            let rem = dl_deadline.saturating_duration_since(Instant::now());
            if let Ok(Ok(mut resp)) = tokio::time::timeout(
                rem,
                c.get(CF_DOWN_URL).header("User-Agent", BROWSER_UA).send(),
            )
            .await
                && resp.status().is_success()
            {
                while Instant::now() < dl_deadline {
                    let r = dl_deadline.saturating_duration_since(Instant::now());
                    if r.is_zero() {
                        break;
                    }
                    match tokio::time::timeout(r, resp.chunk()).await {
                        Ok(Ok(Some(chunk))) => {
                            got = got.saturating_add(chunk.len() as u64);
                        }
                        _ => break,
                    }
                }
            }
            got
        });
    }
    while let Some(res) = dl_set.join_next().await {
        if let Ok(n) = res {
            bytes_received = bytes_received.saturating_add(n);
        }
    }
    let dl_elapsed = dl_start.elapsed().as_secs_f64().max(0.001);
    let download_bps = bytes_received as f64 / dl_elapsed;

    let (bytes_sent, upload_bps) = run_upload_phase(http, CF_UP_URL).await;

    Ok(SpeedtestResult {
        upload_bps,
        download_bps,
        ping_ms: ping,
        timestamp_utc: utc_timestamp_now(),
        bytes_sent,
        bytes_received,
        server: ServerInfo {
            upload_url: CF_UP_URL.to_owned(),
            name: "Cloudflare Edge".to_owned(),
            country: "Global".to_owned(),
            cc: "CF".to_owned(),
            sponsor: "Cloudflare".to_owned(),
            lat: "N/A".to_owned(),
            lon: "N/A".to_owned(),
            latency_ms: ping,
        },
        client: default_client_info(),
    })
}

/// Run a live HTTP speedtest (Ookla first, automatic Cloudflare fallback if Ookla is blocked).
pub async fn run_speedtest(http: &reqwest::Client) -> Result<SpeedtestResult, BotError> {
    match run_ookla_speedtest(http).await {
        Ok(res) => Ok(res),
        Err(ookla_err) => {
            tracing::warn!(error = %ookla_err, "Ookla speedtest failed; falling back to Cloudflare edge");
            run_cloudflare_speedtest(http).await.map_err(|cf_err| {
                BotError::Download(format!(
                    "Ookla failed ({ookla_err}); fallback failed ({cf_err})"
                ))
            })
        }
    }
}

/// Handle `/speedtest` (alias `/sp`) using the WZML-style HTML card.
pub async fn handle_speedtest(http: &reqwest::Client, message: &GrMessage, secrets: &[String]) {
    let tpl = ui();
    let Ok(status_msg) = message
        .reply(html_message(tpl.get("speedtest.initializing")))
        .await
    else {
        return;
    };

    let result = match run_speedtest(http).await {
        Ok(r) => r,
        Err(err) => {
            let clean = escape_html(&redact_error(&err, secrets));
            let text = tpl.render("common.error_prefix", &[("error", &clean)]);
            let _ = status_msg.edit(html_message(&text)).await;
            return;
        }
    };

    let upload_speed = format!("{}/s", format_bytes(result.upload_bps.max(0.0) as u64));
    let download_speed = format!("{}/s", format_bytes(result.download_bps.max(0.0) as u64));
    let ping = format!("{:.2} ms", result.ping_ms);
    let data_sent = format_bytes(result.bytes_sent);
    let data_received = format_bytes(result.bytes_received);
    let srv_latency = format!("{:.2} ms", result.server.latency_ms);

    let text = tpl.render(
        "speedtest.body",
        &[
            ("upload", &upload_speed),
            ("download", &download_speed),
            ("ping", &ping),
            ("time", &result.timestamp_utc),
            ("data_sent", &data_sent),
            ("data_received", &data_received),
            ("server_name", &escape_html(&result.server.name)),
            ("server_country", &escape_html(&result.server.country)),
            ("server_cc", &escape_html(&result.server.cc)),
            ("server_sponsor", &escape_html(&result.server.sponsor)),
            ("server_latency", &srv_latency),
            ("server_lat", &escape_html(&result.server.lat)),
            ("server_lon", &escape_html(&result.server.lon)),
            ("client_ip", &escape_html(&result.client.ip)),
            ("client_lat", &escape_html(&result.client.lat)),
            ("client_lon", &escape_html(&result.client.lon)),
            ("client_country", &escape_html(&result.client.country)),
            ("client_isp", &escape_html(&result.client.isp)),
            ("client_rating", &escape_html(&result.client.isprating)),
        ],
    );

    let _ = status_msg.edit(html_message(&text)).await;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_speedtest_client_xml() {
        let xml = r#"<settings><client ip="1.2.3.4" lat="13.08" lon="80.27" isp="Test ISP" isprating="3.7" country="IN" /></settings>"#;
        let client = parse_client_config(xml).unwrap();
        assert_eq!(client.ip, "1.2.3.4");
        assert_eq!(client.isp, "Test ISP");
        assert_eq!(client.isprating, "3.7");
        assert_eq!(client.country, "IN");
    }

    #[test]
    fn parses_servers_and_upgrades_https() {
        let json = serde_json::json!([
            {
                "url": "http://example.com:8080/speedtest/upload.php",
                "name": "Chennai",
                "country": "India",
                "cc": "IN",
                "sponsor": "TestNet",
                "lat": "13.0827",
                "lon": "80.2707",
                "https_functional": 1
            }
        ]);
        let servers = parse_servers_json(&json);
        assert_eq!(servers.len(), 1);
        assert_eq!(
            servers[0].upload_url,
            "https://example.com:8080/speedtest/upload.php"
        );
        assert_eq!(
            sibling_url(&servers[0].upload_url, "latency.txt"),
            "https://example.com:8080/speedtest/latency.txt"
        );
    }

    #[test]
    fn utc_timestamp_has_iso_shape() {
        let ts = utc_timestamp_now();
        assert_eq!(ts.len(), 20);
        assert!(ts.ends_with('Z'));
    }

    #[test]
    fn candidate_upload_urls_includes_443_and_http_fallbacks_for_8080() {
        let urls = candidate_upload_urls("https://example.com:8080/speedtest/upload.php");
        assert_eq!(
            urls,
            vec![
                "https://example.com:8080/speedtest/upload.php",
                "https://example.com/speedtest/upload.php",
                "http://example.com:8080/speedtest/upload.php",
            ]
        );
    }
}
