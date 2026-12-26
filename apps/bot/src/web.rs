//! Lightweight built-in HTTP health server (`BASE_URL_PORT` / `PORT`, default `8080`).
//!
//! Serves `GET /` with an HTML page confirming the bot is running, plus `GET /health`
//! JSON for container/cloud health probes. Zero extra crates (`tokio::net::TcpListener`).

use std::sync::Arc;
use std::time::Duration;

use mltb_core::escape_html;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_REQUEST_BYTES: usize = 4096;
const MAX_CONCURRENT_CONNECTIONS: usize = 64;

/// Spawn the HTTP health server on `0.0.0.0:<port>` until `shutdown_rx` becomes `true`.
///
/// Returns `None` when `port == 0`. Bind errors are logged and never crash the bot.
pub fn spawn_health_server(
    port: u16,
    bot_username: String,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    if port == 0 {
        return None;
    }
    Some(tokio::spawn(async move {
        let addr = format!("0.0.0.0:{port}");
        let listener = match TcpListener::bind(&addr).await {
            Ok(l) => l,
            Err(err) => {
                warn!(addr = %addr, error = %err, "failed to bind web health server");
                return;
            }
        };
        let bound = listener
            .local_addr()
            .map_or_else(|_| addr.clone(), |a| a.to_string());
        let conn_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
        info!(addr = %bound, "Web health server listening.");

        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _)) => {
                            let Ok(permit) = Arc::clone(&conn_permits).try_acquire_owned() else {
                                warn!("web health server connection limit reached; dropping socket");
                                drop(stream);
                                continue;
                            };
                            let user = bot_username.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                handle_connection(stream, &user).await;
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "web health server accept error");
                        }
                    }
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
        info!(addr = %bound, "Web health server stopped.");
    }))
}

async fn handle_connection(mut stream: TcpStream, bot_username: &str) {
    let mut buf = [0u8; MAX_REQUEST_BYTES];
    let n = match tokio::time::timeout(IO_TIMEOUT, stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let (status, content_type, body, head_only) = build_response(&req, bot_username);
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        if !head_only {
            stream.write_all(&body).await?;
        }
        stream.flush().await
    })
    .await;
}

/// Build an HTTP response tuple `(status, content_type, body, head_only)`.
#[must_use]
pub fn build_response(
    request_head: &str,
    bot_username: &str,
) -> (&'static str, &'static str, Vec<u8>, bool) {
    let first_line = request_head.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("/");
    let path = raw_target.split('?').next().unwrap_or(raw_target);

    let head_only = method == "HEAD";
    if method != "GET" && !head_only {
        return (
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            b"Method Not Allowed\n".to_vec(),
            false,
        );
    }

    match path {
        "/" => {
            let safe_bot = escape_html(bot_username.trim().trim_start_matches('@'));
            let bot_line = if safe_bot.is_empty() {
                String::new()
            } else {
                format!("<p class=\"meta\">@{safe_bot}</p>")
            };
            let html = format!(
                "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<title>mltb-bot</title>\
<style>body{{margin:0;min-height:100vh;display:grid;place-items:center;font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0}}\
.card{{padding:2rem 2.5rem;border-radius:16px;background:#1e293b;text-align:center;box-shadow:0 10px 30px rgba(0,0,0,.35)}}\
.badge{{display:inline-block;padding:.25rem .75rem;border-radius:999px;background:#16a34a;color:#fff;font-size:.8rem;font-weight:600;letter-spacing:.05em}}\
h1{{margin:1rem 0 .25rem;font-size:1.5rem}}\
.meta{{margin:.25rem 0 0;color:#94a3b8;font-size:.95rem}}</style></head>\
<body><main class=\"card\"><span class=\"badge\">ONLINE</span>\
<h1>Running bot successfully</h1>{bot_line}\
<p class=\"meta\">mltb-bot v{}</p></main></body></html>",
                mltb_core::constants::VERSION
            );
            (
                "200 OK",
                "text/html; charset=utf-8",
                html.into_bytes(),
                head_only,
            )
        }
        "/health" | "/healthz" => (
            "200 OK",
            "application/json",
            br#"{"status":"ok","message":"Running bot successfully"}"#.to_vec(),
            head_only,
        ),
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            b"Not Found\n".to_vec(),
            head_only,
        ),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn routes_root_health_404_and_405() {
        let (st, ct, body, head) =
            build_response("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n", "FondnessLBot");
        assert_eq!(st, "200 OK");
        assert!(ct.starts_with("text/html"));
        assert!(!head);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("Running bot successfully"));
        assert!(text.contains("@FondnessLBot"));

        let (st, _, _, head) = build_response("HEAD / HTTP/1.1\r\n\r\n", "");
        assert_eq!(st, "200 OK");
        assert!(head);

        let (st, ct, body, _) = build_response("GET /health?check=1 HTTP/1.1\r\n\r\n", "");
        assert_eq!(st, "200 OK");
        assert_eq!(ct, "application/json");
        assert!(
            String::from_utf8(body)
                .unwrap()
                .contains("Running bot successfully")
        );

        let (st, _, _, _) = build_response("GET /nope HTTP/1.1\r\n\r\n", "");
        assert_eq!(st, "404 Not Found");

        let (st, _, _, _) = build_response("POST / HTTP/1.1\r\n\r\n", "");
        assert_eq!(st, "405 Method Not Allowed");
    }

    #[tokio::test]
    async fn health_server_serves_root_and_shuts_down() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let (tx, rx) = watch::channel(false);
        let task = spawn_health_server(port, "TestBot".into(), rx).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        sock.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        sock.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"));
        assert!(resp.contains("Running bot successfully"));

        let _ = tx.send(true);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }
}
