//! SSRF-hardened `reqwest` redirect policy and DNS resolver enforcing IP checks
//! on every redirect hop and pinning connections to the validated resolved IP.

use std::net::IpAddr;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;

/// Custom `reqwest` DNS resolver backed by [`mltb_security::resolve_public_host_port`].
///
/// Because `reqwest` connects directly to the socket addresses returned here, the IP
/// checked against the SSRF blocklist is guaranteed to be the IP connected to.
#[derive(Debug, Clone, Copy)]
pub struct SsrfDnsResolver {
    allow_private: bool,
}

impl SsrfDnsResolver {
    /// Construct a new SSRF-enforcing DNS resolver.
    #[must_use]
    pub const fn new(allow_private: bool) -> Self {
        Self { allow_private }
    }
}

impl Resolve for SsrfDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let allow_private = self.allow_private;
        Box::pin(async move {
            let addrs = mltb_security::resolve_public_host_port(&host, 0, allow_private)
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::from(e) })?;
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

/// Build a `reqwest` redirect policy that validates every hop when `allow_private` is `false`.
///
/// Rejects non-`http`/`https` schemes, `localhost`/`.localhost`/`.local` hostnames, and
/// blocked IP literals (including bracketed IPv6). Hostnames are validated again at connect
/// time by [`SsrfDnsResolver`].
#[must_use]
pub fn ssrf_redirect_policy(max_redirects: usize, allow_private: bool) -> Policy {
    if allow_private {
        return Policy::limited(max_redirects);
    }
    Policy::custom(move |attempt| {
        if attempt.previous().len() >= max_redirects {
            return attempt.error("too many redirects");
        }
        let next = attempt.url();
        match next.scheme() {
            "http" | "https" => {}
            scheme => {
                let msg = format!("SSRF guard blocked redirect scheme: {scheme}");
                return attempt.error(msg);
            }
        }
        let Some(raw_host) = next.host_str() else {
            return attempt.error("SSRF guard blocked redirect missing host");
        };
        let host = raw_host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .trim();
        let lower = host.to_ascii_lowercase();
        if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
            let msg = format!("SSRF guard blocked redirect to local host: {host}");
            return attempt.error(msg);
        }
        if let Ok(ip) = host.parse::<IpAddr>()
            && mltb_security::is_blocked_ip(ip)
        {
            let msg = format!("SSRF guard blocked redirect to private/local IP: {ip}");
            return attempt.error(msg);
        }
        attempt.follow()
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::net::SocketAddr;
    use std::str::FromStr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use reqwest::Client;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::http::{HttpDownloadConfig, probe_url};

    /// Test-only DNS resolver mapping `mock-public.test` to a local mock server so
    /// we can test `ssrf_redirect_policy(15, false)` on a `HEAD -> 200`, `GET -> 302 127.0.0.1` flow.
    struct MockHostResolver {
        target: SocketAddr,
    }

    impl Resolve for MockHostResolver {
        fn resolve(&self, _name: Name) -> Resolving {
            let addr = self.target;
            Box::pin(async move {
                let iter: Addrs = Box::new(std::iter::once(addr));
                Ok(iter)
            })
        }
    }

    async fn spawn_head_ok_get_redirect_server(redirect_location: String) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let loc = redirect_location.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("HEAD ") {
                        let resp = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else {
                        let resp = format!(
                            "HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });
        addr
    }

    async fn spawn_internal_target_server(hit: Arc<AtomicBool>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                hit.store(true, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp =
                    "HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret";
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        addr
    }

    #[tokio::test]
    async fn blocks_get_redirect_to_loopback_after_normal_head() {
        let internal_hit = Arc::new(AtomicBool::new(false));
        let internal_addr = spawn_internal_target_server(Arc::clone(&internal_hit)).await;
        let redirect_url = format!("http://{internal_addr}/secret");
        let front_addr = spawn_head_ok_get_redirect_server(redirect_url).await;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .dns_resolver(Arc::new(MockHostResolver { target: front_addr }))
            .redirect(ssrf_redirect_policy(15, false))
            .build()
            .unwrap();

        let url = format!("http://mock-public.test:{}/file.bin", front_addr.port());
        let probe = probe_url(&client, &url, &HttpDownloadConfig::default())
            .await
            .unwrap();
        assert_eq!(probe.total_size, Some(5));

        let err = client
            .get(&probe.final_url)
            .send()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("SSRF guard blocked redirect") || !internal_hit.load(Ordering::SeqCst),
            "unexpected redirect result: {err}"
        );
        assert!(
            !internal_hit.load(Ordering::SeqCst),
            "internal 127.0.0.1 target must not be contacted"
        );
    }

    #[tokio::test]
    async fn allows_get_redirect_to_loopback_when_allow_private_true() {
        let internal_hit = Arc::new(AtomicBool::new(false));
        let internal_addr = spawn_internal_target_server(Arc::clone(&internal_hit)).await;
        let redirect_url = format!("http://{internal_addr}/secret");
        let front_addr = spawn_head_ok_get_redirect_server(redirect_url).await;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .dns_resolver(Arc::new(SsrfDnsResolver::new(true)))
            .redirect(ssrf_redirect_policy(15, true))
            .build()
            .unwrap();

        let url = format!("http://127.0.0.1:{}/file.bin", front_addr.port());
        let body = client.get(&url).send().await.unwrap().text().await.unwrap();
        assert_eq!(body, "secret");
        assert!(internal_hit.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn dns_resolver_blocks_local_host_unless_allowed() {
        let strict = SsrfDnsResolver::new(false);
        let name = Name::from_str("localhost").unwrap();
        assert!(strict.resolve(name).await.is_err());

        let name2 = Name::from_str("127.0.0.1").unwrap();
        assert!(strict.resolve(name2).await.is_err());

        let permissive = SsrfDnsResolver::new(true);
        let name3 = Name::from_str("127.0.0.1").unwrap();
        let addrs: Vec<SocketAddr> = permissive.resolve(name3).await.unwrap().collect();
        assert_eq!(addrs, vec!["127.0.0.1:0".parse().unwrap()]);
    }
}
