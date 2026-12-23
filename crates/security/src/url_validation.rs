//! SSRF protection helpers blocking loopback, private, link-local, and metadata endpoints
//! for user-supplied HTTP/HTTPS, RSS, FTP, and SFTP URLs.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Return `true` when `ALLOW_PRIVATE_URLS` is explicitly enabled (`true`/`1`/`yes`/`on`).
/// Defaults to `false` (fail-closed) for production safety.
#[must_use]
pub fn allow_private_urls_from_env() -> bool {
    std::env::var("ALLOW_PRIVATE_URLS").ok().is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "true" | "1" | "yes" | "on"
        )
    })
}

/// Return `true` if `ip` points to a local, private, link-local, metadata, or reserved network.
#[must_use]
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

fn is_blocked_ipv4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_unspecified()
        || o[0] == 0
        // Carrier-grade NAT (100.64.0.0/10)
        || (o[0] == 100 && (64..=127).contains(&o[1]))
        // Cloud metadata alias (169.254.169.254 already covered by link-local)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        || (o[0] == 198 && (18..=19).contains(&o[1]))
        // Reserved for future use (240.0.0.0/4)
        || o[0] >= 240
}

fn is_blocked_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_blocked_ipv4(mapped);
    }
    let segs = ip.segments();
    // Deprecated IPv4-compatible IPv6 (::/96) covers ::, ::1, and ::a.b.c.d.
    let is_ipv4_compat = segs[0..6] == [0; 6];
    // NAT64 well-known prefix (64:ff9b::/96).
    let is_nat64 = segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2..6] == [0; 4];
    // 6to4 prefix (2002::/16).
    let is_6to4 = segs[0] == 0x2002;
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || is_ipv4_compat
        || is_nat64
        || is_6to4
        // Unique local address (fc00::/7)
        || (segs[0] & 0xfe00) == 0xfc00
        // Link-local unicast (fe80::/10)
        || (segs[0] & 0xffc0) == 0xfe80
}

/// Extract `(host, port)` from a URL with optional credentials (`user:pass@`), IPv6 brackets,
/// path, query, or fragment.
pub fn extract_url_host_port(url: &str, default_port: u16) -> Result<(String, u16), String> {
    let trimmed = url.trim();
    let (scheme, rest) = trimmed
        .split_once("://")
        .ok_or_else(|| "URL is missing scheme".to_owned())?;
    let inferred_default = match scheme.to_ascii_lowercase().as_str() {
        "https" => 443,
        "http" => 80,
        "ftp" | "ftps" => 21,
        "sftp" => 22,
        _ => default_port,
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, hp)| hp)
        .trim();
    if host_port.is_empty() {
        return Err("URL is missing host".to_owned());
    }
    if let Some(v6) = host_port.strip_prefix('[') {
        let (host, after) = v6
            .split_once(']')
            .ok_or_else(|| "invalid IPv6 host in URL".to_owned())?;
        let port = match after.strip_prefix(':') {
            Some(p) => p
                .parse::<u16>()
                .map_err(|_| "invalid port in URL".to_owned())?,
            None => inferred_default,
        };
        return Ok((host.to_owned(), port));
    }
    if let Some((host, p)) = host_port.rsplit_once(':')
        && !host.is_empty()
        && p.chars().all(|c| c.is_ascii_digit())
    {
        let port = p
            .parse::<u16>()
            .map_err(|_| "invalid port in URL".to_owned())?;
        return Ok((host.to_owned(), port));
    }
    Ok((host_port.to_owned(), inferred_default))
}

/// Resolve `(host, port)` and return verified socket addresses, rejecting any private, loopback,
/// link-local, or metadata IP unless `allow_private` is `true`.
pub async fn resolve_public_host_port(
    host: &str,
    port: u16,
    allow_private: bool,
) -> Result<Vec<SocketAddr>, String> {
    let host = host.trim();
    if host.is_empty() {
        return Err("URL is missing host".to_owned());
    }
    if !allow_private {
        // Reject bare localhost aliases immediately before DNS lookup.
        let lower = host.to_ascii_lowercase();
        if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
            return Err(format!("SSRF guard blocked local host: {host}"));
        }
    }
    // Check literal IP directly without DNS round-trip.
    if let Ok(ip) = host.parse::<IpAddr>() {
        if !allow_private && is_blocked_ip(ip) {
            return Err(format!("SSRF guard blocked private/local IP: {ip}"));
        }
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| format!("DNS resolution failed for {host}: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("DNS returned no addresses for {host}"));
    }
    if !allow_private {
        for addr in &addrs {
            if is_blocked_ip(addr.ip()) {
                return Err(format!(
                    "SSRF guard blocked private/local IP {} for host {host}",
                    addr.ip()
                ));
            }
        }
    }
    Ok(addrs)
}

/// Resolve `url`'s host via DNS and reject any private, loopback, link-local, or metadata IP
/// unless `allow_private` is `true`.
pub async fn ensure_public_url(
    url: &str,
    default_port: u16,
    allow_private: bool,
) -> Result<(), String> {
    if allow_private {
        return Ok(());
    }
    let (host, port) = extract_url_host_port(url, default_port)?;
    let _ = resolve_public_host_port(&host, port, false).await?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn blocks_private_loopback_metadata_and_mapped_ips() {
        assert!(is_blocked_ip("127.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("10.0.0.5".parse().unwrap()));
        assert!(is_blocked_ip("172.16.0.1".parse().unwrap()));
        assert!(is_blocked_ip("192.168.1.10".parse().unwrap()));
        assert!(is_blocked_ip("169.254.169.254".parse().unwrap()));
        assert!(is_blocked_ip("100.64.0.1".parse().unwrap()));
        assert!(is_blocked_ip("240.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("248.1.2.3".parse().unwrap()));
        assert!(is_blocked_ip("::1".parse().unwrap()));
        assert!(is_blocked_ip("::127.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("::10.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("64:ff9b::7f00:1".parse().unwrap()));
        assert!(is_blocked_ip("2002:7f00:1::".parse().unwrap()));
        assert!(is_blocked_ip("fe80::1".parse().unwrap()));
        assert!(is_blocked_ip("fc00::1".parse().unwrap()));
        assert!(is_blocked_ip("::ffff:127.0.0.1".parse().unwrap()));

        assert!(!is_blocked_ip("1.1.1.1".parse().unwrap()));
        assert!(!is_blocked_ip("93.184.216.34".parse().unwrap()));
        assert!(!is_blocked_ip(
            "2606:2800:220:1:248:1893:25c8:1946".parse().unwrap()
        ));
    }

    #[test]
    fn extracts_host_and_port_with_creds_and_ipv6() {
        assert_eq!(
            extract_url_host_port("https://example.com/a/b?x=1", 443).unwrap(),
            ("example.com".to_owned(), 443)
        );
        assert_eq!(
            extract_url_host_port("ftp://u:p@files.example.org:2121/x", 21).unwrap(),
            ("files.example.org".to_owned(), 2121)
        );
        assert_eq!(
            extract_url_host_port("http://[::1]:8080/test", 80).unwrap(),
            ("::1".to_owned(), 8080)
        );
    }

    #[tokio::test]
    async fn rejects_localhost_and_metadata_ip() {
        assert!(
            ensure_public_url("http://127.0.0.1:8080/x", 80, false)
                .await
                .is_err()
        );
        assert!(
            ensure_public_url("http://169.254.169.254/latest/meta-data/", 80, false)
                .await
                .is_err()
        );
        assert!(
            ensure_public_url("http://localhost/admin", 80, false)
                .await
                .is_err()
        );
        assert!(
            ensure_public_url("http://127.0.0.1:8080/x", 80, true)
                .await
                .is_ok()
        );
        assert_eq!(
            resolve_public_host_port("93.184.216.34", 21, false)
                .await
                .unwrap(),
            vec!["93.184.216.34:21".parse::<SocketAddr>().unwrap()]
        );
        assert!(
            resolve_public_host_port("127.0.0.1", 21, false)
                .await
                .is_err()
        );
        assert!(
            resolve_public_host_port("localhost", 22, false)
                .await
                .is_err()
        );
        assert_eq!(
            resolve_public_host_port("127.0.0.1", 21, true)
                .await
                .unwrap(),
            vec!["127.0.0.1:21".parse::<SocketAddr>().unwrap()]
        );
    }
}
