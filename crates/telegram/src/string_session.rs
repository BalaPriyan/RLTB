//! Pure-Rust decoder for `USER_SESSION_STRING` (Pyrogram v1/v2 and Telethon v1)
//! producing an in-memory [`grammers_session::storages::MemorySession`].
//!
//! Secrets (`USER_SESSION_STRING` and the 256-byte MTProto `auth_key`) are never echoed
//! in errors or logs and are never persisted to MongoDB.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
use std::sync::Arc;

use grammers_session::SessionData;
use grammers_session::storages::MemorySession;
use mltb_core::BotError;

const AUTH_KEY_LEN: usize = 256;
const TELETHON_IPV4_LEN: usize = 1 + 4 + 2 + AUTH_KEY_LEN; // 263
const TELETHON_IPV6_LEN: usize = 1 + 16 + 2 + AUTH_KEY_LEN; // 275
const PYROGRAM_V1_LEN: usize = 1 + 1 + AUTH_KEY_LEN + 4 + 1; // 262
const PYROGRAM_V2_LEN: usize = 1 + 4 + 1 + AUTH_KEY_LEN + 8 + 1; // 271

/// Decoded format family of a user session string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFormat {
    TelethonV1,
    PyrogramV1,
    PyrogramV2,
}

/// Decoded MTProto user session parameters prior to building [`MemorySession`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedUserSession {
    pub format: SessionFormat,
    pub dc_id: i32,
    pub ipv4_override: Option<SocketAddrV4>,
    pub ipv6_override: Option<SocketAddrV6>,
    pub auth_key: [u8; AUTH_KEY_LEN],
    pub user_id: Option<i64>,
    pub is_bot: bool,
    pub test_mode: bool,
}

/// Decode a standard or URL-safe Base64 string (with or without `=` padding).
///
/// Never echoes the input string on error.
fn decode_base64_urlsafe(input: &str) -> Result<Vec<u8>, BotError> {
    let clean = input.trim();
    if clean.is_empty() {
        return Err(BotError::Config("USER_SESSION_STRING is empty".into()));
    }
    let unpadded = clean.trim_end_matches('=');
    let pad_len = clean.len().saturating_sub(unpadded.len());
    if pad_len > 2 || unpadded.len() % 4 == 1 {
        return Err(BotError::Config(
            "USER_SESSION_STRING has invalid base64 length".into(),
        ));
    }

    let mut out = Vec::with_capacity((unpadded.len() * 3) / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;

    for b in unpadded.bytes() {
        let val: u32 = match b {
            b'A'..=b'Z' => u32::from(b - b'A'),
            b'a'..=b'z' => u32::from(b - b'a' + 26),
            b'0'..=b'9' => u32::from(b - b'0' + 52),
            b'-' | b'+' => 62,
            b'_' | b'/' => 63,
            _ => {
                return Err(BotError::Config(
                    "USER_SESSION_STRING contains invalid base64 characters".into(),
                ));
            }
        };
        buf = (buf << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Ok(out)
}

fn copy_auth_key(slice: &[u8]) -> Result<[u8; AUTH_KEY_LEN], BotError> {
    if slice.len() != AUTH_KEY_LEN {
        return Err(BotError::Config(
            "USER_SESSION_STRING auth key has invalid length".into(),
        ));
    }
    let mut key = [0u8; AUTH_KEY_LEN];
    key.copy_from_slice(slice);
    if key.iter().all(|&b| b == 0) {
        return Err(BotError::Config(
            "USER_SESSION_STRING contains an all-zero auth key".into(),
        ));
    }
    Ok(key)
}

/// Auto-detect and decode a Telethon v1, Pyrogram v2, or Pyrogram v1 session string.
///
/// Rejects bot sessions, test-DC sessions, and out-of-range DC IDs (`1..=5`) without
/// exposing any secret material in the error message.
pub fn decode_user_session(raw: &str) -> Result<DecodedUserSession, BotError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(BotError::Config("USER_SESSION_STRING is empty".into()));
    }

    // Telethon v1 strings begin with version character `'1'`. Note that base64 of
    // Pyrogram strings starts with DC ID 1..=5 shifted by 2 -> `'A'`..`'B'`, never `'1'`.
    if let Some(rest) = trimmed.strip_prefix('1') {
        let bytes = decode_base64_urlsafe(rest)?;
        let decoded = match bytes.len() {
            TELETHON_IPV4_LEN => {
                let dc_id = i32::from(bytes[0]);
                let ip = Ipv4Addr::new(bytes[1], bytes[2], bytes[3], bytes[4]);
                let port = u16::from_be_bytes([bytes[5], bytes[6]]);
                let auth_key = copy_auth_key(&bytes[7..])?;
                DecodedUserSession {
                    format: SessionFormat::TelethonV1,
                    dc_id,
                    ipv4_override: (port > 0).then(|| SocketAddrV4::new(ip, port)),
                    ipv6_override: None,
                    auth_key,
                    user_id: None,
                    is_bot: false,
                    test_mode: false,
                }
            }
            TELETHON_IPV6_LEN => {
                let dc_id = i32::from(bytes[0]);
                let mut ip_bytes = [0u8; 16];
                ip_bytes.copy_from_slice(&bytes[1..17]);
                let ip = Ipv6Addr::from(ip_bytes);
                let port = u16::from_be_bytes([bytes[17], bytes[18]]);
                let auth_key = copy_auth_key(&bytes[19..])?;
                DecodedUserSession {
                    format: SessionFormat::TelethonV1,
                    dc_id,
                    ipv4_override: None,
                    ipv6_override: (port > 0).then(|| SocketAddrV6::new(ip, port, 0, 0)),
                    auth_key,
                    user_id: None,
                    is_bot: false,
                    test_mode: false,
                }
            }
            len => {
                return Err(BotError::Config(format!(
                    "unsupported Telethon USER_SESSION_STRING payload length ({len} bytes)"
                )));
            }
        };
        return validate_decoded(decoded);
    }

    let bytes = decode_base64_urlsafe(trimmed)?;
    let decoded = match bytes.len() {
        PYROGRAM_V2_LEN => {
            // >BI?256sQ?
            let dc_id = i32::from(bytes[0]);
            let _api_id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
            let test_mode = bytes[5] != 0;
            let auth_key = copy_auth_key(&bytes[6..6 + AUTH_KEY_LEN])?;
            let uid_offset = 6 + AUTH_KEY_LEN;
            let uid = u64::from_be_bytes([
                bytes[uid_offset],
                bytes[uid_offset + 1],
                bytes[uid_offset + 2],
                bytes[uid_offset + 3],
                bytes[uid_offset + 4],
                bytes[uid_offset + 5],
                bytes[uid_offset + 6],
                bytes[uid_offset + 7],
            ]);
            let is_bot = bytes[uid_offset + 8] != 0;
            DecodedUserSession {
                format: SessionFormat::PyrogramV2,
                dc_id,
                ipv4_override: None,
                ipv6_override: None,
                auth_key,
                user_id: i64::try_from(uid).ok().filter(|&v| v > 0),
                is_bot,
                test_mode,
            }
        }
        PYROGRAM_V1_LEN => {
            // >B?256sI?
            let dc_id = i32::from(bytes[0]);
            let test_mode = bytes[1] != 0;
            let auth_key = copy_auth_key(&bytes[2..2 + AUTH_KEY_LEN])?;
            let uid_offset = 2 + AUTH_KEY_LEN;
            let uid = u32::from_be_bytes([
                bytes[uid_offset],
                bytes[uid_offset + 1],
                bytes[uid_offset + 2],
                bytes[uid_offset + 3],
            ]);
            let is_bot = bytes[uid_offset + 4] != 0;
            DecodedUserSession {
                format: SessionFormat::PyrogramV1,
                dc_id,
                ipv4_override: None,
                ipv6_override: None,
                auth_key,
                user_id: Some(i64::from(uid)).filter(|&v| v > 0),
                is_bot,
                test_mode,
            }
        }
        len => {
            return Err(BotError::Config(format!(
                "unsupported USER_SESSION_STRING format/length ({len} bytes); expected Pyrogram v1/v2 or Telethon v1"
            )));
        }
    };

    validate_decoded(decoded)
}

fn validate_decoded(decoded: DecodedUserSession) -> Result<DecodedUserSession, BotError> {
    if !(1..=5).contains(&decoded.dc_id) {
        return Err(BotError::Config(format!(
            "USER_SESSION_STRING specifies unsupported DC ID {} (expected 1..=5)",
            decoded.dc_id
        )));
    }
    if decoded.is_bot {
        return Err(BotError::Config(
            "USER_SESSION_STRING belongs to a bot account; a Telegram Premium user session is required".into(),
        ));
    }
    if decoded.test_mode {
        return Err(BotError::Config(
            "USER_SESSION_STRING is for a Telegram test DC; production user session is required"
                .into(),
        ));
    }
    Ok(decoded)
}

/// Build an in-memory [`MemorySession`] initialized from `USER_SESSION_STRING`.
pub fn build_user_memory_session(
    raw: &str,
) -> Result<(Arc<MemorySession>, SessionFormat), BotError> {
    let decoded = decode_user_session(raw)?;
    let mut data = SessionData {
        home_dc: decoded.dc_id,
        ..SessionData::default()
    };
    let dc = data.dc_options.get_mut(&decoded.dc_id).ok_or_else(|| {
        BotError::Config(format!("missing static DC {} configuration", decoded.dc_id))
    })?;
    if let Some(ipv4) = decoded.ipv4_override {
        dc.ipv4 = ipv4;
    }
    if let Some(ipv6) = decoded.ipv6_override {
        dc.ipv6 = ipv6;
    }
    dc.auth_key = Some(decoded.auth_key);
    Ok((Arc::new(MemorySession::from(data)), decoded.format))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use grammers_session::Session;

    use super::*;

    fn encode_b64url(bytes: &[u8], padded: bool) -> String {
        const TBL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b0 = chunk[0];
            let b1 = chunk.get(1).copied().unwrap_or(0);
            let b2 = chunk.get(2).copied().unwrap_or(0);
            let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
            out.push(TBL[((n >> 18) & 63) as usize] as char);
            out.push(TBL[((n >> 12) & 63) as usize] as char);
            if chunk.len() > 1 {
                out.push(TBL[((n >> 6) & 63) as usize] as char);
            } else if padded {
                out.push('=');
            }
            if chunk.len() > 2 {
                out.push(TBL[(n & 63) as usize] as char);
            } else if padded {
                out.push('=');
            }
        }
        out
    }

    fn sample_key() -> [u8; AUTH_KEY_LEN] {
        let mut key = [0u8; AUTH_KEY_LEN];
        for (i, b) in key.iter_mut().enumerate() {
            *b = ((i * 7 + 13) % 251) as u8;
        }
        key
    }

    #[test]
    fn decodes_pyrogram_v2_and_v1_sessions() {
        let key = sample_key();

        // Pyrogram v2: >BI?256sQ?
        let mut raw_v2 = Vec::new();
        raw_v2.push(5u8); // DC 5
        raw_v2.extend_from_slice(&123_456u32.to_be_bytes());
        raw_v2.push(0u8); // test_mode = false
        raw_v2.extend_from_slice(&key);
        raw_v2.extend_from_slice(&9_876_543_210u64.to_be_bytes());
        raw_v2.push(0u8); // is_bot = false
        assert_eq!(raw_v2.len(), PYROGRAM_V2_LEN);

        let s_v2 = encode_b64url(&raw_v2, false);
        let (sess, fmt) = build_user_memory_session(&s_v2).unwrap();
        assert_eq!(fmt, SessionFormat::PyrogramV2);
        assert_eq!(sess.home_dc_id().unwrap(), 5);
        assert_eq!(sess.dc_option(5).unwrap().unwrap().auth_key, Some(key));

        // Pyrogram v1: >B?256sI?
        let mut raw_v1 = Vec::new();
        raw_v1.push(2u8);
        raw_v1.push(0u8);
        raw_v1.extend_from_slice(&key);
        raw_v1.extend_from_slice(&42_000u32.to_be_bytes());
        raw_v1.push(0u8);
        assert_eq!(raw_v1.len(), PYROGRAM_V1_LEN);

        let s_v1 = encode_b64url(&raw_v1, false);
        let decoded_v1 = decode_user_session(&s_v1).unwrap();
        assert_eq!(decoded_v1.format, SessionFormat::PyrogramV1);
        assert_eq!(decoded_v1.dc_id, 2);
        assert_eq!(decoded_v1.user_id, Some(42_000));
        assert_eq!(decoded_v1.auth_key, key);
    }

    #[test]
    fn decodes_telethon_v1_ipv4_and_ipv6_sessions() {
        let key = sample_key();

        // Telethon v1 IPv4
        let mut raw4 = Vec::new();
        raw4.push(4u8);
        raw4.extend_from_slice(&[149, 154, 167, 92]);
        raw4.extend_from_slice(&443u16.to_be_bytes());
        raw4.extend_from_slice(&key);
        let s4 = format!("1{}", encode_b64url(&raw4, true));
        let (sess4, fmt4) = build_user_memory_session(&s4).unwrap();
        assert_eq!(fmt4, SessionFormat::TelethonV1);
        assert_eq!(sess4.home_dc_id().unwrap(), 4);
        let dc4 = sess4.dc_option(4).unwrap().unwrap();
        assert_eq!(dc4.ipv4, "149.154.167.92:443".parse().unwrap());
        assert_eq!(dc4.auth_key, Some(key));

        // Telethon v1 IPv6
        let mut raw6 = Vec::new();
        raw6.push(5u8);
        let ip6: Ipv6Addr = "2001:b28:f23f:f005::a".parse().unwrap();
        raw6.extend_from_slice(&ip6.octets());
        raw6.extend_from_slice(&443u16.to_be_bytes());
        raw6.extend_from_slice(&key);
        let s6 = format!("1{}", encode_b64url(&raw6, true));
        let (sess6, fmt6) = build_user_memory_session(&s6).unwrap();
        assert_eq!(fmt6, SessionFormat::TelethonV1);
        assert_eq!(
            sess6.dc_option(5).unwrap().unwrap().ipv6,
            "[2001:b28:f23f:f005::a]:443".parse().unwrap()
        );
    }

    #[test]
    fn rejects_invalid_bot_test_and_secret_leaking_errors() {
        let key = sample_key();

        // Bot Pyrogram v2 session must be rejected.
        let mut bot_v2 = Vec::new();
        bot_v2.push(2u8);
        bot_v2.extend_from_slice(&123u32.to_be_bytes());
        bot_v2.push(0u8);
        bot_v2.extend_from_slice(&key);
        bot_v2.extend_from_slice(&999u64.to_be_bytes());
        bot_v2.push(1u8); // is_bot = true
        let secret_str = encode_b64url(&bot_v2, false);
        let err = decode_user_session(&secret_str).unwrap_err().to_string();
        assert!(err.contains("bot account"), "unexpected err: {err}");
        assert!(!err.contains(&secret_str[..20]));

        // Bad base64 must never echo input.
        let bad = "1not_valid_base64!!!@@@";
        let err2 = decode_user_session(bad).unwrap_err().to_string();
        assert!(!err2.contains("@@@"));

        // Invalid DC ID.
        let mut bad_dc = vec![9u8, 149, 154, 167, 41, 1, 187];
        bad_dc.extend_from_slice(&key);
        let bad_dc_str = format!("1{}", encode_b64url(&bad_dc, true));
        let err3 = decode_user_session(&bad_dc_str).unwrap_err().to_string();
        assert!(err3.contains("unsupported DC ID"), "unexpected: {err3}");
    }
}
