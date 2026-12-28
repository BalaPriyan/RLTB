//! Telegram `FloodWait` parsing and exponential/scaled backoff helper.

use std::future::Future;
use std::time::Duration;

use tokio::time::sleep;
use tracing::warn;

/// Extract wait seconds from a `grammers` RPC error string like either:
/// - `FLOOD_WAIT_42` / `FLOOD_PREMIUM_WAIT_10`
/// - `rpc error 420: FLOOD_WAIT caused by upload.getFile (value: 14)`
#[must_use]
pub fn parse_flood_wait_secs(err_text: &str) -> Option<u64> {
    // Legacy/raw Telegram format: FLOOD_WAIT_42
    for marker in ["FLOOD_WAIT_", "FLOOD_PREMIUM_WAIT_"] {
        if let Some(pos) = err_text.find(marker) {
            let digits: String = err_text[pos + marker.len()..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            if let Ok(secs) = digits.parse::<u64>() {
                return Some(secs);
            }
        }
    }
    // `grammers-mtsender` 0.12+ Display format:
    // `rpc error 420: FLOOD_WAIT caused by ... (value: 14)`
    if (err_text.contains("FLOOD_WAIT") || err_text.contains("FLOOD_PREMIUM_WAIT"))
        && let Some(pos) = err_text.find("(value:")
    {
        let rest = err_text[pos + "(value:".len()..].trim_start();
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if let Ok(secs) = digits.parse::<u64>() {
            return Some(secs);
        }
    }
    None
}

/// Compute the sleep duration matching Python MLTB (`value * 1.2`).
#[must_use]
pub fn flood_wait_delay(wait_secs: u64) -> Duration {
    let scaled = (wait_secs as f64 * 1.2).ceil() as u64;
    Duration::from_secs(scaled.max(1))
}

/// Retry an async Telegram call on `FloodWait` (sleeping `wait * 1.2`) up to `max_retries`.
pub async fn retry_on_flood_wait<T, E, F, Fut>(max_retries: usize, mut op: F) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut attempt = 0;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(err) => {
                if attempt < max_retries
                    && let Some(wait_secs) = parse_flood_wait_secs(&err.to_string())
                {
                    let delay = flood_wait_delay(wait_secs);
                    warn!(
                        wait_secs,
                        delay_secs = delay.as_secs(),
                        "Telegram FloodWait; sleeping"
                    );
                    sleep(delay).await;
                    attempt += 1;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_flood_wait_and_premium_wait() {
        assert_eq!(
            parse_flood_wait_secs("rpc error 420 FLOOD_WAIT_25"),
            Some(25)
        );
        assert_eq!(
            parse_flood_wait_secs("FLOOD_PREMIUM_WAIT_10 (caused by ...)"),
            Some(10)
        );
        assert_eq!(
            parse_flood_wait_secs("rpc error 420: FLOOD_WAIT caused by upload.getFile (value: 14)"),
            Some(14)
        );
        assert_eq!(
            parse_flood_wait_secs("rpc error 420: FLOOD_PREMIUM_WAIT (value: 7)"),
            Some(7)
        );
        assert_eq!(parse_flood_wait_secs("MESSAGE_NOT_MODIFIED"), None);
    }

    #[test]
    fn scales_delay_by_1_2x() {
        assert_eq!(flood_wait_delay(10), Duration::from_secs(12));
        assert_eq!(flood_wait_delay(0), Duration::from_secs(1));
    }
}
