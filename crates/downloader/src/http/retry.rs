//! Retry policy with exponential backoff and `Retry-After` support.

use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::HeaderMap;

/// Return `true` when an HTTP status code is transient and safe to retry.
#[must_use]
pub fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_EARLY
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

/// Extract numeric `Retry-After` delay in seconds (capped at 60s).
#[must_use]
pub fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    raw.parse::<u64>().ok().map(|s| s.min(60))
}

/// Compute exponential backoff delay (0.5s, 1s, 2s, 4s, ... capped at 30s) with small jitter.
#[must_use]
pub fn backoff_delay(attempt: usize, retry_after_secs: Option<u64>, seed: u64) -> Duration {
    if let Some(secs) = retry_after_secs {
        return Duration::from_secs(secs.max(1));
    }
    let exp = u32::try_from(attempt.min(6)).unwrap_or(6);
    let base_ms = 500u64.saturating_mul(1u64 << exp).min(30_000);
    let jitter_ms = seed % 250;
    Duration::from_millis(base_ms + jitter_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_retryable_statuses_and_backoff() {
        assert!(is_retryable_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_status(StatusCode::BAD_GATEWAY));
        assert!(!is_retryable_status(StatusCode::NOT_FOUND));
        assert!(!is_retryable_status(StatusCode::FORBIDDEN));

        assert_eq!(backoff_delay(0, Some(5), 0), Duration::from_secs(5));
        let d0 = backoff_delay(0, None, 100);
        let d1 = backoff_delay(1, None, 100);
        assert!(d1 > d0);
        assert!(backoff_delay(20, None, 0) <= Duration::from_millis(30_250));
    }
}
