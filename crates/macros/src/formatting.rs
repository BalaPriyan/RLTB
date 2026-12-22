//! Compact duration and latency formatting macros.

/// Format elapsed seconds (`u64`) into a compact string such as `1d2h3m4s` (or `0s`).
#[macro_export]
macro_rules! format_duration_compact {
    ($secs:expr $(,)?) => {{
        let total: u64 = $secs;
        if total == 0 {
            ::std::string::String::from("0s")
        } else {
            let periods: [(&str, u64); 4] = [("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1)];
            let mut remaining = total;
            let mut out = ::std::string::String::new();
            for (suffix, unit_secs) in periods {
                if remaining >= unit_secs {
                    let value = remaining / unit_secs;
                    remaining %= unit_secs;
                    out.push_str(&::std::format!("{value}{suffix}"));
                }
            }
            out
        }
    }};
}

/// Format elapsed milliseconds since a `std::time::Instant` as `"<N> ms"`.
#[macro_export]
macro_rules! elapsed_ms_text {
    ($instant:expr $(,)?) => {
        ::std::format!("{} ms", $instant.elapsed().as_millis())
    };
}

pub use crate::{elapsed_ms_text, format_duration_compact};
