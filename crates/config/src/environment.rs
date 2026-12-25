//! Environment variable parsing helpers.

use std::collections::HashSet;
use std::env;

use mltb_core::BotError;

/// Single literal substitution rule parsed from `NAME_SUBSTITUTE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameSubRule {
    pub find: String,
    pub replace: String,
    pub case_sensitive: bool,
}

/// Parse a space-separated list of Telegram chat/user IDs (supporting `chat_id|thread_id`).
pub fn parse_id_list(raw: &str, var_name: &str) -> Result<HashSet<i64>, BotError> {
    let mut ids = HashSet::new();
    for token in raw.split_whitespace() {
        let id_part = token.split('|').next().unwrap_or("").trim();
        if id_part.is_empty() {
            continue;
        }
        let id = id_part
            .parse::<i64>()
            .map_err(|e| BotError::Config(format!("invalid {var_name} id '{id_part}': {e}")))?;
        ids.insert(id);
    }
    Ok(ids)
}

/// Parse a space-separated list of authorized chat/user IDs (supporting `chat_id|thread_id`).
pub fn parse_authorized_chats(raw: &str) -> Result<HashSet<i64>, BotError> {
    parse_id_list(raw, "AUTHORIZED_CHATS")
}

/// Read and parse `AUTHORIZED_CHATS` from the process environment.
pub fn authorized_chats_from_env() -> Result<HashSet<i64>, BotError> {
    match env::var("AUTHORIZED_CHATS") {
        Ok(raw) => parse_authorized_chats(&raw),
        Err(_) => Ok(HashSet::new()),
    }
}

/// Read and parse `SUDO_USERS` from the process environment.
pub fn sudo_users_from_env() -> Result<HashSet<i64>, BotError> {
    match env::var("SUDO_USERS") {
        Ok(raw) => parse_id_list(&raw, "SUDO_USERS"),
        Err(_) => Ok(HashSet::new()),
    }
}

/// Parse an environment boolean (`true`/`false`/`1`/`0`/`yes`/`no`).
pub fn parse_bool(raw: &str, var_name: &str) -> Result<bool, BotError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => Ok(false),
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(BotError::Config(format!(
            "invalid boolean for {var_name}: '{other}'"
        ))),
    }
}

/// Read an optional boolean environment variable.
pub fn bool_from_env(var_name: &str, default: bool) -> Result<bool, BotError> {
    match env::var(var_name) {
        Ok(raw) if !raw.trim().is_empty() => parse_bool(&raw, var_name),
        _ => Ok(default),
    }
}

/// Parse a space-separated extension list (lowercased, leading dots stripped).
#[must_use]
pub fn parse_extensions(raw: &str) -> HashSet<String> {
    raw.split_whitespace()
        .map(|s| s.trim_start_matches('.').to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Parse a byte size string supporting raw integers or binary suffixes
/// (`B`, `K`/`KB`/`KiB`, `M`/`MB`/`MiB`, `G`/`GB`/`GiB`, `T`/`TB`/`TiB`).
#[must_use]
pub fn parse_size_bytes(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(n) = s.parse::<u64>() {
        return Some(n);
    }
    let split_idx = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num_str, unit_str) = s.split_at(split_idx);
    let num = num_str.trim().parse::<f64>().ok()?;
    if !num.is_finite() || num < 0.0 {
        return None;
    }
    let mult: f64 = match unit_str.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1.0,
        "k" | "kb" | "kib" => 1024.0,
        "m" | "mb" | "mib" => 1024.0 * 1024.0,
        "g" | "gb" | "gib" => 1024.0 * 1024.0 * 1024.0,
        "t" | "tb" | "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    let val = num * mult;
    if !val.is_finite() || val < 0.0 || val > u64::MAX as f64 {
        return None;
    }
    Some(val.round() as u64)
}

/// Parse pipe-separated `NAME_SUBSTITUTE` rules: `find/replace` or `find/replace/s`.
#[must_use]
pub fn parse_name_substitutions(raw: &str) -> Vec<NameSubRule> {
    raw.split('|')
        .filter_map(|entry| {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return None;
            }
            let parts: Vec<&str> = trimmed.split('/').collect();
            let find = parts.first().copied()?.to_owned();
            if find.is_empty() {
                return None;
            }
            let replace = parts.get(1).copied().unwrap_or("").to_owned();
            let case_sensitive = parts
                .get(2)
                .is_some_and(|flag| flag.trim().eq_ignore_ascii_case("s"));
            Some(NameSubRule {
                find,
                replace,
                case_sensitive,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_threaded_chat_ids() {
        let parsed = parse_authorized_chats("100 -100999|42  200").ok();
        assert_eq!(parsed, Some([100, -100999, 200].into_iter().collect()));
    }

    #[test]
    fn rejects_invalid_chat_id() {
        assert!(parse_authorized_chats("100 not-a-number").is_err());
    }

    #[test]
    fn parses_bools_extensions_and_substitutions() {
        assert_eq!(parse_bool("true", "X").ok(), Some(true));
        assert_eq!(parse_bool("0", "X").ok(), Some(false));
        assert!(parse_bool("maybe", "X").is_err());

        let exts = parse_extensions(".MP4 mkv  NFO");
        assert!(exts.contains("mp4"));
        assert!(exts.contains("mkv"));
        assert!(exts.contains("nfo"));

        let rules = parse_name_substitutions("script/code/s | mirror/leech | remove");
        assert_eq!(rules.len(), 3);
        assert!(rules[0].case_sensitive);
        assert_eq!(rules[1].replace, "leech");
        assert!(!rules[1].case_sensitive);
        assert_eq!(rules[2].replace, "");
    }

    #[test]
    fn parses_human_and_raw_size_strings() {
        assert_eq!(parse_size_bytes("0"), Some(0));
        assert_eq!(parse_size_bytes("2097152000"), Some(2_097_152_000));
        assert_eq!(parse_size_bytes("500MB"), Some(500 * 1024 * 1024));
        assert_eq!(parse_size_bytes("1.5gb"), Some(1_610_612_736));
        assert_eq!(parse_size_bytes("2GiB"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(parse_size_bytes("4G"), Some(4 * 1024 * 1024 * 1024));
        assert_eq!(parse_size_bytes("1024k"), Some(1024 * 1024));
        assert_eq!(parse_size_bytes(""), None);
        assert_eq!(parse_size_bytes("-5"), None);
        assert_eq!(parse_size_bytes("5XB"), None);
    }
}
