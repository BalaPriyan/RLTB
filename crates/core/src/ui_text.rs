//! Tokenized UI message and button templates loaded from a single JSON file.
//!
//! All user-facing strings live in `resources/locales/en.json` so templates can
//! be edited without hunting through Rust modules (or even without recompiling
//! when running from disk / Docker with a mounted file).
//!
//! Missing keys automatically fall back to the embedded copy of `en.json`.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::OnceLock;

use serde_json::Value;

/// Default template path relative to the working directory.
pub const DEFAULT_TEMPLATE_PATH: &str = "resources/locales/en.json";

/// Environment variable allowing override of the template file path.
pub const TEMPLATE_PATH_ENV: &str = "UI_TEMPLATE_FILE";

/// Compiled-in fallback matching `resources/locales/en.json`.
const EMBEDDED_DEFAULT_JSON: &str = include_str!("../../../resources/locales/en.json");

static GLOBAL_UI: OnceLock<UiTemplates> = OnceLock::new();

/// Flattened dictionary of dotted template keys (e.g. `"start.authorized"`).
#[derive(Debug, Clone)]
pub struct UiTemplates {
    entries: HashMap<String, String>,
}

impl UiTemplates {
    /// Parse a JSON template document, flattening nested objects with `.` separators.
    pub fn from_json_str(raw: &str) -> Result<Self, serde_json::Error> {
        let value: Value = serde_json::from_str(raw)?;
        let mut entries = HashMap::new();
        flatten_value("", &value, &mut entries);
        Ok(Self { entries })
    }

    /// Return the embedded default templates compiled into the binary.
    #[must_use]
    pub fn embedded() -> Self {
        Self::from_json_str(EMBEDDED_DEFAULT_JSON).unwrap_or_else(|_| Self {
            entries: HashMap::new(),
        })
    }

    /// Overlay any keys defined in `path` on top of the embedded defaults.
    ///
    /// If the file is missing or invalid JSON, the embedded defaults stay intact
    /// so the bot can always start cleanly.
    #[must_use]
    pub fn load_with_fallback(path: impl AsRef<Path>) -> Self {
        let mut templates = Self::embedded();
        if let Ok(raw) = fs::read_to_string(path.as_ref())
            && let Ok(overrides) = Self::from_json_str(&raw)
        {
            templates.entries.extend(overrides.entries);
        }
        templates
    }

    /// Load using `UI_TEMPLATE_FILE` if set, else [`DEFAULT_TEMPLATE_PATH`].
    #[must_use]
    pub fn load_default() -> Self {
        let path = std::env::var(TEMPLATE_PATH_ENV)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_TEMPLATE_PATH.to_owned());
        Self::load_with_fallback(path)
    }

    /// Return the raw template string for `key` (or `key` itself if absent).
    #[must_use]
    pub fn get<'a>(&'a self, key: &'a str) -> &'a str {
        self.entries.get(key).map(String::as_str).unwrap_or(key)
    }

    /// Render `key` by replacing `{token}` placeholders with provided `(name, value)` pairs.
    #[must_use]
    pub fn render(&self, key: &str, vars: &[(&str, &str)]) -> String {
        let mut out = self.get(key).to_owned();
        for (name, value) in vars {
            let needle = format!("{{{name}}}");
            if out.contains(&needle) {
                out = out.replace(&needle, value);
            }
        }
        out
    }

    /// Number of loaded template entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when no templates are loaded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

fn flatten_value(prefix: &str, value: &Value, out: &mut HashMap<String, String>) {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_value(&key, v, out);
            }
        }
        Value::String(text) if !prefix.is_empty() => {
            out.insert(prefix.to_owned(), text.clone());
        }
        _ => {}
    }
}

/// Access the process-wide [`UiTemplates`] singleton.
#[must_use]
pub fn ui() -> &'static UiTemplates {
    GLOBAL_UI.get_or_init(UiTemplates::load_default)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn embedded_templates_load_and_render_tokens() {
        let tpl = UiTemplates::embedded();
        assert!(!tpl.is_empty());
        let rendered = tpl.render(
            "start.authorized",
            &[("first_name", "Balap"), ("suffix", "")],
        );
        assert_eq!(
            rendered,
            "<b>Welcome, Balap!</b>\n\nSend me a link or reply to a file with <code>/leech</code> and I'll deliver it privately to your DM.\n\n<b>Quick Start</b>\n• <code>/leech &lt;link&gt;</code> — Download any file or torrent\n• <code>/ytdl &lt;url&gt;</code> — Download video or audio\n• <code>/status</code> — Check active downloads\n• <code>/usetting</code> — Personal preferences\n• <code>/help</code> — Full command guide"
        );
    }

    #[test]
    fn partial_override_keeps_other_defaults() {
        let mut base = UiTemplates::embedded();
        let custom = UiTemplates::from_json_str(r#"{"ping": {"start": "Pinging..."}}"#).unwrap();
        base.entries.extend(custom.entries);

        assert_eq!(base.get("ping.start"), "Pinging...");
        assert_eq!(base.get("buttons.cancel"), "Cancel");
    }

    #[test]
    fn missing_key_returns_key_name() {
        let tpl = UiTemplates::embedded();
        assert_eq!(tpl.get("does.not.exist"), "does.not.exist");
    }
}
