//! Zero-dependency Telegram HTML-to-`MessageEntity` parser for `grammers`.
//!
//! Converts a safe subset of HTML (`<b>`, `<strong>`, `<i>`, `<em>`, `<u>`,
//! `<s>`, `<del>`, `<code>`, `<pre>`, `<a href="...">`) into plain text plus
//! UTF-16-offset [`tl::enums::MessageEntity`] entries matching Telegram's
//! MTProto spec (including emoji and non-BMP Unicode).

use grammers_client::message::InputMessage;
use grammers_client::tl;

#[derive(Debug, Clone)]
enum OpenTag {
    Bold(i32),
    Italic(i32),
    Underline(i32),
    Strike(i32),
    Code(i32),
    Pre(i32),
    Url(i32, String),
}

impl OpenTag {
    fn tag_name(&self) -> &'static str {
        match self {
            Self::Bold(_) => "b",
            Self::Italic(_) => "i",
            Self::Underline(_) => "u",
            Self::Strike(_) => "s",
            Self::Code(_) => "code",
            Self::Pre(_) => "pre",
            Self::Url(_, _) => "a",
        }
    }

    fn into_entity(self, end_utf16: i32) -> Option<tl::enums::MessageEntity> {
        let (offset, entity) = match self {
            Self::Bold(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Bold(tl::types::MessageEntityBold {
                        offset: start,
                        length: len,
                    }),
                )
            }
            Self::Italic(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Italic(tl::types::MessageEntityItalic {
                        offset: start,
                        length: len,
                    }),
                )
            }
            Self::Underline(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Underline(tl::types::MessageEntityUnderline {
                        offset: start,
                        length: len,
                    }),
                )
            }
            Self::Strike(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Strike(tl::types::MessageEntityStrike {
                        offset: start,
                        length: len,
                    }),
                )
            }
            Self::Code(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Code(tl::types::MessageEntityCode {
                        offset: start,
                        length: len,
                    }),
                )
            }
            Self::Pre(start) => {
                let len = end_utf16 - start;
                if len <= 0 {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::Pre(tl::types::MessageEntityPre {
                        offset: start,
                        length: len,
                        language: String::new(),
                    }),
                )
            }
            Self::Url(start, url) => {
                let len = end_utf16 - start;
                if len <= 0 || url.is_empty() {
                    return None;
                }
                (
                    start,
                    tl::enums::MessageEntity::TextUrl(tl::types::MessageEntityTextUrl {
                        offset: start,
                        length: len,
                        url,
                    }),
                )
            }
        };
        let _ = offset;
        Some(entity)
    }
}

fn canonical_tag(name: &str) -> Option<&'static str> {
    match name.to_ascii_lowercase().as_str() {
        "b" | "strong" => Some("b"),
        "i" | "em" => Some("i"),
        "u" => Some("u"),
        "s" | "del" => Some("s"),
        "code" => Some("code"),
        "pre" => Some("pre"),
        "a" => Some("a"),
        _ => None,
    }
}

fn parse_href(attrs: &str) -> Option<String> {
    let lower = attrs.to_ascii_lowercase();
    let idx = lower.find("href=")?;
    let rest = attrs[idx + 5..].trim_start();
    let (val, _) = if let Some(after) = rest.strip_prefix('"') {
        after.split_once('"')?
    } else if let Some(after) = rest.strip_prefix('\'') {
        after.split_once('\'')?
    } else {
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        (&rest[..end], "")
    };
    Some(unescape_entities(val))
}

fn unescape_entities(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp..];
        if let Some(semi) = after.find(';').filter(|&i| i <= 8) {
            let ent = &after[..=semi];
            let decoded = match ent {
                "&lt;" => Some('<'),
                "&gt;" => Some('>'),
                "&amp;" => Some('&'),
                "&quot;" => Some('"'),
                "&#39;" | "&apos;" => Some('\''),
                _ => None,
            };
            if let Some(ch) = decoded {
                out.push(ch);
                rest = &after[semi + 1..];
                continue;
            }
        }
        out.push('&');
        rest = &after[1..];
    }
    out.push_str(rest);
    out
}

fn push_text(out: &mut String, utf16_len: &mut i32, text: &str) {
    let decoded = unescape_entities(text);
    *utf16_len += decoded.encode_utf16().count() as i32;
    out.push_str(&decoded);
}

/// Parse supported HTML tags into plain text and UTF-16 `MessageEntity` spans.
///
/// Unrecognized tags are emitted verbatim so plain text like `<url>` stays intact.
#[must_use]
pub fn parse_html_entities(input: &str) -> (String, Vec<tl::enums::MessageEntity>) {
    let mut out = String::with_capacity(input.len());
    let mut utf16_len = 0i32;
    let mut stack: Vec<OpenTag> = Vec::new();
    let mut entities = Vec::new();
    let mut rest = input;

    while let Some(lt) = rest.find('<') {
        if lt > 0 {
            push_text(&mut out, &mut utf16_len, &rest[..lt]);
        }
        let after_lt = &rest[lt + 1..];
        let Some(gt) = after_lt.find('>') else {
            push_text(&mut out, &mut utf16_len, &rest[lt..]);
            rest = "";
            break;
        };
        let raw_tag = &after_lt[..gt];
        let trimmed = raw_tag.trim();

        let handled = if let Some(close_name) = trimmed.strip_prefix('/') {
            if let Some(canon) = canonical_tag(close_name.trim()) {
                if let Some(pos) = stack.iter().rposition(|t| t.tag_name() == canon) {
                    let open = stack.remove(pos);
                    if let Some(ent) = open.into_entity(utf16_len) {
                        entities.push(ent);
                    }
                }
                true
            } else {
                false
            }
        } else {
            let (name, attrs) = match trimmed.find(char::is_whitespace) {
                Some(idx) => (&trimmed[..idx], &trimmed[idx..]),
                None => (trimmed, ""),
            };
            match canonical_tag(name) {
                Some("b") => {
                    stack.push(OpenTag::Bold(utf16_len));
                    true
                }
                Some("i") => {
                    stack.push(OpenTag::Italic(utf16_len));
                    true
                }
                Some("u") => {
                    stack.push(OpenTag::Underline(utf16_len));
                    true
                }
                Some("s") => {
                    stack.push(OpenTag::Strike(utf16_len));
                    true
                }
                Some("code") => {
                    stack.push(OpenTag::Code(utf16_len));
                    true
                }
                Some("pre") => {
                    stack.push(OpenTag::Pre(utf16_len));
                    true
                }
                Some("a") => {
                    if let Some(url) = parse_href(attrs) {
                        stack.push(OpenTag::Url(utf16_len, url));
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            }
        };

        if !handled {
            push_text(&mut out, &mut utf16_len, &rest[lt..lt + gt + 2]);
        }
        rest = &after_lt[gt + 1..];
    }

    if !rest.is_empty() {
        push_text(&mut out, &mut utf16_len, rest);
    }

    // Telegram strips trailing whitespace from messages.sendMessage text, which can trigger
    // RPC 400 ENTITY_BOUNDS_INVALID when an entity (like <pre>...line\r\n</pre>) covers it.
    let trimmed_end_utf16 = out.trim_end().encode_utf16().count() as i32;
    let plain = out.trim_end().to_owned();
    let entities = clamp_entities_to_len(entities, trimmed_end_utf16);

    (plain, entities)
}

fn clamp_entities_to_len(
    entities: Vec<tl::enums::MessageEntity>,
    max_utf16: i32,
) -> Vec<tl::enums::MessageEntity> {
    entities
        .into_iter()
        .filter_map(|mut ent| {
            let (offset, length) = match &mut ent {
                tl::enums::MessageEntity::Bold(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::Italic(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::Underline(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::Strike(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::Code(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::Pre(e) => (&mut e.offset, &mut e.length),
                tl::enums::MessageEntity::TextUrl(e) => (&mut e.offset, &mut e.length),
                _ => return Some(ent),
            };
            if *offset >= max_utf16 || *length <= 0 {
                return None;
            }
            let avail = max_utf16 - *offset;
            if *length > avail {
                *length = avail;
            }
            Some(ent)
        })
        .collect()
}

/// Build a Telegram [`InputMessage`] with parsed HTML entities and disabled link previews.
#[must_use]
pub fn html_message(raw_html: &str) -> InputMessage {
    let (plain, entities) = parse_html_entities(raw_html);
    InputMessage::new()
        .text(plain)
        .fmt_entities(entities)
        .link_preview(false)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_bold_code_link_and_escapes() {
        let (plain, ents) = parse_html_entities(
            "<b>Hi</b> <code>&lt;id&gt;</code> <a href=\"https://ex.com/?a=1&amp;b=2\">link</a>",
        );
        assert_eq!(plain, "Hi <id> link");
        assert_eq!(ents.len(), 3);
        assert!(matches!(
            &ents[0],
            tl::enums::MessageEntity::Bold(e) if e.offset == 0 && e.length == 2
        ));
        assert!(matches!(
            &ents[1],
            tl::enums::MessageEntity::Code(e) if e.offset == 3 && e.length == 4
        ));
        assert!(matches!(
            &ents[2],
            tl::enums::MessageEntity::TextUrl(e)
                if e.offset == 8 && e.length == 4 && e.url == "https://ex.com/?a=1&b=2"
        ));
    }

    #[test]
    fn computes_utf16_offsets_around_emoji() {
        let (plain, ents) = parse_html_entities("🎬 <b>Matrix</b>");
        assert_eq!(plain, "🎬 Matrix");
        // "🎬" is 2 UTF-16 code units + 1 space = offset 3.
        assert!(matches!(
            &ents[0],
            tl::enums::MessageEntity::Bold(e) if e.offset == 3 && e.length == 6
        ));
    }

    #[test]
    fn preserves_unknown_angle_brackets() {
        let (plain, ents) = parse_html_entities("Usage: /ytdl <url>");
        assert_eq!(plain, "Usage: /ytdl <url>");
        assert!(ents.is_empty());
    }

    #[test]
    fn clamps_entities_covering_trailing_crlf() {
        let (plain, ents) = parse_html_entities("<b>Log</b>\n<pre>hello\r\n</pre>");
        assert_eq!(plain, "Log\nhello");
        let max_len = plain.encode_utf16().count() as i32;
        assert_eq!(ents.len(), 2);
        for ent in ents {
            if let tl::enums::MessageEntity::Pre(e) = ent {
                assert!(e.offset + e.length <= max_len);
                assert_eq!(e.offset, 4);
                assert_eq!(e.length, 5);
            }
        }
    }
}
