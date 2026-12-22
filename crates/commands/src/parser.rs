//! Slash command parser supporting `@bot_username` mentions and `CMD_SUFFIX`.

/// Parsed slash command from an incoming Telegram message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCommand<'a> {
    /// Normalized command name without leading `/` or `CMD_SUFFIX`.
    pub name: &'a str,
    /// Trailing command argument text.
    pub args: &'a str,
}

/// Parse a Telegram slash command (supports `/cmd`, `/cmd@botname`, and `CMD_SUFFIX`).
///
/// Returns `None` if the message is not a command, targets a different bot, or
/// does not match the configured command suffix.
#[must_use]
pub fn parse_command<'a>(
    text: &'a str,
    bot_username: &str,
    cmd_suffix: &str,
) -> Option<ParsedCommand<'a>> {
    let trimmed = text.trim_start();
    let without_slash = trimmed.strip_prefix('/')?;
    if without_slash.is_empty() {
        return None;
    }

    let (token, args) = match without_slash.find(char::is_whitespace) {
        Some(idx) => (&without_slash[..idx], without_slash[idx..].trim_start()),
        None => (without_slash, ""),
    };

    let (raw_name, target_bot) = match token.split_once('@') {
        Some((cmd, bot)) => (cmd, Some(bot)),
        None => (token, None),
    };

    if let Some(target) = target_bot
        && !bot_username.is_empty()
        && !target.eq_ignore_ascii_case(bot_username)
    {
        return None;
    }

    let name = if cmd_suffix.is_empty() {
        raw_name
    } else {
        raw_name.strip_suffix(cmd_suffix)?
    };

    if name.is_empty() {
        return None;
    }

    Some(ParsedCommand { name, args })
}
