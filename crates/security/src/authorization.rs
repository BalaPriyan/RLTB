//! Owner, sudo, and authorized-chat access checks.

use std::collections::HashSet;

/// Access policy matching `OWNER_ID`, `SUDO_USERS`, `AUTHORIZED_CHATS`, and `ALLOW_OPEN_MODE`.
#[derive(Debug, Clone, Default)]
pub struct AccessPolicy {
    /// Owner Telegram user ID (`0` means unset).
    pub owner_id: i64,
    /// Sudo Telegram user IDs (admin privileges except `/shell`, `/addsudo`, `/rmsudo`).
    pub sudo_users: HashSet<i64>,
    /// Allowed Telegram user or chat IDs.
    pub authorized_chats: HashSet<i64>,
    /// Explicit opt-in for open access to non-admin commands (`ALLOW_OPEN_MODE=true`).
    /// Never grants admin/owner privileges.
    pub allow_open_mode: bool,
}

impl AccessPolicy {
    /// Return whether `user_id` is the configured owner.
    #[must_use]
    pub fn is_owner(&self, user_id: Option<i64>) -> bool {
        self.owner_id != 0 && user_id == Some(self.owner_id)
    }

    /// Return whether `user_id` is the owner or a configured sudo user.
    #[must_use]
    pub fn is_sudo(&self, user_id: Option<i64>) -> bool {
        if self.is_owner(user_id) {
            return true;
        }
        user_id.is_some_and(|uid| self.sudo_users.contains(&uid))
    }

    /// Return whether `user_id` may execute admin/sudo actions.
    ///
    /// Never opens up when `owner_id == 0`, `sudo_users` is empty, or `ALLOW_OPEN_MODE=true`.
    #[must_use]
    pub fn can_admin(&self, user_id: Option<i64>) -> bool {
        self.is_sudo(user_id)
    }

    /// Return whether a user/chat is permitted to run non-admin bot commands.
    ///
    /// Fails closed unless `ALLOW_OPEN_MODE=true` is explicitly enabled.
    #[must_use]
    pub fn is_authorized(&self, user_id: Option<i64>, chat_id: i64) -> bool {
        if self.allow_open_mode {
            return true;
        }
        if self.is_sudo(user_id) {
            return true;
        }
        if let Some(uid) = user_id
            && self.authorized_chats.contains(&uid)
        {
            return true;
        }
        self.authorized_chats.contains(&chat_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fails_closed_by_default_when_no_auth_configured() {
        let policy = AccessPolicy::default();
        assert!(!policy.is_authorized(Some(12345), -1001));
        assert!(!policy.is_authorized(None, -1001));
        assert!(!policy.is_owner(Some(12345)));
        assert!(!policy.is_sudo(Some(12345)));
        assert!(!policy.can_admin(Some(12345)));
    }

    #[test]
    fn open_mode_allows_regular_commands_but_never_admin() {
        let policy = AccessPolicy {
            allow_open_mode: true,
            ..AccessPolicy::default()
        };
        assert!(policy.is_authorized(Some(12345), -1001));
        assert!(policy.is_authorized(None, -1001));
        assert!(!policy.is_owner(Some(12345)));
        assert!(!policy.is_sudo(Some(12345)));
        assert!(!policy.can_admin(Some(12345)));

        let with_owner = AccessPolicy {
            owner_id: 42,
            allow_open_mode: true,
            ..AccessPolicy::default()
        };
        assert!(with_owner.is_authorized(Some(999), 999));
        assert!(with_owner.can_admin(Some(42)));
        assert!(!with_owner.can_admin(Some(999)));
    }

    #[test]
    fn restricted_mode_allows_owner_sudo_and_auth_chats() {
        let policy = AccessPolicy {
            owner_id: 42,
            sudo_users: [55].into_iter().collect(),
            authorized_chats: [-10099, 77].into_iter().collect(),
            allow_open_mode: false,
        };
        assert!(policy.is_owner(Some(42)));
        assert!(!policy.is_owner(Some(55)));
        assert!(policy.is_sudo(Some(42)));
        assert!(policy.is_sudo(Some(55)));
        assert!(!policy.is_sudo(Some(77)));
        assert!(policy.can_admin(Some(42)));
        assert!(policy.can_admin(Some(55)));
        assert!(!policy.can_admin(Some(77)));

        assert!(policy.is_authorized(Some(42), 1));
        assert!(policy.is_authorized(Some(55), 1));
        assert!(policy.is_authorized(Some(77), 1));
        assert!(policy.is_authorized(Some(999), -10099));
        assert!(!policy.is_authorized(Some(999), 1));
        assert!(!policy.is_authorized(None, 1));
    }
}
