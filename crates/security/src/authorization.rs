//! Owner, sudo, and authorized-chat access checks.

use std::collections::HashSet;

/// Access policy matching `OWNER_ID`, `SUDO_USERS`, and `AUTHORIZED_CHATS` rules.
#[derive(Debug, Clone, Default)]
pub struct AccessPolicy {
    /// Owner Telegram user ID (`0` means unset).
    pub owner_id: i64,
    /// Sudo Telegram user IDs (admin privileges except `/shell`).
    pub sudo_users: HashSet<i64>,
    /// Allowed Telegram user or chat IDs.
    pub authorized_chats: HashSet<i64>,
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

    /// Return whether a user/chat is permitted to run restricted commands.
    ///
    /// When `owner_id == 0`, `sudo_users` is empty, and `authorized_chats` is empty,
    /// access is open so developers can test basic commands immediately.
    #[must_use]
    pub fn is_authorized(&self, user_id: Option<i64>, chat_id: i64) -> bool {
        if self.owner_id == 0 && self.sudo_users.is_empty() && self.authorized_chats.is_empty() {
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
    fn open_mode_when_no_auth_configured() {
        let policy = AccessPolicy::default();
        assert!(policy.is_authorized(Some(12345), -1001));
        assert!(policy.is_authorized(None, -1001));
        assert!(!policy.is_owner(Some(12345)));
        assert!(!policy.is_sudo(Some(12345)));
    }

    #[test]
    fn restricted_mode_allows_owner_sudo_and_auth_chats() {
        let policy = AccessPolicy {
            owner_id: 42,
            sudo_users: [55].into_iter().collect(),
            authorized_chats: [-10099, 77].into_iter().collect(),
        };
        assert!(policy.is_owner(Some(42)));
        assert!(!policy.is_owner(Some(55)));
        assert!(policy.is_sudo(Some(42)));
        assert!(policy.is_sudo(Some(55)));
        assert!(!policy.is_sudo(Some(77)));

        assert!(policy.is_authorized(Some(42), 1));
        assert!(policy.is_authorized(Some(55), 1));
        assert!(policy.is_authorized(Some(77), 1));
        assert!(policy.is_authorized(Some(999), -10099));
        assert!(!policy.is_authorized(Some(999), 1));
        assert!(!policy.is_authorized(None, 1));
    }
}
