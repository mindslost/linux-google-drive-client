pub mod dbus;
pub mod types;

pub const DBUS_BUS_NAME: &str = "org.gdrive.Daemon";
pub const DBUS_ROOT_PATH: &str = "/org/gdrive/Daemon";
pub const DBUS_ACCOUNTS_PREFIX: &str = "/org/gdrive/Accounts";
pub const DAEMON_INTERFACE: &str = "org.gdrive.Daemon1";
pub const ACCOUNT_INTERFACE: &str = "org.gdrive.Account1";
pub const FILE_STATUS_INTERFACE: &str = "org.gdrive.FileStatus1";

/// Converts an arbitrary Google account identifier into a valid D-Bus object path
/// under `/org/gdrive/Accounts/<sanitized>`.
pub fn account_object_path(account_id: &str) -> String {
    let mut sanitized = String::with_capacity(account_id.len());
    for ch in account_id.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            sanitized.push(ch);
        } else {
            sanitized.push('_');
        }
    }
    if sanitized.is_empty() {
        sanitized.push_str("default");
    }
    format!("{DBUS_ACCOUNTS_PREFIX}/{sanitized}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_account_object_paths() {
        assert_eq!(
            account_object_path("user-123.abc@gmail.com"),
            "/org/gdrive/Accounts/user_123_abc_gmail_com"
        );
        assert_eq!(account_object_path(""), "/org/gdrive/Accounts/default");
    }
}
