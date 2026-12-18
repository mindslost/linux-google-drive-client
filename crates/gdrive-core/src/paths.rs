use std::path::PathBuf;

pub const APP_DIR_NAME: &str = "gdrive-omarchy";

/// Returns `$XDG_CONFIG_HOME/gdrive-omarchy` (e.g. `~/.config/gdrive-omarchy`).
pub fn config_dir() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from(".config"))
        .join(APP_DIR_NAME)
}

/// Returns `$XDG_DATA_HOME/gdrive-omarchy/accounts/<account_id>`.
pub fn account_data_dir(account_id: &str) -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from(".local/share"))
        .join(APP_DIR_NAME)
        .join("accounts")
        .join(sanitize_segment(account_id))
}

/// Returns `$XDG_CACHE_HOME/gdrive-omarchy/<account_id>`.
pub fn account_cache_dir(account_id: &str) -> PathBuf {
    dirs::cache_dir()
        .unwrap_or_else(|| PathBuf::from(".cache"))
        .join(APP_DIR_NAME)
        .join(sanitize_segment(account_id))
}

/// Returns default FUSE mount path `~/GoogleDrive/<email>`.
pub fn default_mount_dir(email: &str) -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("GoogleDrive")
        .join(email)
}

/// Returns `~/.local/share/folio/plugins/gdrive` for dynamic Folio v1 manifest overrides.
pub fn folio_user_plugin_dir() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from(".local/share"))
        .join("folio")
        .join("plugins")
        .join("gdrive")
}

fn sanitize_segment(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '@') {
                c
            } else {
                '_'
            }
        })
        .collect()
}
