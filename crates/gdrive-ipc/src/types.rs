use serde::{Deserialize, Serialize};
use zbus::zvariant::Type;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    Synced,
    PendingUp,
    PendingDown,
    Syncing,
    Conflict,
    Error,
}

impl SyncState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Synced => "synced",
            Self::PendingUp => "pending_up",
            Self::PendingDown => "pending_down",
            Self::Syncing => "syncing",
            Self::Conflict => "conflict",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum PinMode {
    None,
    Explicit,
    Inherited,
}

impl PinMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Explicit => "explicit",
            Self::Inherited => "inherited",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Stream,
    Mirror,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct AccountSummary {
    pub account_id: String,
    pub email: String,
    pub display_name: String,
    pub mount_path: String,
    pub sync_mode: String,
    pub quota_used_bytes: u64,
    pub quota_total_bytes: u64,
    pub cache_used_bytes: u64,
    pub cache_pinned_bytes: u64,
    pub cache_max_bytes: u64,
    pub paused: bool,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SidebarRootDto {
    pub id: String,
    pub account_id: String,
    pub label: String,
    pub subtitle: String,
    pub local_path: String,
    pub icon: String,
    pub status: String,
    pub tone: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct ActivityEntry {
    pub id: i64,
    pub account_id: String,
    pub file_name: String,
    pub relative_path: String,
    pub action: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub timestamp_secs: i64,
    pub error_message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct ConflictInfo {
    pub id: i64,
    pub account_id: String,
    pub inode: i64,
    pub file_name: String,
    pub conflict_type: String,
    pub local_copy_path: String,
    pub local_size_bytes: u64,
    pub local_mtime_secs: i64,
    pub local_md5: String,
    pub remote_revision_id: String,
    pub remote_size_bytes: u64,
    pub remote_mtime_secs: i64,
    pub remote_md5: String,
    pub detected_at_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct TransferProgress {
    pub transfer_id: i64,
    pub account_id: String,
    pub inode: i64,
    pub file_name: String,
    pub direction: String,
    pub bytes_transferred: u64,
    pub total_bytes: u64,
    pub rate_bytes_per_sec: u64,
    pub chunk_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct RemoteFolderNode {
    pub file_id: String,
    pub parent_file_id: String,
    pub drive_id: String,
    pub name: String,
    pub size_bytes: u64,
    pub item_count: u64,
    pub has_children: bool,
    pub mirror_mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SyncFilterRule {
    pub remote_folder_id: String,
    pub rule_type: String,
    pub recursive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SyncRootDto {
    pub id: i64,
    pub account_id: String,
    pub root_type: String,
    pub local_dir: String,
    pub remote_folder_id: String,
    pub remote_label: String,
    pub direction: String,
    pub device_uuid: String,
    pub enabled: bool,
    pub item_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SharedDriveDto {
    pub drive_id: String,
    pub name: String,
    pub enabled: bool,
    pub item_count: u64,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct UsbDevicePrompt {
    pub device_uuid: String,
    pub label: String,
    pub mount_path: String,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct UsbDeviceDto {
    pub device_uuid: String,
    pub label: String,
    pub mount_path: String,
    pub state: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SearchResultDto {
    pub account_id: String,
    pub inode: i64,
    pub file_id: String,
    pub root_section: String,
    pub posix_name: String,
    pub relative_path: String,
    pub mime_type: String,
    pub is_folder: bool,
    pub is_google_doc: bool,
    pub size_bytes: u64,
    pub sync_state: String,
    pub pin_mode: String,
    pub web_view_link: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct DriveItemDto {
    pub inode: i64,
    pub parent_inode: i64,
    pub file_id: String,
    pub posix_name: String,
    pub mime_type: String,
    pub is_folder: bool,
    pub is_google_doc: bool,
    pub size_bytes: u64,
    pub modified_secs: i64,
    pub sync_state: String,
    pub pin_mode: String,
    pub is_pinned_offline: bool,
    pub web_view_link: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct CacheStatsDto {
    pub cache_dir: String,
    pub used_bytes: u64,
    pub pinned_bytes: u64,
    pub max_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct AppSettingsDto {
    pub limit_upload: bool,
    pub upload_kbps: u64,
    pub limit_download: bool,
    pub download_kbps: u64,
    pub proxy_mode: String,
    pub autostart: bool,
    pub prompt_usb: bool,
    pub differential_uploads: bool,
    pub ignore_raw_photos: bool,
    pub folio_thumbnails: bool,
    pub oauth_mode: String,
    pub byoc_client_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct FileStatusDto {
    pub path: String,
    pub managed: bool,
    pub sync_state: String,
    pub pin_mode: String,
    pub is_pinned_offline: bool,
    pub is_folder: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dbus_signatures_are_valid_and_non_empty() {
        for sig in [
            AccountSummary::SIGNATURE,
            SidebarRootDto::SIGNATURE,
            ActivityEntry::SIGNATURE,
            ConflictInfo::SIGNATURE,
            TransferProgress::SIGNATURE,
            RemoteFolderNode::SIGNATURE,
            SyncFilterRule::SIGNATURE,
            SyncRootDto::SIGNATURE,
            SharedDriveDto::SIGNATURE,
            UsbDevicePrompt::SIGNATURE,
            UsbDeviceDto::SIGNATURE,
            SearchResultDto::SIGNATURE,
            DriveItemDto::SIGNATURE,
            CacheStatsDto::SIGNATURE,
            AppSettingsDto::SIGNATURE,
            FileStatusDto::SIGNATURE,
        ] {
            let rendered = sig.to_string();
            assert!(rendered.starts_with('(') && rendered.ends_with(')'), "expected struct signature, got {rendered}");
        }
    }

    #[test]
    fn file_status_dto_roundtrips_json() {
        let dto = FileStatusDto {
            path: "/home/jason/GoogleDrive/user@example.com/My Drive/spec.gdoc".into(),
            managed: true,
            sync_state: SyncState::Synced.as_str().into(),
            pin_mode: PinMode::Inherited.as_str().into(),
            is_pinned_offline: true,
            is_folder: false,
        };
        let raw = serde_json::to_string(&dto).expect("serialize");
        let parsed: FileStatusDto = serde_json::from_str(&raw).expect("deserialize");
        assert_eq!(parsed, dto);
    }
}
