use zbus::proxy;

use crate::types::{
    AccountSummary, ActivityEntry, AppSettingsDto, CacheStatsDto, ConflictInfo, DriveItemDto,
    FileStatusDto, RemoteFolderNode, SearchResultDto, SharedDriveDto, SidebarRootDto,
    SyncFilterRule, SyncRootDto, UsbDeviceDto, UsbDevicePrompt,
};

#[proxy(
    interface = "org.gdrive.Daemon1",
    default_service = "org.gdrive.Daemon",
    default_path = "/org/gdrive/Daemon"
)]
pub trait Daemon1 {
    fn list_accounts(&self) -> zbus::Result<Vec<AccountSummary>>;
    fn get_sidebar_roots(&self) -> zbus::Result<Vec<SidebarRootDto>>;
    fn start_oauth_login(&self, custom_client_id: &str) -> zbus::Result<String>;
    fn remove_account(&self, account_id: &str, delete_local_cache: bool) -> zbus::Result<()>;
    fn set_global_paused(&self, paused: bool) -> zbus::Result<()>;
    fn get_global_paused(&self) -> zbus::Result<bool>;
    fn get_recent_activity(&self, limit: u32) -> zbus::Result<Vec<ActivityEntry>>;
    fn get_unresolved_conflicts(&self) -> zbus::Result<Vec<ConflictInfo>>;
    fn resolve_conflict(
        &self,
        account_id: &str,
        conflict_id: i64,
        resolution: &str,
    ) -> zbus::Result<()>;
    fn set_bandwidth_limits(&self, upload_kbps: u64, download_kbps: u64) -> zbus::Result<()>;
    fn list_remote_folder_tree(
        &self,
        account_id: &str,
        parent_file_id: &str,
    ) -> zbus::Result<Vec<RemoteFolderNode>>;
    fn set_selective_sync_rules(
        &self,
        account_id: &str,
        root_id: i64,
        rules: Vec<SyncFilterRule>,
    ) -> zbus::Result<()>;
    fn list_sync_roots(&self, account_id: &str) -> zbus::Result<Vec<SyncRootDto>>;
    fn add_hybrid_folder_mapping(
        &self,
        account_id: &str,
        remote_folder_id: &str,
        local_dir: &str,
        direction: &str,
    ) -> zbus::Result<i64>;
    fn add_local_backup_root(
        &self,
        account_id: &str,
        local_dir: &str,
        direction: &str,
    ) -> zbus::Result<i64>;
    fn remove_sync_root(
        &self,
        account_id: &str,
        root_id: i64,
        keep_local_files: bool,
    ) -> zbus::Result<()>;
    fn search_items(
        &self,
        account_id: &str,
        query: &str,
        filter: &str,
        limit: u32,
    ) -> zbus::Result<Vec<SearchResultDto>>;
    fn list_usb_prompts(&self) -> zbus::Result<Vec<UsbDevicePrompt>>;
    fn list_usb_devices(&self) -> zbus::Result<Vec<UsbDeviceDto>>;
    fn respond_usb_prompt(&self, device_uuid: &str, action: &str) -> zbus::Result<()>;
    fn get_settings(&self) -> zbus::Result<AppSettingsDto>;
    fn update_settings(&self, settings: AppSettingsDto) -> zbus::Result<()>;
    fn export_diagnostic_logs(&self, limit: u32) -> zbus::Result<String>;
    fn unmount_all(&self, lazy: bool) -> zbus::Result<()>;

    #[zbus(signal)]
    fn transfer_progress(&self, progress: crate::types::TransferProgress) -> zbus::Result<()>;

    #[zbus(signal)]
    fn conflict_detected(&self, conflict: ConflictInfo) -> zbus::Result<()>;

    #[zbus(signal)]
    fn usb_device_prompted(&self, prompt: UsbDevicePrompt) -> zbus::Result<()>;
}

#[proxy(
    interface = "org.gdrive.Account1",
    default_service = "org.gdrive.Daemon"
)]
pub trait Account1 {
    fn get_summary(&self) -> zbus::Result<AccountSummary>;
    fn set_sync_mode(&self, mode: &str) -> zbus::Result<()>;
    fn list_directory(&self, parent_inode: i64) -> zbus::Result<Vec<DriveItemDto>>;
    fn list_shared_drives(&self) -> zbus::Result<Vec<SharedDriveDto>>;
    fn set_shared_drive_enabled(&self, drive_id: &str, enabled: bool) -> zbus::Result<()>;
    fn get_cache_stats(&self) -> zbus::Result<CacheStatsDto>;
    fn set_cache_cap(&self, max_bytes: u64) -> zbus::Result<()>;
    fn purge_clean_cache(&self) -> zbus::Result<u64>;
    fn force_sync_now(&self) -> zbus::Result<()>;

    #[zbus(signal)]
    fn status_changed(&self, status: &str) -> zbus::Result<()>;

    #[zbus(signal)]
    fn quota_changed(&self, used_bytes: u64, total_bytes: u64) -> zbus::Result<()>;
}

#[proxy(
    interface = "org.gdrive.FileStatus1",
    default_service = "org.gdrive.Daemon",
    default_path = "/org/gdrive/Daemon"
)]
pub trait FileStatus1 {
    fn get_paths_status(&self, paths: Vec<String>) -> zbus::Result<Vec<FileStatusDto>>;
    fn set_offline_pin(&self, path: &str, pinned: bool) -> zbus::Result<()>;
    fn get_web_link(&self, path: &str) -> zbus::Result<String>;
    fn get_share_link(&self, path: &str) -> zbus::Result<String>;
    fn force_sync_path(&self, path: &str) -> zbus::Result<()>;

    #[zbus(signal)]
    fn path_status_changed(&self, path: &str, state: &str, pinned: bool) -> zbus::Result<()>;
}
