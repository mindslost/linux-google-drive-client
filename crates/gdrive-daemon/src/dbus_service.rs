use std::sync::Arc;

use gdrive_ipc::types::{
    AccountSummary, ActivityEntry, AppSettingsDto, ConflictInfo, FileStatusDto, RemoteFolderNode,
    SearchResultDto, SidebarRootDto, SyncFilterRule, SyncRootDto, UsbDeviceDto, UsbDevicePrompt,
};
use zbus::fdo::Error as FdoError;
use zbus::interface;

use crate::state::DaemonState;

pub struct DaemonService {
    state: Arc<DaemonState>,
}

impl DaemonService {
    pub fn new(state: Arc<DaemonState>) -> Self {
        Self { state }
    }
}

#[interface(name = "org.gdrive.Daemon1")]
impl DaemonService {
    async fn list_accounts(&self) -> zbus::fdo::Result<Vec<AccountSummary>> {
        Ok(self.state.list_accounts().await)
    }

    async fn get_sidebar_roots(&self) -> zbus::fdo::Result<Vec<SidebarRootDto>> {
        Ok(self.state.get_sidebar_roots().await)
    }

    async fn start_oauth_login(&self, custom_client_id: &str) -> zbus::fdo::Result<String> {
        let opt = (!custom_client_id.trim().is_empty()).then_some(custom_client_id);
        self.state
            .start_oauth_login(opt)
            .await
            .map_err(|e| FdoError::Failed(e.to_string()))
    }

    async fn remove_account(
        &self,
        account_id: &str,
        delete_local_cache: bool,
    ) -> zbus::fdo::Result<()> {
        self.state
            .remove_account(account_id, delete_local_cache)
            .await
            .map_err(|e| FdoError::Failed(e.to_string()))
    }

    async fn set_global_paused(&self, paused: bool) -> zbus::fdo::Result<()> {
        self.state.set_global_paused(paused);
        if !paused {
            self.state.wake_all_pollers().await;
        }
        Ok(())
    }

    async fn get_global_paused(&self) -> zbus::fdo::Result<bool> {
        Ok(self.state.is_global_paused())
    }

    async fn get_recent_activity(&self, _limit: u32) -> zbus::fdo::Result<Vec<ActivityEntry>> {
        Ok(Vec::new())
    }

    async fn get_unresolved_conflicts(&self) -> zbus::fdo::Result<Vec<ConflictInfo>> {
        Ok(Vec::new())
    }

    async fn resolve_conflict(&self, _conflict_id: i64, _resolution: &str) -> zbus::fdo::Result<()> {
        Err(FdoError::NotSupported(
            "conflict resolution lands in Phase 2/3".into(),
        ))
    }

    async fn set_bandwidth_limits(
        &self,
        _upload_kbps: u64,
        _download_kbps: u64,
    ) -> zbus::fdo::Result<()> {
        Ok(())
    }

    async fn list_remote_folder_tree(
        &self,
        _account_id: &str,
        _parent_file_id: &str,
    ) -> zbus::fdo::Result<Vec<RemoteFolderNode>> {
        Ok(Vec::new())
    }

    async fn set_selective_sync_rules(
        &self,
        _root_id: i64,
        _rules: Vec<SyncFilterRule>,
    ) -> zbus::fdo::Result<()> {
        Ok(())
    }

    async fn list_sync_roots(&self, _account_id: &str) -> zbus::fdo::Result<Vec<SyncRootDto>> {
        Ok(Vec::new())
    }

    async fn add_hybrid_folder_mapping(
        &self,
        _account_id: &str,
        _remote_folder_id: &str,
        _local_dir: &str,
        _direction: &str,
    ) -> zbus::fdo::Result<i64> {
        Err(FdoError::NotSupported(
            "hybrid folder mappings land in Phase 3".into(),
        ))
    }

    async fn add_local_backup_root(
        &self,
        _account_id: &str,
        _local_dir: &str,
        _direction: &str,
    ) -> zbus::fdo::Result<i64> {
        Err(FdoError::NotSupported(
            "local backup roots land in Phase 3".into(),
        ))
    }

    async fn remove_sync_root(
        &self,
        _root_id: i64,
        _keep_local_files: bool,
    ) -> zbus::fdo::Result<()> {
        Ok(())
    }

    async fn search_items(
        &self,
        account_id: &str,
        query: &str,
        filter: &str,
        limit: u32,
    ) -> zbus::fdo::Result<Vec<SearchResultDto>> {
        self.state
            .search_items(account_id, query, filter, limit)
            .await
            .map_err(|e| FdoError::Failed(e.to_string()))
    }

    async fn list_usb_prompts(&self) -> zbus::fdo::Result<Vec<UsbDevicePrompt>> {
        Ok(Vec::new())
    }

    async fn list_usb_devices(&self) -> zbus::fdo::Result<Vec<UsbDeviceDto>> {
        Ok(Vec::new())
    }

    async fn respond_usb_prompt(&self, _device_uuid: &str, _action: &str) -> zbus::fdo::Result<()> {
        Ok(())
    }

    async fn get_settings(&self) -> zbus::fdo::Result<AppSettingsDto> {
        Ok(AppSettingsDto {
            limit_upload: false,
            upload_kbps: 0,
            limit_download: false,
            download_kbps: 0,
            proxy_mode: "auto".into(),
            autostart: true,
            prompt_usb: true,
            differential_uploads: true,
            ignore_raw_photos: false,
            folio_thumbnails: true,
            oauth_mode: "byoc".into(),
            byoc_client_id: String::new(),
        })
    }

    async fn update_settings(&self, _settings: AppSettingsDto) -> zbus::fdo::Result<()> {
        Ok(())
    }

    async fn export_diagnostic_logs(&self, _limit: u32) -> zbus::fdo::Result<String> {
        Ok("[]".into())
    }

    async fn unmount_all(&self, lazy: bool) -> zbus::fdo::Result<()> {
        self.state.unmount_all(lazy).await;
        Ok(())
    }
}

pub struct FileStatusService {
    state: Arc<DaemonState>,
}

impl FileStatusService {
    pub fn new(state: Arc<DaemonState>) -> Self {
        Self { state }
    }
}

#[interface(name = "org.gdrive.FileStatus1")]
impl FileStatusService {
    async fn get_paths_status(&self, paths: Vec<String>) -> zbus::fdo::Result<Vec<FileStatusDto>> {
        Ok(paths
            .into_iter()
            .map(|path| FileStatusDto {
                path,
                managed: false,
                sync_state: "synced".into(),
                pin_mode: "none".into(),
                is_pinned_offline: false,
                is_folder: false,
            })
            .collect())
    }

    async fn set_offline_pin(&self, _path: &str, _pinned: bool) -> zbus::fdo::Result<()> {
        Err(FdoError::NotSupported(
            "offline pinning lands in Phase 2".into(),
        ))
    }

    async fn get_web_link(&self, _path: &str) -> zbus::fdo::Result<String> {
        Ok(String::new())
    }

    async fn get_share_link(&self, _path: &str) -> zbus::fdo::Result<String> {
        Ok(String::new())
    }

    async fn force_sync_path(&self, _path: &str) -> zbus::fdo::Result<()> {
        self.state.wake_all_pollers().await;
        Ok(())
    }
}
