use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::future::join_all;
use gdrive_core::api::{DriveClient, OAuthTokenProvider, RetryPolicy};
use gdrive_core::auth::{
    LoopbackOAuthListener, OAuthClient, OAuthConfig, OAuthProfileMode, PkceSession,
};
use gdrive_core::db::AccountStore;
use gdrive_core::paths;
use gdrive_core::poller::{ChangePoller, KV_QUOTA_TOTAL_BYTES, KV_QUOTA_USED_BYTES};
use gdrive_core::secrets::{SecretStore, StoredTokens};
use gdrive_core::transfer::TransferWorker;
use gdrive_fuse::{mount_stream_fs, unmount_path, DriveFuseFs, SparseBlockCache};
use gdrive_ipc::types::{
    AccountSummary, ActivityEntry, CacheStatsDto, ConflictInfo, FileStatusDto, SearchResultDto,
    SidebarRootDto, TransferProgress,
};
use gdrive_ipc::{account_object_path, DBUS_ROOT_PATH};
use rfuse3::raw::MountHandle;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::dbus_service::{AccountService, DaemonService, FileStatusService};

const DEFAULT_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB
const KV_CACHE_MAX_BYTES: &str = "cache_max_bytes";
const SHUTDOWN_WORKER_BUDGET: Duration = Duration::from_millis(350);
const SHUTDOWN_UNMOUNT_BUDGET: Duration = Duration::from_millis(700);
const SHUTDOWN_WAL_BUDGET: Duration = Duration::from_millis(300);

type MountPrefixTable = Vec<(PathBuf, Arc<AccountRuntime>)>;

pub struct AccountRuntime {
    pub account_id: String,
    pub email: String,
    pub display_name: String,
    pub mount_path: PathBuf,
    pub cache_dir: PathBuf,
    pub store: AccountStore,
    pub client: DriveClient,
    pub cache: SparseBlockCache,
    pub fs: DriveFuseFs,
    pub poller_wake: Arc<Notify>,
    pub transfer_wake: Arc<Notify>,
    pub cache_max_bytes: Arc<AtomicU64>,
    cancel: CancellationToken,
    worker_handles: Mutex<Vec<JoinHandle<()>>>,
    mount_handle: Mutex<Option<MountHandle>>,
}

impl AccountRuntime {
    pub async fn summary(&self, global_paused: bool) -> AccountSummary {
        let quota_used: u64 = self
            .store
            .get_kv(KV_QUOTA_USED_BYTES)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let quota_total: u64 = self
            .store
            .get_kv(KV_QUOTA_TOTAL_BYTES)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let cache_used = self.store.total_cached_bytes().await.unwrap_or(0);
        let cache_pinned = self.store.total_pinned_bytes().await.unwrap_or(0);

        AccountSummary {
            account_id: self.account_id.clone(),
            email: self.email.clone(),
            display_name: self.display_name.clone(),
            mount_path: self.mount_path.display().to_string(),
            sync_mode: "stream".into(),
            quota_used_bytes: quota_used,
            quota_total_bytes: quota_total,
            cache_used_bytes: cache_used,
            cache_pinned_bytes: cache_pinned,
            cache_max_bytes: self.cache_max_bytes.load(Ordering::Relaxed),
            paused: global_paused,
            status: if global_paused {
                "paused".into()
            } else {
                "synced".into()
            },
        }
    }

    pub async fn cache_stats(&self) -> CacheStatsDto {
        CacheStatsDto {
            cache_dir: self.cache_dir.display().to_string(),
            used_bytes: self.store.total_cached_bytes().await.unwrap_or(0),
            pinned_bytes: self.store.total_pinned_bytes().await.unwrap_or(0),
            max_bytes: self.cache_max_bytes.load(Ordering::Relaxed),
        }
    }

    pub async fn set_cache_cap(&self, max_bytes: u64) {
        self.cache_max_bytes.store(max_bytes, Ordering::Relaxed);
        let _ = self
            .store
            .set_kv(KV_CACHE_MAX_BYTES, &max_bytes.to_string())
            .await;
    }

    pub async fn evict_cache_now(&self) -> Result<u64> {
        let cap = self.cache_max_bytes.load(Ordering::Relaxed);
        let fs = self.fs.clone();
        Ok(self
            .cache
            .evict_to_cap(cap, &move || fs.open_inodes_snapshot())
            .await?)
    }

    pub async fn purge_clean_cache(&self) -> Result<u64> {
        let fs = self.fs.clone();
        Ok(self
            .cache
            .purge_clean_cache(&move || fs.open_inodes_snapshot())
            .await?)
    }

    /// Bounded `<1.5s` shutdown per Spec §8.2:
    /// cancels active HTTP/worker tasks, aborts stragglers after budget, unmounts FUSE3
    /// (falling back to lazy unmount on timeout/EBUSY), and runs `PRAGMA wal_checkpoint(PASSIVE)`.
    pub async fn shutdown(&self, lazy_unmount: bool) {
        self.cancel.cancel();

        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *self.worker_handles.lock().await);
        if !handles.is_empty() {
            let abort_handles: Vec<_> = handles.iter().map(|h| h.abort_handle()).collect();
            if tokio::time::timeout(SHUTDOWN_WORKER_BUDGET, join_all(handles))
                .await
                .is_err()
            {
                for ah in abort_handles {
                    ah.abort();
                }
            }
        }

        if let Some(handle) = self.mount_handle.lock().await.take() {
            if lazy_unmount {
                let _ = unmount_path(&self.mount_path, true);
            } else {
                match tokio::time::timeout(SHUTDOWN_UNMOUNT_BUDGET, handle.unmount()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        warn!(
                            email = %self.email,
                            error = %err,
                            "graceful rfuse3 unmount failed; falling back to lazy fusermount3"
                        );
                        let _ = unmount_path(&self.mount_path, true);
                    }
                    Err(_) => {
                        warn!(
                            email = %self.email,
                            "graceful rfuse3 unmount timed out; falling back to lazy fusermount3"
                        );
                        let _ = unmount_path(&self.mount_path, true);
                    }
                }
            }
        }

        match tokio::time::timeout(SHUTDOWN_WAL_BUDGET, self.store.checkpoint_passive()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                warn!(email = %self.email, error = %err, "WAL passive checkpoint failed");
            }
            Err(_) => {
                warn!(email = %self.email, "WAL passive checkpoint exceeded shutdown budget");
            }
        }
    }
}

pub struct DaemonState {
    http: reqwest::Client,
    oauth_client: Arc<OAuthClient>,
    oauth_config: RwLock<OAuthConfig>,
    secrets: Arc<dyn SecretStore>,
    accounts: RwLock<HashMap<String, Arc<AccountRuntime>>>,
    /// Copy-on-write sorted mount-prefix table for sub-microsecond `FileStatus1` filtering (Spec §6.3).
    mount_prefixes: StdRwLock<Arc<MountPrefixTable>>,
    global_paused: Arc<AtomicBool>,
    cancel: CancellationToken,
    dbus_conn: RwLock<Option<zbus::Connection>>,
}

impl DaemonState {
    pub fn new(secrets: Arc<dyn SecretStore>, oauth_config: OAuthConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent("gdrive-omarchy/0.1.0")
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(60))
            .build()
            .context("build reqwest client")?;
        let oauth_client = Arc::new(OAuthClient::new(http.clone()));
        Ok(Self {
            http,
            oauth_client,
            oauth_config: RwLock::new(oauth_config),
            secrets,
            accounts: RwLock::new(HashMap::new()),
            mount_prefixes: StdRwLock::new(Arc::new(Vec::new())),
            global_paused: Arc::new(AtomicBool::new(false)),
            cancel: CancellationToken::new(),
            dbus_conn: RwLock::new(None),
        })
    }

    pub async fn set_dbus_connection(&self, conn: zbus::Connection) {
        *self.dbus_conn.write().await = Some(conn);
    }

    async fn rebuild_mount_prefix_table(&self) {
        let mut table: MountPrefixTable = self
            .accounts
            .read()
            .await
            .values()
            .map(|rt| (rt.mount_path.clone(), rt.clone()))
            .collect();
        // Longest prefix first so nested mount paths match most-specific root first.
        table.sort_by(|a, b| b.0.as_os_str().len().cmp(&a.0.as_os_str().len()));
        *self.mount_prefixes.write().expect("mount_prefixes write") = Arc::new(table);
    }

    /// Fast-path mount prefix match: never awaits, rejects unmanaged paths in sub-microsecond time.
    pub fn match_mount_prefix(&self, path: &Path) -> Option<(Arc<AccountRuntime>, String)> {
        let table = self
            .mount_prefixes
            .read()
            .expect("mount_prefixes read")
            .clone();
        for (prefix, rt) in table.iter() {
            if let Ok(rel) = path.strip_prefix(prefix) {
                let rel_str = rel.to_string_lossy().replace('\\', "/");
                return Some((rt.clone(), rel_str));
            }
        }
        None
    }

    pub fn emit_transfer_progress(self: &Arc<Self>, progress: TransferProgress) {
        let state = self.clone();
        tokio::spawn(async move {
            let conn = state.dbus_conn.read().await.clone();
            if let Some(conn) = conn {
                if let Ok(iface) = conn
                    .object_server()
                    .interface::<_, DaemonService>(DBUS_ROOT_PATH)
                    .await
                {
                    let _ = DaemonService::transfer_progress(iface.signal_emitter(), progress).await;
                }
            }
        });
    }

    pub fn emit_conflict_detected(self: &Arc<Self>, conflict: ConflictInfo) {
        let state = self.clone();
        tokio::spawn(async move {
            let conn = state.dbus_conn.read().await.clone();
            if let Some(conn) = conn {
                if let Ok(iface) = conn
                    .object_server()
                    .interface::<_, DaemonService>(DBUS_ROOT_PATH)
                    .await
                {
                    let _ = DaemonService::conflict_detected(iface.signal_emitter(), conflict).await;
                }
            }
        });
    }

    pub fn emit_path_status_changed(self: &Arc<Self>, abs_path: String, status: String, pinned: bool) {
        let state = self.clone();
        tokio::spawn(async move {
            let conn = state.dbus_conn.read().await.clone();
            if let Some(conn) = conn {
                if let Ok(iface) = conn
                    .object_server()
                    .interface::<_, FileStatusService>(DBUS_ROOT_PATH)
                    .await
                {
                    let _ = FileStatusService::path_status_changed(
                        iface.signal_emitter(),
                        &abs_path,
                        &status,
                        pinned,
                    )
                    .await;
                }
            }
        });
    }

    pub async fn load_existing_accounts(self: &Arc<Self>) -> Result<()> {
        let ids = self.secrets.list_account_ids().await?;
        for id in ids {
            match self.secrets.load_tokens(&id).await {
                Ok(Some(tokens)) => {
                    if let Err(err) = self.activate_account(tokens).await {
                        warn!(account_id = %id, error = %err, "failed to activate stored account");
                    }
                }
                Ok(None) => {}
                Err(err) => warn!(account_id = %id, error = %err, "failed to load stored tokens"),
            }
        }
        Ok(())
    }

    pub async fn activate_account(
        self: &Arc<Self>,
        tokens: StoredTokens,
    ) -> Result<Arc<AccountRuntime>> {
        if let Some(old) = self.accounts.write().await.remove(&tokens.account_id) {
            self.unregister_account_dbus(&old.account_id).await;
            old.shutdown(false).await;
        }

        let data_dir = paths::account_data_dir(&tokens.account_id);
        let cache_dir = paths::account_cache_dir(&tokens.account_id);
        let db_path = data_dir.join("metadata.db");
        let mount_path = paths::default_mount_dir(&tokens.email);

        let store = AccountStore::open(&tokens.account_id, &db_path).await?;
        let account_cancel = self.cancel.child_token();
        let cfg_snapshot = Arc::new(self.oauth_config.read().await.clone());
        let token_provider = Arc::new(OAuthTokenProvider::new(
            self.oauth_client.clone(),
            self.secrets.clone(),
            cfg_snapshot,
            tokens.account_id.clone(),
        ));
        let client = DriveClient::with_base_url(
            self.http.clone(),
            gdrive_core::api::GOOGLE_APIS_BASE,
            token_provider,
            RetryPolicy::default(),
        )
        .with_cancel_token(account_cancel.clone());

        let runtime = self
            .spawn_account_runtime(
                tokens.account_id,
                tokens.email,
                tokens.display_name,
                mount_path,
                cache_dir,
                store,
                client,
                account_cancel,
                true,
            )
            .await?;
        Ok(runtime)
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_account_runtime(
        self: &Arc<Self>,
        account_id: String,
        email: String,
        display_name: String,
        mount_path: PathBuf,
        cache_dir: PathBuf,
        store: AccountStore,
        client: DriveClient,
        account_cancel: CancellationToken,
        try_mount_fuse: bool,
    ) -> Result<Arc<AccountRuntime>> {
        let cache = SparseBlockCache::new(&cache_dir, store.clone(), client.clone())?;
        let transfer_wake = Arc::new(Notify::new());
        let fs = DriveFuseFs::new(store.clone(), cache.clone(), &email)
            .with_transfer_wake(transfer_wake.clone());

        let mount_handle = if try_mount_fuse {
            match mount_stream_fs(fs.clone(), &mount_path).await {
                Ok(h) => Some(h),
                Err(err) => {
                    warn!(
                        email = %email,
                        path = %mount_path.display(),
                        error = %err,
                        "FUSE3 mount failed; account will remain indexed without active mount"
                    );
                    None
                }
            }
        } else {
            None
        };

        let initial_cache_cap = store
            .get_kv(KV_CACHE_MAX_BYTES)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_CACHE_MAX_BYTES);
        let cache_max_bytes = Arc::new(AtomicU64::new(initial_cache_cap));

        // 1. Background ChangePoller
        let state_for_poll_conflicts = self.clone();
        let poller = ChangePoller::new(client.clone(), store.clone(), &email, None)
            .with_pause_flag(self.global_paused.clone())
            .with_transfer_wake(transfer_wake.clone())
            .with_cache_root(&cache_dir)
            .with_conflict_callback(Arc::new(move |conflicts| {
                for c in conflicts {
                    state_for_poll_conflicts.emit_conflict_detected(c);
                }
            }));
        let poller_wake = poller.wake_handle();
        let poller_cancel = account_cancel.clone();
        let poller_task = tokio::spawn(async move {
            poller.run_loop(poller_cancel).await;
        });

        // 2. Background Resumable TransferWorker
        let state_prog = self.clone();
        let state_conf = self.clone();
        let state_stat = self.clone();
        let mount_for_status = mount_path.clone();
        let worker = TransferWorker::new(client.clone(), store.clone(), &cache_dir)
            .with_inode_locks(cache.inode_locks())
            .with_pause_flag(self.global_paused.clone())
            .with_wake(transfer_wake.clone())
            .with_progress_callback(Arc::new(move |p| {
                state_prog.emit_transfer_progress(p);
            }))
            .with_conflict_callback(Arc::new(move |c| {
                state_conf.emit_conflict_detected(c);
            }))
            .with_path_status_callback(Arc::new(move |rel, st, pinned| {
                let abs = mount_for_status.join(rel).display().to_string();
                state_stat.emit_path_status_changed(abs, st, pinned);
            }));
        let worker_cancel = account_cancel.clone();
        let worker_task = tokio::spawn(async move {
            worker.run_loop(worker_cancel).await;
        });

        // 3. Background LRU Cache Janitor
        let fs_for_janitor = fs.clone();
        let janitor_cache = cache.clone();
        let janitor_cap = cache_max_bytes.clone();
        let janitor_cancel = account_cancel.clone();
        let janitor_task = tokio::spawn(async move {
            janitor_cache
                .run_janitor_loop(
                    janitor_cap,
                    Arc::new(move || fs_for_janitor.open_inodes_snapshot()),
                    janitor_cancel,
                )
                .await;
        });

        let runtime = Arc::new(AccountRuntime {
            account_id: account_id.clone(),
            email: email.clone(),
            display_name,
            mount_path: mount_path.clone(),
            cache_dir,
            store,
            client,
            cache,
            fs,
            poller_wake,
            transfer_wake,
            cache_max_bytes,
            cancel: account_cancel,
            worker_handles: Mutex::new(vec![poller_task, worker_task, janitor_task]),
            mount_handle: Mutex::new(mount_handle),
        });

        self.accounts
            .write()
            .await
            .insert(account_id.clone(), runtime.clone());
        self.rebuild_mount_prefix_table().await;
        self.register_account_dbus(&runtime).await;

        info!(email = %runtime.email, mount = %runtime.mount_path.display(), "account activated");
        Ok(runtime)
    }

    async fn register_account_dbus(self: &Arc<Self>, runtime: &Arc<AccountRuntime>) {
        let conn = self.dbus_conn.read().await.clone();
        if let Some(conn) = conn {
            let obj_path = account_object_path(&runtime.account_id);
            let svc = AccountService::new(self.clone(), runtime.clone());
            if let Err(err) = conn.object_server().at(obj_path.as_str(), svc).await {
                warn!(path = %obj_path, error = %err, "failed to export org.gdrive.Account1");
            }
        }
    }

    async fn unregister_account_dbus(&self, account_id: &str) {
        let conn = self.dbus_conn.read().await.clone();
        if let Some(conn) = conn {
            let obj_path = account_object_path(account_id);
            let _ = conn
                .object_server()
                .remove::<AccountService, _>(obj_path.as_str())
                .await;
        }
    }

    pub async fn start_oauth_login(self: &Arc<Self>, custom_client_id: Option<&str>) -> Result<String> {
        let cfg = self.oauth_config.read().await.clone();
        let (client_id, client_secret) = cfg.active_credentials(custom_client_id)?;

        let listener = LoopbackOAuthListener::bind().await?;
        let redirect_uri = listener.redirect_uri().to_string();
        let pkce = PkceSession::generate();
        let auth_url =
            self.oauth_client
                .build_authorization_url(&client_id, &redirect_uri, &pkce)?;

        info!(redirect_uri = %redirect_uri, "launching Google OAuth2 PKCE consent in browser");
        let _ = Command::new("xdg-open").arg(&auth_url).spawn();

        let code = listener
            .wait_for_code(&pkce.state, Duration::from_secs(180))
            .await?;

        let tokens = self
            .oauth_client
            .exchange_code(
                &client_id,
                client_secret.as_deref(),
                &redirect_uri,
                &code,
                &pkce.code_verifier,
            )
            .await?;

        self.secrets.store_tokens(&tokens).await?;
        if let Some(id) = custom_client_id.map(str::trim).filter(|s| !s.is_empty()) {
            let mut guard = self.oauth_config.write().await;
            guard.mode = OAuthProfileMode::Byoc;
            guard.byoc_client_id = id.to_string();
            if let Err(err) = guard.save_to(&OAuthConfig::default_path()) {
                warn!(error = %err, "failed to persist custom OAuth client_id");
            }
        }
        let email = tokens.email.clone();
        self.activate_account(tokens).await?;
        Ok(email)
    }

    pub async fn list_accounts(&self) -> Vec<AccountSummary> {
        let paused = self.global_paused.load(Ordering::Relaxed);
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        let mut out = Vec::with_capacity(runtimes.len());
        for rt in runtimes {
            out.push(rt.summary(paused).await);
        }
        out.sort_by(|a, b| a.email.cmp(&b.email));
        out
    }

    pub async fn get_sidebar_roots(&self) -> Vec<SidebarRootDto> {
        let paused = self.global_paused.load(Ordering::Relaxed);
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        let mut out = Vec::new();
        for rt in runtimes {
            let status = if paused { "paused" } else { "" };
            let tone = if paused { "warning" } else { "quiet" };
            out.push(SidebarRootDto {
                id: format!("gdrive:{}", rt.account_id),
                account_id: rt.account_id.clone(),
                label: rt.email.clone(),
                subtitle: "Stream".into(),
                local_path: rt.mount_path.display().to_string(),
                icon: "gdrive.svg".into(),
                status: status.into(),
                tone: tone.into(),
            });
        }
        out.sort_by(|a, b| a.label.cmp(&b.label));
        out
    }

    pub async fn get_recent_activity(&self, limit: u32) -> Vec<ActivityEntry> {
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        let mut out = Vec::new();
        for rt in runtimes {
            if let Ok(entries) = rt.store.recent_activity(limit).await {
                out.extend(entries);
            }
        }
        out.sort_by(|a, b| b.timestamp_secs.cmp(&a.timestamp_secs).then(b.id.cmp(&a.id)));
        out.truncate(limit.clamp(1, 500) as usize);
        out
    }

    pub async fn get_unresolved_conflicts(&self) -> Vec<ConflictInfo> {
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        let mut out = Vec::new();
        for rt in runtimes {
            if let Ok(conflicts) = rt.store.list_unresolved_conflicts().await {
                out.extend(conflicts);
            }
        }
        out.sort_by(|a, b| b.detected_at_secs.cmp(&a.detected_at_secs));
        out
    }

    pub async fn get_paths_status(&self, paths: Vec<String>) -> Vec<FileStatusDto> {
        let mut out = Vec::with_capacity(paths.len());
        for raw_path in paths {
            let Some((rt, rel)) = self.match_mount_prefix(Path::new(&raw_path)) else {
                out.push(FileStatusDto {
                    path: raw_path,
                    managed: false,
                    sync_state: "synced".into(),
                    pin_mode: "none".into(),
                    is_pinned_offline: false,
                    is_folder: false,
                });
                continue;
            };

            match rt.store.resolve_path_to_item(&rel).await {
                Ok(Some(item)) => {
                    out.push(FileStatusDto {
                        path: raw_path,
                        managed: true,
                        sync_state: item.sync_state,
                        pin_mode: item.pin_mode,
                        is_pinned_offline: item.is_pinned_offline,
                        is_folder: item.is_folder,
                    });
                }
                _ => {
                    out.push(FileStatusDto {
                        path: raw_path,
                        managed: false,
                        sync_state: "synced".into(),
                        pin_mode: "none".into(),
                        is_pinned_offline: false,
                        is_folder: false,
                    });
                }
            }
        }
        out
    }

    pub async fn set_offline_pin(self: &Arc<Self>, path: &str, pinned: bool) -> Result<()> {
        let (rt, rel) = self
            .match_mount_prefix(Path::new(path))
            .context("path is outside any managed Google Drive mount")?;
        let item = rt
            .store
            .resolve_path_to_item(&rel)
            .await?
            .context("path not found in Google Drive metadata")?;
        let changes = rt.store.set_offline_pin(item.inode, pinned).await?;
        if pinned {
            rt.transfer_wake.notify_one();
        }
        // Emit PathStatusChanged sequentially on a single background task so pinning large
        // folders never blocks the D-Bus reply or spawns thousands of tasks.
        let state = self.clone();
        let rt_clone = rt.clone();
        let root_path = path.to_string();
        let root_state = item.sync_state.clone();
        tokio::spawn(async move {
            let conn = state.dbus_conn.read().await.clone();
            let Some(conn) = conn else {
                return;
            };
            let Ok(iface) = conn
                .object_server()
                .interface::<_, FileStatusService>(DBUS_ROOT_PATH)
                .await
            else {
                return;
            };
            if changes.len() > 256 {
                let _ = FileStatusService::path_status_changed(
                    iface.signal_emitter(),
                    &root_path,
                    &root_state,
                    pinned,
                )
                .await;
                return;
            }
            for ch in changes {
                if let Ok(Some(ch_rel)) = rt_clone.store.resolve_relative_path(ch.inode).await {
                    let abs = rt_clone.mount_path.join(ch_rel).display().to_string();
                    let _ = FileStatusService::path_status_changed(
                        iface.signal_emitter(),
                        &abs,
                        &ch.sync_state,
                        ch.is_pinned_offline,
                    )
                    .await;
                }
            }
        });
        Ok(())
    }

    pub async fn get_web_link(&self, path: &str) -> Result<String> {
        let (rt, rel) = self
            .match_mount_prefix(Path::new(path))
            .context("path is outside any managed Google Drive mount")?;
        let item = rt
            .store
            .resolve_path_to_item(&rel)
            .await?
            .context("path not found in Google Drive metadata")?;
        if let Some(link) = item.web_view_link.filter(|s| s.starts_with("https://")) {
            return Ok(link);
        }
        let fid = item.file_id.context("file has not been uploaded to Google Drive yet")?;
        if item.is_folder {
            Ok(format!("https://drive.google.com/drive/folders/{fid}"))
        } else {
            Ok(format!("https://drive.google.com/file/d/{fid}/view"))
        }
    }

    pub async fn get_share_link(&self, path: &str) -> Result<String> {
        let (rt, rel) = self
            .match_mount_prefix(Path::new(path))
            .context("path is outside any managed Google Drive mount")?;
        let item = rt
            .store
            .resolve_path_to_item(&rel)
            .await?
            .context("path not found in Google Drive metadata")?;
        let fid = item.file_id.context("file has not been uploaded to Google Drive yet")?;
        let link = rt.client.ensure_anyone_read_link(&fid).await?;
        Ok(link)
    }

    pub async fn force_sync_path(&self, path: &str) {
        if let Some((rt, _)) = self.match_mount_prefix(Path::new(path)) {
            rt.poller_wake.notify_one();
            rt.transfer_wake.notify_one();
        } else {
            self.wake_all_workers().await;
        }
    }

    pub async fn search_items(
        &self,
        account_id: &str,
        query: &str,
        filter: &str,
        limit: u32,
    ) -> Result<Vec<SearchResultDto>> {
        let accounts = self.accounts.read().await;
        let targets: Vec<Arc<AccountRuntime>> = if account_id.is_empty() {
            accounts.values().cloned().collect()
        } else {
            accounts.get(account_id).cloned().into_iter().collect()
        };
        drop(accounts);

        let mut results = Vec::new();
        for rt in targets {
            let hits = rt.store.search_fts(query, filter, limit).await?;
            results.extend(hits);
        }
        results.truncate(limit as usize);
        Ok(results)
    }

    pub fn set_global_paused(&self, paused: bool) {
        self.global_paused.store(paused, Ordering::Relaxed);
    }

    pub fn is_global_paused(&self) -> bool {
        self.global_paused.load(Ordering::Relaxed)
    }

    pub async fn wake_all_workers(&self) {
        for rt in self.accounts.read().await.values() {
            rt.poller_wake.notify_one();
            rt.transfer_wake.notify_one();
        }
    }

    pub async fn remove_account(&self, account_id: &str, delete_local_cache: bool) -> Result<()> {
        let trimmed = account_id.trim();
        anyhow::ensure!(
            !trimmed.is_empty() && trimmed != "." && trimmed != "..",
            "invalid account_id"
        );
        let removed_rt = self.accounts.write().await.remove(trimmed);
        let had_runtime = removed_rt.is_some();
        if let Some(rt) = removed_rt {
            self.rebuild_mount_prefix_table().await;
            self.unregister_account_dbus(trimmed).await;
            rt.shutdown(false).await;
        }
        let had_secret = self.secrets.load_tokens(trimmed).await?.is_some();
        self.secrets.delete_tokens(trimmed).await?;
        if delete_local_cache && (had_runtime || had_secret) {
            let _ = std::fs::remove_dir_all(paths::account_cache_dir(trimmed));
        }
        Ok(())
    }

    /// Unmounts all active accounts without poisoning `DaemonState::cancel` so a running
    /// daemon can still accept subsequent `Login` / account activations.
    pub async fn unmount_all_accounts(&self, lazy_unmount: bool) {
        let runtimes: Vec<Arc<AccountRuntime>> = {
            let mut guard = self.accounts.write().await;
            guard.drain().map(|(_, rt)| rt).collect()
        };
        self.rebuild_mount_prefix_table().await;
        for rt in &runtimes {
            self.unregister_account_dbus(&rt.account_id).await;
        }
        join_all(runtimes.iter().map(|rt| rt.shutdown(lazy_unmount))).await;
    }

    /// Gracefully shuts down the daemon and all accounts concurrently within Omarchy 4.6's `<1.5s` stop budget.
    pub async fn graceful_shutdown(&self, lazy_unmount: bool) {
        self.cancel.cancel();
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        join_all(runtimes.iter().map(|rt| rt.shutdown(lazy_unmount))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use gdrive_core::api::{DriveCapabilities, DriveFile, StaticTokenProvider};
    use gdrive_core::db::INODE_MY_DRIVE;
    use gdrive_core::ingest::ingest_files_batch;
    use gdrive_core::secrets::MemorySecretStore;
    use tempfile::tempdir;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn remove_account_rejects_traversal_and_tracks_pause_state() {
        let secrets = Arc::new(MemorySecretStore::new());
        let state = DaemonState::new(secrets, OAuthConfig::default()).unwrap();

        for bad in ["", " ", ".", ".."] {
            assert!(state.remove_account(bad, true).await.is_err());
        }

        assert!(!state.is_global_paused());
        state.set_global_paused(true);
        assert!(state.is_global_paused());
    }

    #[tokio::test]
    async fn file_status_prefix_filter_pinning_and_fast_shutdown_under_stalled_http() {
        let server = MockServer::start().await;
        // Stall Drive API requests for 10 seconds to prove SIGTERM shutdown aborts in <1.5s!
        Mock::given(method("GET"))
            .and(path("/drive/v3/about"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/root"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let mount_path = dir.path().join("GoogleDrive/alex@example.com");
        let cache_dir = dir.path().join("cache");
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        ingest_files_batch(
            &store,
            "alex@example.com",
            &[DriveFile {
                id: "f-spec".into(),
                name: "spec.pdf".into(),
                mime_type: "application/pdf".into(),
                parents: vec!["root".into()],
                drive_id: None,
                size: Some("1024".into()),
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: Some("rev-1".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: Some("https://drive.google.com/file/d/f-spec/view".into()),
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }],
            None,
        )
        .await
        .unwrap();

        let secrets = Arc::new(MemorySecretStore::new());
        let state = Arc::new(DaemonState::new(secrets, OAuthConfig::default()).unwrap());
        let account_cancel = state.cancel.child_token();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        )
        .with_cancel_token(account_cancel.clone());

        let rt = state
            .spawn_account_runtime(
                "acc-1".into(),
                "alex@example.com".into(),
                "Alex".into(),
                mount_path.clone(),
                cache_dir,
                store.clone(),
                client,
                account_cancel,
                false,
            )
            .await
            .unwrap();

        // 1. Batch FileStatus1: unmanaged path rejected immediately; managed path resolved
        let managed_file = mount_path.join("My Drive/spec.pdf").display().to_string();
        let unmanaged_file = "/etc/hosts".to_string();
        let statuses = state
            .get_paths_status(vec![unmanaged_file, managed_file.clone()])
            .await;
        assert_eq!(statuses.len(), 2);
        assert!(!statuses[0].managed);
        assert!(statuses[1].managed);
        assert_eq!(statuses[1].sync_state, "synced");
        assert!(!statuses[1].is_pinned_offline);

        // 2. Web link resolution & offline pinning
        assert_eq!(
            state.get_web_link(&managed_file).await.unwrap(),
            "https://drive.google.com/file/d/f-spec/view"
        );
        state.set_offline_pin(&managed_file, true).await.unwrap();
        let after_pin = state.get_paths_status(vec![managed_file.clone()]).await;
        assert!(after_pin[0].is_pinned_offline);
        assert_eq!(after_pin[0].pin_mode, "explicit");

        // 3. Purge clean cache frees only unpinned clean items
        let spec_item = store.lookup_child(INODE_MY_DRIVE, "spec.pdf").await.unwrap().unwrap();
        store
            .record_cached_extent(spec_item.inode, 0, 1024, Some("rev-1"))
            .await
            .unwrap();
        assert_eq!(rt.purge_clean_cache().await.unwrap(), 0); // pinned -> preserved!
        state.set_offline_pin(&managed_file, false).await.unwrap();
        assert_eq!(rt.purge_clean_cache().await.unwrap(), 1024); // unpinned -> purged!

        // 4. <1.5s graceful shutdown even while poller is stalled in a 10s HTTP request
        tokio::time::sleep(Duration::from_millis(25)).await;
        let start = Instant::now();
        state.graceful_shutdown(false).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(1500),
            "shutdown took {elapsed:?}, expected <1.5s"
        );
    }
}
