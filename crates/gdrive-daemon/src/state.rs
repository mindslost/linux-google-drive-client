use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use gdrive_core::api::{DriveClient, OAuthTokenProvider, RetryPolicy};
use gdrive_core::auth::{
    LoopbackOAuthListener, OAuthClient, OAuthConfig, OAuthProfileMode, PkceSession,
};
use gdrive_core::db::AccountStore;
use gdrive_core::paths;
use gdrive_core::poller::{ChangePoller, KV_QUOTA_TOTAL_BYTES, KV_QUOTA_USED_BYTES};
use gdrive_core::secrets::{SecretStore, StoredTokens};
use gdrive_fuse::{mount_stream_fs, unmount_path, DriveFuseFs, SparseBlockCache};
use gdrive_ipc::types::{AccountSummary, SearchResultDto, SidebarRootDto};
use rfuse3::raw::MountHandle;
use tokio::sync::{watch, Mutex, Notify, RwLock};
use tracing::{info, warn};

const DEFAULT_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB

pub struct AccountRuntime {
    pub account_id: String,
    pub email: String,
    pub display_name: String,
    pub mount_path: PathBuf,
    pub store: AccountStore,
    pub poller_wake: Arc<Notify>,
    pub cache_max_bytes: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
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

    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.mount_handle.lock().await.take() {
            if let Err(err) = handle.unmount().await {
                warn!(
                    email = %self.email,
                    error = %err,
                    "graceful rfuse3 unmount failed; falling back to lazy fusermount3"
                );
                // Always fall back to lazy unmount on EBUSY so we don't strand ENOTCONN mounts
                let _ = unmount_path(&self.mount_path, true);
            }
        }
        if let Err(err) = self.store.checkpoint_passive().await {
            warn!(email = %self.email, error = %err, "WAL passive checkpoint failed");
        }
    }
}

pub struct DaemonState {
    http: reqwest::Client,
    oauth_client: Arc<OAuthClient>,
    oauth_config: RwLock<OAuthConfig>,
    secrets: Arc<dyn SecretStore>,
    accounts: RwLock<HashMap<String, Arc<AccountRuntime>>>,
    global_paused: Arc<AtomicBool>,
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
            global_paused: Arc::new(AtomicBool::new(false)),
        })
    }

    pub async fn load_existing_accounts(&self) -> Result<()> {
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

    pub async fn activate_account(&self, tokens: StoredTokens) -> Result<Arc<AccountRuntime>> {
        if let Some(old) = self.accounts.write().await.remove(&tokens.account_id) {
            old.shutdown().await;
        }

        let data_dir = paths::account_data_dir(&tokens.account_id);
        let cache_dir = paths::account_cache_dir(&tokens.account_id);
        let db_path = data_dir.join("metadata.db");
        let mount_path = paths::default_mount_dir(&tokens.email);

        let store = AccountStore::open(&tokens.account_id, &db_path).await?;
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
        );

        let cache = SparseBlockCache::new(&cache_dir, store.clone(), client.clone())?;
        let fs = DriveFuseFs::new(store.clone(), cache, &tokens.email);

        let mount_handle = match mount_stream_fs(fs, &mount_path).await {
            Ok(h) => Some(h),
            Err(err) => {
                warn!(
                    email = %tokens.email,
                    path = %mount_path.display(),
                    error = %err,
                    "FUSE3 mount failed; account will remain indexed without active mount"
                );
                None
            }
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let poller = ChangePoller::new(client, store.clone(), &tokens.email, None)
            .with_pause_flag(self.global_paused.clone());
        let poller_wake = poller.wake_handle();
        tokio::spawn(async move {
            poller.run_loop(shutdown_rx).await;
        });

        let runtime = Arc::new(AccountRuntime {
            account_id: tokens.account_id.clone(),
            email: tokens.email.clone(),
            display_name: tokens.display_name.clone(),
            mount_path,
            store,
            poller_wake,
            cache_max_bytes: AtomicU64::new(DEFAULT_CACHE_MAX_BYTES),
            shutdown_tx,
            mount_handle: Mutex::new(mount_handle),
        });

        self.accounts
            .write()
            .await
            .insert(tokens.account_id.clone(), runtime.clone());
        info!(email = %runtime.email, mount = %runtime.mount_path.display(), "account activated");
        Ok(runtime)
    }

    pub async fn start_oauth_login(&self, custom_client_id: Option<&str>) -> Result<String> {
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

    pub async fn wake_all_pollers(&self) {
        for rt in self.accounts.read().await.values() {
            rt.poller_wake.notify_one();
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
            rt.shutdown().await;
        }
        let had_secret = self.secrets.load_tokens(trimmed).await?.is_some();
        self.secrets.delete_tokens(trimmed).await?;
        if delete_local_cache && (had_runtime || had_secret) {
            let _ = std::fs::remove_dir_all(paths::account_cache_dir(trimmed));
        }
        Ok(())
    }

    pub async fn unmount_all(&self, _lazy: bool) {
        let runtimes: Vec<Arc<AccountRuntime>> =
            self.accounts.read().await.values().cloned().collect();
        for rt in runtimes {
            rt.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gdrive_core::secrets::MemorySecretStore;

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
}
