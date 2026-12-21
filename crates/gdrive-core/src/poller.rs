use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use gdrive_ipc::types::ConflictInfo;
use thiserror::Error;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::api::{ApiError, DriveClient};
use crate::db::{AccountStore, StoreError};
use crate::ingest::{
    apply_changes_with_cache, ingest_files_batch_with_cache, ingest_shared_drives, ChangedEntry,
    IngestSummary,
};

pub const KV_BOOTSTRAP_COMPLETE: &str = "bootstrap_complete";
pub const KV_BOOTSTRAP_USER_PAGE_TOKEN: &str = "bootstrap_user_page_token";
pub const KV_MY_DRIVE_ROOT_ID: &str = "my_drive_root_id";
pub const KV_MY_DRIVE_PAGE_TOKEN: &str = "my_drive_page_token";
pub const KV_QUOTA_USED_BYTES: &str = "quota_used_bytes";
pub const KV_QUOTA_TOTAL_BYTES: &str = "quota_total_bytes";

const ACTIVE_POLL_INTERVAL: Duration = Duration::from_secs(15);
const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum PollerError {
    #[error("Drive API error: {0}")]
    Api(#[from] ApiError),
    #[error("SQLite store error: {0}")]
    Store(#[from] StoreError),
}

pub type ChangeCallback = Arc<dyn Fn(Vec<ChangedEntry>) + Send + Sync>;
pub type ConflictCallback = Arc<dyn Fn(Vec<ConflictInfo>) + Send + Sync>;

/// Bootstraps account metadata and runs incremental `changes.list` polling
/// across My Drive and every active Shared Drive (Spec §5.1).
pub struct ChangePoller {
    client: DriveClient,
    store: AccountStore,
    account_email: String,
    wake: Arc<Notify>,
    paused: Arc<AtomicBool>,
    on_changes: Option<ChangeCallback>,
    on_conflicts: Option<ConflictCallback>,
    transfer_wake: Option<Arc<Notify>>,
    cache_root: Option<PathBuf>,
}

impl ChangePoller {
    pub fn new(
        client: DriveClient,
        store: AccountStore,
        account_email: impl Into<String>,
        on_changes: Option<ChangeCallback>,
    ) -> Self {
        Self {
            client,
            store,
            account_email: account_email.into(),
            wake: Arc::new(Notify::new()),
            paused: Arc::new(AtomicBool::new(false)),
            on_changes,
            on_conflicts: None,
            transfer_wake: None,
            cache_root: None,
        }
    }

    pub fn with_pause_flag(mut self, paused: Arc<AtomicBool>) -> Self {
        self.paused = paused;
        self
    }

    pub fn with_conflict_callback(mut self, cb: ConflictCallback) -> Self {
        self.on_conflicts = Some(cb);
        self
    }

    pub fn with_transfer_wake(mut self, wake: Arc<Notify>) -> Self {
        self.transfer_wake = Some(wake);
        self
    }

    pub fn with_cache_root(mut self, cache_root: impl Into<PathBuf>) -> Self {
        self.cache_root = Some(cache_root.into());
        self
    }

    pub fn wake_handle(&self) -> Arc<Notify> {
        self.wake.clone()
    }

    /// Runs the one-time initial bootstrap crawl if not yet completed.
    /// Captures `startPageToken`s *before* listing so concurrent edits are never missed.
    pub async fn ensure_bootstrapped(&self) -> Result<IngestSummary, PollerError> {
        if self
            .store
            .get_kv(KV_BOOTSTRAP_COMPLETE)
            .await?
            .as_deref()
            == Some("1")
        {
            return Ok(IngestSummary::default());
        }

        info!(email = %self.account_email, "starting initial Google Drive bootstrap scan");
        let mut total = IngestSummary::default();

        if let Ok(about) = self.client.get_about().await {
            if let Some(quota) = about.storage_quota {
                if let Some(usage) = quota.usage {
                    self.store.set_kv(KV_QUOTA_USED_BYTES, &usage).await?;
                }
                if let Some(limit) = quota.limit {
                    self.store.set_kv(KV_QUOTA_TOTAL_BYTES, &limit).await?;
                }
            }
        }

        let root_id = self.client.get_my_drive_root_id().await?;
        let my_drive_root_id = if !root_id.is_empty() {
            self.store.set_kv(KV_MY_DRIVE_ROOT_ID, &root_id).await?;
            Some(root_id)
        } else {
            None
        };

        // Capture My Drive startPageToken BEFORE listing files
        let my_drive_token = self.client.get_start_page_token(None).await?;

        // Fetch Shared Drives and capture each drive's startPageToken
        let shared_drives = self.client.list_shared_drives().await.unwrap_or_default();
        let sd_summary = ingest_shared_drives(&self.store, &shared_drives).await?;
        total.upserted += sd_summary.upserted;
        total.changed_entries.extend(sd_summary.changed_entries);

        for sd in &shared_drives {
            if sd.hidden {
                continue;
            }
            if let Ok(sd_token) = self.client.get_start_page_token(Some(&sd.id)).await {
                self.store
                    .set_shared_drive_page_token(&sd.id, &sd_token)
                    .await?;
            }
            self.ingest_bootstrap_pages(Some(&sd.id), my_drive_root_id.as_deref(), &mut total)
                .await?;
        }

        // Fetch and stream My Drive + Shared with Me items straight into SQLite page-by-page
        self.ingest_bootstrap_pages(None, my_drive_root_id.as_deref(), &mut total)
            .await?;

        self.store
            .set_kv(KV_MY_DRIVE_PAGE_TOKEN, &my_drive_token)
            .await?;
        self.store.set_kv(KV_BOOTSTRAP_USER_PAGE_TOKEN, "").await?;
        self.store.set_kv(KV_BOOTSTRAP_COMPLETE, "1").await?;

        info!(
            email = %self.account_email,
            upserted = total.upserted,
            "bootstrap scan complete"
        );
        Ok(total)
    }

    async fn ingest_bootstrap_pages(
        &self,
        drive_id: Option<&str>,
        my_drive_root_id: Option<&str>,
        total: &mut IngestSummary,
    ) -> Result<(), PollerError> {
        let mut page_token: Option<String> = if drive_id.is_none() {
            self.store
                .get_kv(KV_BOOTSTRAP_USER_PAGE_TOKEN)
                .await?
                .filter(|s| !s.is_empty())
        } else {
            None
        };
        let mut page: u32 = 0;

        if page_token.is_some() {
            info!(
                email = %self.account_email,
                "resuming My Drive bootstrap from saved page token"
            );
        }

        loop {
            let (files, next) = self
                .client
                .list_files_bootstrap_page("trashed = false", drive_id, page_token.as_deref())
                .await?;
            page += 1;
            let page_count = files.len();
            if !files.is_empty() {
                let res = ingest_files_batch_with_cache(
                    &self.store,
                    &self.account_email,
                    &files,
                    my_drive_root_id,
                    self.cache_root.as_deref(),
                )
                .await?;
                total.upserted += res.upserted;
                total.queued_downloads += res.queued_downloads;
                // Flush change notifications per page so bootstrap memory stays O(page_size).
                if let Some(ref cb) = self.on_changes {
                    if !res.changed_entries.is_empty() {
                        cb(res.changed_entries);
                    }
                }
            }
            if drive_id.is_none() {
                let token_to_save = next.as_deref().unwrap_or("");
                self.store
                    .set_kv(KV_BOOTSTRAP_USER_PAGE_TOKEN, token_to_save)
                    .await?;
            }
            info!(
                page,
                page_count,
                upserted = total.upserted,
                drive_id = ?drive_id,
                has_more = next.is_some(),
                "ingested bootstrap file page"
            );
            match next {
                Some(pt) => page_token = Some(pt),
                None => break,
            }
        }
        Ok(())
    }

    /// Executes a single incremental `changes.list` poll across My Drive and active Shared Drives.
    pub async fn poll_once(&self) -> Result<IngestSummary, PollerError> {
        let mut total = IngestSummary::default();

        // 1. Poll My Drive + general changes
        let token = match self.store.get_kv(KV_MY_DRIVE_PAGE_TOKEN).await? {
            Some(tok) => tok,
            None => {
                let tok = self.client.get_start_page_token(None).await?;
                self.store.set_kv(KV_MY_DRIVE_PAGE_TOKEN, &tok).await?;
                return Ok(total);
            }
        };

        let my_drive_root_id = self.store.get_kv(KV_MY_DRIVE_ROOT_ID).await?;

        let (changes, next_token) = self.client.list_changes(&token, None).await?;
        if !changes.is_empty() {
            let applied = apply_changes_with_cache(
                &self.store,
                &self.account_email,
                &changes,
                my_drive_root_id.as_deref(),
                self.cache_root.as_deref(),
            )
            .await?;
            total.upserted += applied.upserted;
            total.removed += applied.removed;
            total.queued_downloads += applied.queued_downloads;
            total.changed_entries.extend(applied.changed_entries);
            total.conflicts.extend(applied.conflicts);
        }
        if next_token != token {
            self.store
                .set_kv(KV_MY_DRIVE_PAGE_TOKEN, &next_token)
                .await?;
        }

        // 2. Poll each active Shared Drive using its stored page_token
        let active_drives = self.store.list_active_shared_drives().await?;
        for (drive_id, page_token) in active_drives {
            let drive_tok = match page_token {
                Some(t) if !t.is_empty() => t,
                _ => {
                    let t = self.client.get_start_page_token(Some(&drive_id)).await?;
                    self.store
                        .set_shared_drive_page_token(&drive_id, &t)
                        .await?;
                    continue;
                }
            };
            let (sd_changes, next_sd_tok) =
                self.client.list_changes(&drive_tok, Some(&drive_id)).await?;
            if !sd_changes.is_empty() {
                let applied = apply_changes_with_cache(
                    &self.store,
                    &self.account_email,
                    &sd_changes,
                    my_drive_root_id.as_deref(),
                    self.cache_root.as_deref(),
                )
                .await?;
                total.upserted += applied.upserted;
                total.removed += applied.removed;
                total.queued_downloads += applied.queued_downloads;
                total.changed_entries.extend(applied.changed_entries);
                total.conflicts.extend(applied.conflicts);
            }
            if next_sd_tok != drive_tok {
                self.store
                    .set_shared_drive_page_token(&drive_id, &next_sd_tok)
                    .await?;
            }
        }

        self.store
            .set_kv("last_poll_unix", &Utc::now().timestamp().to_string())
            .await?;

        if let Some(ref cb) = self.on_changes {
            if !total.changed_entries.is_empty() {
                cb(total.changed_entries.clone());
            }
        }
        if let Some(ref cb) = self.on_conflicts {
            if !total.conflicts.is_empty() {
                cb(total.conflicts.clone());
            }
        }
        if total.queued_downloads > 0 {
            if let Some(ref wake) = self.transfer_wake {
                wake.notify_one();
            }
        }

        debug!(
            email = %self.account_email,
            upserted = total.upserted,
            removed = total.removed,
            "incremental changes.list poll finished"
        );
        Ok(total)
    }

    /// Runs the adaptive background polling loop (15s active -> 60s idle) until cancelled.
    pub async fn run_loop(&self, cancel: CancellationToken) {
        if !self.paused.load(Ordering::Relaxed) && !cancel.is_cancelled() {
            if let Err(err) = self.ensure_bootstrapped().await {
                if !matches!(err, PollerError::Api(ApiError::Cancelled)) {
                    warn!(email = %self.account_email, error = %err, "initial bootstrap failed; will retry");
                }
            }
        }

        let mut consecutive_idle = 0u32;
        loop {
            let sleep_for = if consecutive_idle >= 4 {
                IDLE_POLL_INTERVAL
            } else {
                ACTIVE_POLL_INTERVAL
            };

            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = self.wake.notified() => {
                    consecutive_idle = 0;
                }
                _ = tokio::time::sleep(sleep_for) => {}
            }

            if cancel.is_cancelled() {
                break;
            }
            if self.paused.load(Ordering::Relaxed) {
                continue;
            }

            if self
                .store
                .get_kv(KV_BOOTSTRAP_COMPLETE)
                .await
                .ok()
                .flatten()
                .as_deref()
                != Some("1")
            {
                if let Err(err) = self.ensure_bootstrapped().await {
                    if !matches!(err, PollerError::Api(ApiError::Cancelled)) {
                        warn!(email = %self.account_email, error = %err, "bootstrap retry failed");
                    }
                }
                continue;
            }

            match self.poll_once().await {
                Ok(summary) if summary.upserted > 0 || summary.removed > 0 => {
                    consecutive_idle = 0;
                }
                Ok(_) => {
                    consecutive_idle = consecutive_idle.saturating_add(1);
                }
                Err(PollerError::Api(ApiError::Cancelled)) => break,
                Err(err) => {
                    warn!(email = %self.account_email, error = %err, "changes.list poll error");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{RetryPolicy, StaticTokenProvider};
    use crate::db::INODE_MY_DRIVE;
    use serde_json::json;
    use tempfile::tempdir;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn bootstraps_and_applies_incremental_changes_end_to_end() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/about"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "user": { "displayName": "Alex", "emailAddress": "alex@example.com" },
                "storageQuota": { "limit": "2199023255552", "usage": "104857600" }
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/drives"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "drives": [] })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/changes/startPageToken"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "startPageToken": "500"
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/files/root"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "0A-my-root" })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/files"))
            .and(query_param("includeItemsFromAllDrives", "false"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "files": [{
                    "id": "file-1",
                    "name": "Architecture",
                    "mimeType": "application/vnd.google-apps.document",
                    "parents": ["0A-my-root"],
                    "sharedWithMeTime": "2026-01-01T00:00:00Z",
                    "headRevisionId": "r1"
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/changes"))
            .and(query_param("pageToken", "500"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "newStartPageToken": "501",
                "changes": [{
                    "fileId": "file-2",
                    "removed": false,
                    "file": {
                        "id": "file-2",
                        "name": "notes.txt",
                        "mimeType": "text/plain",
                        "parents": ["root"],
                        "size": "42",
                        "headRevisionId": "r1"
                    }
                }]
            })))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );

        let poller = ChangePoller::new(client, store.clone(), "alex@example.com", None);
        let boot = poller.ensure_bootstrapped().await.unwrap();
        assert_eq!(boot.upserted, 1);
        assert!(store
            .lookup_child(INODE_MY_DRIVE, "Architecture.gdoc")
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            store.get_kv(KV_QUOTA_USED_BYTES).await.unwrap().as_deref(),
            Some("104857600")
        );

        let delta = poller.poll_once().await.unwrap();
        assert_eq!(delta.upserted, 1);
        assert_eq!(
            store.get_kv(KV_MY_DRIVE_PAGE_TOKEN).await.unwrap().as_deref(),
            Some("501")
        );
        let notes = store
            .lookup_child(INODE_MY_DRIVE, "notes.txt")
            .await
            .unwrap()
            .expect("notes.txt added via changes.list");
        assert_eq!(notes.remote_size, 42);

        // Cancelling the CancellationToken must exit run_loop cleanly
        let cancel = CancellationToken::new();
        let paused = Arc::new(AtomicBool::new(true));
        let loop_poller = ChangePoller::new(
            DriveClient::with_base_url(
                reqwest::Client::builder().no_proxy().build().unwrap(),
                server.uri(),
                Arc::new(StaticTokenProvider("tok".into())),
                RetryPolicy::fast_for_tests(),
            ),
            store,
            "alex@example.com",
            None,
        )
        .with_pause_flag(paused);
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(1), loop_poller.run_loop(cancel))
            .await
            .expect("run_loop exits promptly when cancelled");
    }
}
