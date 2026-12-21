use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::Utc;
use gdrive_ipc::types::{ConflictInfo, TransferProgress};
use md5::{Digest, Md5};
use thiserror::Error;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::api::{
    ApiError, ChunkUploadOutcome, DriveClient, DriveFile, ResumableProbe, RESUMABLE_CHUNK_SIZE,
};
use crate::db::{
    AccountStore, DriveItemRecord, InodeLocks, StoreError, TransferJob, UploadFinalizeOutcome,
    INODE_MY_DRIVE,
};
use crate::network::TokenBucketLimiter;
use crate::poller::KV_MY_DRIVE_ROOT_ID;

const DEFAULT_DOWNLOAD_CHUNK_SIZE: u64 = 4 * 1024 * 1024;
const MAX_TRANSFER_RETRIES: i64 = 8;

#[derive(Debug, Error)]
pub enum TransferError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("Drive API error: {0}")]
    Api(#[from] ApiError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("transfer cancelled")]
    Cancelled,
    #[error("resumable upload session expired")]
    SessionExpired,
}

pub type ProgressCallback = Arc<dyn Fn(TransferProgress) + Send + Sync>;
pub type TransferConflictCallback = Arc<dyn Fn(ConflictInfo) + Send + Sync>;
pub type PathStatusCallback = Arc<dyn Fn(String, String, bool) + Send + Sync>;

/// Background worker draining SQLite `transfer_queue` for an account:
/// - 8 MiB chunked resumable uploads with `resumable_uri` persistence & `308` resume probing
/// - Remote revision conflict detection (`edit_edit` / `edit_delete`) preserving local dirty blobs
/// - Offline pin chunk hydration (`download`)
/// - Remote moves/renames (`move_remote`) and safe cloud trashing (`delete_remote`)
pub struct TransferWorker {
    client: DriveClient,
    store: AccountStore,
    cache_root: PathBuf,
    inode_locks: InodeLocks,
    wake: Arc<Notify>,
    paused: Arc<AtomicBool>,
    upload_chunk_size: usize,
    download_chunk_size: u64,
    on_progress: Option<ProgressCallback>,
    on_conflict: Option<TransferConflictCallback>,
    on_path_status: Option<PathStatusCallback>,
    upload_limiter: TokenBucketLimiter,
    download_limiter: TokenBucketLimiter,
}

impl TransferWorker {
    pub fn new(client: DriveClient, store: AccountStore, cache_root: impl Into<PathBuf>) -> Self {
        Self {
            client,
            store,
            cache_root: cache_root.into(),
            inode_locks: InodeLocks::new(),
            wake: Arc::new(Notify::new()),
            paused: Arc::new(AtomicBool::new(false)),
            upload_chunk_size: RESUMABLE_CHUNK_SIZE,
            download_chunk_size: DEFAULT_DOWNLOAD_CHUNK_SIZE,
            on_progress: None,
            on_conflict: None,
            on_path_status: None,
            upload_limiter: TokenBucketLimiter::new(0),
            download_limiter: TokenBucketLimiter::new(0),
        }
    }

    pub fn with_bandwidth_limiters(
        mut self,
        upload: TokenBucketLimiter,
        download: TokenBucketLimiter,
    ) -> Self {
        self.upload_limiter = upload;
        self.download_limiter = download;
        self
    }

    pub fn with_inode_locks(mut self, locks: InodeLocks) -> Self {
        self.inode_locks = locks;
        self
    }

    pub fn with_pause_flag(mut self, paused: Arc<AtomicBool>) -> Self {
        self.paused = paused;
        self
    }

    pub fn with_wake(mut self, wake: Arc<Notify>) -> Self {
        self.wake = wake;
        self
    }

    pub fn with_chunk_sizes(mut self, upload_chunk_size: usize, download_chunk_size: u64) -> Self {
        self.upload_chunk_size = upload_chunk_size.max(1);
        self.download_chunk_size = download_chunk_size.max(1);
        self
    }

    pub fn with_progress_callback(mut self, cb: ProgressCallback) -> Self {
        self.on_progress = Some(cb);
        self
    }

    pub fn with_conflict_callback(mut self, cb: TransferConflictCallback) -> Self {
        self.on_conflict = Some(cb);
        self
    }

    pub fn with_path_status_callback(mut self, cb: PathStatusCallback) -> Self {
        self.on_path_status = Some(cb);
        self
    }

    pub fn wake_handle(&self) -> Arc<Notify> {
        self.wake.clone()
    }

    fn blob_path(&self, inode: i64) -> PathBuf {
        self.cache_root.join("blobs").join(format!("{inode}.bin"))
    }

    /// Processes a single due job from `transfer_queue`. Returns `Ok(true)` if a job ran.
    pub async fn run_once(&self, cancel: &CancellationToken) -> Result<bool, TransferError> {
        if cancel.is_cancelled() {
            return Err(TransferError::Cancelled);
        }
        let now = Utc::now().timestamp();
        let Some(job) = self.store.next_due_transfer(now).await? else {
            return Ok(false);
        };

        let job_id = job.id;
        let job_inode = job.inode;
        let job_direction = job.direction.clone();
        let retry_count = job.retry_count;
        match self.process_job(job, cancel).await {
            Ok(()) => Ok(true),
            Err(TransferError::Cancelled) | Err(TransferError::Api(ApiError::Cancelled)) => {
                Err(TransferError::Cancelled)
            }
            Err(err) => {
                let next_retry = retry_count + 1;
                let msg = err.to_string();
                warn!(job_id, inode = job_inode, retry = next_retry, error = %msg, "transfer job failed");
                if next_retry >= MAX_TRANSFER_RETRIES {
                    let _ = self.store.set_item_sync_state(job_inode, "error").await;
                    if let Ok(Some(item)) = self.store.get_item_by_inode_any(job_inode).await {
                        let rel = self
                            .store
                            .resolve_relative_path(job_inode)
                            .await
                            .ok()
                            .flatten()
                            .unwrap_or_default();
                        let _ = self
                            .store
                            .record_activity(
                                &item.posix_name,
                                &rel,
                                "error",
                                &item.mime_type,
                                item.effective_size(),
                                &msg,
                            )
                            .await;
                        self.emit_path_status(&rel, "error", item.is_pinned_offline);
                    }
                    let _ = self.store.complete_transfer(job_id).await;
                } else {
                    // Reset sync_state out of transient "syncing" during retry backoff.
                    let retry_state = if job_direction == "download" {
                        "pending_down"
                    } else {
                        "pending_up"
                    };
                    let _ = self.store.set_item_sync_state(job_inode, retry_state).await;
                    let backoff_secs = 1i64 << (next_retry.min(6) as u32);
                    let due = Utc::now().timestamp().saturating_add(backoff_secs);
                    let _ = self
                        .store
                        .reschedule_transfer(job_id, next_retry, due, &msg)
                        .await;
                }
                Ok(true)
            }
        }
    }

    pub async fn run_loop(&self, cancel: CancellationToken) {
        loop {
            if cancel.is_cancelled() {
                break;
            }
            if self.paused.load(Ordering::Relaxed) {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = self.wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                continue;
            }

            match self.run_once(&cancel).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(TransferError::Cancelled) => break,
                Err(err) => {
                    warn!(error = %err, "transfer worker iteration error");
                }
            }

            let wait = match self.store.next_pending_transfer_time().await {
                Ok(Some(ts)) => {
                    let now = Utc::now().timestamp();
                    let delta = (ts - now).max(1).min(5) as u64;
                    Duration::from_secs(delta)
                }
                _ => Duration::from_secs(5),
            };

            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }

    async fn process_job(
        &self,
        job: TransferJob,
        cancel: &CancellationToken,
    ) -> Result<(), TransferError> {
        match job.direction.as_str() {
            "upload" => self.process_upload(job, cancel).await,
            "download" => self.process_download(job, cancel).await,
            "delete_remote" => self.process_delete_remote(job).await,
            "move_remote" => self.process_move_remote(job).await,
            other => {
                warn!(job_id = job.id, direction = other, "dropping unknown transfer direction");
                self.store.complete_transfer(job.id).await?;
                Ok(())
            }
        }
    }

    async fn my_drive_root_id(&self) -> Result<String, TransferError> {
        Ok(self
            .store
            .get_kv(KV_MY_DRIVE_ROOT_ID)
            .await?
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "root".into()))
    }

    async fn ensure_parent_remote_id(&self, parent_inode: Option<i64>) -> Result<Option<String>, TransferError> {
        let Some(p_ino) = parent_inode else {
            return Ok(None);
        };
        if p_ino == INODE_MY_DRIVE {
            return Ok(Some(self.my_drive_root_id().await?));
        }
        // Collect unsynced ancestor folders top-down so nested `mkdir -p` works deterministically.
        let mut chain = Vec::new();
        let mut cur = Some(p_ino);
        let mut depth = 0usize;
        while let Some(ino) = cur {
            if ino <= 5 {
                break;
            }
            let Some(item) = self.store.get_item_by_inode(ino).await? else {
                break;
            };
            if item.file_id.is_some() || !item.is_folder {
                break;
            }
            cur = item.parent_inode;
            chain.push(item);
            depth += 1;
            if depth >= 64 {
                break;
            }
        }
        chain.reverse();
        for folder in chain {
            let parent_fid = match folder.parent_inode {
                Some(INODE_MY_DRIVE) => Some(self.my_drive_root_id().await?),
                Some(pi) => self
                    .store
                    .get_item_by_inode(pi)
                    .await?
                    .and_then(|p| p.file_id),
                None => None,
            };
            let created = self
                .client
                .create_folder(&folder.remote_name, parent_fid.as_deref())
                .await?;
            let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
            self.store
                .mark_upload_complete(folder.inode, &created, None, 0, now_ns)
                .await?;
        }

        Ok(self
            .store
            .get_item_by_inode(p_ino)
            .await?
            .and_then(|p| p.file_id))
    }

    async fn process_upload(
        &self,
        job: TransferJob,
        cancel: &CancellationToken,
    ) -> Result<(), TransferError> {
        let Some(item) = self.store.get_item_by_inode(job.inode).await? else {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        };

        let rel_path = self
            .store
            .resolve_relative_path(item.inode)
            .await?
            .unwrap_or_else(|| item.posix_name.clone());

        let parent_id = self.ensure_parent_remote_id(item.parent_inode).await?;

        // Directory creation
        if item.is_folder {
            if item.file_id.is_none() {
                let created = self
                    .client
                    .create_folder(&item.remote_name, parent_id.as_deref())
                    .await?;
                let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
                self.store
                    .mark_upload_complete(item.inode, &created, None, 0, now_ns)
                    .await?;
                self.store
                    .record_activity(&item.posix_name, &rel_path, "uploaded", &item.mime_type, 0, "")
                    .await?;
                self.emit_path_status(&rel_path, "synced", item.is_pinned_offline);
            }
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        }

        let blob_path = self.blob_path(item.inode);
        let expected_local_mtime_ns = item.local_mtime_ns;
        let total_bytes = match tokio::fs::metadata(&blob_path).await {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(TransferError::Io(e)),
        };

        // Spec §4.4 & §5.3: Remote revision conflict detection before overwriting an existing cloud file.
        if let (Some(ref fid), Some(ref base_rev)) = (&item.file_id, &item.base_revision_id) {
            match self.client.get_file_metadata(fid).await {
                Ok(remote) => {
                    if remote.trashed {
                        self.preserve_conflict(
                            &item,
                            &rel_path,
                            "edit_delete",
                            remote.head_revision_id.as_deref(),
                        )
                        .await?;
                        self.store.complete_transfer(job.id).await?;
                        return Ok(());
                    }
                    if remote.head_revision_id.as_deref() != Some(base_rev.as_str()) {
                        let local_md5 = compute_file_md5(&blob_path).await.ok();
                        if remote.md5_checksum.as_deref() != local_md5.as_deref() {
                            self.preserve_conflict(
                                &item,
                                &rel_path,
                                "edit_edit",
                                remote.head_revision_id.as_deref(),
                            )
                            .await?;
                            self.store.complete_transfer(job.id).await?;
                            return Ok(());
                        }
                    }
                }
                Err(ApiError::Cancelled) => return Err(TransferError::Cancelled),
                Err(ApiError::HttpStatus { status, .. })
                    if status == reqwest::StatusCode::NOT_FOUND =>
                {
                    self.preserve_conflict(&item, &rel_path, "edit_delete", None)
                        .await?;
                    self.store.complete_transfer(job.id).await?;
                    return Ok(());
                }
                Err(err) => return Err(TransferError::Api(err)),
            }
        }

        self.store.set_item_sync_state(item.inode, "syncing").await?;
        self.emit_path_status(&rel_path, "syncing", item.is_pinned_offline);

        // Resume existing resumable_uri via 308 probe if present, otherwise start a fresh session.
        let mut session_uri: Option<String> = job.resumable_uri.clone();
        let mut offset: u64 = 0;
        let mut completed_file: Option<DriveFile> = None;

        if let Some(ref uri) = session_uri {
            match self.client.probe_resumable_upload(uri, total_bytes).await? {
                ResumableProbe::Completed(file) => {
                    completed_file = Some(file);
                }
                ResumableProbe::NextOffset(next) => {
                    offset = next.min(total_bytes);
                    debug!(inode = item.inode, offset, total_bytes, "resuming interrupted upload");
                }
                ResumableProbe::Expired => {
                    session_uri = None;
                }
            }
        }

        if completed_file.is_none() {
            let uri = match session_uri {
                Some(u) => u,
                None => {
                    let fresh = self
                        .client
                        .start_resumable_upload(
                            item.file_id.as_deref(),
                            &item.remote_name,
                            parent_id.as_deref(),
                            &item.mime_type,
                            total_bytes,
                        )
                        .await?;
                    self.store
                        .update_transfer_session(job.id, Some(&fresh), 0, total_bytes)
                        .await?;
                    fresh
                }
            };

            let started = Instant::now();
            let mut attempt_bytes: u64 = 0;
            if total_bytes == 0 {
                match self
                    .client
                    .upload_resumable_chunk(&uri, 0, 0, Bytes::new())
                    .await
                {
                    Ok(ChunkUploadOutcome::Completed(file)) => {
                        completed_file = Some(file);
                    }
                    Ok(ChunkUploadOutcome::SessionExpired) | Ok(ChunkUploadOutcome::Incomplete(_)) => {
                        let _ = self
                            .store
                            .update_transfer_session(job.id, None, 0, 0)
                            .await;
                        return Err(TransferError::SessionExpired);
                    }
                    Err(ApiError::Cancelled) => return Err(TransferError::Cancelled),
                    Err(e) => return Err(TransferError::Api(e)),
                }
            } else {
                let total_chunks = total_bytes.div_ceil(self.upload_chunk_size as u64).max(1);
                while offset < total_bytes {
                    if cancel.is_cancelled() {
                        let _ = self
                            .store
                            .update_transfer_session(job.id, Some(&uri), offset, total_bytes)
                            .await;
                        return Err(TransferError::Cancelled);
                    }

                    let to_read = ((total_bytes - offset) as usize).min(self.upload_chunk_size);
                    let chunk = read_blob_slice(&blob_path, offset, to_read).await?;
                    // If a concurrent truncate/unlink shrank the blob mid-upload, reset session cleanly.
                    if chunk.len() != to_read {
                        let _ = self
                            .store
                            .update_transfer_session(job.id, None, 0, total_bytes)
                            .await;
                        return Err(TransferError::SessionExpired);
                    }
                    let chunk_idx = (offset / self.upload_chunk_size as u64) + 1;
                    self.upload_limiter.consume(chunk.len() as u64).await;

                    match self
                        .client
                        .upload_resumable_chunk(&uri, offset, total_bytes, chunk)
                        .await
                    {
                        Ok(ChunkUploadOutcome::Incomplete(next_off)) => {
                            if next_off <= offset {
                                let _ = self
                                    .store
                                    .update_transfer_session(job.id, None, 0, total_bytes)
                                    .await;
                                return Err(TransferError::SessionExpired);
                            }
                            let delta = next_off.min(total_bytes).saturating_sub(offset);
                            offset = next_off.min(total_bytes);
                            attempt_bytes = attempt_bytes.saturating_add(delta);
                            self.store
                                .update_transfer_session(job.id, Some(&uri), offset, total_bytes)
                                .await?;
                            let elapsed = started.elapsed().as_secs_f64().max(0.001);
                            self.emit_progress(TransferProgress {
                                transfer_id: job.id,
                                account_id: self.store.account_id().into(),
                                inode: item.inode,
                                file_name: item.posix_name.clone(),
                                direction: "upload".into(),
                                bytes_transferred: offset,
                                total_bytes,
                                rate_bytes_per_sec: (attempt_bytes as f64 / elapsed) as u64,
                                chunk_label: format!("chunk {chunk_idx}/{total_chunks}"),
                            });
                        }
                        Ok(ChunkUploadOutcome::Completed(file)) => {
                            completed_file = Some(file);
                            break;
                        }
                        Ok(ChunkUploadOutcome::SessionExpired) => {
                            let _ = self
                                .store
                                .update_transfer_session(job.id, None, 0, total_bytes)
                                .await;
                            return Err(TransferError::SessionExpired);
                        }
                        Err(ApiError::Cancelled) => {
                            let _ = self
                                .store
                                .update_transfer_session(job.id, Some(&uri), offset, total_bytes)
                                .await;
                            return Err(TransferError::Cancelled);
                        }
                        Err(e) => return Err(TransferError::Api(e)),
                    }
                }
            }
        }

        let Some(drive_file) = completed_file else {
            let _ = self
                .store
                .update_transfer_session(job.id, None, 0, total_bytes)
                .await;
            return Err(TransferError::SessionExpired);
        };

        let local_md5 = compute_file_md5(&blob_path).await.ok();
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let outcome = self
            .store
            .finalize_upload(
                job.id,
                item.inode,
                &drive_file,
                local_md5.as_deref(),
                total_bytes,
                now_ns,
                expected_local_mtime_ns,
                self.download_chunk_size,
            )
            .await?;

        match outcome {
            UploadFinalizeOutcome::Synced => {
                self.store
                    .record_activity(
                        &item.posix_name,
                        &rel_path,
                        "uploaded",
                        &item.mime_type,
                        total_bytes,
                        "",
                    )
                    .await?;
                self.emit_progress(TransferProgress {
                    transfer_id: job.id,
                    account_id: self.store.account_id().into(),
                    inode: item.inode,
                    file_name: item.posix_name.clone(),
                    direction: "upload".into(),
                    bytes_transferred: total_bytes,
                    total_bytes,
                    rate_bytes_per_sec: 0,
                    chunk_label: "complete".into(),
                });
                self.emit_path_status(&rel_path, "synced", item.is_pinned_offline);
                info!(inode = item.inode, file_id = %drive_file.id, bytes = total_bytes, "resumable upload complete");
            }
            UploadFinalizeOutcome::EditedMidUpload => {
                debug!(inode = item.inode, file_id = %drive_file.id, "file edited mid-upload; keeping queued for next upload");
                self.wake.notify_one();
            }
            UploadFinalizeOutcome::UnlinkedMidUpload => {
                debug!(inode = item.inode, file_id = %drive_file.id, "file unlinked mid-upload; queued delete_remote");
                self.wake.notify_one();
            }
        }
        Ok(())
    }

    async fn process_download(
        &self,
        job: TransferJob,
        cancel: &CancellationToken,
    ) -> Result<(), TransferError> {
        let Some(item) = self.store.get_item_by_inode(job.inode).await? else {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        };
        if !item.is_pinned_offline || item.is_dirty || item.is_folder || item.is_google_doc {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        }
        let Some(ref file_id) = item.file_id else {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        };

        let rel_path = self
            .store
            .resolve_relative_path(item.inode)
            .await?
            .unwrap_or_else(|| item.posix_name.clone());
        let total_bytes = item.remote_size;
        if total_bytes == 0 {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        }

        let blobs_dir = self.cache_root.join("blobs");
        tokio::fs::create_dir_all(&blobs_dir).await?;
        let blob_path = self.blob_path(item.inode);
        let total_chunks = total_bytes.div_ceil(self.download_chunk_size);
        let expected_rev = item.head_revision_id.clone();
        let mut downloaded = 0u64;
        let mut attempt_bytes = 0u64;
        let started = Instant::now();

        self.store.set_item_sync_state(item.inode, "syncing").await?;
        self.emit_path_status(&rel_path, "syncing", true);

        for chunk_idx in 0..total_chunks {
            if cancel.is_cancelled() {
                let _ = self
                    .store
                    .update_transfer_session(job.id, None, downloaded, total_bytes)
                    .await;
                return Err(TransferError::Cancelled);
            }

            let start = chunk_idx * self.download_chunk_size;
            let end = ((chunk_idx + 1) * self.download_chunk_size)
                .min(total_bytes)
                .saturating_sub(1);
            let expected_len = (end - start + 1) as usize;

            if blob_path.exists()
                && self
                    .store
                    .has_cached_extent(item.inode, chunk_idx, expected_rev.as_deref())
                    .await?
            {
                downloaded = downloaded.saturating_add(expected_len as u64);
                continue;
            }

            let bytes = self.client.download_range(file_id, start, end).await?;
            let written_len = bytes.len();
            self.download_limiter.consume(written_len as u64).await;

            // Acquire per-inode lock and re-verify item wasn't modified/unpinned/superseded mid-download.
            let _ino_guard = self.inode_locks.lock(item.inode).await;
            let Some(cur) = self.store.get_item_by_inode(item.inode).await? else {
                self.store.complete_transfer(job.id).await?;
                return Ok(());
            };
            if cur.is_dirty || !cur.is_pinned_offline || cur.head_revision_id != expected_rev {
                self.store.complete_transfer(job.id).await?;
                return Ok(());
            }

            let p = blob_path.clone();
            let truncate_to = (chunk_idx == 0).then_some(total_bytes);
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                let file = OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .open(&p)?;
                if let Some(len) = truncate_to {
                    if file.metadata()?.len() > len {
                        file.set_len(len)?;
                    }
                }
                file.write_all_at(&bytes, start)?;
                Ok(())
            })
            .await
            .map_err(|e| TransferError::Io(std::io::Error::other(e.to_string())))??;

            self.store
                .record_cached_extent(item.inode, chunk_idx, written_len, expected_rev.as_deref())
                .await?;
            drop(_ino_guard);

            downloaded = downloaded.saturating_add(written_len as u64);
            attempt_bytes = attempt_bytes.saturating_add(written_len as u64);
            let _ = self
                .store
                .update_transfer_session(job.id, None, downloaded, total_bytes)
                .await;

            let elapsed = started.elapsed().as_secs_f64().max(0.001);
            self.emit_progress(TransferProgress {
                transfer_id: job.id,
                account_id: self.store.account_id().into(),
                inode: item.inode,
                file_name: item.posix_name.clone(),
                direction: "download".into(),
                bytes_transferred: downloaded,
                total_bytes,
                rate_bytes_per_sec: (attempt_bytes as f64 / elapsed) as u64,
                chunk_label: format!("chunk {}/{total_chunks}", chunk_idx + 1),
            });
        }

        // Re-check under lock so we never clobber sync_state if user wrote locally during download.
        let _ino_guard = self.inode_locks.lock(item.inode).await;
        if let Some(cur) = self.store.get_item_by_inode(item.inode).await? {
            if !cur.is_dirty && cur.head_revision_id == expected_rev {
                self.store.set_item_sync_state(item.inode, "synced").await?;
                self.store
                    .record_activity(
                        &item.posix_name,
                        &rel_path,
                        "downloaded",
                        &item.mime_type,
                        total_bytes,
                        "",
                    )
                    .await?;
                self.emit_path_status(&rel_path, "synced", cur.is_pinned_offline);
            }
        }
        self.store.complete_transfer(job.id).await?;
        Ok(())
    }

    async fn process_delete_remote(&self, job: TransferJob) -> Result<(), TransferError> {
        if let Some(item) = self.store.get_item_by_inode_any(job.inode).await? {
            if let Some(ref fid) = item.file_id {
                match self.client.trash_file(fid).await {
                    Ok(()) => {}
                    Err(ApiError::HttpStatus { status, .. })
                        if status == reqwest::StatusCode::NOT_FOUND => {}
                    Err(e) => return Err(TransferError::Api(e)),
                }
                let _ = self
                    .store
                    .record_activity(&item.posix_name, &item.posix_name, "deleted", &item.mime_type, 0, "")
                    .await;
            }
        }
        self.store.complete_transfer(job.id).await?;
        Ok(())
    }

    async fn process_move_remote(&self, job: TransferJob) -> Result<(), TransferError> {
        let Some(item) = self.store.get_item_by_inode(job.inode).await? else {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        };
        let Some(ref fid) = item.file_id else {
            self.store.complete_transfer(job.id).await?;
            return Ok(());
        };

        let new_parent = self.ensure_parent_remote_id(item.parent_inode).await?;
        let (add_parent, remove_parent) = if new_parent != item.base_parent_id {
            (new_parent.as_deref(), item.base_parent_id.as_deref())
        } else {
            (None, None)
        };

        let updated = self
            .client
            .update_file_metadata(fid, Some(&item.remote_name), add_parent, remove_parent)
            .await?;
        self.store.mark_move_complete(item.inode, &updated).await?;
        let rel_path = self
            .store
            .resolve_relative_path(item.inode)
            .await?
            .unwrap_or_else(|| item.posix_name.clone());
        self.store
            .record_activity(&item.posix_name, &rel_path, "moved", &item.mime_type, 0, "")
            .await?;
        self.emit_path_status(
            &rel_path,
            if item.is_dirty { "pending_up" } else { "synced" },
            item.is_pinned_offline,
        );
        self.store.complete_transfer(job.id).await?;
        Ok(())
    }

    async fn preserve_conflict(
        &self,
        item: &DriveItemRecord,
        rel_path: &str,
        conflict_type: &str,
        remote_revision_id: Option<&str>,
    ) -> Result<(), TransferError> {
        let (copy_path_str, local_md5) =
            snapshot_conflict_blob(&self.cache_root, item.inode, &item.posix_name).await;

        let maybe_info = self
            .store
            .record_conflict(
                item.inode,
                conflict_type,
                &copy_path_str,
                remote_revision_id,
                local_md5.as_deref(),
            )
            .await?;

        self.emit_path_status(rel_path, "conflict", item.is_pinned_offline);
        if let Some(info) = maybe_info {
            if let Some(ref cb) = self.on_conflict {
                cb(info);
            }
            warn!(
                inode = item.inode,
                conflict_type,
                copy = %copy_path_str,
                "remote revision conflict detected; preserved local copy without overwriting"
            );
        }
        Ok(())
    }

    fn emit_progress(&self, p: TransferProgress) {
        if let Some(ref cb) = self.on_progress {
            cb(p);
        }
    }

    fn emit_path_status(&self, rel_path: &str, state: &str, pinned: bool) {
        if let Some(ref cb) = self.on_path_status {
            cb(rel_path.to_string(), state.to_string(), pinned);
        }
    }
}

/// Copies a dirty blob into `<cache_root>/conflicts/` with an absolute path and computes its MD5.
pub(crate) async fn snapshot_conflict_blob(
    cache_root: &Path,
    inode: i64,
    posix_name: &str,
) -> (String, Option<String>) {
    let conflicts_dir = cache_root.join("conflicts");
    let _ = tokio::fs::create_dir_all(&conflicts_dir).await;
    let date = Utc::now().format("%Y-%m-%d");
    let conflict_file = conflicts_dir.join(format!(
        "{inode}-{}-{date}-{posix_name}",
        Utc::now().timestamp(),
    ));
    let blob_path = cache_root.join("blobs").join(format!("{inode}.bin"));
    if blob_path.exists() {
        let _ = tokio::fs::copy(&blob_path, &conflict_file).await;
    }
    let local_md5 = compute_file_md5(&conflict_file).await.ok();
    (conflict_file.display().to_string(), local_md5)
}

async fn read_blob_slice(path: &Path, offset: u64, len: usize) -> Result<Bytes, TransferError> {
    let p = path.to_path_buf();
    let buf = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
        let file = OpenOptions::new().read(true).open(&p)?;
        let mut buf = vec![0u8; len];
        let mut filled = 0usize;
        while filled < len {
            let n = file.read_at(&mut buf[filled..], offset + filled as u64)?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        buf.truncate(filled);
        Ok(buf)
    })
    .await
    .map_err(|e| TransferError::Io(std::io::Error::other(e.to_string())))??;
    Ok(Bytes::from(buf))
}

async fn compute_file_md5(path: &Path) -> Result<String, TransferError> {
    let p = path.to_path_buf();
    let hex = tokio::task::spawn_blocking(move || -> std::io::Result<String> {
        let mut file = OpenOptions::new().read(true).open(&p)?;
        let mut hasher = Md5::new();
        let mut buf = [0u8; 65536];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let digest = hasher.finalize();
        Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
    })
    .await
    .map_err(|e| TransferError::Io(std::io::Error::other(e.to_string())))??;
    Ok(hex)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use crate::api::{DriveCapabilities, RetryPolicy, StaticTokenProvider};
    use crate::db::FOLDER_MIME_TYPE;
    use crate::ingest::{apply_changes, ingest_files_batch};
    use serde_json::json;
    use tempfile::tempdir;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn resumable_upload_recovers_from_interruption_via_308_probe() {
        let server = MockServer::start().await;
        let session_uri = format!("{}/upload/sess-1", server.uri());

        // Start resumable session
        Mock::given(method("POST"))
            .and(path("/upload/drive/v3/files"))
            .and(query_param("uploadType", "resumable"))
            .respond_with(ResponseTemplate::new(200).insert_header("location", session_uri.as_str()))
            .expect(1)
            .mount(&server)
            .await;

        // First chunk (bytes 0-7/16) -> 308
        Mock::given(method("PUT"))
            .and(path("/upload/sess-1"))
            .and(header("content-range", "bytes 0-7/16"))
            .respond_with(ResponseTemplate::new(308).insert_header("range", "bytes=0-7"))
            .expect(1)
            .mount(&server)
            .await;

        // Second chunk fails once with 400? No, let's simulate cancellation after chunk 1, then probe!
        // On resume: probe returns 308 Range: bytes=0-7
        Mock::given(method("PUT"))
            .and(path("/upload/sess-1"))
            .and(header("content-range", "bytes */16"))
            .respond_with(ResponseTemplate::new(308).insert_header("range", "bytes=0-7"))
            .expect(1)
            .mount(&server)
            .await;

        // Chunk 2 (bytes 8-15/16) -> 200 OK
        Mock::given(method("PUT"))
            .and(path("/upload/sess-1"))
            .and(header("content-range", "bytes 8-15/16"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "uploaded-id-1",
                "name": "report.bin",
                "mimeType": "application/octet-stream",
                "parents": ["root"],
                "size": "16",
                "headRevisionId": "rev-1"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        let item = store
            .create_local_file(INODE_MY_DRIVE, "report.bin", "application/octet-stream", 1000)
            .await
            .unwrap();
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        std::fs::write(blobs.join(format!("{}.bin", item.inode)), b"0123456789abcdef").unwrap();
        store.mark_item_dirty(item.inode, 16, 1000).await.unwrap();
        store
            .enqueue_transfer(item.inode, "upload", 50, 16, 0)
            .await
            .unwrap();

        // First worker cancels right after receiving chunk 1 progress callback!
        let cancel1 = CancellationToken::new();
        let cancel1_clone = cancel1.clone();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client1 = DriveClient::with_base_url(
            http.clone(),
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        )
        .with_cancel_token(cancel1.clone());
        let worker1 = TransferWorker::new(client1, store.clone(), dir.path())
            .with_chunk_sizes(8, 8)
            .with_progress_callback(Arc::new(move |p| {
                if p.bytes_transferred == 8 {
                    cancel1_clone.cancel();
                }
            }));

        assert!(matches!(
            worker1.run_once(&cancel1).await,
            Err(TransferError::Cancelled)
        ));

        // Verify resumable_uri and offset=8 survived in SQLite!
        let persisted = store
            .next_due_transfer(Utc::now().timestamp() + 10)
            .await
            .unwrap()
            .expect("job stays queued after cancel");
        assert_eq!(persisted.resumable_uri.as_deref(), Some(session_uri.as_str()));
        assert_eq!(persisted.bytes_transferred, 8);

        // Second worker resumes via 308 probe and finishes chunk 2 without re-sending chunk 1!
        let cancel2 = CancellationToken::new();
        let client2 = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let worker2 = TransferWorker::new(client2, store.clone(), dir.path()).with_chunk_sizes(8, 8);
        assert!(worker2.run_once(&cancel2).await.unwrap());

        let synced = store.get_item_by_inode(item.inode).await.unwrap().unwrap();
        assert_eq!(synced.file_id.as_deref(), Some("uploaded-id-1"));
        assert!(!synced.is_dirty);
        assert_eq!(synced.sync_state, "synced");
        assert_eq!(store.total_cached_bytes().await.unwrap(), 16);
    }

    #[tokio::test]
    async fn detects_remote_revision_conflict_and_preserves_local_copy() {
        let server = MockServer::start().await;

        // Remote moved to rev-2 while local base is rev-1
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/cloud-doc"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "cloud-doc",
                "name": "notes.txt",
                "mimeType": "text/plain",
                "parents": ["root"],
                "size": "12",
                "md5Checksum": "ffffffffffffffffffffffffffffffff",
                "headRevisionId": "rev-2",
                "trashed": false
            })))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        let initial = vec![DriveFile {
            id: "cloud-doc".into(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            parents: vec!["root".into()],
            drive_id: None,
            size: Some("5".into()),
            md5_checksum: Some("5d41402abc4b2a76b9719d911017c592".into()),
            created_time: Some("2026-01-01T00:00:00Z".into()),
            modified_time: Some("2026-01-01T00:00:00Z".into()),
            head_revision_id: Some("rev-1".into()),
            trashed: false,
            capabilities: Some(DriveCapabilities { can_edit: true }),
            web_view_link: None,
            shared_with_me_time: None,
            resource_key: None,
            shortcut_details: None,
        }];
        ingest_files_batch(&store, "alex@example.com", &initial, None)
            .await
            .unwrap();

        let item = store.lookup_child(INODE_MY_DRIVE, "notes.txt").await.unwrap().unwrap();
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        std::fs::write(blobs.join(format!("{}.bin", item.inode)), b"local edits!").unwrap();
        store.mark_item_dirty(item.inode, 12, 2000).await.unwrap();
        store.enqueue_transfer(item.inode, "upload", 50, 12, 0).await.unwrap();

        let seen_conflicts = Arc::new(Mutex::new(Vec::<ConflictInfo>::new()));
        let seen_clone = seen_conflicts.clone();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let worker = TransferWorker::new(client, store.clone(), dir.path())
            .with_conflict_callback(Arc::new(move |c| {
                seen_clone.lock().unwrap().push(c);
            }));

        assert!(worker.run_once(&CancellationToken::new()).await.unwrap());

        let conflicts = store.list_unresolved_conflicts().await.unwrap();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].conflict_type, "edit_edit");
        assert_eq!(conflicts[0].remote_revision_id, "rev-2");
        assert_eq!(
            std::fs::read(&conflicts[0].local_copy_path).unwrap(),
            b"local edits!"
        );
        assert_eq!(seen_conflicts.lock().unwrap().len(), 1);

        let updated = store.get_item_by_inode(item.inode).await.unwrap().unwrap();
        assert_eq!(updated.sync_state, "conflict");
    }

    #[tokio::test]
    async fn recursive_offline_pinning_auto_hydrates_new_files_and_preserves_explicit_children() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/f-existing"))
            .and(query_param("alt", "media"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"existing-data".to_vec()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/f-new"))
            .and(query_param("alt", "media"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"new-remote".to_vec()))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        let initial = vec![
            DriveFile {
                id: "dir-proj".into(),
                name: "Project".into(),
                mime_type: FOLDER_MIME_TYPE.into(),
                parents: vec!["root".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: None,
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
            DriveFile {
                id: "f-existing".into(),
                name: "design.pdf".into(),
                mime_type: "application/pdf".into(),
                parents: vec!["dir-proj".into()],
                drive_id: None,
                size: Some("13".into()),
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: Some("r1".into()),
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
            DriveFile {
                id: "f-explicit".into(),
                name: "keepme.txt".into(),
                mime_type: "text/plain".into(),
                parents: vec!["dir-proj".into()],
                drive_id: None,
                size: Some("0".into()),
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: Some("r1".into()),
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
        ];
        ingest_files_batch(&store, "alex@example.com", &initial, None)
            .await
            .unwrap();

        let proj = store.lookup_child(INODE_MY_DRIVE, "Project").await.unwrap().unwrap();
        let keepme = store.lookup_child(proj.inode, "keepme.txt").await.unwrap().unwrap();
        let existing = store.lookup_child(proj.inode, "design.pdf").await.unwrap().unwrap();

        // Explicitly pin keepme.txt first, then pin parent folder Project/
        store.set_offline_pin(keepme.inode, true).await.unwrap();
        store.set_offline_pin(proj.inode, true).await.unwrap();

        let existing_after = store.get_item_by_inode(existing.inode).await.unwrap().unwrap();
        assert_eq!(existing_after.pin_mode, "inherited");
        assert!(existing_after.is_pinned_offline);
        let keepme_after = store.get_item_by_inode(keepme.inode).await.unwrap().unwrap();
        assert_eq!(keepme_after.pin_mode, "explicit");

        // Ingest a newly created remote file inside pinned Project/ -> must inherit & queue download!
        let delta = vec![crate::api::DriveChange {
            file_id: Some("f-new".into()),
            removed: false,
            drive_id: None,
            drive: None,
            file: Some(DriveFile {
                id: "f-new".into(),
                name: "fresh.txt".into(),
                mime_type: "text/plain".into(),
                parents: vec!["dir-proj".into()],
                drive_id: None,
                size: Some("10".into()),
                md5_checksum: None,
                created_time: Some("2026-01-02T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: Some("r1".into()),
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }),
        }];
        let applied = apply_changes(&store, "alex@example.com", &delta, None)
            .await
            .unwrap();
        assert_eq!(applied.queued_downloads, 1);

        let fresh = store.lookup_child(proj.inode, "fresh.txt").await.unwrap().unwrap();
        assert_eq!(fresh.pin_mode, "inherited");
        assert!(fresh.is_pinned_offline);

        // Drain transfer worker -> both design.pdf and fresh.txt hydrate onto disk!
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let worker = TransferWorker::new(client, store.clone(), dir.path());
        let cancel = CancellationToken::new();
        while worker.run_once(&cancel).await.unwrap() {}

        assert_eq!(
            std::fs::read(dir.path().join("blobs").join(format!("{}.bin", existing.inode))).unwrap(),
            b"existing-data"
        );
        assert_eq!(
            std::fs::read(dir.path().join("blobs").join(format!("{}.bin", fresh.inode))).unwrap(),
            b"new-remote"
        );

        // Unpinning Project/ clears inherited descendants while preserving explicit keepme.txt!
        store.set_offline_pin(proj.inode, false).await.unwrap();
        assert_eq!(
            store.get_item_by_inode(existing.inode).await.unwrap().unwrap().pin_mode,
            "none"
        );
        assert_eq!(
            store.get_item_by_inode(fresh.inode).await.unwrap().unwrap().pin_mode,
            "none"
        );
        let keepme_final = store.get_item_by_inode(keepme.inode).await.unwrap().unwrap();
        assert_eq!(keepme_final.pin_mode, "explicit");
        assert!(keepme_final.is_pinned_offline);
    }

    #[tokio::test]
    async fn handles_zero_byte_upload_nested_folders_root_rename_delete_and_mid_upload_edit() {
        let server = MockServer::start().await;
        let zero_sess = format!("{}/upload/zero", server.uri());
        let edit_sess_1 = format!("{}/upload/edit1", server.uri());
        let edit_sess_2 = format!("{}/upload/edit2", server.uri());

        // 1. Create folder "Nested" under opaque root ID "0A-real-root"
        Mock::given(method("POST"))
            .and(path("/drive/v3/files"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "folder-nested",
                "name": "Nested",
                "mimeType": FOLDER_MIME_TYPE,
                "parents": ["0A-real-root"],
                "headRevisionId": "r-dir"
            })))
            .expect(1)
            .mount(&server)
            .await;

        // 2. 0-byte upload start + PUT
        Mock::given(method("POST"))
            .and(path("/upload/drive/v3/files"))
            .and(query_param("uploadType", "resumable"))
            .and(header("x-upload-content-length", "0"))
            .respond_with(ResponseTemplate::new(200).insert_header("location", zero_sess.as_str()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/upload/zero"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "file-empty",
                "name": "empty.txt",
                "mimeType": "text/plain",
                "parents": ["folder-nested"],
                "size": "0",
                "headRevisionId": "r-empty"
            })))
            .expect(1)
            .mount(&server)
            .await;

        // 3. In-place rename in My Drive root: must NOT send addParents/removeParents!
        Mock::given(method("PATCH"))
            .and(path("/drive/v3/files/root-file"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "root-file",
                "name": "renamed.txt",
                "mimeType": "text/plain",
                "parents": ["0A-real-root"],
                "headRevisionId": "r-ren"
            })))
            .expect(1)
            .mount(&server)
            .await;

        // 4. Delete remote (trash)
        Mock::given(method("PATCH"))
            .and(path("/drive/v3/files/file-empty"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "file-empty" })))
            .expect(1)
            .mount(&server)
            .await;

        // 5. Mid-upload concurrent edit: upload 1 returns 200 after local file changes -> keeps dirty & uploads again!
        Mock::given(method("POST"))
            .and(path("/upload/drive/v3/files"))
            .and(query_param("uploadType", "resumable"))
            .and(header("x-upload-content-length", "8"))
            .respond_with(ResponseTemplate::new(200).insert_header("location", edit_sess_1.as_str()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/upload/edit1"))
            .and(header("content-range", "bytes 0-3/8"))
            .respond_with(ResponseTemplate::new(308).insert_header("range", "bytes=0-3"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/upload/edit1"))
            .and(header("content-range", "bytes 4-7/8"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "live-file",
                "name": "live.txt",
                "mimeType": "text/plain",
                "parents": ["0A-real-root"],
                "size": "8",
                "headRevisionId": "r-v1"
            })))
            .expect(1)
            .mount(&server)
            .await;
        // Second upload checks remote metadata (still r-v1), starts PATCH resumable session, and completes!
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/live-file"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "live-file",
                "name": "live.txt",
                "mimeType": "text/plain",
                "parents": ["0A-real-root"],
                "size": "8",
                "headRevisionId": "r-v1",
                "trashed": false
            })))
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/upload/drive/v3/files/live-file"))
            .and(query_param("uploadType", "resumable"))
            .respond_with(ResponseTemplate::new(200).insert_header("location", edit_sess_2.as_str()))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/upload/edit2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "live-file",
                "name": "live.txt",
                "mimeType": "text/plain",
                "parents": ["0A-real-root"],
                "size": "8",
                "headRevisionId": "r-v2"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        store.set_kv(KV_MY_DRIVE_ROOT_ID, "0A-real-root").await.unwrap();

        // Create nested folder + 0-byte file inside it
        let nested = store.create_local_dir(INODE_MY_DRIVE, "Nested", 1000).await.unwrap();
        let empty = store
            .create_local_file(nested.inode, "empty.txt", "text/plain", 1001)
            .await
            .unwrap();
        store.enqueue_transfer(empty.inode, "upload", 50, 0, 0).await.unwrap();

        // Ingest existing root file and rename it in place inside My Drive root
        ingest_files_batch(
            &store,
            "alex@example.com",
            &[DriveFile {
                id: "root-file".into(),
                name: "old.txt".into(),
                mime_type: "text/plain".into(),
                parents: vec!["0A-real-root".into()],
                drive_id: None,
                size: Some("4".into()),
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: Some("r1".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }],
            Some("0A-real-root"),
        )
        .await
        .unwrap();
        store
            .rename_item(INODE_MY_DRIVE, "old.txt", INODE_MY_DRIVE, "renamed.txt", false)
            .await
            .unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http.clone(),
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let worker = TransferWorker::new(client, store.clone(), dir.path()).with_chunk_sizes(4, 4);
        let cancel = CancellationToken::new();
        while worker.run_once(&cancel).await.unwrap() {}

        // Verify folder created, 0-byte file uploaded, root file renamed cleanly
        assert_eq!(
            store.get_item_by_inode(empty.inode).await.unwrap().unwrap().file_id.as_deref(),
            Some("file-empty")
        );
        // Verify PATCH on root-file did not include addParents/removeParents
        let requests = server.received_requests().await.unwrap();
        let rename_req = requests
            .iter()
            .find(|r| r.url.path() == "/drive/v3/files/root-file")
            .expect("rename PATCH sent");
        assert!(!rename_req.url.query().unwrap_or("").contains("addParents"));
        assert!(!rename_req.url.query().unwrap_or("").contains("removeParents"));

        // Unlink uploaded file -> delete_remote runs
        store.unlink_item(nested.inode, "empty.txt").await.unwrap();
        while worker.run_once(&cancel).await.unwrap() {}

        // Mid-upload edit preservation test
        let live = store
            .create_local_file(INODE_MY_DRIVE, "live.txt", "text/plain", 2000)
            .await
            .unwrap();
        let blobs = dir.path().join("blobs");
        std::fs::create_dir_all(&blobs).unwrap();
        let live_blob = blobs.join(format!("{}.bin", live.inode));
        std::fs::write(&live_blob, b"11112222").unwrap();
        store.mark_item_dirty(live.inode, 8, 2000).await.unwrap();
        store.enqueue_transfer(live.inode, "upload", 50, 8, 0).await.unwrap();

        let store_for_cb = store.clone();
        let blob_for_cb = live_blob.clone();
        let did_edit = Arc::new(AtomicBool::new(false));
        let did_edit_cb = did_edit.clone();
        let client2 = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let worker2 = TransferWorker::new(client2, store.clone(), dir.path())
            .with_chunk_sizes(4, 4)
            .with_progress_callback(Arc::new(move |p| {
                if p.inode == live.inode && p.bytes_transferred == 4 && !did_edit_cb.swap(true, Ordering::SeqCst) {
                    // Simulate user overwriting file mid-upload!
                    std::fs::write(&blob_for_cb, b"33334444").unwrap();
                    let st = store_for_cb.clone();
                    tokio::spawn(async move {
                        let _ = st.mark_item_dirty(live.inode, 8, 2001).await;
                    });
                }
            }));

        // First run completes upload 1, detects local_mtime_ns changed, and keeps job queued!
        assert!(worker2.run_once(&cancel).await.unwrap());
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Let the callback's mark_item_dirty settle if needed; verify second pass uploads v2!
        while worker2.run_once(&cancel).await.unwrap() {}
        let live_final = store.get_item_by_inode(live.inode).await.unwrap().unwrap();
        assert_eq!(live_final.file_id.as_deref(), Some("live-file"));
        assert!(!live_final.is_dirty);
        assert_eq!(live_final.sync_state, "synced");
    }
}
