use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::future::{FutureExt, Shared};
use gdrive_core::api::{ApiError, DriveClient};
use gdrive_core::db::{AccountStore, DriveItemRecord, InodeLocks, StoreError};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chunk_range_with_size;

/// Fixed sparse-cache chunk size (4 MiB) per Spec §4.3.
pub const CHUNK_SIZE_BYTES: u64 = 4 * 1024 * 1024;
const READAHEAD_CHUNKS: u64 = 2;
const MAX_CONCURRENT_PREFETCHES: usize = 4;

#[derive(Debug, Error)]
pub enum CacheError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("Drive API error: {0}")]
    Api(#[from] ApiError),
    #[error("cache I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("shared fetch failed: {0}")]
    FetchFailed(String),
    #[error("item inode {0} has no remote file_id")]
    MissingFileId(i64),
}

type SharedFetch = Shared<Pin<Box<dyn Future<Output = Result<(), String>> + Send>>>;

struct InflightGuard {
    map: Arc<Mutex<HashMap<(i64, u64), SharedFetch>>>,
    key: (i64, u64),
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.map.lock() {
            guard.remove(&self.key);
        }
    }
}

/// Sparse block disk cache storing fetched 4 MiB extents as sparse files under
/// `$XDG_CACHE_HOME/gdrive-omarchy/<account_id>/blobs/<inode>.bin`.
///
/// Features:
/// - Single-flight deduplication across concurrent readers hitting the same missing chunk
/// - Sequential read-ahead (2 chunks ahead once 2 consecutive chunks are read in order)
/// - Revision-aware extent validation via SQLite `cache_extents`
#[derive(Clone)]
pub struct SparseBlockCache {
    blobs_dir: PathBuf,
    chunk_size: u64,
    store: AccountStore,
    client: DriveClient,
    inode_locks: InodeLocks,
    inflight: Arc<Mutex<HashMap<(i64, u64), SharedFetch>>>,
    last_chunk: Arc<Mutex<HashMap<i64, u64>>>,
    prefetch_sem: Arc<Semaphore>,
}

impl SparseBlockCache {
    pub fn new(cache_root: &Path, store: AccountStore, client: DriveClient) -> Result<Self, CacheError> {
        Self::with_chunk_size(cache_root, CHUNK_SIZE_BYTES, store, client)
    }

    pub fn with_chunk_size(
        cache_root: &Path,
        chunk_size: u64,
        store: AccountStore,
        client: DriveClient,
    ) -> Result<Self, CacheError> {
        let blobs_dir = cache_root.join("blobs");
        std::fs::create_dir_all(&blobs_dir)?;
        Ok(Self {
            blobs_dir,
            chunk_size,
            store,
            client,
            inode_locks: InodeLocks::new(),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            last_chunk: Arc::new(Mutex::new(HashMap::new())),
            prefetch_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_PREFETCHES)),
        })
    }

    pub fn inode_locks(&self) -> InodeLocks {
        self.inode_locks.clone()
    }

    pub fn blob_path(&self, inode: i64) -> PathBuf {
        self.blobs_dir.join(format!("{inode}.bin"))
    }

    pub fn chunk_size(&self) -> u64 {
        self.chunk_size
    }

    /// Reads directly from the local dirty/write-back blob without contacting Drive API.
    pub async fn read_local_range(
        &self,
        inode: i64,
        size_limit: u64,
        offset: u64,
        size: u32,
    ) -> Result<Bytes, CacheError> {
        if offset >= size_limit || size == 0 {
            return Ok(Bytes::new());
        }
        let readable = (size_limit - offset).min(size as u64) as usize;
        let blob_path = self.blob_path(inode);
        let data = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
            let file = match OpenOptions::new().read(true).open(&blob_path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(e),
            };
            let mut buf = vec![0u8; readable];
            let mut filled = 0usize;
            while filled < readable {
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
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;
        Ok(Bytes::from(data))
    }

    /// Downloads all missing chunks for `item` up to `max_bytes` (used for offline pinning
    /// and pre-write materialization of partially modified remote files).
    pub async fn hydrate_prefix(
        &self,
        item: &DriveItemRecord,
        max_bytes: u64,
    ) -> Result<(), CacheError> {
        let target_len = item.remote_size.min(max_bytes);
        if target_len == 0 {
            return Ok(());
        }
        let total_chunks = target_len.div_ceil(self.chunk_size);
        for idx in 0..total_chunks {
            self.ensure_chunk(item, idx).await?;
        }
        Ok(())
    }

    pub async fn hydrate_all_chunks(&self, item: &DriveItemRecord) -> Result<(), CacheError> {
        self.hydrate_prefix(item, item.remote_size).await
    }

    /// Materializes a write into the local blob cache, hydrating untouched remote chunks first
    /// when modifying an existing clean cloud file (Spec §4.4), and atomically updates `is_dirty`
    /// + `local_size` under the per-inode lock so concurrent writes never reorder SQLite size.
    pub async fn write_at(
        &self,
        item: &DriveItemRecord,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, CacheError> {
        let full_overwrite = offset == 0 && (data.len() as u64) >= item.remote_size;
        if !item.is_dirty && item.file_id.is_some() && item.remote_size > 0 && !full_overwrite {
            self.hydrate_all_chunks(item).await?;
        }

        let _ino_guard = self.inode_locks.lock(item.inode).await;
        // Re-check dirty state under lock to truncate any stale bytes left from a larger prior revision.
        let currently_dirty = self
            .store
            .get_item_by_inode_any(item.inode)
            .await?
            .map(|r| r.is_dirty)
            .unwrap_or(item.is_dirty);
        let initial_truncate_to = if !currently_dirty {
            if full_overwrite {
                Some(0u64)
            } else {
                Some(item.remote_size)
            }
        } else {
            None
        };

        let blob_path = self.blob_path(item.inode);
        let owned = data.to_vec();
        let new_len = tokio::task::spawn_blocking(move || -> std::io::Result<u64> {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&blob_path)?;
            if let Some(trunc_len) = initial_truncate_to {
                if trunc_len == 0 || file.metadata()?.len() > trunc_len {
                    file.set_len(trunc_len)?;
                }
            }
            if !owned.is_empty() {
                file.write_all_at(&owned, offset)?;
            }
            Ok(file.metadata()?.len())
        })
        .await
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;

        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        self.store
            .mark_item_dirty(item.inode, new_len, now_ns)
            .await?;
        Ok(new_len)
    }

    /// Truncates or extends the local blob cache for `item`, hydrating preserved bytes first
    /// if shortening a clean remotely-backed file to a non-zero size.
    pub async fn truncate(&self, item: &DriveItemRecord, new_size: u64) -> Result<(), CacheError> {
        if new_size > 0 && !item.is_dirty && item.file_id.is_some() && item.remote_size > 0 {
            self.hydrate_prefix(item, new_size).await?;
        }
        let _ino_guard = self.inode_locks.lock(item.inode).await;
        let blob_path = self.blob_path(item.inode);
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&blob_path)?;
            file.set_len(new_size)?;
            Ok(())
        })
        .await
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        self.store
            .mark_item_dirty(item.inode, new_size, now_ns)
            .await?;
        Ok(())
    }

    /// Initializes a brand-new empty local blob on `create()` without bumping dirty twice.
    pub async fn create_empty_blob(&self, inode: i64) -> Result<(), CacheError> {
        let _ino_guard = self.inode_locks.lock(inode).await;
        let blob_path = self.blob_path(inode);
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(&blob_path)?;
            file.set_len(0)?;
            Ok(())
        })
        .await
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;
        Ok(())
    }

    pub async fn sync_blob(&self, inode: i64) -> Result<(), CacheError> {
        let blob_path = self.blob_path(inode);
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            match OpenOptions::new().read(true).write(true).open(&blob_path) {
                Ok(file) => file.sync_data(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;
        Ok(())
    }

    pub fn remove_blob(&self, inode: i64) {
        let _ = std::fs::remove_file(self.blob_path(inode));
    }

    /// Evicts clean, unpinned, non-dirty cached extents ordered by `last_read_at ASC` until
    /// total cached bytes <= `max_bytes`, paginating past open inodes and re-verifying
    /// `is_dirty = 0 AND is_pinned_offline = 0` under the per-inode lock before touching disk.
    pub async fn evict_to_cap(
        &self,
        max_bytes: u64,
        open_inodes_fn: &(dyn Fn() -> HashSet<i64> + Send + Sync),
    ) -> Result<u64, CacheError> {
        let mut used = self.store.total_cached_bytes().await?;
        if used <= max_bytes {
            return Ok(0);
        }

        const PAGE_SIZE: i64 = 256;
        let mut total_freed = 0u64;
        let mut offset: i64 = 0;

        loop {
            if used <= max_bytes {
                break;
            }
            let candidates = self.store.list_evictable_extents(PAGE_SIZE, offset).await?;
            let fetched = candidates.len() as i64;
            if fetched == 0 {
                break;
            }

            let mut evicted_in_page = 0i64;
            let open_snapshot = open_inodes_fn();

            for ext in candidates {
                if used <= max_bytes {
                    break;
                }
                if open_snapshot.contains(&ext.inode) {
                    continue;
                }

                let _ino_guard = self.inode_locks.lock(ext.inode).await;
                if open_inodes_fn().contains(&ext.inode) {
                    continue;
                }

                let Some(empty_after) = self
                    .store
                    .delete_clean_cached_extent(ext.inode, ext.chunk_index)
                    .await?
                else {
                    continue;
                };

                let blob_path = self.blob_path(ext.inode);
                let chunk_offset = ext.chunk_index * self.chunk_size;
                let chunk_len = self.chunk_size;
                let _ = tokio::task::spawn_blocking(move || {
                    if empty_after {
                        let _ = std::fs::remove_file(&blob_path);
                    } else if let Ok(file) = OpenOptions::new().read(true).write(true).open(&blob_path) {
                        // Best-effort sparse hole punch on Linux (ignored if FS lacks fallocate support)
                        unsafe {
                            libc::fallocate(
                                file.as_raw_fd(),
                                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                                chunk_offset as libc::off_t,
                                chunk_len as libc::off_t,
                            );
                        }
                    }
                })
                .await;

                used = used.saturating_sub(ext.byte_length);
                total_freed = total_freed.saturating_add(ext.byte_length);
                evicted_in_page += 1;
            }

            if evicted_in_page == 0 {
                if fetched < PAGE_SIZE {
                    break;
                }
                offset += PAGE_SIZE;
            }
        }

        if total_freed > 0 {
            info!(
                freed_bytes = total_freed,
                remaining_bytes = used,
                cap_bytes = max_bytes,
                "LRU cache janitor evicted clean extents"
            );
        }
        Ok(total_freed)
    }

    /// Immediately purges all clean, non-pinned, non-dirty cached blobs (skipping open inodes).
    pub async fn purge_clean_cache(
        &self,
        open_inodes_fn: &(dyn Fn() -> HashSet<i64> + Send + Sync),
    ) -> Result<u64, CacheError> {
        let clean = self.store.list_clean_cached_inodes().await?;
        let mut freed = 0u64;
        for (inode, _bytes) in clean {
            if open_inodes_fn().contains(&inode) {
                continue;
            }
            let _ino_guard = self.inode_locks.lock(inode).await;
            if open_inodes_fn().contains(&inode) {
                continue;
            }
            let Some(removed) = self.store.delete_clean_extents_for_inode(inode).await? else {
                continue;
            };
            self.remove_blob(inode);
            freed = freed.saturating_add(removed);
        }
        Ok(freed)
    }

    /// Background LRU janitor loop running every 30s until `cancel` is triggered.
    pub async fn run_janitor_loop(
        self,
        max_bytes: Arc<AtomicU64>,
        open_inodes_fn: Arc<dyn Fn() -> HashSet<i64> + Send + Sync>,
        cancel: CancellationToken,
    ) {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    let cap = max_bytes.load(Ordering::Relaxed);
                    if let Err(err) = self.evict_to_cap(cap, open_inodes_fn.as_ref()).await {
                        warn!(error = %err, "LRU cache janitor pass failed");
                    }
                }
            }
        }
    }

    /// Reads `[offset, offset + size)` clamped to `item.remote_size`, hydrating any missing
    /// 4 MiB chunks on demand with single-flight coalescing and sequential read-ahead.
    pub async fn read_range(
        &self,
        item: &DriveItemRecord,
        offset: u64,
        size: u32,
    ) -> Result<Bytes, CacheError> {
        if offset >= item.remote_size || size == 0 {
            return Ok(Bytes::new());
        }

        let readable = (item.remote_size - offset).min(size as u64);
        let Some(chunks) = chunk_range_with_size(offset, readable, self.chunk_size) else {
            return Ok(Bytes::new());
        };

        let start_chunk = *chunks.start();
        let end_chunk = *chunks.end();

        for chunk_idx in start_chunk..=end_chunk {
            self.ensure_chunk(item, chunk_idx).await?;
        }

        // Detect sequential chunk reads and spawn background prefetch of the next 2 chunks
        if self.note_sequential_access(item.inode, end_chunk) {
            self.spawn_readahead(item.clone(), end_chunk);
        }

        let blob_path = self.blob_path(item.inode);
        let len = readable as usize;
        let data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, std::io::Error> {
            let file = OpenOptions::new().read(true).open(&blob_path)?;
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
        .map_err(|e| CacheError::FetchFailed(e.to_string()))??;

        Ok(Bytes::from(data))
    }

    async fn ensure_chunk(&self, item: &DriveItemRecord, chunk_idx: u64) -> Result<(), CacheError> {
        let blob_path = self.blob_path(item.inode);
        if blob_path.exists()
            && self
                .store
                .has_cached_extent(item.inode, chunk_idx, item.head_revision_id.as_deref())
                .await?
        {
            return Ok(());
        }

        let file_id = item
            .file_id
            .clone()
            .ok_or(CacheError::MissingFileId(item.inode))?;
        let key = (item.inode, chunk_idx);

        let shared = {
            let mut guard = self.inflight.lock().expect("inflight lock");
            if let Some(existing) = guard.get(&key) {
                existing.clone()
            } else {
                let client = self.client.clone();
                let store = self.store.clone();
                let inflight = self.inflight.clone();
                let inode_locks = self.inode_locks.clone();
                let chunk_size = self.chunk_size;
                let remote_size = item.remote_size;
                let rev = item.head_revision_id.clone();
                let inode = item.inode;

                let handle = tokio::spawn(async move {
                    let _guard = InflightGuard { map: inflight, key };
                    let start = chunk_idx * chunk_size;
                    let end = ((chunk_idx + 1) * chunk_size)
                        .min(remote_size)
                        .saturating_sub(1);
                    debug!(inode, chunk_idx, start, end, "fetching missing sparse chunk");

                    let bytes = client
                        .download_range(&file_id, start, end)
                        .await
                        .map_err(|e| e.to_string())?;
                    let written_len = bytes.len();

                    // Acquire per-inode lock and re-verify item wasn't dirtied/superseded while fetching.
                    let _ino_guard = inode_locks.lock(inode).await;
                    let Some(cur) = store
                        .get_item_by_inode_any(inode)
                        .await
                        .map_err(|e| e.to_string())?
                    else {
                        return Ok(());
                    };
                    if cur.is_dirty || cur.head_revision_id != rev {
                        return Ok(());
                    }

                    let path_clone = blob_path.clone();
                    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                        let file = OpenOptions::new()
                            .create(true)
                            .read(true)
                            .write(true)
                            .open(&path_clone)?;
                        file.write_all_at(&bytes, start)?;
                        Ok(())
                    })
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())?;

                    store
                        .record_cached_extent(inode, chunk_idx, written_len, rev.as_deref())
                        .await
                        .map_err(|e| e.to_string())
                });

                let fut: SharedFetch = async move {
                    match handle.await {
                        Ok(res) => res,
                        Err(e) => Err(e.to_string()),
                    }
                }
                .boxed()
                .shared();

                guard.insert(key, fut.clone());
                fut
            }
        };

        shared.await.map_err(CacheError::FetchFailed)
    }

    fn note_sequential_access(&self, inode: i64, current_chunk: u64) -> bool {
        let mut guard = self.last_chunk.lock().expect("last_chunk lock");
        let prev = guard.insert(inode, current_chunk);
        matches!(prev, Some(p) if current_chunk == p + 1)
    }

    fn spawn_readahead(&self, item: DriveItemRecord, current_chunk: u64) {
        let total_chunks = item.remote_size.div_ceil(self.chunk_size);
        for step in 1..=READAHEAD_CHUNKS {
            let next_chunk = current_chunk + step;
            if next_chunk >= total_chunks {
                break;
            }
            let cache = self.clone();
            let item_clone = item.clone();
            tokio::spawn(async move {
                let Ok(_permit) = cache.prefetch_sem.clone().try_acquire_owned() else {
                    return;
                };
                if let Err(err) = cache.ensure_chunk(&item_clone, next_chunk).await {
                    warn!(
                        inode = item_clone.inode,
                        chunk = next_chunk,
                        error = %err,
                        "sequential read-ahead failed"
                    );
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gdrive_core::api::{RetryPolicy, StaticTokenProvider};
    use gdrive_core::db::INODE_MY_DRIVE;
    use tempfile::tempdir;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn coalesces_concurrent_reads_and_triggers_sequential_readahead() {
        let server = MockServer::start().await;
        let chunk_size: u64 = 16;
        let payload: Vec<u8> = (0u8..64u8).collect(); // 4 chunks of 16 bytes

        for idx in 0..4u64 {
            let start = idx * chunk_size;
            let end = start + chunk_size - 1;
            Mock::given(method("GET"))
                .and(path("/drive/v3/files/big-vid"))
                .and(query_param("alt", "media"))
                .and(header("range", format!("bytes={start}-{end}").as_str()))
                .respond_with(
                    ResponseTemplate::new(206)
                        .set_body_bytes(payload[start as usize..=end as usize].to_vec()),
                )
                .expect(1) // Each chunk must be fetched at most once!
                .mount(&server)
                .await;
        }

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO drive_items
                (file_id, parent_inode, remote_name, posix_name, mime_type, remote_size, head_revision_id)
            VALUES ('big-vid', ?1, 'movie.mp4', 'movie.mp4', 'video/mp4', 64, 'rev-1')
            "#,
        )
        .bind(INODE_MY_DRIVE)
        .execute(store.writer())
        .await
        .unwrap();

        let item = store
            .lookup_child(INODE_MY_DRIVE, "movie.mp4")
            .await
            .unwrap()
            .unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::with_chunk_size(dir.path(), chunk_size, store.clone(), client)
            .unwrap();

        // Fire 5 concurrent reads on chunk 0 -> single-flight deduplication ensures expect(1) passes!
        let futs = (0..5).map(|_| cache.read_range(&item, 0, 16));
        let results = futures_util::future::join_all(futs).await;
        for res in results {
            assert_eq!(res.unwrap().as_ref(), &payload[0..16]);
        }

        // Now read chunk 1 -> sequential access (0 -> 1) triggers background read-ahead of chunks 2 & 3!
        let c1 = cache.read_range(&item, 16, 16).await.unwrap();
        assert_eq!(c1.as_ref(), &payload[16..32]);

        // Wait briefly for background prefetch tasks to finish populating cache_extents
        for _ in 0..40 {
            if store.total_cached_bytes().await.unwrap() == 64 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(store.total_cached_bytes().await.unwrap(), 64);

        // Reading chunk 3 now hits local sparse disk cache with zero additional HTTP calls
        let c3 = cache.read_range(&item, 48, 16).await.unwrap();
        assert_eq!(c3.as_ref(), &payload[48..64]);
    }

    #[tokio::test]
    async fn failed_chunk_download_clears_inflight_and_allows_retry() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/flaky"))
            .and(query_param("alt", "media"))
            .and(header("range", "bytes=0-15"))
            .respond_with(ResponseTemplate::new(404))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/flaky"))
            .and(query_param("alt", "media"))
            .and(header("range", "bytes=0-15"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"0123456789abcdef".to_vec()))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        sqlx::query(
            r#"
            INSERT INTO drive_items
                (file_id, parent_inode, remote_name, posix_name, mime_type, remote_size, head_revision_id)
            VALUES ('flaky', ?1, 'flaky.bin', 'flaky.bin', 'application/octet-stream', 16, 'rev-1')
            "#,
        )
        .bind(INODE_MY_DRIVE)
        .execute(store.writer())
        .await
        .unwrap();

        let item = store
            .lookup_child(INODE_MY_DRIVE, "flaky.bin")
            .await
            .unwrap()
            .unwrap();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::with_chunk_size(dir.path(), 16, store, client).unwrap();

        assert!(cache.read_range(&item, 0, 16).await.is_err());
        let recovered = cache.read_range(&item, 0, 16).await.expect("retry succeeds");
        assert_eq!(recovered.as_ref(), b"0123456789abcdef");
    }

    #[tokio::test]
    async fn lru_janitor_and_purge_respect_pinned_dirty_and_open_inodes() {
        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        for (fid, name, pinned, dirty) in [
            ("f-old", "old.bin", 0i64, 0i64),
            ("f-pin", "pinned.bin", 1i64, 0i64),
            ("f-dirty", "dirty.bin", 0i64, 1i64),
            ("f-open", "open.bin", 0i64, 0i64),
            ("f-new", "new.bin", 0i64, 0i64),
        ] {
            sqlx::query(
                r#"
                INSERT INTO drive_items
                    (file_id, parent_inode, remote_name, posix_name, mime_type, remote_size,
                     head_revision_id, is_pinned_offline, pin_mode, is_dirty)
                VALUES (?1, ?2, ?3, ?3, 'application/octet-stream', 100, 'r1', ?4,
                        CASE WHEN ?4 = 1 THEN 'explicit' ELSE 'none' END, ?5)
                "#,
            )
            .bind(fid)
            .bind(INODE_MY_DRIVE)
            .bind(name)
            .bind(pinned)
            .bind(dirty)
            .execute(store.writer())
            .await
            .unwrap();
        }

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            "http://127.0.0.1:1",
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::with_chunk_size(dir.path(), 100, store.clone(), client).unwrap();

        let old = store.lookup_child(INODE_MY_DRIVE, "old.bin").await.unwrap().unwrap();
        let pin = store.lookup_child(INODE_MY_DRIVE, "pinned.bin").await.unwrap().unwrap();
        let dirty = store.lookup_child(INODE_MY_DRIVE, "dirty.bin").await.unwrap().unwrap();
        let open = store.lookup_child(INODE_MY_DRIVE, "open.bin").await.unwrap().unwrap();
        let newer = store.lookup_child(INODE_MY_DRIVE, "new.bin").await.unwrap().unwrap();

        for (idx, item) in [&old, &pin, &dirty, &open, &newer].iter().enumerate() {
            std::fs::write(cache.blob_path(item.inode), vec![b'x'; 100]).unwrap();
            sqlx::query(
                "INSERT INTO cache_extents (inode, chunk_index, byte_length, revision_id, last_read_at) VALUES (?1, 0, 100, 'r1', ?2)",
            )
            .bind(item.inode)
            .bind(1000 + idx as i64)
            .execute(store.writer())
            .await
            .unwrap();
        }

        let mut open_set = HashSet::new();
        open_set.insert(open.inode);
        let open_fn = || open_set.clone();

        // Cap at 400 bytes (currently 500 bytes): must evict `old.bin` first (oldest clean unpinned)
        let freed = cache.evict_to_cap(400, &open_fn).await.unwrap();
        assert_eq!(freed, 100);
        assert!(!cache.blob_path(old.inode).exists());
        assert!(cache.blob_path(pin.inode).exists());
        assert!(cache.blob_path(dirty.inode).exists());
        assert!(cache.blob_path(open.inode).exists());
        assert!(cache.blob_path(newer.inode).exists());

        // Purge clean cache: must delete `new.bin`, while preserving pinned, dirty, and open!
        let purged = cache.purge_clean_cache(&open_fn).await.unwrap();
        assert_eq!(purged, 100);
        assert!(!cache.blob_path(newer.inode).exists());
        assert!(cache.blob_path(pin.inode).exists());
        assert!(cache.blob_path(dirty.inode).exists());
        assert!(cache.blob_path(open.inode).exists());
    }
}
