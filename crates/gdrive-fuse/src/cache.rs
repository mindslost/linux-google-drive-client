use std::collections::HashMap;
use std::fs::OpenOptions;
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::future::{FutureExt, Shared};
use gdrive_core::api::{ApiError, DriveClient};
use gdrive_core::db::{AccountStore, DriveItemRecord, StoreError};
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::{debug, warn};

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
            inflight: Arc::new(Mutex::new(HashMap::new())),
            last_chunk: Arc::new(Mutex::new(HashMap::new())),
            prefetch_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_PREFETCHES)),
        })
    }

    pub fn blob_path(&self, inode: i64) -> PathBuf {
        self.blobs_dir.join(format!("{inode}.bin"))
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
}
