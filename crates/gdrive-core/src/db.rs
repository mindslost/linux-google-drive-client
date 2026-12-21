use std::path::Path;
use std::sync::Arc;

use chrono::Utc;
use gdrive_ipc::types::{
    ActivityEntry, ConflictInfo, DriveItemDto, RemoteFolderNode, SearchResultDto, SharedDriveDto,
    SyncFilterRule, SyncRootDto,
};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use thiserror::Error;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::api::DriveFile;

const INODE_LOCK_STRIPES: usize = 64;

/// Striped per-inode async lock table shared by FUSE writes, sparse cache hydration,
/// LRU eviction, and background `TransferWorker` downloads so blob I/O never races.
#[derive(Clone)]
pub struct InodeLocks {
    stripes: Arc<Vec<Arc<AsyncMutex<()>>>>,
}

impl Default for InodeLocks {
    fn default() -> Self {
        Self::new()
    }
}

impl InodeLocks {
    pub fn new() -> Self {
        let stripes = (0..INODE_LOCK_STRIPES)
            .map(|_| Arc::new(AsyncMutex::new(())))
            .collect();
        Self {
            stripes: Arc::new(stripes),
        }
    }

    pub async fn lock(&self, inode: i64) -> OwnedMutexGuard<()> {
        let idx = (inode.unsigned_abs() as usize) % self.stripes.len();
        self.stripes[idx].clone().lock_owned().await
    }
}

pub const INODE_MOUNT_ROOT: i64 = 1;
pub const INODE_MY_DRIVE: i64 = 2;
pub const INODE_SHARED_DRIVES: i64 = 3;
pub const INODE_SHARED_WITH_ME: i64 = 4;
pub const INODE_COMPUTERS: i64 = 5;

pub const FOLDER_MIME_TYPE: &str = "application/vnd.google-apps.folder";
pub const SHORTCUT_MIME_TYPE: &str = "application/vnd.google-apps.shortcut";

const ITEM_SELECT: &str = "SELECT inode, file_id, drive_id, parent_inode, parent_file_id, remote_name, posix_name, mime_type, \
    is_folder, is_google_doc, shortcut_target_id, shortcut_target_mime, \
    remote_size, remote_md5, remote_mtime_ns, head_revision_id, trashed, can_edit, \
    web_view_link, resource_key, base_name, base_parent_id, base_md5, base_revision_id, \
    local_size, local_mtime_ns, local_md5, sync_state, pin_mode, is_pinned_offline, is_dirty, last_accessed_at \
    FROM drive_items";

/// Strongly-typed metadata record read from `drive_items` for FUSE3 and sync queries.
#[derive(Debug, Clone)]
pub struct DriveItemRecord {
    pub inode: i64,
    pub file_id: Option<String>,
    pub drive_id: Option<String>,
    pub parent_inode: Option<i64>,
    pub parent_file_id: Option<String>,
    pub remote_name: String,
    pub posix_name: String,
    pub mime_type: String,
    pub is_folder: bool,
    pub is_google_doc: bool,
    pub shortcut_target_id: Option<String>,
    pub shortcut_target_mime: Option<String>,
    pub remote_size: u64,
    pub remote_md5: Option<String>,
    pub remote_mtime_ns: i64,
    pub head_revision_id: Option<String>,
    pub trashed: bool,
    pub can_edit: bool,
    pub web_view_link: Option<String>,
    pub resource_key: Option<String>,
    pub base_name: Option<String>,
    pub base_parent_id: Option<String>,
    pub base_md5: Option<String>,
    pub base_revision_id: Option<String>,
    pub local_size: Option<u64>,
    pub local_mtime_ns: Option<i64>,
    pub local_md5: Option<String>,
    pub sync_state: String,
    pub pin_mode: String,
    pub is_pinned_offline: bool,
    pub is_dirty: bool,
    pub last_accessed_at: i64,
}

impl DriveItemRecord {
    pub fn effective_size(&self) -> u64 {
        if self.is_dirty || self.file_id.is_none() {
            self.local_size.unwrap_or(self.remote_size)
        } else {
            self.remote_size
        }
    }

    pub fn effective_mtime_ns(&self) -> i64 {
        if self.is_dirty || self.file_id.is_none() {
            self.local_mtime_ns.unwrap_or(self.remote_mtime_ns)
        } else {
            self.remote_mtime_ns
        }
    }
}

#[derive(Debug, Clone)]
pub struct TransferJob {
    pub id: i64,
    pub inode: i64,
    pub direction: String,
    pub priority: i64,
    pub resumable_uri: Option<String>,
    pub bytes_transferred: u64,
    pub total_bytes: u64,
    pub retry_count: i64,
    pub next_retry_at: i64,
    pub last_error: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct CachedExtentRow {
    pub inode: i64,
    pub chunk_index: u64,
    pub byte_length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlinkOutcome {
    pub inode: i64,
    pub had_remote_id: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenameOutcome {
    pub source_inode: i64,
    pub atomic_replaced_target: Option<i64>,
    pub overwritten_inode: Option<i64>,
    pub needs_upload: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinChange {
    pub inode: i64,
    pub sync_state: String,
    pub is_pinned_offline: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadFinalizeOutcome {
    Synced,
    EditedMidUpload,
    UnlinkedMidUpload,
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),
    #[error("item not found")]
    NotFound,
    #[error("entry already exists")]
    AlreadyExists,
    #[error("is a directory")]
    IsDirectory,
    #[error("not a directory")]
    NotDirectory,
    #[error("directory not empty")]
    NotEmpty,
    #[error("operation not permitted")]
    PermissionDenied,
    #[error("invalid argument")]
    InvalidInput,
    #[error("cross-device link not permitted")]
    CrossDevice,
    #[error("{0}")]
    InvalidState(String),
}

/// Per-account SQLite WAL database handle with a single-writer pool and
/// concurrent reader pool matching Section 3.1 of the architecture spec.
#[derive(Debug, Clone)]
pub struct AccountStore {
    account_id: String,
    writer: SqlitePool,
    readers: SqlitePool,
}

impl AccountStore {
    pub async fn open(account_id: impl Into<String>, db_path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let base_opts = SqliteConnectOptions::new()
            .filename(db_path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_millis(5000));

        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(base_opts.clone())
            .await?;

        sqlx::migrate!("./migrations").run(&writer).await?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_items_pending_parent ON drive_items(parent_file_id) WHERE parent_inode IS NULL",
        )
        .execute(&writer)
        .await?;

        let readers = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(base_opts.read_only(true))
            .await?;

        let store = Self {
            account_id: account_id.into(),
            writer,
            readers,
        };
        store.ensure_reserved_roots().await?;
        Ok(store)
    }

    pub fn writer(&self) -> &SqlitePool {
        &self.writer
    }

    pub fn readers(&self) -> &SqlitePool {
        &self.readers
    }

    pub fn account_id(&self) -> &str {
        &self.account_id
    }

    /// Runs a non-blocking passive WAL checkpoint for fast (<1.5s) daemon shutdown.
    pub async fn checkpoint_passive(&self) -> Result<(), StoreError> {
        sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn get_kv(&self, key: &str) -> Result<Option<String>, StoreError> {
        let val = sqlx::query_scalar("SELECT value FROM kv_state WHERE key = ?1")
            .bind(key)
            .fetch_optional(&self.readers)
            .await?;
        Ok(val)
    }

    pub async fn set_kv(&self, key: &str, value: &str) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        sqlx::query(
            r#"
            INSERT INTO kv_state (key, value, updated_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            "#,
        )
        .bind(key)
        .bind(value)
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn list_active_shared_drives(&self) -> Result<Vec<(String, Option<String>)>, StoreError> {
        let rows = sqlx::query("SELECT drive_id, page_token FROM shared_drives WHERE hidden = 0")
            .fetch_all(&self.readers)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push((row.try_get("drive_id")?, row.try_get("page_token")?));
        }
        Ok(out)
    }

    pub async fn set_shared_drive_page_token(
        &self,
        drive_id: &str,
        token: &str,
    ) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        sqlx::query("UPDATE shared_drives SET page_token = ?2, updated_at = ?3 WHERE drive_id = ?1")
            .bind(drive_id)
            .bind(token)
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn get_item_by_inode(&self, inode: i64) -> Result<Option<DriveItemRecord>, StoreError> {
        let sql = format!("{ITEM_SELECT} WHERE inode = ?1 AND trashed = 0");
        let row = sqlx::query(&sql)
            .bind(inode)
            .fetch_optional(&self.readers)
            .await?;
        row.map(row_to_item).transpose()
    }

    /// Fetches an item by inode regardless of `trashed` state (used for open-unlinked handles
    /// and background `delete_remote` transfers).
    pub async fn get_item_by_inode_any(&self, inode: i64) -> Result<Option<DriveItemRecord>, StoreError> {
        let sql = format!("{ITEM_SELECT} WHERE inode = ?1");
        let row = sqlx::query(&sql)
            .bind(inode)
            .fetch_optional(&self.readers)
            .await?;
        row.map(row_to_item).transpose()
    }

    pub async fn resolve_path_to_item(&self, rel_path: &str) -> Result<Option<DriveItemRecord>, StoreError> {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() {
            return self.get_item_by_inode(INODE_MOUNT_ROOT).await;
        }
        let mut cur_inode = INODE_MOUNT_ROOT;
        let mut last_item = None;
        for part in trimmed.split('/').filter(|p| !p.is_empty()) {
            let Some(child) = self.lookup_child(cur_inode, part).await? else {
                return Ok(None);
            };
            cur_inode = child.inode;
            last_item = Some(child);
        }
        Ok(last_item)
    }

    pub async fn get_item_by_file_id(&self, file_id: &str) -> Result<Option<DriveItemRecord>, StoreError> {
        let sql = format!("{ITEM_SELECT} WHERE file_id = ?1 AND trashed = 0");
        let row = sqlx::query(&sql)
            .bind(file_id)
            .fetch_optional(&self.readers)
            .await?;
        row.map(row_to_item).transpose()
    }

    pub async fn lookup_child(
        &self,
        parent_inode: i64,
        posix_name: &str,
    ) -> Result<Option<DriveItemRecord>, StoreError> {
        let sql = format!("{ITEM_SELECT} WHERE parent_inode = ?1 AND posix_name = ?2 AND trashed = 0");
        let row = sqlx::query(&sql)
            .bind(parent_inode)
            .bind(posix_name)
            .fetch_optional(&self.readers)
            .await?;
        row.map(row_to_item).transpose()
    }

    pub async fn list_children(&self, parent_inode: i64) -> Result<Vec<DriveItemRecord>, StoreError> {
        let sql = format!("{ITEM_SELECT} WHERE parent_inode = ?1 AND trashed = 0 ORDER BY posix_name ASC");
        let rows = sqlx::query(&sql)
            .bind(parent_inode)
            .fetch_all(&self.readers)
            .await?;
        rows.into_iter().map(row_to_item).collect()
    }

    /// Reconstructs the mount-relative POSIX path for an inode (used to resolve in-tree shortcuts).
    pub async fn resolve_relative_path(&self, inode: i64) -> Result<Option<String>, StoreError> {
        let mut parts = Vec::new();
        let mut cur = inode;
        let mut depth = 0usize;
        while cur != INODE_MOUNT_ROOT && depth < 128 {
            let Some(item) = self.get_item_by_inode(cur).await? else {
                return Ok(None);
            };
            parts.push(item.posix_name);
            let Some(parent) = item.parent_inode else {
                break;
            };
            cur = parent;
            depth += 1;
        }
        if cur != INODE_MOUNT_ROOT {
            return Ok(None);
        }
        parts.reverse();
        Ok(Some(parts.join("/")))
    }

    pub async fn has_cached_extent(
        &self,
        inode: i64,
        chunk_index: u64,
        expected_revision: Option<&str>,
    ) -> Result<bool, StoreError> {
        let row = sqlx::query(
            "SELECT revision_id FROM cache_extents WHERE inode = ?1 AND chunk_index = ?2",
        )
        .bind(inode)
        .bind(chunk_index as i64)
        .fetch_optional(&self.readers)
        .await?;

        let Some(row) = row else {
            return Ok(false);
        };
        let rev: Option<String> = row.try_get("revision_id")?;
        Ok(match expected_revision {
            Some(exp) => rev.as_deref() == Some(exp),
            None => true,
        })
    }

    pub async fn record_cached_extent(
        &self,
        inode: i64,
        chunk_index: u64,
        byte_length: usize,
        revision_id: Option<&str>,
    ) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        sqlx::query(
            r#"
            INSERT INTO cache_extents (inode, chunk_index, byte_length, revision_id, last_read_at)
            VALUES (?1, ?2, ?3, ?4, ?5)
            ON CONFLICT(inode, chunk_index) DO UPDATE SET
                byte_length = excluded.byte_length,
                revision_id = excluded.revision_id,
                last_read_at = excluded.last_read_at
            "#,
        )
        .bind(inode)
        .bind(chunk_index as i64)
        .bind(byte_length as i64)
        .bind(revision_id)
        .bind(now)
        .execute(&self.writer)
        .await?;

        sqlx::query("UPDATE drive_items SET last_accessed_at = ?2 WHERE inode = ?1")
            .bind(inode)
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn total_cached_bytes(&self) -> Result<u64, StoreError> {
        let total: i64 =
            sqlx::query_scalar("SELECT COALESCE(SUM(byte_length), 0) FROM cache_extents")
                .fetch_one(&self.readers)
                .await?;
        Ok(total.max(0) as u64)
    }

    pub async fn total_pinned_bytes(&self) -> Result<u64, StoreError> {
        let total: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(c.byte_length), 0)
            FROM cache_extents c
            JOIN drive_items d ON d.inode = c.inode
            WHERE d.is_pinned_offline = 1
            "#,
        )
        .fetch_one(&self.readers)
        .await?;
        Ok(total.max(0) as u64)
    }

    pub async fn create_local_file(
        &self,
        parent_inode: i64,
        posix_name: &str,
        mime_type: &str,
        now_ns: i64,
    ) -> Result<DriveItemRecord, StoreError> {
        let now_secs = Utc::now().timestamp();
        let mut tx = self.writer.begin().await?;
        let parent = fetch_active_item_tx(&mut tx, parent_inode)
            .await?
            .ok_or(StoreError::NotFound)?;
        if !parent.is_folder {
            return Err(StoreError::NotDirectory);
        }
        if !parent.can_edit
            || matches!(
                parent_inode,
                INODE_MOUNT_ROOT | INODE_SHARED_DRIVES | INODE_SHARED_WITH_ME | INODE_COMPUTERS
            )
        {
            return Err(StoreError::PermissionDenied);
        }
        let exists: Option<i64> = sqlx::query_scalar(
            "SELECT inode FROM drive_items WHERE parent_inode = ?1 AND posix_name = ?2 AND trashed = 0",
        )
        .bind(parent_inode)
        .bind(posix_name)
        .fetch_optional(&mut *tx)
        .await?;
        if exists.is_some() {
            return Err(StoreError::AlreadyExists);
        }

        let (pin_mode, pinned_flag) = if parent.is_pinned_offline {
            ("inherited", 1i64)
        } else {
            ("none", 0i64)
        };

        let res = sqlx::query(
            r#"
            INSERT INTO drive_items (
                file_id, drive_id, parent_inode, parent_file_id,
                remote_name, posix_name, mime_type, is_folder, is_google_doc,
                remote_size, remote_mtime_ns, trashed, can_edit,
                local_size, local_mtime_ns, sync_state, pin_mode, is_pinned_offline, is_dirty, last_accessed_at
            ) VALUES (
                NULL, ?1, ?2, ?3,
                ?4, ?4, ?5, 0, 0,
                0, ?6, 0, 1,
                0, ?6, 'pending_up', ?7, ?8, 1, ?9
            )
            "#,
        )
        .bind(&parent.drive_id)
        .bind(parent_inode)
        .bind(&parent.file_id)
        .bind(posix_name)
        .bind(mime_type)
        .bind(now_ns)
        .bind(pin_mode)
        .bind(pinned_flag)
        .bind(now_secs)
        .execute(&mut *tx)
        .await?;

        let ino = res.last_insert_rowid();
        let item = fetch_active_item_tx(&mut tx, ino)
            .await?
            .ok_or(StoreError::NotFound)?;
        tx.commit().await?;
        Ok(item)
    }

    pub async fn create_local_dir(
        &self,
        parent_inode: i64,
        posix_name: &str,
        now_ns: i64,
    ) -> Result<DriveItemRecord, StoreError> {
        let now_secs = Utc::now().timestamp();
        let mut tx = self.writer.begin().await?;
        let parent = fetch_active_item_tx(&mut tx, parent_inode)
            .await?
            .ok_or(StoreError::NotFound)?;
        if !parent.is_folder {
            return Err(StoreError::NotDirectory);
        }
        if !parent.can_edit
            || matches!(
                parent_inode,
                INODE_MOUNT_ROOT | INODE_SHARED_DRIVES | INODE_SHARED_WITH_ME | INODE_COMPUTERS
            )
        {
            return Err(StoreError::PermissionDenied);
        }
        let exists: Option<i64> = sqlx::query_scalar(
            "SELECT inode FROM drive_items WHERE parent_inode = ?1 AND posix_name = ?2 AND trashed = 0",
        )
        .bind(parent_inode)
        .bind(posix_name)
        .fetch_optional(&mut *tx)
        .await?;
        if exists.is_some() {
            return Err(StoreError::AlreadyExists);
        }

        let (pin_mode, pinned_flag) = if parent.is_pinned_offline {
            ("inherited", 1i64)
        } else {
            ("none", 0i64)
        };

        let res = sqlx::query(
            r#"
            INSERT INTO drive_items (
                file_id, drive_id, parent_inode, parent_file_id,
                remote_name, posix_name, mime_type, is_folder, is_google_doc,
                remote_size, remote_mtime_ns, trashed, can_edit,
                local_size, local_mtime_ns, sync_state, pin_mode, is_pinned_offline, is_dirty, last_accessed_at
            ) VALUES (
                NULL, ?1, ?2, ?3,
                ?4, ?4, ?5, 1, 0,
                0, ?6, 0, 1,
                0, ?6, 'pending_up', ?7, ?8, 1, ?9
            )
            "#,
        )
        .bind(&parent.drive_id)
        .bind(parent_inode)
        .bind(&parent.file_id)
        .bind(posix_name)
        .bind(FOLDER_MIME_TYPE)
        .bind(now_ns)
        .bind(pin_mode)
        .bind(pinned_flag)
        .bind(now_secs)
        .execute(&mut *tx)
        .await?;

        let ino = res.last_insert_rowid();
        enqueue_transfer_tx(&mut tx, ino, "upload", 20, 0, 0).await?;
        let item = fetch_active_item_tx(&mut tx, ino)
            .await?
            .ok_or(StoreError::NotFound)?;
        tx.commit().await?;
        Ok(item)
    }

    pub async fn mark_item_dirty(
        &self,
        inode: i64,
        local_size: u64,
        local_mtime_ns: i64,
    ) -> Result<(), StoreError> {
        let now_secs = Utc::now().timestamp();
        // Strictly monotonic local_mtime_ns serves as an edit generation token so mid-upload
        // edits are always detected even within the same clock tick.
        sqlx::query(
            r#"
            UPDATE drive_items SET
                is_dirty = 1,
                local_size = ?2,
                local_mtime_ns = MAX(COALESCE(local_mtime_ns, 0) + 1, ?3),
                sync_state = 'pending_up',
                last_accessed_at = ?4
            WHERE inode = ?1
            "#,
        )
        .bind(inode)
        .bind(local_size as i64)
        .bind(local_mtime_ns)
        .bind(now_secs)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn update_item_mtime(&self, inode: i64, mtime_ns: i64) -> Result<(), StoreError> {
        sqlx::query("UPDATE drive_items SET local_mtime_ns = ?2, remote_mtime_ns = ?2 WHERE inode = ?1")
            .bind(inode)
            .bind(mtime_ns)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn unlink_item(
        &self,
        parent_inode: i64,
        posix_name: &str,
    ) -> Result<UnlinkOutcome, StoreError> {
        let mut tx = self.writer.begin().await?;
        let parent = fetch_active_item_tx(&mut tx, parent_inode)
            .await?
            .ok_or(StoreError::NotFound)?;
        if !parent.can_edit || parent_inode == INODE_MOUNT_ROOT {
            return Err(StoreError::PermissionDenied);
        }
        let item = lookup_child_tx(&mut tx, parent_inode, posix_name)
            .await?
            .ok_or(StoreError::NotFound)?;
        if item.inode <= 5 {
            return Err(StoreError::PermissionDenied);
        }
        if item.is_folder {
            return Err(StoreError::IsDirectory);
        }

        sqlx::query("UPDATE drive_items SET trashed = 1, is_dirty = 0, sync_state = 'pending_up' WHERE inode = ?1")
            .bind(item.inode)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction != 'delete_remote'")
            .bind(item.inode)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
            .bind(item.inode)
            .execute(&mut *tx)
            .await?;

        let had_remote_id = item.file_id.is_some();
        if had_remote_id {
            enqueue_transfer_tx(&mut tx, item.inode, "delete_remote", 30, 0, 0).await?;
        }
        tx.commit().await?;
        Ok(UnlinkOutcome {
            inode: item.inode,
            had_remote_id,
        })
    }

    pub async fn rmdir_item(
        &self,
        parent_inode: i64,
        posix_name: &str,
    ) -> Result<UnlinkOutcome, StoreError> {
        let mut tx = self.writer.begin().await?;
        let parent = fetch_active_item_tx(&mut tx, parent_inode)
            .await?
            .ok_or(StoreError::NotFound)?;
        if !parent.can_edit || parent_inode == INODE_MOUNT_ROOT {
            return Err(StoreError::PermissionDenied);
        }
        let item = lookup_child_tx(&mut tx, parent_inode, posix_name)
            .await?
            .ok_or(StoreError::NotFound)?;
        if item.inode <= 5 {
            return Err(StoreError::PermissionDenied);
        }
        if !item.is_folder {
            return Err(StoreError::NotDirectory);
        }
        let child_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM drive_items WHERE parent_inode = ?1 AND trashed = 0",
        )
        .bind(item.inode)
        .fetch_one(&mut *tx)
        .await?;
        if child_count > 0 {
            return Err(StoreError::NotEmpty);
        }

        sqlx::query("UPDATE drive_items SET trashed = 1, is_dirty = 0, sync_state = 'pending_up' WHERE inode = ?1")
            .bind(item.inode)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction != 'delete_remote'")
            .bind(item.inode)
            .execute(&mut *tx)
            .await?;

        let had_remote_id = item.file_id.is_some();
        if had_remote_id {
            enqueue_transfer_tx(&mut tx, item.inode, "delete_remote", 30, 0, 0).await?;
        }
        tx.commit().await?;
        Ok(UnlinkOutcome {
            inode: item.inode,
            had_remote_id,
        })
    }

    /// Renames or moves an item, implementing Spec §4.4 atomic-save `file_id` preservation
    /// when a newly created unsynced temp file (`file_id IS NULL`) overwrites a tracked file.
    pub async fn rename_item(
        &self,
        old_parent: i64,
        old_name: &str,
        new_parent: i64,
        new_name: &str,
        noreplace: bool,
    ) -> Result<RenameOutcome, StoreError> {
        let mut tx = self.writer.begin().await?;
        let old_parent_item = fetch_active_item_tx(&mut tx, old_parent)
            .await?
            .ok_or(StoreError::NotFound)?;
        let new_parent_item = fetch_active_item_tx(&mut tx, new_parent)
            .await?
            .ok_or(StoreError::NotFound)?;
        if !old_parent_item.can_edit
            || !new_parent_item.can_edit
            || matches!(old_parent, INODE_MOUNT_ROOT | INODE_COMPUTERS)
            || matches!(
                new_parent,
                INODE_MOUNT_ROOT | INODE_SHARED_DRIVES | INODE_SHARED_WITH_ME | INODE_COMPUTERS
            )
        {
            return Err(StoreError::PermissionDenied);
        }

        let source = lookup_child_tx(&mut tx, old_parent, old_name)
            .await?
            .ok_or(StoreError::NotFound)?;
        if source.inode <= 5 {
            return Err(StoreError::PermissionDenied);
        }
        if source.drive_id != new_parent_item.drive_id {
            return Err(StoreError::CrossDevice);
        }

        if old_parent == new_parent && old_name == new_name {
            tx.commit().await?;
            return Ok(RenameOutcome {
                source_inode: source.inode,
                atomic_replaced_target: None,
                overwritten_inode: None,
                needs_upload: false,
            });
        }

        // Prevent moving a folder into itself or one of its own descendants (EINVAL)
        if source.is_folder && old_parent != new_parent {
            let mut cur = Some(new_parent);
            let mut depth = 0usize;
            while let Some(ino) = cur {
                if ino == source.inode {
                    return Err(StoreError::InvalidInput);
                }
                if ino == INODE_MOUNT_ROOT || depth >= 128 {
                    break;
                }
                cur = sqlx::query_scalar("SELECT parent_inode FROM drive_items WHERE inode = ?1")
                    .bind(ino)
                    .fetch_optional(&mut *tx)
                    .await?
                    .flatten();
                depth += 1;
            }
        }

        let target = lookup_child_tx(&mut tx, new_parent, new_name).await?;
        if let Some(ref tgt) = target {
            if noreplace {
                return Err(StoreError::AlreadyExists);
            }
            if tgt.inode <= 5 {
                return Err(StoreError::PermissionDenied);
            }
            if source.is_folder && !tgt.is_folder {
                return Err(StoreError::NotDirectory);
            }
            if !source.is_folder && tgt.is_folder {
                return Err(StoreError::IsDirectory);
            }
            if tgt.is_folder {
                let child_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM drive_items WHERE parent_inode = ?1 AND trashed = 0",
                )
                .bind(tgt.inode)
                .fetch_one(&mut *tx)
                .await?;
                if child_count > 0 {
                    return Err(StoreError::NotEmpty);
                }
            }
        }

        // Spec §4.4: Atomic-save file_id preservation (e.g. Vim / LibreOffice / VS Code).
        // Never hijack a Google Workspace stub, shortcut, or read-only file.
        if source.file_id.is_none() && !source.is_folder {
            if let Some(ref tgt) = target {
                if tgt.file_id.is_some()
                    && !tgt.is_folder
                    && !tgt.is_google_doc
                    && tgt.mime_type != SHORTCUT_MIME_TYPE
                    && tgt.can_edit
                {
                    let preserved_pin_mode = if tgt.pin_mode == "explicit" {
                        "explicit"
                    } else if tgt.is_pinned_offline || new_parent_item.is_pinned_offline {
                        "inherited"
                    } else {
                        "none"
                    };
                    let preserved_pinned = if preserved_pin_mode != "none" { 1i64 } else { 0i64 };

                    // Detach target's file_id and mark target trashed (open FDs on target keep reading old blob)
                    sqlx::query(
                        "UPDATE drive_items SET file_id = NULL, trashed = 1, is_dirty = 0 WHERE inode = ?1",
                    )
                    .bind(tgt.inode)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1")
                        .bind(tgt.inode)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
                        .bind(tgt.inode)
                        .execute(&mut *tx)
                        .await?;

                    // Transfer Drive identity & metadata onto the new blob's inode
                    sqlx::query(
                        r#"
                        UPDATE drive_items SET
                            file_id = ?2,
                            drive_id = ?3,
                            parent_inode = ?4,
                            parent_file_id = ?5,
                            remote_name = ?6,
                            posix_name = ?6,
                            head_revision_id = ?7,
                            base_name = ?8,
                            base_parent_id = ?9,
                            base_md5 = ?10,
                            base_revision_id = ?11,
                            web_view_link = ?12,
                            resource_key = ?13,
                            pin_mode = ?14,
                            is_pinned_offline = ?15,
                            is_dirty = 1,
                            sync_state = 'pending_up'
                        WHERE inode = ?1
                        "#,
                    )
                    .bind(source.inode)
                    .bind(&tgt.file_id)
                    .bind(&tgt.drive_id)
                    .bind(new_parent)
                    .bind(&new_parent_item.file_id)
                    .bind(new_name)
                    .bind(&tgt.head_revision_id)
                    .bind(&tgt.base_name)
                    .bind(&tgt.base_parent_id)
                    .bind(&tgt.base_md5)
                    .bind(tgt.base_revision_id.as_deref().or(tgt.head_revision_id.as_deref()))
                    .bind(&tgt.web_view_link)
                    .bind(&tgt.resource_key)
                    .bind(preserved_pin_mode)
                    .bind(preserved_pinned)
                    .execute(&mut *tx)
                    .await?;

                    tx.commit().await?;
                    return Ok(RenameOutcome {
                        source_inode: source.inode,
                        atomic_replaced_target: Some(tgt.inode),
                        overwritten_inode: None,
                        needs_upload: true,
                    });
                }
            }
        }

        // Standard rename / move (optionally overwriting a target)
        let mut overwritten_inode = None;
        if let Some(ref tgt) = target {
            sqlx::query("UPDATE drive_items SET trashed = 1, is_dirty = 0 WHERE inode = ?1")
                .bind(tgt.inode)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction != 'delete_remote'")
                .bind(tgt.inode)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
                .bind(tgt.inode)
                .execute(&mut *tx)
                .await?;
            if tgt.file_id.is_some() {
                enqueue_transfer_tx(&mut tx, tgt.inode, "delete_remote", 30, 0, 0).await?;
            }
            overwritten_inode = Some(tgt.inode);
        }

        let (new_pin_mode, new_pinned, pin_transition) = if new_parent_item.is_pinned_offline {
            if source.pin_mode == "none" {
                ("inherited", 1i64, 1i8)
            } else {
                (source.pin_mode.as_str(), 1i64, 0i8)
            }
        } else if source.pin_mode == "inherited" {
            ("none", 0i64, -1i8)
        } else {
            (
                source.pin_mode.as_str(),
                if source.is_pinned_offline { 1i64 } else { 0i64 },
                0i8,
            )
        };

        let next_sync_state = if source.file_id.is_some() || source.is_dirty {
            "pending_up"
        } else {
            source.sync_state.as_str()
        };

        sqlx::query(
            r#"
            UPDATE drive_items SET
                parent_inode = ?2,
                parent_file_id = ?3,
                remote_name = ?4,
                posix_name = ?4,
                pin_mode = ?5,
                is_pinned_offline = ?6,
                sync_state = ?7
            WHERE inode = ?1
            "#,
        )
        .bind(source.inode)
        .bind(new_parent)
        .bind(&new_parent_item.file_id)
        .bind(new_name)
        .bind(new_pin_mode)
        .bind(new_pinned)
        .bind(next_sync_state)
        .execute(&mut *tx)
        .await?;

        if pin_transition == 1 {
            if !source.is_folder && !source.is_google_doc && source.file_id.is_some() && source.remote_size > 0 {
                enqueue_transfer_tx(&mut tx, source.inode, "download", 60, source.remote_size, 0).await?;
            } else if source.is_folder {
                propagate_inherited_pin_tx(&mut tx, source.inode).await?;
            }
        } else if pin_transition == -1 {
            sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction = 'download'")
                .bind(source.inode)
                .execute(&mut *tx)
                .await?;
            if source.is_folder {
                clear_inherited_pin_tx(&mut tx, source.inode).await?;
            }
        }

        if source.file_id.is_some() {
            enqueue_transfer_tx(&mut tx, source.inode, "move_remote", 30, 0, 0).await?;
        }
        tx.commit().await?;
        Ok(RenameOutcome {
            source_inode: source.inode,
            atomic_replaced_target: None,
            overwritten_inode,
            needs_upload: source.is_dirty,
        })
    }

    pub async fn delete_unlinked_local_item(&self, inode: i64) -> Result<(), StoreError> {
        // Guard against ON DELETE CASCADE deleting children that may have pending delete_remote
        // jobs or active open-unlinked file descriptors.
        sqlx::query(
            r#"
            DELETE FROM drive_items
            WHERE inode = ?1 AND trashed = 1 AND file_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM drive_items c WHERE c.parent_inode = ?1)
            "#,
        )
        .bind(inode)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn enqueue_transfer(
        &self,
        inode: i64,
        direction: &str,
        priority: i64,
        total_bytes: u64,
        delay_secs: i64,
    ) -> Result<i64, StoreError> {
        let mut tx = self.writer.begin().await?;
        let id = enqueue_transfer_tx(&mut tx, inode, direction, priority, total_bytes, delay_secs).await?;
        tx.commit().await?;
        Ok(id)
    }

    pub async fn next_due_transfer(&self, now_unix: i64) -> Result<Option<TransferJob>, StoreError> {
        let row = sqlx::query(
            r#"
            SELECT id, inode, direction, priority, resumable_uri, bytes_transferred,
                   total_bytes, retry_count, next_retry_at, last_error, created_at
            FROM transfer_queue
            WHERE next_retry_at <= ?1
            ORDER BY priority ASC, id ASC
            LIMIT 1
            "#,
        )
        .bind(now_unix)
        .fetch_optional(&self.readers)
        .await?;
        row.map(row_to_transfer).transpose()
    }

    pub async fn next_pending_transfer_time(&self) -> Result<Option<i64>, StoreError> {
        let ts: Option<i64> = sqlx::query_scalar("SELECT MIN(next_retry_at) FROM transfer_queue")
            .fetch_one(&self.readers)
            .await?;
        Ok(ts)
    }

    pub async fn update_transfer_session(
        &self,
        id: i64,
        resumable_uri: Option<&str>,
        bytes_transferred: u64,
        total_bytes: u64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            r#"
            UPDATE transfer_queue SET
                resumable_uri = ?2,
                bytes_transferred = ?3,
                total_bytes = ?4
            WHERE id = ?1
            "#,
        )
        .bind(id)
        .bind(resumable_uri)
        .bind(bytes_transferred as i64)
        .bind(total_bytes as i64)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn reschedule_transfer(
        &self,
        id: i64,
        retry_count: i64,
        next_retry_at: i64,
        last_error: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            r#"
            UPDATE transfer_queue SET
                retry_count = ?2,
                next_retry_at = ?3,
                last_error = ?4
            WHERE id = ?1
            "#,
        )
        .bind(id)
        .bind(retry_count)
        .bind(next_retry_at)
        .bind(last_error)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn complete_transfer(&self, id: i64) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM transfer_queue WHERE id = ?1")
            .bind(id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    /// Atomically finalizes a completed upload inside one SQLite transaction:
    /// - If the item was unlinked mid-upload, stores its remote `file_id` and queues `delete_remote`
    ///   so it is never resurrected on the next poll.
    /// - If the item was edited again mid-upload (`local_mtime_ns != expected_local_mtime_ns`),
    ///   persists the new `file_id`/revision while keeping `is_dirty = 1` and resetting the queue row
    ///   for a fresh upload pass instead of dropping the newer edit.
    /// - Otherwise marks `synced`, refreshes `cache_extents`, and deletes `job_id`.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_upload(
        &self,
        job_id: i64,
        inode: i64,
        file: &DriveFile,
        local_md5: Option<&str>,
        local_size: u64,
        local_mtime_ns: i64,
        expected_local_mtime_ns: Option<i64>,
        chunk_size: u64,
    ) -> Result<UploadFinalizeOutcome, StoreError> {
        let mut tx = self.writer.begin().await?;
        let current = fetch_any_item_tx(&mut tx, inode).await?;

        let parent_id = file.parents.first().cloned();
        let remote_size = file
            .size
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(local_size as i64);
        let remote_md5 = file.md5_checksum.as_deref().or(local_md5);

        let Some(cur) = current else {
            sqlx::query("DELETE FROM transfer_queue WHERE id = ?1")
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(UploadFinalizeOutcome::UnlinkedMidUpload);
        };

        if cur.trashed {
            sqlx::query("UPDATE drive_items SET file_id = COALESCE(file_id, ?2) WHERE inode = ?1")
                .bind(inode)
                .bind(&file.id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM transfer_queue WHERE id = ?1")
                .bind(job_id)
                .execute(&mut *tx)
                .await?;
            enqueue_transfer_tx(&mut tx, inode, "delete_remote", 30, 0, 0).await?;
            tx.commit().await?;
            return Ok(UploadFinalizeOutcome::UnlinkedMidUpload);
        }

        let edited_concurrently =
            expected_local_mtime_ns.is_some() && cur.local_mtime_ns != expected_local_mtime_ns;
        if edited_concurrently {
            sqlx::query(
                r#"
                UPDATE drive_items SET
                    file_id = ?2,
                    parent_file_id = COALESCE(?3, parent_file_id),
                    head_revision_id = ?4,
                    base_revision_id = ?4,
                    web_view_link = COALESCE(?5, web_view_link),
                    resource_key = COALESCE(?6, resource_key),
                    is_dirty = 1,
                    sync_state = 'pending_up'
                WHERE inode = ?1
                "#,
            )
            .bind(inode)
            .bind(&file.id)
            .bind(&parent_id)
            .bind(&file.head_revision_id)
            .bind(&file.web_view_link)
            .bind(&file.resource_key)
            .execute(&mut *tx)
            .await?;
            let now = Utc::now().timestamp();
            sqlx::query(
                "UPDATE transfer_queue SET resumable_uri = NULL, bytes_transferred = 0, total_bytes = ?2, next_retry_at = ?3 WHERE id = ?1",
            )
            .bind(job_id)
            .bind(cur.effective_size() as i64)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(UploadFinalizeOutcome::EditedMidUpload);
        }

        sqlx::query(
            r#"
            UPDATE drive_items SET
                file_id = ?2,
                parent_file_id = COALESCE(?3, parent_file_id),
                remote_name = ?4,
                remote_size = ?5,
                remote_md5 = ?6,
                remote_mtime_ns = ?7,
                head_revision_id = ?8,
                web_view_link = COALESCE(?9, web_view_link),
                resource_key = COALESCE(?10, resource_key),
                base_name = ?4,
                base_parent_id = COALESCE(?3, parent_file_id),
                base_md5 = ?6,
                base_mtime_ns = ?7,
                base_revision_id = ?8,
                local_size = ?5,
                local_md5 = ?11,
                is_dirty = 0,
                sync_state = 'synced'
            WHERE inode = ?1
            "#,
        )
        .bind(inode)
        .bind(&file.id)
        .bind(&parent_id)
        .bind(&file.name)
        .bind(remote_size)
        .bind(remote_md5)
        .bind(local_mtime_ns)
        .bind(&file.head_revision_id)
        .bind(&file.web_view_link)
        .bind(&file.resource_key)
        .bind(local_md5)
        .execute(&mut *tx)
        .await?;

        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
            .bind(inode)
            .execute(&mut *tx)
            .await?;
        if local_size > 0 && chunk_size > 0 {
            let now = Utc::now().timestamp();
            let chunks = local_size.div_ceil(chunk_size);
            for idx in 0..chunks {
                let start = idx * chunk_size;
                let len = (local_size - start).min(chunk_size);
                sqlx::query(
                    r#"
                    INSERT INTO cache_extents (inode, chunk_index, byte_length, revision_id, last_read_at)
                    VALUES (?1, ?2, ?3, ?4, ?5)
                    "#,
                )
                .bind(inode)
                .bind(idx as i64)
                .bind(len as i64)
                .bind(&file.head_revision_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }

        sqlx::query("DELETE FROM transfer_queue WHERE id = ?1")
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(UploadFinalizeOutcome::Synced)
    }

    pub async fn mark_upload_complete(
        &self,
        inode: i64,
        file: &DriveFile,
        local_md5: Option<&str>,
        local_size: u64,
        local_mtime_ns: i64,
    ) -> Result<(), StoreError> {
        let parent_id = file.parents.first().cloned();
        let remote_size = file
            .size
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(local_size as i64);
        let remote_md5 = file.md5_checksum.as_deref().or(local_md5);
        sqlx::query(
            r#"
            UPDATE drive_items SET
                file_id = ?2,
                parent_file_id = COALESCE(?3, parent_file_id),
                remote_name = ?4,
                remote_size = ?5,
                remote_md5 = ?6,
                remote_mtime_ns = ?7,
                head_revision_id = ?8,
                web_view_link = COALESCE(?9, web_view_link),
                resource_key = COALESCE(?10, resource_key),
                base_name = ?4,
                base_parent_id = COALESCE(?3, parent_file_id),
                base_md5 = ?6,
                base_mtime_ns = ?7,
                base_revision_id = ?8,
                local_size = ?5,
                local_md5 = ?11,
                is_dirty = 0,
                sync_state = 'synced'
            WHERE inode = ?1
            "#,
        )
        .bind(inode)
        .bind(&file.id)
        .bind(&parent_id)
        .bind(&file.name)
        .bind(remote_size)
        .bind(remote_md5)
        .bind(local_mtime_ns)
        .bind(&file.head_revision_id)
        .bind(&file.web_view_link)
        .bind(&file.resource_key)
        .bind(local_md5)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn mark_move_complete(&self, inode: i64, file: &DriveFile) -> Result<(), StoreError> {
        let parent_id = file.parents.first().cloned();
        sqlx::query(
            r#"
            UPDATE drive_items SET
                remote_name = ?2,
                parent_file_id = COALESCE(?3, parent_file_id),
                base_name = ?2,
                base_parent_id = COALESCE(?3, parent_file_id),
                head_revision_id = COALESCE(?4, head_revision_id),
                sync_state = CASE WHEN is_dirty = 1 THEN 'pending_up' ELSE 'synced' END
            WHERE inode = ?1
            "#,
        )
        .bind(inode)
        .bind(&file.name)
        .bind(&parent_id)
        .bind(&file.head_revision_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_item_sync_state(&self, inode: i64, state: &str) -> Result<(), StoreError> {
        sqlx::query("UPDATE drive_items SET sync_state = ?2 WHERE inode = ?1")
            .bind(inode)
            .bind(state)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    /// Recursively sets offline pinning per Spec §4.3:
    /// - Pinning a folder sets `explicit` on the folder and `inherited` on all unpinned descendants,
    ///   queueing background chunk hydration (`download`) for cloud files.
    /// - Unpinning a folder clears only `inherited` descendants while preserving `explicit` subtrees.
    pub async fn set_offline_pin(&self, inode: i64, pinned: bool) -> Result<Vec<PinChange>, StoreError> {
        let mut tx = self.writer.begin().await?;
        let target = fetch_active_item_tx(&mut tx, inode)
            .await?
            .ok_or(StoreError::NotFound)?;
        let mut changes = Vec::new();

        if pinned {
            sqlx::query(
                "UPDATE drive_items SET pin_mode = 'explicit', is_pinned_offline = 1 WHERE inode = ?1",
            )
            .bind(inode)
            .execute(&mut *tx)
            .await?;
            changes.push(PinChange {
                inode,
                sync_state: target.sync_state.clone(),
                is_pinned_offline: true,
            });

            if !target.is_folder && !target.is_google_doc && target.file_id.is_some() && target.remote_size > 0 {
                enqueue_transfer_tx(&mut tx, inode, "download", 60, target.remote_size, 0).await?;
            }

            if target.is_folder {
                let descendants = sqlx::query(
                    r#"
                    WITH RECURSIVE sub(inode, is_folder, is_google_doc, file_id, remote_size, pin_mode, sync_state, depth) AS (
                        SELECT inode, is_folder, is_google_doc, file_id, remote_size, pin_mode, sync_state, 0
                        FROM drive_items WHERE parent_inode = ?1 AND trashed = 0
                        UNION ALL
                        SELECT d.inode, d.is_folder, d.is_google_doc, d.file_id, d.remote_size, d.pin_mode, d.sync_state, s.depth + 1
                        FROM drive_items d
                        JOIN sub s ON d.parent_inode = s.inode
                        WHERE d.trashed = 0 AND s.depth < 128
                    )
                    SELECT inode, is_folder, is_google_doc, file_id, remote_size, pin_mode, sync_state FROM sub
                    "#,
                )
                .bind(inode)
                .fetch_all(&mut *tx)
                .await?;

                for row in descendants {
                    let desc_ino: i64 = row.try_get("inode")?;
                    let is_folder: i64 = row.try_get("is_folder")?;
                    let is_gdoc: i64 = row.try_get("is_google_doc")?;
                    let file_id: Option<String> = row.try_get("file_id")?;
                    let remote_size: i64 = row.try_get("remote_size")?;
                    let pin_mode: String = row.try_get("pin_mode")?;
                    let sync_state: String = row.try_get("sync_state")?;

                    if pin_mode == "none" {
                        sqlx::query(
                            "UPDATE drive_items SET pin_mode = 'inherited', is_pinned_offline = 1 WHERE inode = ?1",
                        )
                        .bind(desc_ino)
                        .execute(&mut *tx)
                        .await?;
                        changes.push(PinChange {
                            inode: desc_ino,
                            sync_state,
                            is_pinned_offline: true,
                        });
                    }
                    if is_folder == 0 && is_gdoc == 0 && file_id.is_some() && remote_size > 0 {
                        enqueue_transfer_tx(&mut tx, desc_ino, "download", 60, remote_size as u64, 0)
                            .await?;
                    }
                }
            }
        } else {
            sqlx::query(
                "UPDATE drive_items SET pin_mode = 'none', is_pinned_offline = 0 WHERE inode = ?1",
            )
            .bind(inode)
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction = 'download'")
                .bind(inode)
                .execute(&mut *tx)
                .await?;
            changes.push(PinChange {
                inode,
                sync_state: target.sync_state.clone(),
                is_pinned_offline: false,
            });

            if target.is_folder {
                // Only traverse inherited (non-explicit) subtrees so explicitly pinned children stay pinned!
                let descendants = sqlx::query(
                    r#"
                    WITH RECURSIVE sub(inode, pin_mode, sync_state, depth) AS (
                        SELECT inode, pin_mode, sync_state, 0
                        FROM drive_items
                        WHERE parent_inode = ?1 AND trashed = 0 AND pin_mode != 'explicit'
                        UNION ALL
                        SELECT d.inode, d.pin_mode, d.sync_state, s.depth + 1
                        FROM drive_items d
                        JOIN sub s ON d.parent_inode = s.inode
                        WHERE d.trashed = 0 AND d.pin_mode != 'explicit' AND s.depth < 128
                    )
                    SELECT inode, pin_mode, sync_state FROM sub WHERE pin_mode = 'inherited'
                    "#,
                )
                .bind(inode)
                .fetch_all(&mut *tx)
                .await?;

                for row in descendants {
                    let desc_ino: i64 = row.try_get("inode")?;
                    let sync_state: String = row.try_get("sync_state")?;
                    sqlx::query(
                        "UPDATE drive_items SET pin_mode = 'none', is_pinned_offline = 0 WHERE inode = ?1",
                    )
                    .bind(desc_ino)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction = 'download'")
                        .bind(desc_ino)
                        .execute(&mut *tx)
                        .await?;
                    changes.push(PinChange {
                        inode: desc_ino,
                        sync_state,
                        is_pinned_offline: false,
                    });
                }
            }
        }

        tx.commit().await?;
        Ok(changes)
    }

    pub async fn list_evictable_extents(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<CachedExtentRow>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT c.inode, c.chunk_index, c.byte_length
            FROM cache_extents c
            JOIN drive_items d ON d.inode = c.inode
            WHERE d.is_pinned_offline = 0 AND d.is_dirty = 0
            ORDER BY c.last_read_at ASC, d.last_accessed_at ASC, c.chunk_index ASC
            LIMIT ?1 OFFSET ?2
            "#,
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.readers)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(CachedExtentRow {
                inode: row.try_get("inode")?,
                chunk_index: row.try_get::<i64, _>("chunk_index")?.max(0) as u64,
                byte_length: row.try_get::<i64, _>("byte_length")?.max(0) as u64,
            });
        }
        Ok(out)
    }

    /// Atomically verifies `is_dirty = 0 AND is_pinned_offline = 0` before deleting a single
    /// cached extent. Returns `Ok(None)` if the inode became dirty/pinned, or `Ok(Some(empty_after))`.
    pub async fn delete_clean_cached_extent(
        &self,
        inode: i64,
        chunk_index: u64,
    ) -> Result<Option<bool>, StoreError> {
        let mut tx = self.writer.begin().await?;
        let clean: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM drive_items WHERE inode = ?1 AND is_dirty = 0 AND is_pinned_offline = 0",
        )
        .bind(inode)
        .fetch_optional(&mut *tx)
        .await?;
        if clean.is_none() {
            tx.commit().await?;
            return Ok(None);
        }
        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1 AND chunk_index = ?2")
            .bind(inode)
            .bind(chunk_index as i64)
            .execute(&mut *tx)
            .await?;
        let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM cache_extents WHERE inode = ?1")
            .bind(inode)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(remaining == 0))
    }

    pub async fn list_clean_cached_inodes(&self) -> Result<Vec<(i64, u64)>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT c.inode, COALESCE(SUM(c.byte_length), 0) AS total
            FROM cache_extents c
            JOIN drive_items d ON d.inode = c.inode
            WHERE d.is_pinned_offline = 0 AND d.is_dirty = 0
            GROUP BY c.inode
            "#,
        )
        .fetch_all(&self.readers)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push((
                row.try_get("inode")?,
                row.try_get::<i64, _>("total")?.max(0) as u64,
            ));
        }
        Ok(out)
    }

    /// Atomically verifies `is_dirty = 0 AND is_pinned_offline = 0` before clearing extents.
    /// Returns `Ok(None)` if the inode became dirty or pinned concurrently.
    pub async fn delete_clean_extents_for_inode(&self, inode: i64) -> Result<Option<u64>, StoreError> {
        let mut tx = self.writer.begin().await?;
        let clean: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM drive_items WHERE inode = ?1 AND is_dirty = 0 AND is_pinned_offline = 0",
        )
        .bind(inode)
        .fetch_optional(&mut *tx)
        .await?;
        if clean.is_none() {
            tx.commit().await?;
            return Ok(None);
        }
        let freed: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(byte_length), 0) FROM cache_extents WHERE inode = ?1",
        )
        .bind(inode)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
            .bind(inode)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(freed.max(0) as u64))
    }

    pub async fn delete_all_extents_for_inode(&self, inode: i64) -> Result<u64, StoreError> {
        let mut tx = self.writer.begin().await?;
        let freed: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(byte_length), 0) FROM cache_extents WHERE inode = ?1",
        )
        .bind(inode)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
            .bind(inode)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(freed.max(0) as u64)
    }

    pub async fn replace_cached_extents_for_inode(
        &self,
        inode: i64,
        chunk_size: u64,
        total_size: u64,
        revision_id: Option<&str>,
    ) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        let mut tx = self.writer.begin().await?;
        sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
            .bind(inode)
            .execute(&mut *tx)
            .await?;
        if total_size > 0 && chunk_size > 0 {
            let chunks = total_size.div_ceil(chunk_size);
            for idx in 0..chunks {
                let start = idx * chunk_size;
                let len = (total_size - start).min(chunk_size);
                sqlx::query(
                    r#"
                    INSERT INTO cache_extents (inode, chunk_index, byte_length, revision_id, last_read_at)
                    VALUES (?1, ?2, ?3, ?4, ?5)
                    "#,
                )
                .bind(inode)
                .bind(idx as i64)
                .bind(len as i64)
                .bind(revision_id)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Records an unresolved conflict if one does not already exist for `(inode, remote_revision_id)`,
    /// sets `sync_state = 'conflict'`, and removes pending `"upload"` jobs so the worker does not
    /// re-detect and duplicate the conflict. Returns `Ok(Some(info))` when newly inserted.
    pub async fn record_conflict(
        &self,
        inode: i64,
        conflict_type: &str,
        local_copy_path: &str,
        remote_revision_id: Option<&str>,
        local_md5: Option<&str>,
    ) -> Result<Option<ConflictInfo>, StoreError> {
        let now = Utc::now().timestamp();
        let mut tx = self.writer.begin().await?;
        let item = fetch_any_item_tx(&mut tx, inode)
            .await?
            .ok_or(StoreError::NotFound)?;

        sqlx::query("UPDATE drive_items SET sync_state = 'conflict', local_md5 = COALESCE(?2, local_md5) WHERE inode = ?1")
            .bind(inode)
            .bind(local_md5)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction = 'upload'")
            .bind(inode)
            .execute(&mut *tx)
            .await?;

        let existing: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM conflicts WHERE inode = ?1 AND resolved = 0 AND remote_revision_id IS ?2 LIMIT 1",
        )
        .bind(inode)
        .bind(remote_revision_id)
        .fetch_optional(&mut *tx)
        .await?;

        if existing.is_some() {
            tx.commit().await?;
            return Ok(None);
        }

        let res = sqlx::query(
            r#"
            INSERT INTO conflicts (inode, conflict_type, local_copy_path, remote_revision_id, detected_at, resolved)
            VALUES (?1, ?2, ?3, ?4, ?5, 0)
            "#,
        )
        .bind(inode)
        .bind(conflict_type)
        .bind(local_copy_path)
        .bind(remote_revision_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let id = res.last_insert_rowid();
        tx.commit().await?;

        Ok(Some(ConflictInfo {
            id,
            account_id: self.account_id.clone(),
            inode,
            file_name: item.posix_name,
            conflict_type: conflict_type.into(),
            local_copy_path: local_copy_path.into(),
            local_size_bytes: item.local_size.unwrap_or(item.remote_size),
            local_mtime_secs: item.local_mtime_ns.unwrap_or(item.remote_mtime_ns) / 1_000_000_000,
            local_md5: local_md5
                .map(str::to_string)
                .or(item.local_md5)
                .unwrap_or_default(),
            remote_revision_id: remote_revision_id.unwrap_or_default().into(),
            remote_size_bytes: item.remote_size,
            remote_mtime_secs: item.remote_mtime_ns / 1_000_000_000,
            remote_md5: item.remote_md5.unwrap_or_default(),
            detected_at_secs: now,
        }))
    }

    pub async fn list_unresolved_conflicts(&self) -> Result<Vec<ConflictInfo>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT c.id, c.inode, c.conflict_type, c.local_copy_path,
                   COALESCE(c.remote_revision_id, '') AS remote_revision_id,
                   c.detected_at,
                   d.posix_name,
                   COALESCE(d.local_size, d.remote_size) AS local_size,
                   COALESCE(d.local_mtime_ns, d.remote_mtime_ns) AS local_mtime_ns,
                   COALESCE(d.local_md5, '') AS local_md5,
                   d.remote_size,
                   d.remote_mtime_ns,
                   COALESCE(d.remote_md5, '') AS remote_md5
            FROM conflicts c
            JOIN drive_items d ON d.inode = c.inode
            WHERE c.resolved = 0
            ORDER BY c.detected_at DESC
            "#,
        )
        .fetch_all(&self.readers)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ConflictInfo {
                id: row.try_get("id")?,
                account_id: self.account_id.clone(),
                inode: row.try_get("inode")?,
                file_name: row.try_get("posix_name")?,
                conflict_type: row.try_get("conflict_type")?,
                local_copy_path: row.try_get("local_copy_path")?,
                local_size_bytes: row.try_get::<i64, _>("local_size")?.max(0) as u64,
                local_mtime_secs: row.try_get::<i64, _>("local_mtime_ns")? / 1_000_000_000,
                local_md5: row.try_get("local_md5")?,
                remote_revision_id: row.try_get("remote_revision_id")?,
                remote_size_bytes: row.try_get::<i64, _>("remote_size")?.max(0) as u64,
                remote_mtime_secs: row.try_get::<i64, _>("remote_mtime_ns")? / 1_000_000_000,
                remote_md5: row.try_get("remote_md5")?,
                detected_at_secs: row.try_get("detected_at")?,
            });
        }
        Ok(out)
    }

    /// Resolves an unresolved conflict (`keep_local`, `keep_remote`, or `keep_both`).
    /// Updates `drive_items`, enqueues the required upload/download transfer, and marks resolved.
    /// Returns `Err(StoreError::NotFound)` if no unresolved conflict with `conflict_id` exists.
    pub async fn resolve_conflict(
        &self,
        conflict_id: i64,
        resolution: &str,
    ) -> Result<(i64, Option<String>), StoreError> {
        let mut tx = self.writer.begin().await?;
        let row = sqlx::query(
            "SELECT inode, local_copy_path FROM conflicts WHERE id = ?1 AND resolved = 0",
        )
        .bind(conflict_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;

        let inode: i64 = row.try_get("inode")?;
        let local_copy_path: String = row.try_get("local_copy_path")?;
        let now = Utc::now().timestamp();

        match resolution {
            "keep_local" => {
                // Force local copy to win: mark dirty and enqueue upload overriding base revision.
                sqlx::query(
                    "UPDATE drive_items SET sync_state = 'pending_up', is_dirty = 1, base_revision_id = head_revision_id WHERE inode = ?1",
                )
                .bind(inode)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO transfer_queue (inode, direction, priority, next_retry_at, created_at) VALUES (?1, 'upload', 20, ?2, ?2)",
                )
                .bind(inode)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
            "keep_remote" | "keep_both" => {
                // For both `keep_remote` and `keep_both`, pull the latest remote version to the
                // original path; for `keep_both`, the caller keeps `local_copy_path` intact.
                sqlx::query(
                    "UPDATE drive_items SET sync_state = 'pending_down', is_dirty = 0, local_md5 = NULL WHERE inode = ?1",
                )
                .bind(inode)
                .execute(&mut *tx)
                .await?;
                sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
                    .bind(inode)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "INSERT INTO transfer_queue (inode, direction, priority, next_retry_at, created_at) VALUES (?1, 'download', 20, ?2, ?2)",
                )
                .bind(inode)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
            other => {
                return Err(StoreError::InvalidState(format!(
                    "unknown conflict resolution: {other}"
                )));
            }
        }

        sqlx::query("UPDATE conflicts SET resolved = 1 WHERE id = ?1")
            .bind(conflict_id)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        let copy = (!local_copy_path.is_empty()).then_some(local_copy_path);
        Ok((inode, copy))
    }

    pub async fn list_remote_folder_tree(
        &self,
        parent_file_id: &str,
    ) -> Result<Vec<RemoteFolderNode>, StoreError> {
        let rows = if parent_file_id.is_empty() || parent_file_id == "root" {
            sqlx::query(
                r#"
                SELECT p.inode, COALESCE(p.file_id, '') AS file_id,
                       COALESCE(p.parent_file_id, 'root') AS parent_file_id,
                       COALESCE(p.drive_id, '') AS drive_id,
                       p.posix_name, p.mirror_mode,
                       COALESCE(c.total, 0) AS item_count,
                       COALESCE(c.subdirs, 0) AS subdirs,
                       COALESCE(c.bytes, 0) AS bytes
                FROM drive_items p
                LEFT JOIN (
                    SELECT parent_inode,
                           COUNT(*) AS total,
                           SUM(CASE WHEN is_folder = 1 THEN 1 ELSE 0 END) AS subdirs,
                           COALESCE(SUM(remote_size), 0) AS bytes
                    FROM drive_items
                    WHERE trashed = 0
                    GROUP BY parent_inode
                ) c ON c.parent_inode = p.inode
                WHERE p.parent_inode = ?1 AND p.is_folder = 1 AND p.trashed = 0
                ORDER BY p.posix_name ASC
                "#,
            )
            .bind(INODE_MY_DRIVE)
            .fetch_all(&self.readers)
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT p.inode, COALESCE(p.file_id, '') AS file_id,
                       COALESCE(p.parent_file_id, '') AS parent_file_id,
                       COALESCE(p.drive_id, '') AS drive_id,
                       p.posix_name, p.mirror_mode,
                       COALESCE(c.total, 0) AS item_count,
                       COALESCE(c.subdirs, 0) AS subdirs,
                       COALESCE(c.bytes, 0) AS bytes
                FROM drive_items p
                LEFT JOIN (
                    SELECT parent_inode,
                           COUNT(*) AS total,
                           SUM(CASE WHEN is_folder = 1 THEN 1 ELSE 0 END) AS subdirs,
                           COALESCE(SUM(remote_size), 0) AS bytes
                    FROM drive_items
                    WHERE trashed = 0
                    GROUP BY parent_inode
                ) c ON c.parent_inode = p.inode
                WHERE p.parent_file_id = ?1 AND p.is_folder = 1 AND p.trashed = 0
                ORDER BY p.posix_name ASC
                "#,
            )
            .bind(parent_file_id)
            .fetch_all(&self.readers)
            .await?
        };

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let item_count: i64 = row.try_get("item_count")?;
            let subdirs: i64 = row.try_get("subdirs")?;
            let bytes: i64 = row.try_get("bytes")?;
            out.push(RemoteFolderNode {
                file_id: row.try_get("file_id")?,
                parent_file_id: row.try_get("parent_file_id")?,
                drive_id: row.try_get("drive_id")?,
                name: row.try_get("posix_name")?,
                size_bytes: bytes.max(0) as u64,
                item_count: item_count.max(0) as u64,
                has_children: subdirs > 0,
                mirror_mode: row.try_get("mirror_mode")?,
            });
        }
        Ok(out)
    }

    pub async fn set_selective_sync_rules(
        &self,
        root_id: i64,
        rules: &[SyncFilterRule],
    ) -> Result<(), StoreError> {
        let mut tx = self.writer.begin().await?;
        let exists: Option<i64> = sqlx::query_scalar("SELECT id FROM sync_roots WHERE id = ?1")
            .bind(root_id)
            .fetch_optional(&mut *tx)
            .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }

        // Reset stale mirror_mode on folders previously referenced by this root's rules.
        sqlx::query(
            "UPDATE drive_items SET mirror_mode = 'inherit' WHERE file_id IN (SELECT remote_folder_id FROM sync_filters WHERE sync_root_id = ?1)",
        )
        .bind(root_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query("DELETE FROM sync_filters WHERE sync_root_id = ?1")
            .bind(root_id)
            .execute(&mut *tx)
            .await?;

        let now = Utc::now().timestamp();
        for rule in rules {
            let rule_type = match rule.rule_type.as_str() {
                "include" | "exclude" => rule.rule_type.as_str(),
                other => {
                    return Err(StoreError::InvalidState(format!(
                        "invalid sync filter rule_type: {other}"
                    )))
                }
            };
            sqlx::query(
                "INSERT INTO sync_filters (sync_root_id, remote_folder_id, rule_type, recursive, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .bind(root_id)
            .bind(&rule.remote_folder_id)
            .bind(rule_type)
            .bind(if rule.recursive { 1i64 } else { 0i64 })
            .bind(now)
            .execute(&mut *tx)
            .await?;

            sqlx::query("UPDATE drive_items SET mirror_mode = ?1 WHERE file_id = ?2")
                .bind(rule_type)
                .bind(&rule.remote_folder_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_sync_filter_rules(
        &self,
        root_id: i64,
    ) -> Result<Vec<SyncFilterRule>, StoreError> {
        let rows = sqlx::query(
            "SELECT remote_folder_id, rule_type, recursive FROM sync_filters WHERE sync_root_id = ?1 ORDER BY id ASC",
        )
        .bind(root_id)
        .fetch_all(&self.readers)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(SyncFilterRule {
                remote_folder_id: row.try_get("remote_folder_id")?,
                rule_type: row.try_get("rule_type")?,
                recursive: row.try_get::<i64, _>("recursive")? != 0,
            });
        }
        Ok(out)
    }

    pub async fn add_sync_root(
        &self,
        root_type: &str,
        local_dir: &str,
        remote_folder_id: &str,
        direction: &str,
        device_uuid: Option<&str>,
    ) -> Result<i64, StoreError> {
        let id = sqlx::query_scalar::<_, i64>(
            r#"
            INSERT INTO sync_roots (root_type, local_dir, remote_folder_id, direction, device_uuid, enabled)
            VALUES (?1, ?2, ?3, ?4, ?5, 1)
            ON CONFLICT(local_dir) DO UPDATE SET
                root_type = excluded.root_type,
                remote_folder_id = excluded.remote_folder_id,
                direction = excluded.direction,
                device_uuid = excluded.device_uuid,
                enabled = 1
            RETURNING id
            "#,
        )
        .bind(root_type)
        .bind(local_dir)
        .bind(remote_folder_id)
        .bind(direction)
        .bind(device_uuid)
        .fetch_one(&self.writer)
        .await?;
        Ok(id)
    }

    pub async fn list_sync_roots(&self) -> Result<Vec<SyncRootDto>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT id, root_type, local_dir, remote_folder_id, direction,
                   COALESCE(device_uuid, '') AS device_uuid, enabled
            FROM sync_roots
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&self.readers)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let remote_folder_id: String = row.try_get("remote_folder_id")?;
            let remote_label = if remote_folder_id.is_empty() || remote_folder_id == "root" {
                "My Drive".to_string()
            } else {
                self.get_item_by_file_id(&remote_folder_id)
                    .await?
                    .map(|i| i.posix_name)
                    .unwrap_or_else(|| remote_folder_id.clone())
            };
            out.push(SyncRootDto {
                id: row.try_get("id")?,
                account_id: self.account_id.clone(),
                root_type: row.try_get("root_type")?,
                local_dir: row.try_get("local_dir")?,
                remote_folder_id,
                remote_label,
                direction: row.try_get("direction")?,
                device_uuid: row.try_get("device_uuid")?,
                enabled: row.try_get::<i64, _>("enabled")? != 0,
                item_count: 0,
            });
        }
        Ok(out)
    }

    pub async fn remove_sync_root(&self, root_id: i64) -> Result<Option<String>, StoreError> {
        let local_dir: Option<String> =
            sqlx::query_scalar("SELECT local_dir FROM sync_roots WHERE id = ?1")
                .bind(root_id)
                .fetch_optional(&self.writer)
                .await?;
        if local_dir.is_some() {
            sqlx::query("DELETE FROM sync_roots WHERE id = ?1")
                .bind(root_id)
                .execute(&self.writer)
                .await?;
        }
        Ok(local_dir)
    }

    pub async fn list_hybrid_and_backup_dirs(&self) -> Result<Vec<String>, StoreError> {
        let dirs = sqlx::query_scalar::<_, String>(
            "SELECT local_dir FROM sync_roots WHERE enabled = 1 AND root_type IN ('mirror_drive', 'hybrid_folder_mirror', 'local_backup', 'usb_backup') ORDER BY local_dir ASC",
        )
        .fetch_all(&self.readers)
        .await?;
        Ok(dirs)
    }

    pub async fn record_activity(
        &self,
        file_name: &str,
        relative_path: &str,
        action: &str,
        mime_type: &str,
        size_bytes: u64,
        error_message: &str,
    ) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        sqlx::query(
            r#"
            INSERT INTO activity_log (file_name, relative_path, action, mime_type, size_bytes, error_message, created_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            "#,
        )
        .bind(file_name)
        .bind(relative_path)
        .bind(action)
        .bind(mime_type)
        .bind(size_bytes as i64)
        .bind(error_message)
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn recent_activity(&self, limit: u32) -> Result<Vec<ActivityEntry>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT id, file_name, relative_path, action, mime_type, size_bytes, error_message, created_at
            FROM activity_log
            ORDER BY created_at DESC, id DESC
            LIMIT ?1
            "#,
        )
        .bind(limit.clamp(1, 500) as i64)
        .fetch_all(&self.readers)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ActivityEntry {
                id: row.try_get("id")?,
                account_id: self.account_id.clone(),
                file_name: row.try_get("file_name")?,
                relative_path: row.try_get("relative_path")?,
                action: row.try_get("action")?,
                mime_type: row.try_get("mime_type")?,
                size_bytes: row.try_get::<i64, _>("size_bytes")?.max(0) as u64,
                timestamp_secs: row.try_get("created_at")?,
                error_message: row.try_get("error_message")?,
            });
        }
        Ok(out)
    }

    pub async fn list_directory_dtos(&self, parent_inode: i64) -> Result<Vec<DriveItemDto>, StoreError> {
        let children = self.list_children(parent_inode).await?;
        Ok(children
            .into_iter()
            .map(|c| {
                let size_bytes = c.effective_size();
                let modified_secs = c.effective_mtime_ns() / 1_000_000_000;
                DriveItemDto {
                    inode: c.inode,
                    parent_inode: c.parent_inode.unwrap_or(INODE_MOUNT_ROOT),
                    file_id: c.file_id.unwrap_or_default(),
                    posix_name: c.posix_name,
                    mime_type: c.mime_type,
                    is_folder: c.is_folder,
                    is_google_doc: c.is_google_doc,
                    size_bytes,
                    modified_secs,
                    sync_state: c.sync_state,
                    pin_mode: c.pin_mode,
                    is_pinned_offline: c.is_pinned_offline,
                    web_view_link: c.web_view_link.unwrap_or_default(),
                }
            })
            .collect())
    }

    pub async fn list_shared_drive_dtos(&self) -> Result<Vec<SharedDriveDto>, StoreError> {
        let rows = sqlx::query(
            r#"
            SELECT s.drive_id, s.name, s.hidden,
                   (SELECT COUNT(*) FROM drive_items d WHERE d.drive_id = s.drive_id AND d.trashed = 0 AND d.file_id != s.drive_id) AS item_count,
                   (SELECT COALESCE(SUM(d.remote_size), 0) FROM drive_items d WHERE d.drive_id = s.drive_id AND d.trashed = 0) AS size_bytes
            FROM shared_drives s
            ORDER BY s.name ASC
            "#,
        )
        .fetch_all(&self.readers)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(SharedDriveDto {
                drive_id: row.try_get("drive_id")?,
                name: row.try_get("name")?,
                enabled: row.try_get::<i64, _>("hidden")? == 0,
                item_count: row.try_get::<i64, _>("item_count")?.max(0) as u64,
                size_bytes: row.try_get::<i64, _>("size_bytes")?.max(0) as u64,
            });
        }
        Ok(out)
    }

    pub async fn set_shared_drive_enabled(&self, drive_id: &str, enabled: bool) -> Result<(), StoreError> {
        let now = Utc::now().timestamp();
        let hidden = if enabled { 0i64 } else { 1i64 };
        let mut tx = self.writer.begin().await?;
        sqlx::query("UPDATE shared_drives SET hidden = ?2, updated_at = ?3 WHERE drive_id = ?1")
            .bind(drive_id)
            .bind(hidden)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE drive_items SET trashed = ?2 WHERE file_id = ?1")
            .bind(drive_id)
            .bind(hidden)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Seeds reserved FUSE root inodes 1..=5 idempotently.
    async fn ensure_reserved_roots(&self) -> Result<(), StoreError> {
        let mut tx = self.writer.begin().await?;

        sqlx::query(
            r#"
            INSERT OR IGNORE INTO drive_items
                (inode, file_id, parent_inode, remote_name, posix_name, mime_type, is_folder, can_edit)
            VALUES (?1, NULL, NULL, '', '', ?2, 1, 0)
            "#,
        )
        .bind(INODE_MOUNT_ROOT)
        .bind(FOLDER_MIME_TYPE)
        .execute(&mut *tx)
        .await?;

        let virtual_roots = [
            (INODE_MY_DRIVE, Some("root"), "My Drive", 1),
            (INODE_SHARED_DRIVES, None, "Shared drives", 0),
            (INODE_SHARED_WITH_ME, None, "Shared with me", 0),
            (INODE_COMPUTERS, None, "Computers", 0),
        ];

        for (inode, file_id, name, can_edit) in virtual_roots {
            sqlx::query(
                r#"
                INSERT OR IGNORE INTO drive_items
                    (inode, file_id, parent_inode, remote_name, posix_name, mime_type, is_folder, can_edit)
                VALUES (?1, ?2, ?3, ?4, ?4, ?5, 1, ?6)
                "#,
            )
            .bind(inode)
            .bind(file_id)
            .bind(INODE_MOUNT_ROOT)
            .bind(name)
            .bind(FOLDER_MIME_TYPE)
            .bind(can_edit)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    /// Instant SQLite FTS5 search supporting mockup filter chips:
    /// `all`, `docs`, `pinned`, `media`, `folders`.
    pub async fn search_fts(
        &self,
        query: &str,
        filter: &str,
        limit: u32,
    ) -> Result<Vec<SearchResultDto>, StoreError> {
        let trimmed = query.trim();
        let target_limit = limit.clamp(1, 200) as usize;
        let page_size = (target_limit * 2).clamp(32, 200) as i64;

        let filter_clause = match filter {
            "docs" => "AND d.is_google_doc = 1",
            "pinned" => "AND d.is_pinned_offline = 1",
            "media" => "AND (d.mime_type LIKE 'image/%' OR d.mime_type LIKE 'video/%' OR d.mime_type LIKE 'audio/%')",
            "folders" => "AND d.is_folder = 1",
            _ => "",
        };

        let fts_query = (!trimmed.is_empty()).then(|| build_fts_prefix_query(trimmed));
        let sql = if fts_query.is_none() {
            format!(
                r#"
                SELECT
                    d.inode,
                    COALESCE(d.file_id, '') AS file_id,
                    d.posix_name,
                    d.mime_type,
                    d.is_folder,
                    d.is_google_doc,
                    d.remote_size,
                    d.sync_state,
                    d.pin_mode,
                    COALESCE(d.web_view_link, '') AS web_view_link
                FROM drive_items d
                WHERE d.inode > 5 AND d.trashed = 0 {filter_clause}
                ORDER BY d.remote_mtime_ns DESC, d.posix_name ASC
                LIMIT ?1 OFFSET ?2
                "#
            )
        } else {
            format!(
                r#"
                SELECT
                    d.inode,
                    COALESCE(d.file_id, '') AS file_id,
                    d.posix_name,
                    d.mime_type,
                    d.is_folder,
                    d.is_google_doc,
                    d.remote_size,
                    d.sync_state,
                    d.pin_mode,
                    COALESCE(d.web_view_link, '') AS web_view_link
                FROM drive_items_fts f
                JOIN drive_items d ON d.inode = f.rowid
                WHERE drive_items_fts MATCH ?1 AND d.inode > 5 AND d.trashed = 0 {filter_clause}
                ORDER BY bm25(drive_items_fts), d.posix_name ASC
                LIMIT ?2 OFFSET ?3
                "#
            )
        };

        let mut results = Vec::with_capacity(target_limit);
        let mut offset: i64 = 0;

        while results.len() < target_limit {
            let rows = if let Some(ref fq) = fts_query {
                sqlx::query(&sql)
                    .bind(fq)
                    .bind(page_size)
                    .bind(offset)
                    .fetch_all(&self.readers)
                    .await?
            } else {
                sqlx::query(&sql)
                    .bind(page_size)
                    .bind(offset)
                    .fetch_all(&self.readers)
                    .await?
            };

            let fetched = rows.len();
            for row in rows {
                let inode: i64 = row.try_get("inode")?;
                let Some(relative_path) = self.resolve_relative_path(inode).await? else {
                    continue;
                };
                let root_section = relative_path
                    .split('/')
                    .next()
                    .unwrap_or("My Drive")
                    .to_string();
                results.push(SearchResultDto {
                    account_id: self.account_id.clone(),
                    inode,
                    file_id: row.try_get("file_id")?,
                    root_section,
                    relative_path,
                    posix_name: row.try_get("posix_name")?,
                    mime_type: row.try_get("mime_type")?,
                    is_folder: row.try_get::<i64, _>("is_folder")? != 0,
                    is_google_doc: row.try_get::<i64, _>("is_google_doc")? != 0,
                    size_bytes: row.try_get::<i64, _>("remote_size")?.max(0) as u64,
                    sync_state: row.try_get("sync_state")?,
                    pin_mode: row.try_get("pin_mode")?,
                    web_view_link: row.try_get("web_view_link")?,
                });
                if results.len() == target_limit {
                    break;
                }
            }

            if (fetched as i64) < page_size {
                break;
            }
            offset += page_size;
        }
        Ok(results)
    }
}

async fn propagate_inherited_pin_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    folder_inode: i64,
) -> Result<(), StoreError> {
    let descendants = sqlx::query(
        r#"
        WITH RECURSIVE sub(inode, is_folder, is_google_doc, file_id, remote_size, pin_mode, depth) AS (
            SELECT inode, is_folder, is_google_doc, file_id, remote_size, pin_mode, 0
            FROM drive_items WHERE parent_inode = ?1 AND trashed = 0
            UNION ALL
            SELECT d.inode, d.is_folder, d.is_google_doc, d.file_id, d.remote_size, d.pin_mode, s.depth + 1
            FROM drive_items d
            JOIN sub s ON d.parent_inode = s.inode
            WHERE d.trashed = 0 AND s.depth < 128
        )
        SELECT inode, is_folder, is_google_doc, file_id, remote_size, pin_mode FROM sub
        "#,
    )
    .bind(folder_inode)
    .fetch_all(&mut **tx)
    .await?;

    for row in descendants {
        let desc_ino: i64 = row.try_get("inode")?;
        let is_folder: i64 = row.try_get("is_folder")?;
        let is_gdoc: i64 = row.try_get("is_google_doc")?;
        let file_id: Option<String> = row.try_get("file_id")?;
        let remote_size: i64 = row.try_get("remote_size")?;
        let pin_mode: String = row.try_get("pin_mode")?;

        if pin_mode == "none" {
            sqlx::query("UPDATE drive_items SET pin_mode = 'inherited', is_pinned_offline = 1 WHERE inode = ?1")
                .bind(desc_ino)
                .execute(&mut **tx)
                .await?;
        }
        if is_folder == 0 && is_gdoc == 0 && file_id.is_some() && remote_size > 0 {
            enqueue_transfer_tx(tx, desc_ino, "download", 60, remote_size as u64, 0).await?;
        }
    }
    Ok(())
}

async fn clear_inherited_pin_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    folder_inode: i64,
) -> Result<(), StoreError> {
    let descendants = sqlx::query(
        r#"
        WITH RECURSIVE sub(inode, pin_mode, depth) AS (
            SELECT inode, pin_mode, 0
            FROM drive_items
            WHERE parent_inode = ?1 AND trashed = 0 AND pin_mode != 'explicit'
            UNION ALL
            SELECT d.inode, d.pin_mode, s.depth + 1
            FROM drive_items d
            JOIN sub s ON d.parent_inode = s.inode
            WHERE d.trashed = 0 AND d.pin_mode != 'explicit' AND s.depth < 128
        )
        SELECT inode FROM sub WHERE pin_mode = 'inherited'
        "#,
    )
    .bind(folder_inode)
    .fetch_all(&mut **tx)
    .await?;

    for row in descendants {
        let desc_ino: i64 = row.try_get("inode")?;
        sqlx::query("UPDATE drive_items SET pin_mode = 'none', is_pinned_offline = 0 WHERE inode = ?1")
            .bind(desc_ino)
            .execute(&mut **tx)
            .await?;
        sqlx::query("DELETE FROM transfer_queue WHERE inode = ?1 AND direction = 'download'")
            .bind(desc_ino)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

async fn fetch_active_item_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    inode: i64,
) -> Result<Option<DriveItemRecord>, StoreError> {
    let sql = format!("{ITEM_SELECT} WHERE inode = ?1 AND trashed = 0");
    let row = sqlx::query(&sql)
        .bind(inode)
        .fetch_optional(&mut **tx)
        .await?;
    row.map(row_to_item).transpose()
}

async fn fetch_any_item_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    inode: i64,
) -> Result<Option<DriveItemRecord>, StoreError> {
    let sql = format!("{ITEM_SELECT} WHERE inode = ?1");
    let row = sqlx::query(&sql)
        .bind(inode)
        .fetch_optional(&mut **tx)
        .await?;
    row.map(row_to_item).transpose()
}

async fn lookup_child_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    parent_inode: i64,
    posix_name: &str,
) -> Result<Option<DriveItemRecord>, StoreError> {
    let sql = format!("{ITEM_SELECT} WHERE parent_inode = ?1 AND posix_name = ?2 AND trashed = 0");
    let row = sqlx::query(&sql)
        .bind(parent_inode)
        .bind(posix_name)
        .fetch_optional(&mut **tx)
        .await?;
    row.map(row_to_item).transpose()
}

pub(crate) async fn enqueue_transfer_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    inode: i64,
    direction: &str,
    priority: i64,
    total_bytes: u64,
    delay_secs: i64,
) -> Result<i64, StoreError> {
    let now = Utc::now().timestamp();
    let due = now.saturating_add(delay_secs.max(0));

    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM transfer_queue WHERE inode = ?1 AND direction = ?2 ORDER BY id ASC LIMIT 1",
    )
    .bind(inode)
    .bind(direction)
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(id) = existing {
        if direction == "upload" {
            // Content was modified again during debounce/retry: reset resumable_uri & offset
            sqlx::query(
                r#"
                UPDATE transfer_queue SET
                    priority = MIN(priority, ?2),
                    resumable_uri = NULL,
                    bytes_transferred = 0,
                    total_bytes = ?3,
                    next_retry_at = ?4
                WHERE id = ?1
                "#,
            )
            .bind(id)
            .bind(priority)
            .bind(total_bytes as i64)
            .bind(due)
            .execute(&mut **tx)
            .await?;
        } else {
            sqlx::query(
                "UPDATE transfer_queue SET priority = MIN(priority, ?2), total_bytes = ?3, next_retry_at = MIN(next_retry_at, ?4) WHERE id = ?1",
            )
            .bind(id)
            .bind(priority)
            .bind(total_bytes as i64)
            .bind(due)
            .execute(&mut **tx)
            .await?;
        }
        return Ok(id);
    }

    let res = sqlx::query(
        r#"
        INSERT INTO transfer_queue (inode, direction, priority, total_bytes, next_retry_at, created_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6)
        "#,
    )
    .bind(inode)
    .bind(direction)
    .bind(priority)
    .bind(total_bytes as i64)
    .bind(due)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(res.last_insert_rowid())
}

fn row_to_transfer(row: sqlx::sqlite::SqliteRow) -> Result<TransferJob, StoreError> {
    Ok(TransferJob {
        id: row.try_get("id")?,
        inode: row.try_get("inode")?,
        direction: row.try_get("direction")?,
        priority: row.try_get("priority")?,
        resumable_uri: row.try_get("resumable_uri")?,
        bytes_transferred: row.try_get::<i64, _>("bytes_transferred")?.max(0) as u64,
        total_bytes: row.try_get::<i64, _>("total_bytes")?.max(0) as u64,
        retry_count: row.try_get("retry_count")?,
        next_retry_at: row.try_get("next_retry_at")?,
        last_error: row.try_get("last_error")?,
        created_at: row.try_get("created_at")?,
    })
}

fn row_to_item(row: sqlx::sqlite::SqliteRow) -> Result<DriveItemRecord, StoreError> {
    Ok(DriveItemRecord {
        inode: row.try_get("inode")?,
        file_id: row.try_get("file_id")?,
        drive_id: row.try_get("drive_id")?,
        parent_inode: row.try_get("parent_inode")?,
        parent_file_id: row.try_get("parent_file_id")?,
        remote_name: row.try_get("remote_name")?,
        posix_name: row.try_get("posix_name")?,
        mime_type: row.try_get("mime_type")?,
        is_folder: row.try_get::<i64, _>("is_folder")? != 0,
        is_google_doc: row.try_get::<i64, _>("is_google_doc")? != 0,
        shortcut_target_id: row.try_get("shortcut_target_id")?,
        shortcut_target_mime: row.try_get("shortcut_target_mime")?,
        remote_size: row.try_get::<i64, _>("remote_size")?.max(0) as u64,
        remote_md5: row.try_get("remote_md5")?,
        remote_mtime_ns: row.try_get("remote_mtime_ns")?,
        head_revision_id: row.try_get("head_revision_id")?,
        trashed: row.try_get::<i64, _>("trashed")? != 0,
        can_edit: row.try_get::<i64, _>("can_edit")? != 0,
        web_view_link: row.try_get("web_view_link")?,
        resource_key: row.try_get("resource_key")?,
        base_name: row.try_get("base_name")?,
        base_parent_id: row.try_get("base_parent_id")?,
        base_md5: row.try_get("base_md5")?,
        base_revision_id: row.try_get("base_revision_id")?,
        local_size: row
            .try_get::<Option<i64>, _>("local_size")?
            .map(|v| v.max(0) as u64),
        local_mtime_ns: row.try_get("local_mtime_ns")?,
        local_md5: row.try_get("local_md5")?,
        sync_state: row.try_get("sync_state")?,
        pin_mode: row.try_get("pin_mode")?,
        is_pinned_offline: row.try_get::<i64, _>("is_pinned_offline")? != 0,
        is_dirty: row.try_get::<i64, _>("is_dirty")? != 0,
        last_accessed_at: row.try_get("last_accessed_at")?,
    })
}

fn build_fts_prefix_query(input: &str) -> String {
    let tokens: Vec<String> = input
        .split_whitespace()
        .filter_map(|part| {
            let clean: String = part
                .chars()
                .filter(|c| c.is_alphanumeric() || *c == '_' || *c == '-')
                .collect();
            if clean.is_empty() {
                None
            } else {
                Some(format!("\"{clean}\"*"))
            }
        })
        .collect();
    if tokens.is_empty() {
        "\"\"".into()
    } else {
        tokens.join(" AND ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn initializes_wal_reserved_roots_and_fts5_search() {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("account.db");

        let store = AccountStore::open("acc-1", &db_path)
            .await
            .expect("open account store");

        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(store.readers())
            .await
            .expect("journal mode");
        assert_eq!(journal_mode.to_lowercase(), "wal");

        let root_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM drive_items WHERE inode BETWEEN 1 AND 5")
                .fetch_one(store.readers())
                .await
                .expect("root count");
        assert_eq!(root_count, 5);

        // Insert sample items and verify FTS5 triggers & filter chips
        sqlx::query(
            r#"
            INSERT INTO drive_items
                (file_id, parent_inode, remote_name, posix_name, mime_type, is_folder, is_google_doc, remote_size, is_pinned_offline, pin_mode)
            VALUES
                ('doc-1', 2, 'Omarchy Architecture.gdoc', 'Omarchy Architecture.gdoc', 'application/vnd.google-apps.document', 0, 1, 1200, 0, 'none'),
                ('vid-1', 2, 'Folio Demo Capture.mp4', 'Folio Demo Capture.mp4', 'video/mp4', 0, 0, 412000000, 1, 'explicit'),
                ('dir-1', 2, 'Engineering', 'Engineering', 'application/vnd.google-apps.folder', 1, 0, 0, 1, 'explicit')
            "#,
        )
        .execute(store.writer())
        .await
        .expect("insert sample items");

        let hits = store.search_fts("Omarchy", "all", 20).await.expect("fts search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].file_id, "doc-1");
        assert!(hits[0].is_google_doc);

        let docs_only = store.search_fts("", "docs", 20).await.expect("docs filter");
        assert_eq!(docs_only.len(), 1);

        let pinned_only = store.search_fts("", "pinned", 20).await.expect("pinned filter");
        assert_eq!(pinned_only.len(), 2);

        let media_only = store.search_fts("Folio", "media", 20).await.expect("media filter");
        assert_eq!(media_only.len(), 1);
        assert_eq!(media_only[0].file_id, "vid-1");

        // Detached row (parent_inode = NULL) must resolve to None and never appear in search
        sqlx::query(
            r#"
            INSERT INTO drive_items
                (file_id, parent_inode, remote_name, posix_name, mime_type)
            VALUES ('orphan-1', NULL, 'Orphan.txt', 'Orphan.txt', 'text/plain')
            "#,
        )
        .execute(store.writer())
        .await
        .expect("insert orphan");
        let orphan = store.get_item_by_file_id("orphan-1").await.unwrap().unwrap();
        assert_eq!(store.resolve_relative_path(orphan.inode).await.unwrap(), None);
        assert!(store.search_fts("Orphan", "all", 10).await.unwrap().is_empty());

        store.checkpoint_passive().await.expect("wal checkpoint");
    }
}
