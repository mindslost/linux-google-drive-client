use std::path::Path;

use chrono::Utc;
use gdrive_ipc::types::SearchResultDto;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use thiserror::Error;

pub const INODE_MOUNT_ROOT: i64 = 1;
pub const INODE_MY_DRIVE: i64 = 2;
pub const INODE_SHARED_DRIVES: i64 = 3;
pub const INODE_SHARED_WITH_ME: i64 = 4;
pub const INODE_COMPUTERS: i64 = 5;

pub const FOLDER_MIME_TYPE: &str = "application/vnd.google-apps.folder";
pub const SHORTCUT_MIME_TYPE: &str = "application/vnd.google-apps.shortcut";

const ITEM_SELECT: &str = "SELECT inode, file_id, drive_id, parent_inode, remote_name, posix_name, mime_type, \
    is_folder, is_google_doc, shortcut_target_id, shortcut_target_mime, \
    remote_size, remote_mtime_ns, head_revision_id, trashed, can_edit, \
    web_view_link, resource_key, sync_state, pin_mode, is_pinned_offline \
    FROM drive_items";

/// Strongly-typed metadata record read from `drive_items` for FUSE3 and sync queries.
#[derive(Debug, Clone)]
pub struct DriveItemRecord {
    pub inode: i64,
    pub file_id: Option<String>,
    pub drive_id: Option<String>,
    pub parent_inode: Option<i64>,
    pub remote_name: String,
    pub posix_name: String,
    pub mime_type: String,
    pub is_folder: bool,
    pub is_google_doc: bool,
    pub shortcut_target_id: Option<String>,
    pub shortcut_target_mime: Option<String>,
    pub remote_size: u64,
    pub remote_mtime_ns: i64,
    pub head_revision_id: Option<String>,
    pub trashed: bool,
    pub can_edit: bool,
    pub web_view_link: Option<String>,
    pub resource_key: Option<String>,
    pub sync_state: String,
    pub pin_mode: String,
    pub is_pinned_offline: bool,
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),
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
            (INODE_COMPUTERS, None, "Computers", 1),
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

fn row_to_item(row: sqlx::sqlite::SqliteRow) -> Result<DriveItemRecord, StoreError> {
    Ok(DriveItemRecord {
        inode: row.try_get("inode")?,
        file_id: row.try_get("file_id")?,
        drive_id: row.try_get("drive_id")?,
        parent_inode: row.try_get("parent_inode")?,
        remote_name: row.try_get("remote_name")?,
        posix_name: row.try_get("posix_name")?,
        mime_type: row.try_get("mime_type")?,
        is_folder: row.try_get::<i64, _>("is_folder")? != 0,
        is_google_doc: row.try_get::<i64, _>("is_google_doc")? != 0,
        shortcut_target_id: row.try_get("shortcut_target_id")?,
        shortcut_target_mime: row.try_get("shortcut_target_mime")?,
        remote_size: row.try_get::<i64, _>("remote_size")?.max(0) as u64,
        remote_mtime_ns: row.try_get("remote_mtime_ns")?,
        head_revision_id: row.try_get("head_revision_id")?,
        trashed: row.try_get::<i64, _>("trashed")? != 0,
        can_edit: row.try_get::<i64, _>("can_edit")? != 0,
        web_view_link: row.try_get("web_view_link")?,
        resource_key: row.try_get("resource_key")?,
        sync_state: row.try_get("sync_state")?,
        pin_mode: row.try_get("pin_mode")?,
        is_pinned_offline: row.try_get::<i64, _>("is_pinned_offline")? != 0,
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
