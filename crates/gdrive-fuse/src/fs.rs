use std::ffi::{OsStr, OsString};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::stream::{self, Stream};
use gdrive_core::db::{AccountStore, DriveItemRecord, INODE_MOUNT_ROOT, SHORTCUT_MIME_TYPE};
use gdrive_core::poller::{KV_QUOTA_TOTAL_BYTES, KV_QUOTA_USED_BYTES};
use gdrive_core::posix::render_workspace_stub;
use rfuse3::raw::reply::{
    DirectoryEntry, DirectoryEntryPlus, FileAttr, ReplyAttr, ReplyData, ReplyDirectory,
    ReplyDirectoryPlus, ReplyEntry, ReplyInit, ReplyOpen, ReplyStatFs,
};
use rfuse3::raw::{Filesystem, Request};
use rfuse3::{Errno, FileType, Inode, Result as FuseResult, Timestamp};
use tracing::{debug, warn};

use crate::cache::SparseBlockCache;

const DEFAULT_TTL: Duration = Duration::from_secs(30);
const BLOCK_SIZE: u32 = 4096;

/// Async read-only FUSE3 filesystem serving Google Drive over `rfuse3` backed by
/// SQLite WAL metadata and the 4 MiB `SparseBlockCache`.
#[derive(Clone)]
pub struct DriveFuseFs {
    store: AccountStore,
    cache: SparseBlockCache,
    account_email: String,
    uid: u32,
    gid: u32,
}

impl DriveFuseFs {
    pub fn new(store: AccountStore, cache: SparseBlockCache, account_email: impl Into<String>) -> Self {
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };
        Self {
            store,
            cache,
            account_email: account_email.into(),
            uid,
            gid,
        }
    }

    async fn is_in_tree_shortcut(&self, item: &DriveItemRecord) -> Option<String> {
        if item.mime_type != SHORTCUT_MIME_TYPE {
            return None;
        }
        let target_id = item.shortcut_target_id.as_deref()?;
        let target = self.store.get_item_by_file_id(target_id).await.ok()??;
        self.store.resolve_relative_path(target.inode).await.ok()?
    }

    async fn item_to_attr(&self, item: &DriveItemRecord) -> FileAttr {
        let is_symlink = self.is_in_tree_shortcut(item).await.is_some();
        let kind = if is_symlink {
            FileType::Symlink
        } else if item.is_folder {
            FileType::Directory
        } else {
            FileType::RegularFile
        };

        // Spec §4.2: can_edit=1 -> 0644/0755; read-only shared -> 0444/0555
        let perm = if is_symlink {
            0o777
        } else if item.is_folder {
            if item.can_edit { 0o755 } else { 0o555 }
        } else if item.can_edit {
            0o644
        } else {
            0o444
        };

        let mtime = ns_to_timestamp(item.remote_mtime_ns);
        let size = if item.is_folder { 0 } else { item.remote_size };
        let blocks = size.div_ceil(512);

        FileAttr {
            ino: item.inode as u64,
            size,
            blocks,
            atime: mtime,
            mtime,
            ctime: mtime,
            kind,
            perm,
            nlink: if item.is_folder { 2 } else { 1 },
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: BLOCK_SIZE,
        }
    }

    fn slice_bytes(data: Vec<u8>, offset: u64, size: u32) -> Bytes {
        let start = offset as usize;
        if start >= data.len() {
            return Bytes::new();
        }
        let end = start.saturating_add(size as usize).min(data.len());
        Bytes::copy_from_slice(&data[start..end])
    }
}

fn ns_to_timestamp(ns: i64) -> Timestamp {
    if ns <= 0 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        return Timestamp::new(now.as_secs() as i64, now.subsec_nanos());
    }
    let secs = ns / 1_000_000_000;
    let nanos = (ns % 1_000_000_000).unsigned_abs() as u32;
    Timestamp::new(secs, nanos)
}

impl Filesystem for DriveFuseFs {
    async fn init(&self, _req: Request) -> FuseResult<ReplyInit> {
        Ok(ReplyInit::default())
    }

    async fn destroy(&self, _req: Request) {
        debug!(email = %self.account_email, "rfuse3 filesystem destroyed");
    }

    async fn lookup(&self, _req: Request, parent: Inode, name: &OsStr) -> FuseResult<ReplyEntry> {
        let Some(name_str) = name.to_str() else {
            return Err(Errno::from(libc::ENOENT));
        };
        let item = self
            .store
            .lookup_child(parent as i64, name_str)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        let attr = self.item_to_attr(&item).await;
        Ok(ReplyEntry {
            ttl: DEFAULT_TTL,
            attr,
            generation: 0,
        })
    }

    async fn getattr(
        &self,
        _req: Request,
        inode: Inode,
        _fh: Option<u64>,
        _flags: u32,
    ) -> FuseResult<ReplyAttr> {
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        let attr = self.item_to_attr(&item).await;
        Ok(ReplyAttr {
            ttl: DEFAULT_TTL,
            attr,
        })
    }

    async fn readlink(&self, _req: Request, inode: Inode) -> FuseResult<ReplyData> {
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        let rel_target = self
            .is_in_tree_shortcut(&item)
            .await
            .ok_or_else(|| Errno::from(libc::EINVAL))?;

        Ok(ReplyData {
            data: Bytes::from(rel_target.into_bytes()),
        })
    }

    async fn open(&self, _req: Request, inode: Inode, flags: u32) -> FuseResult<ReplyOpen> {
        let accmode = (flags as i32) & libc::O_ACCMODE;
        if accmode != libc::O_RDONLY {
            return Err(Errno::from(libc::EROFS));
        }
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;
        if item.is_folder {
            return Err(Errno::from(libc::EISDIR));
        }
        Ok(ReplyOpen { fh: 0, flags: 0 })
    }

    async fn read(
        &self,
        _req: Request,
        inode: Inode,
        _fh: u64,
        offset: u64,
        size: u32,
    ) -> FuseResult<ReplyData> {
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        if item.is_folder {
            return Err(Errno::from(libc::EISDIR));
        }

        // Virtual .gdoc / .gsheet / .gslides / .gdraw / .gform JSON stub
        if item.is_google_doc {
            let doc_id = item.file_id.as_deref().unwrap_or("");
            let bytes = render_workspace_stub(
                doc_id,
                &self.account_email,
                None,
                &item.mime_type,
                item.web_view_link.as_deref(),
            );
            return Ok(ReplyData {
                data: Self::slice_bytes(bytes, offset, size),
            });
        }

        // Out-of-tree shortcut presented as virtual web stub
        if item.mime_type == SHORTCUT_MIME_TYPE && self.is_in_tree_shortcut(&item).await.is_none() {
            let target = item
                .shortcut_target_id
                .as_deref()
                .or(item.file_id.as_deref())
                .unwrap_or("");
            let bytes = render_workspace_stub(
                target,
                &self.account_email,
                None,
                item.shortcut_target_mime
                    .as_deref()
                    .unwrap_or(&item.mime_type),
                item.web_view_link.as_deref(),
            );
            return Ok(ReplyData {
                data: Self::slice_bytes(bytes, offset, size),
            });
        }

        match self.cache.read_range(&item, offset, size).await {
            Ok(data) => Ok(ReplyData { data }),
            Err(err) => {
                warn!(inode, error = %err, "sparse cache read failed");
                Err(Errno::from(libc::EIO))
            }
        }
    }

    async fn opendir(&self, _req: Request, inode: Inode, _flags: u32) -> FuseResult<ReplyOpen> {
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;
        if !item.is_folder {
            return Err(Errno::from(libc::ENOTDIR));
        }
        Ok(ReplyOpen { fh: 0, flags: 0 })
    }

    async fn readdir<'a>(
        &'a self,
        _req: Request,
        parent: Inode,
        _fh: u64,
        offset: i64,
    ) -> FuseResult<ReplyDirectory<impl Stream<Item = FuseResult<DirectoryEntry>> + Send + 'a>> {
        let parent_item = self
            .store
            .get_item_by_inode(parent as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        let children = self
            .store
            .list_children(parent as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?;

        let mut entries = Vec::with_capacity(children.len() + 2);
        entries.push(Ok(DirectoryEntry {
            inode: parent,
            kind: FileType::Directory,
            name: OsString::from("."),
            offset: 1,
        }));
        entries.push(Ok(DirectoryEntry {
            inode: parent_item.parent_inode.unwrap_or(INODE_MOUNT_ROOT) as u64,
            kind: FileType::Directory,
            name: OsString::from(".."),
            offset: 2,
        }));

        for (idx, child) in children.into_iter().enumerate() {
            let kind = if self.is_in_tree_shortcut(&child).await.is_some() {
                FileType::Symlink
            } else if child.is_folder {
                FileType::Directory
            } else {
                FileType::RegularFile
            };
            entries.push(Ok(DirectoryEntry {
                inode: child.inode as u64,
                kind,
                name: OsString::from(child.posix_name),
                offset: (idx + 3) as i64,
            }));
        }

        let skip = offset.max(0) as usize;
        let sliced = entries.into_iter().skip(skip).collect::<Vec<_>>();
        Ok(ReplyDirectory {
            entries: stream::iter(sliced),
        })
    }

    async fn readdirplus<'a>(
        &'a self,
        _req: Request,
        parent: Inode,
        _fh: u64,
        offset: u64,
        _lock_owner: u64,
    ) -> FuseResult<
        ReplyDirectoryPlus<impl Stream<Item = FuseResult<DirectoryEntryPlus>> + Send + 'a>,
    > {
        let parent_item = self
            .store
            .get_item_by_inode(parent as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;
        let parent_attr = self.item_to_attr(&parent_item).await;

        let dotdot_ino = parent_item.parent_inode.unwrap_or(INODE_MOUNT_ROOT);
        let dotdot_attr = if let Some(p) = self
            .store
            .get_item_by_inode(dotdot_ino)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
        {
            self.item_to_attr(&p).await
        } else {
            parent_attr
        };

        let children = self
            .store
            .list_children(parent as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?;

        let mut entries = Vec::with_capacity(children.len() + 2);
        entries.push(Ok(DirectoryEntryPlus {
            inode: parent,
            generation: 0,
            kind: FileType::Directory,
            name: OsString::from("."),
            offset: 1,
            attr: parent_attr,
            entry_ttl: DEFAULT_TTL,
            attr_ttl: DEFAULT_TTL,
        }));
        entries.push(Ok(DirectoryEntryPlus {
            inode: dotdot_ino as u64,
            generation: 0,
            kind: FileType::Directory,
            name: OsString::from(".."),
            offset: 2,
            attr: dotdot_attr,
            entry_ttl: DEFAULT_TTL,
            attr_ttl: DEFAULT_TTL,
        }));

        for (idx, child) in children.into_iter().enumerate() {
            let attr = self.item_to_attr(&child).await;
            entries.push(Ok(DirectoryEntryPlus {
                inode: child.inode as u64,
                generation: 0,
                kind: attr.kind,
                name: OsString::from(child.posix_name),
                offset: (idx + 3) as i64,
                attr,
                entry_ttl: DEFAULT_TTL,
                attr_ttl: DEFAULT_TTL,
            }));
        }

        let skip = offset as usize;
        let sliced = entries.into_iter().skip(skip).collect::<Vec<_>>();
        Ok(ReplyDirectoryPlus {
            entries: stream::iter(sliced),
        })
    }

    async fn statfs(&self, _req: Request, _inode: Inode) -> FuseResult<ReplyStatFs> {
        let total_bytes: u64 = self
            .store
            .get_kv(KV_QUOTA_TOTAL_BYTES)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(15 * 1024 * 1024 * 1024); // default 15 GiB if unknown
        let used_bytes: u64 = self
            .store
            .get_kv(KV_QUOTA_USED_BYTES)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);

        let blocks = total_bytes.div_ceil(BLOCK_SIZE as u64);
        let free_bytes = total_bytes.saturating_sub(used_bytes);
        let bfree = free_bytes / BLOCK_SIZE as u64;

        Ok(ReplyStatFs {
            blocks,
            bfree,
            bavail: bfree,
            files: 1_000_000,
            ffree: 999_000,
            bsize: BLOCK_SIZE,
            namelen: 255,
            frsize: BLOCK_SIZE,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use gdrive_core::api::{DriveClient, RetryPolicy, StaticTokenProvider};
    use gdrive_core::db::INODE_MY_DRIVE;
    use gdrive_core::ingest::ingest_files_batch;
    use gdrive_core::api::{DriveCapabilities, DriveFile};
    use tempfile::tempdir;

    #[tokio::test]
    async fn fuse_lookup_getattr_and_gdoc_stub_read_without_kernel_mount() {
        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        let files = vec![DriveFile {
            id: "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms".into(),
            name: "Architecture".into(),
            mime_type: "application/vnd.google-apps.document".into(),
            parents: vec!["root".into()],
            drive_id: None,
            size: None,
            md5_checksum: None,
            created_time: Some("2026-01-01T00:00:00Z".into()),
            modified_time: Some("2026-01-02T00:00:00Z".into()),
            head_revision_id: Some("r1".into()),
            trashed: false,
            capabilities: Some(DriveCapabilities { can_edit: false }),
            web_view_link: Some(
                "https://docs.google.com/document/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit".into(),
            ),
            shared_with_me_time: None,
            resource_key: None,
            shortcut_details: None,
        }];
        ingest_files_batch(&store, "alex@example.com", &files, None)
            .await
            .unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            "http://127.0.0.1:1",
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::new(dir.path(), store.clone(), client).unwrap();
        let fs = DriveFuseFs::new(store, cache, "alex@example.com");

        let req = Request {
            unique: 1,
            uid: 1000,
            gid: 1000,
            pid: 100,
        };
        let entry = fs
            .lookup(req, INODE_MY_DRIVE as u64, OsStr::new("Architecture.gdoc"))
            .await
            .expect("lookup gdoc");
        assert_eq!(entry.attr.perm, 0o444); // can_edit = false -> read-only
        assert!(entry.attr.size > 0);

        let reply = fs
            .read(req, entry.attr.ino, 0, 0, entry.attr.size as u32)
            .await
            .expect("read gdoc stub");
        let parsed: serde_json::Value = serde_json::from_slice(&reply.data).unwrap();
        assert_eq!(parsed["doc_id"], "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms");
        assert_eq!(parsed["email"], "alex@example.com");

        // Verify readdirplus lists `.`, `..`, and `Architecture.gdoc`
        use futures_util::StreamExt;
        let plus = fs
            .readdirplus(req, INODE_MY_DRIVE as u64, 0, 0, 0)
            .await
            .expect("readdirplus");
        let names: Vec<String> = plus
            .entries
            .map(|e| e.unwrap().name.to_string_lossy().into_owned())
            .collect()
            .await;
        assert_eq!(names, vec![".", "..", "Architecture.gdoc"]);

        // Verify read-only open rejects O_RDWR with EROFS
        let write_open = fs.open(req, entry.attr.ino, libc::O_RDWR as u32).await;
        assert!(write_open.is_err());
    }
}
