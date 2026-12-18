use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use chrono::Utc;
use futures_util::stream::{self, Stream};
use gdrive_core::db::{
    AccountStore, DriveItemRecord, StoreError, INODE_MOUNT_ROOT, SHORTCUT_MIME_TYPE,
};
use gdrive_core::poller::{KV_QUOTA_TOTAL_BYTES, KV_QUOTA_USED_BYTES};
use gdrive_core::posix::render_workspace_stub;
use rfuse3::raw::reply::{
    DirectoryEntry, DirectoryEntryPlus, FileAttr, ReplyAttr, ReplyCreated, ReplyData,
    ReplyDirectory, ReplyDirectoryPlus, ReplyEntry, ReplyInit, ReplyOpen, ReplyStatFs, ReplyWrite,
};
use rfuse3::raw::{Filesystem, Request};
use rfuse3::{Errno, FileType, Inode, Result as FuseResult, SetAttr, Timestamp};
use tokio::sync::Notify;
use tracing::{debug, warn};

use crate::cache::SparseBlockCache;

const DEFAULT_TTL: Duration = Duration::from_secs(30);
const BLOCK_SIZE: u32 = 4096;
/// Spec §4.4: Wait 2 seconds after last close before starting resumable upload.
pub const UPLOAD_DEBOUNCE_SECS: i64 = 2;

#[derive(Debug, Clone, Copy)]
struct OpenHandle {
    inode: i64,
    writable: bool,
    wrote_dirty: bool,
}

/// Async read-write FUSE3 filesystem serving Google Drive over `rfuse3` backed by
/// SQLite WAL metadata and the 4 MiB write-back `SparseBlockCache`.
#[derive(Clone)]
pub struct DriveFuseFs {
    store: AccountStore,
    cache: SparseBlockCache,
    account_email: String,
    uid: u32,
    gid: u32,
    handles: Arc<Mutex<HashMap<u64, OpenHandle>>>,
    open_counts: Arc<Mutex<HashMap<i64, usize>>>,
    next_fh: Arc<AtomicU64>,
    transfer_wake: Option<Arc<Notify>>,
    upload_debounce_secs: i64,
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
            handles: Arc::new(Mutex::new(HashMap::new())),
            open_counts: Arc::new(Mutex::new(HashMap::new())),
            next_fh: Arc::new(AtomicU64::new(1)),
            transfer_wake: None,
            upload_debounce_secs: UPLOAD_DEBOUNCE_SECS,
        }
    }

    pub fn with_transfer_wake(mut self, wake: Arc<Notify>) -> Self {
        self.transfer_wake = Some(wake);
        self
    }

    pub fn with_upload_debounce_secs(mut self, secs: i64) -> Self {
        self.upload_debounce_secs = secs.max(0);
        self
    }

    /// Returns a snapshot of currently open inodes so the LRU cache janitor never evicts active FDs.
    pub fn open_inodes_snapshot(&self) -> HashSet<i64> {
        self.open_counts
            .lock()
            .expect("open_counts lock")
            .iter()
            .filter_map(|(&ino, &cnt)| (cnt > 0).then_some(ino))
            .collect()
    }

    fn alloc_handle(&self, inode: i64, writable: bool, wrote_dirty: bool) -> u64 {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.handles.lock().expect("handles lock").insert(
            fh,
            OpenHandle {
                inode,
                writable,
                wrote_dirty,
            },
        );
        *self
            .open_counts
            .lock()
            .expect("open_counts lock")
            .entry(inode)
            .or_insert(0) += 1;
        fh
    }

    fn is_inode_open(&self, inode: i64) -> bool {
        self.open_counts
            .lock()
            .expect("open_counts lock")
            .get(&inode)
            .copied()
            .unwrap_or(0)
            > 0
    }

    fn has_open_writer(&self, inode: i64) -> bool {
        self.handles
            .lock()
            .expect("handles lock")
            .values()
            .any(|h| h.inode == inode && h.writable)
    }

    fn mark_handle_dirty(&self, fh: u64) {
        if let Some(h) = self.handles.lock().expect("handles lock").get_mut(&fh) {
            h.wrote_dirty = true;
        }
    }

    fn close_handle(&self, fh: u64, inode_fallback: i64) -> (bool, usize, bool) {
        let removed = self.handles.lock().expect("handles lock").remove(&fh);
        let (inode, wrote_dirty) = match removed {
            Some(h) => (h.inode, h.wrote_dirty),
            None => (inode_fallback, false),
        };
        let remaining = if removed.is_some() {
            let mut counts = self.open_counts.lock().expect("open_counts lock");
            let entry = counts.entry(inode).or_insert(0);
            *entry = entry.saturating_sub(1);
            let rem = *entry;
            if rem == 0 {
                counts.remove(&inode);
            }
            rem
        } else {
            self.open_counts
                .lock()
                .expect("open_counts lock")
                .get(&inode)
                .copied()
                .unwrap_or(0)
        };
        let other_writer = self.has_open_writer(inode);
        (wrote_dirty, remaining, other_writer)
    }

    fn wake_transfers(&self) {
        if let Some(ref wake) = self.transfer_wake {
            wake.notify_one();
        }
    }

    async fn do_rename(
        &self,
        parent: Inode,
        name: &OsStr,
        new_parent: Inode,
        new_name: &OsStr,
        flags: u32,
    ) -> FuseResult<()> {
        let noreplace = (flags & libc::RENAME_NOREPLACE) != 0;
        let unsupported = flags & !libc::RENAME_NOREPLACE;
        if unsupported != 0 {
            return Err(Errno::from(libc::EINVAL));
        }

        let old_name = valid_posix_component(name)?;
        let dst_name = valid_posix_component(new_name)?;

        let outcome = self
            .store
            .rename_item(
                parent as i64,
                old_name,
                new_parent as i64,
                dst_name,
                noreplace,
            )
            .await
            .map_err(store_err_to_errno)?;

        if let Some(dead) = outcome.atomic_replaced_target {
            if !self.is_inode_open(dead) {
                self.cache.remove_blob(dead);
                let _ = self.store.delete_unlinked_local_item(dead).await;
            }
        }
        if let Some(overwritten) = outcome.overwritten_inode {
            if !self.is_inode_open(overwritten) {
                self.cache.remove_blob(overwritten);
                let _ = self.store.delete_unlinked_local_item(overwritten).await;
            }
        }

        if outcome.needs_upload && !self.has_open_writer(outcome.source_inode) {
            if let Ok(Some(item)) = self.store.get_item_by_inode(outcome.source_inode).await {
                let _ = self
                    .store
                    .enqueue_transfer(
                        item.inode,
                        "upload",
                        50,
                        item.effective_size(),
                        self.upload_debounce_secs,
                    )
                    .await;
            }
        }
        self.wake_transfers();
        Ok(())
    }

    async fn is_in_tree_shortcut(&self, item: &DriveItemRecord) -> Option<String> {
        if item.mime_type != SHORTCUT_MIME_TYPE {
            return None;
        }
        let target_id = item.shortcut_target_id.as_deref()?;
        let target = self.store.get_item_by_file_id(target_id).await.ok()??;
        let target_rel = self.store.resolve_relative_path(target.inode).await.ok()??;
        let parent_rel = match item.parent_inode {
            Some(p) if p != INODE_MOUNT_ROOT => self.store.resolve_relative_path(p).await.ok()??,
            _ => String::new(),
        };
        Some(relative_symlink_target(&parent_rel, &target_rel))
    }

    fn out_of_tree_shortcut_stub(&self, item: &DriveItemRecord) -> Vec<u8> {
        let target = item
            .shortcut_target_id
            .as_deref()
            .or(item.file_id.as_deref())
            .unwrap_or("");
        render_workspace_stub(
            target,
            &self.account_email,
            item.resource_key.as_deref(),
            item.shortcut_target_mime
                .as_deref()
                .unwrap_or(&item.mime_type),
            item.web_view_link.as_deref(),
        )
    }

    async fn item_to_attr(&self, item: &DriveItemRecord) -> FileAttr {
        let symlink_target = self.is_in_tree_shortcut(item).await;
        let is_symlink = symlink_target.is_some();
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

        let mtime = ns_to_timestamp(item.effective_mtime_ns());
        let size = if let Some(ref target) = symlink_target {
            target.len() as u64
        } else if item.is_folder {
            0
        } else if item.mime_type == SHORTCUT_MIME_TYPE {
            self.out_of_tree_shortcut_stub(item).len() as u64
        } else {
            item.effective_size()
        };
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

fn relative_symlink_target(from_dir: &str, target: &str) -> String {
    let from_parts: Vec<&str> = from_dir.split('/').filter(|s| !s.is_empty()).collect();
    let target_parts: Vec<&str> = target.split('/').filter(|s| !s.is_empty()).collect();
    let common = from_parts
        .iter()
        .zip(target_parts.iter())
        .take_while(|(a, b)| a == b)
        .count();

    let mut out = Vec::with_capacity((from_parts.len() - common) + (target_parts.len() - common));
    for _ in common..from_parts.len() {
        out.push("..");
    }
    out.extend_from_slice(&target_parts[common..]);
    if out.is_empty() {
        ".".to_string()
    } else {
        out.join("/")
    }
}

fn now_unix_ns() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or(0)
}

fn valid_posix_component(name: &OsStr) -> FuseResult<&str> {
    let s = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
    if s.is_empty() || s == "." || s == ".." || s.contains('/') || s.contains('\0') {
        return Err(Errno::from(libc::EINVAL));
    }
    Ok(s)
}

fn ensure_writable_file(item: &DriveItemRecord) -> FuseResult<()> {
    if item.is_folder {
        return Err(Errno::from(libc::EISDIR));
    }
    if item.is_google_doc || item.mime_type == SHORTCUT_MIME_TYPE || !item.can_edit {
        return Err(Errno::from(libc::EACCES));
    }
    Ok(())
}

fn store_err_to_errno(err: StoreError) -> Errno {
    match err {
        StoreError::NotFound => Errno::from(libc::ENOENT),
        StoreError::AlreadyExists => Errno::from(libc::EEXIST),
        StoreError::IsDirectory => Errno::from(libc::EISDIR),
        StoreError::NotDirectory => Errno::from(libc::ENOTDIR),
        StoreError::NotEmpty => Errno::from(libc::ENOTEMPTY),
        StoreError::PermissionDenied => Errno::from(libc::EACCES),
        StoreError::InvalidInput => Errno::from(libc::EINVAL),
        StoreError::CrossDevice => Errno::from(libc::EXDEV),
        _ => Errno::from(libc::EIO),
    }
}

fn guess_mime_type(name: &str) -> &'static str {
    let ext = name
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "txt" | "md" | "rs" | "py" | "toml" | "yaml" | "yml" | "csv" => "text/plain",
        "json" => "application/json",
        "html" | "htm" => "text/html",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "mp4" => "video/mp4",
        "mp3" => "audio/mpeg",
        "zip" => "application/zip",
        "odt" => "application/vnd.oasis.opendocument.text",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        _ => "application/octet-stream",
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
        fh: Option<u64>,
        _flags: u32,
    ) -> FuseResult<ReplyAttr> {
        let item = if fh.is_some() || self.is_inode_open(inode as i64) {
            self.store
                .get_item_by_inode_any(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        } else {
            self.store
                .get_item_by_inode(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        }
        .ok_or_else(|| Errno::from(libc::ENOENT))?;

        let attr = self.item_to_attr(&item).await;
        Ok(ReplyAttr {
            ttl: DEFAULT_TTL,
            attr,
        })
    }

    async fn setattr(
        &self,
        _req: Request,
        inode: Inode,
        fh: Option<u64>,
        set_attr: SetAttr,
    ) -> FuseResult<ReplyAttr> {
        let item = if fh.is_some() || self.is_inode_open(inode as i64) {
            self.store
                .get_item_by_inode_any(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        } else {
            self.store
                .get_item_by_inode(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        }
        .ok_or_else(|| Errno::from(libc::ENOENT))?;

        if let Some(new_size) = set_attr.size {
            ensure_writable_file(&item)?;
            self.cache.truncate(&item, new_size).await.map_err(|err| {
                warn!(inode, error = %err, "setattr truncate failed");
                Errno::from(libc::EIO)
            })?;
            if let Some(h) = fh {
                self.mark_handle_dirty(h);
            } else if !item.trashed && !self.has_open_writer(item.inode) {
                let _ = self
                    .store
                    .enqueue_transfer(
                        item.inode,
                        "upload",
                        50,
                        new_size,
                        self.upload_debounce_secs,
                    )
                    .await;
                self.wake_transfers();
            }
        }

        if let Some(ts) = set_attr.mtime {
            if !item.can_edit || item.inode <= 5 {
                return Err(Errno::from(libc::EACCES));
            }
            let mtime_ns = ts
                .sec
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.nsec as i64);
            self.store
                .update_item_mtime(item.inode, mtime_ns)
                .await
                .map_err(store_err_to_errno)?;
        }

        let updated = self
            .store
            .get_item_by_inode_any(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;
        let attr = self.item_to_attr(&updated).await;
        Ok(ReplyAttr {
            ttl: DEFAULT_TTL,
            attr,
        })
    }

    async fn mkdir(
        &self,
        _req: Request,
        parent: Inode,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
    ) -> FuseResult<ReplyEntry> {
        let name_str = valid_posix_component(name)?;
        let item = self
            .store
            .create_local_dir(parent as i64, name_str, now_unix_ns())
            .await
            .map_err(store_err_to_errno)?;
        self.wake_transfers();
        let attr = self.item_to_attr(&item).await;
        Ok(ReplyEntry {
            ttl: DEFAULT_TTL,
            attr,
            generation: 0,
        })
    }

    async fn unlink(&self, _req: Request, parent: Inode, name: &OsStr) -> FuseResult<()> {
        let name_str = valid_posix_component(name)?;
        let outcome = self
            .store
            .unlink_item(parent as i64, name_str)
            .await
            .map_err(store_err_to_errno)?;

        // Open-unlinked safety: defer blob deletion until the final open handle closes.
        if !self.is_inode_open(outcome.inode) {
            self.cache.remove_blob(outcome.inode);
            if !outcome.had_remote_id {
                let _ = self.store.delete_unlinked_local_item(outcome.inode).await;
            }
        }
        if outcome.had_remote_id {
            self.wake_transfers();
        }
        Ok(())
    }

    async fn rmdir(&self, _req: Request, parent: Inode, name: &OsStr) -> FuseResult<()> {
        let name_str = valid_posix_component(name)?;
        let outcome = self
            .store
            .rmdir_item(parent as i64, name_str)
            .await
            .map_err(store_err_to_errno)?;
        if !outcome.had_remote_id {
            let _ = self.store.delete_unlinked_local_item(outcome.inode).await;
        } else {
            self.wake_transfers();
        }
        Ok(())
    }

    async fn rename(
        &self,
        _req: Request,
        parent: Inode,
        name: &OsStr,
        new_parent: Inode,
        new_name: &OsStr,
    ) -> FuseResult<()> {
        self.do_rename(parent, name, new_parent, new_name, 0).await
    }

    async fn rename2(
        &self,
        _req: Request,
        parent: Inode,
        name: &OsStr,
        new_parent: Inode,
        new_name: &OsStr,
        flags: u32,
    ) -> FuseResult<()> {
        self.do_rename(parent, name, new_parent, new_name, flags)
            .await
    }

    async fn create(
        &self,
        _req: Request,
        parent: Inode,
        name: &OsStr,
        _mode: u32,
        flags: u32,
    ) -> FuseResult<ReplyCreated> {
        let name_str = valid_posix_component(name)?;
        let mime = guess_mime_type(name_str);
        let item = self
            .store
            .create_local_file(parent as i64, name_str, mime, now_unix_ns())
            .await
            .map_err(store_err_to_errno)?;

        if let Err(err) = self.cache.create_empty_blob(item.inode).await {
            let _ = self.store.unlink_item(parent as i64, name_str).await;
            let _ = self.store.delete_unlinked_local_item(item.inode).await;
            warn!(error = %err, "failed to initialize write-back blob on create");
            return Err(Errno::from(libc::EIO));
        }

        let accmode = (flags as i32) & libc::O_ACCMODE;
        let writable = accmode != libc::O_RDONLY;
        let fh = self.alloc_handle(item.inode, writable, true);
        let attr = self.item_to_attr(&item).await;
        Ok(ReplyCreated {
            ttl: DEFAULT_TTL,
            attr,
            generation: 0,
            fh,
            flags: 0,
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
        let item = self
            .store
            .get_item_by_inode(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;
        if item.is_folder {
            return Err(Errno::from(libc::EISDIR));
        }

        let accmode = (flags as i32) & libc::O_ACCMODE;
        let writable = accmode == libc::O_WRONLY || accmode == libc::O_RDWR;
        let trunc = ((flags as i32) & libc::O_TRUNC) != 0;
        if writable || trunc {
            ensure_writable_file(&item)?;
        }

        if trunc {
            self.cache
                .truncate(&item, 0)
                .await
                .map_err(|_| Errno::from(libc::EIO))?;
        }

        let fh = self.alloc_handle(item.inode, writable, trunc);
        Ok(ReplyOpen { fh, flags: 0 })
    }

    async fn read(
        &self,
        _req: Request,
        inode: Inode,
        fh: u64,
        offset: u64,
        size: u32,
    ) -> FuseResult<ReplyData> {
        let item = if fh != 0 || self.is_inode_open(inode as i64) {
            self.store
                .get_item_by_inode_any(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        } else {
            self.store
                .get_item_by_inode(inode as i64)
                .await
                .map_err(|_| Errno::from(libc::EIO))?
        }
        .ok_or_else(|| Errno::from(libc::ENOENT))?;

        if item.is_folder {
            return Err(Errno::from(libc::EISDIR));
        }

        if item.is_dirty || item.file_id.is_none() {
            return match self
                .cache
                .read_local_range(item.inode, item.effective_size(), offset, size)
                .await
            {
                Ok(data) => Ok(ReplyData { data }),
                Err(err) => {
                    warn!(inode, error = %err, "local dirty blob read failed");
                    Err(Errno::from(libc::EIO))
                }
            };
        }

        // Virtual .gdoc / .gsheet / .gslides / .gdraw / .gform JSON stub
        if item.is_google_doc {
            let doc_id = item.file_id.as_deref().unwrap_or("");
            let bytes = render_workspace_stub(
                doc_id,
                &self.account_email,
                item.resource_key.as_deref(),
                &item.mime_type,
                item.web_view_link.as_deref(),
            );
            return Ok(ReplyData {
                data: Self::slice_bytes(bytes, offset, size),
            });
        }

        // Out-of-tree shortcut presented as virtual web stub
        if item.mime_type == SHORTCUT_MIME_TYPE && self.is_in_tree_shortcut(&item).await.is_none() {
            let bytes = self.out_of_tree_shortcut_stub(&item);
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

    async fn write(
        &self,
        _req: Request,
        inode: Inode,
        fh: u64,
        offset: u64,
        data: &[u8],
        _write_flags: u32,
        flags: u32,
    ) -> FuseResult<ReplyWrite> {
        let item = self
            .store
            .get_item_by_inode_any(inode as i64)
            .await
            .map_err(|_| Errno::from(libc::EIO))?
            .ok_or_else(|| Errno::from(libc::ENOENT))?;

        ensure_writable_file(&item)?;
        let write_offset = if ((flags as i32) & libc::O_APPEND) != 0 {
            item.effective_size()
        } else {
            offset
        };

        self.cache
            .write_at(&item, write_offset, data)
            .await
            .map_err(|err| {
                warn!(inode, error = %err, "write-back materialization failed");
                Errno::from(libc::EIO)
            })?;
        self.mark_handle_dirty(fh);
        Ok(ReplyWrite {
            written: data.len() as u32,
        })
    }

    async fn flush(&self, _req: Request, inode: Inode, _fh: u64, _lock_owner: u64) -> FuseResult<()> {
        if let Ok(Some(item)) = self.store.get_item_by_inode_any(inode as i64).await {
            if item.is_dirty {
                self.cache.sync_blob(inode as i64).await.map_err(|err| {
                    warn!(inode, error = %err, "flush sync_blob failed");
                    Errno::from(libc::EIO)
                })?;
            }
        }
        Ok(())
    }

    async fn fsync(&self, _req: Request, inode: Inode, _fh: u64, _datasync: bool) -> FuseResult<()> {
        if let Ok(Some(item)) = self.store.get_item_by_inode_any(inode as i64).await {
            if item.is_dirty {
                self.cache.sync_blob(inode as i64).await.map_err(|err| {
                    warn!(inode, error = %err, "fsync sync_blob failed");
                    Errno::from(libc::EIO)
                })?;
            }
        }
        Ok(())
    }

    async fn release(
        &self,
        _req: Request,
        inode: Inode,
        fh: u64,
        _flags: u32,
        _lock_owner: u64,
        _flush: bool,
    ) -> FuseResult<()> {
        let (wrote_dirty, remaining_opens, has_other_writer) =
            self.close_handle(fh, inode as i64);

        let Ok(Some(item)) = self.store.get_item_by_inode_any(inode as i64).await else {
            return Ok(());
        };

        if item.trashed {
            if remaining_opens == 0 {
                let _ = self.store.delete_all_extents_for_inode(item.inode).await;
                self.cache.remove_blob(item.inode);
                if item.file_id.is_none() {
                    let _ = self.store.delete_unlinked_local_item(item.inode).await;
                }
            }
            return Ok(());
        }

        if (wrote_dirty || item.is_dirty) && !has_other_writer {
            let _ = self
                .store
                .enqueue_transfer(
                    item.inode,
                    "upload",
                    50,
                    item.effective_size(),
                    self.upload_debounce_secs,
                )
                .await;
            self.wake_transfers();
        }
        Ok(())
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

    #[tokio::test]
    async fn fuse_handles_resource_key_stubs_and_shortcuts() {
        use gdrive_core::api::DriveShortcutDetails;
        use gdrive_core::db::FOLDER_MIME_TYPE;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        let files = vec![
            DriveFile {
                id: "dir-specs".into(),
                name: "Specs".into(),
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
                id: "dir-work".into(),
                name: "Work".into(),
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
                id: "target-doc".into(),
                name: "Design".into(),
                mime_type: "application/vnd.google-apps.document".into(),
                parents: vec!["dir-specs".into()],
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
                resource_key: Some("0-rk-secret".into()),
                shortcut_details: None,
            },
            DriveFile {
                id: "sc-in".into(),
                name: "LinkToDesign".into(),
                mime_type: SHORTCUT_MIME_TYPE.into(),
                parents: vec!["dir-work".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-01-02T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: None,
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: Some(DriveShortcutDetails {
                    target_id: Some("target-doc".into()),
                    target_mime_type: Some("application/vnd.google-apps.document".into()),
                }),
            },
            DriveFile {
                id: "sc-out".into(),
                name: "ExternalLink".into(),
                mime_type: SHORTCUT_MIME_TYPE.into(),
                parents: vec!["dir-work".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-01-02T00:00:00Z".into()),
                modified_time: None,
                head_revision_id: None,
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: Some(DriveShortcutDetails {
                    target_id: Some("outside-id".into()),
                    target_mime_type: Some("application/vnd.google-apps.spreadsheet".into()),
                }),
            },
        ];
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
        let fs = DriveFuseFs::new(store.clone(), cache, "alex@example.com");
        let req = Request {
            unique: 1,
            uid: 1000,
            gid: 1000,
            pid: 100,
        };

        // 1. .gdoc with resource_key must report exact byte length and preserve resource_key
        let specs = store.lookup_child(INODE_MY_DRIVE, "Specs").await.unwrap().unwrap();
        let doc_entry = fs.lookup(req, specs.inode as u64, OsStr::new("Design.gdoc")).await.unwrap();
        let doc_data = fs.read(req, doc_entry.attr.ino, 0, 0, 4096).await.unwrap();
        assert_eq!(doc_entry.attr.size, doc_data.data.len() as u64);
        let doc_json: serde_json::Value = serde_json::from_slice(&doc_data.data).unwrap();
        assert_eq!(doc_json["resource_key"], "0-rk-secret");

        // 2. In-tree shortcut in Work/ pointing to Specs/Design.gdoc must use "../Specs/Design.gdoc"
        let work = store.lookup_child(INODE_MY_DRIVE, "Work").await.unwrap().unwrap();
        let sc_in = fs.lookup(req, work.inode as u64, OsStr::new("LinkToDesign")).await.unwrap();
        assert_eq!(sc_in.attr.kind, FileType::Symlink);
        let link = fs.readlink(req, sc_in.attr.ino).await.unwrap();
        assert_eq!(std::str::from_utf8(&link.data).unwrap(), "../Specs/Design.gdoc");
        assert_eq!(sc_in.attr.size, "../Specs/Design.gdoc".len() as u64);

        // 3. Out-of-tree shortcut must report non-zero stub size matching read()
        let sc_out = fs.lookup(req, work.inode as u64, OsStr::new("ExternalLink")).await.unwrap();
        assert_eq!(sc_out.attr.kind, FileType::RegularFile);
        let out_data = fs.read(req, sc_out.attr.ino, 0, 0, 4096).await.unwrap();
        assert!(sc_out.attr.size > 0);
        assert_eq!(sc_out.attr.size, out_data.data.len() as u64);
        let out_json: serde_json::Value = serde_json::from_slice(&out_data.data).unwrap();
        assert_eq!(out_json["doc_id"], "outside-id");
    }

    #[tokio::test]
    async fn fuse_writeback_atomic_save_preserves_file_id_and_open_unlinked_handles() {
        use wiremock::matchers::{header, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/cloud-report"))
            .and(query_param("alt", "media"))
            .and(header("range", "bytes=0-11"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"hello world!".to_vec()))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        ingest_files_batch(
            &store,
            "alex@example.com",
            &[DriveFile {
                id: "cloud-report".into(),
                name: "report.txt".into(),
                mime_type: "text/plain".into(),
                parents: vec!["root".into()],
                drive_id: None,
                size: Some("12".into()),
                md5_checksum: Some("fc3ff98e8c6a0d3087d515c0473f8677".into()),
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: Some("2026-01-01T00:00:00Z".into()),
                head_revision_id: Some("rev-7".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: Some("https://drive.google.com/file/d/cloud-report/view".into()),
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }],
            None,
        )
        .await
        .unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::with_chunk_size(dir.path(), 16, store.clone(), client).unwrap();
        let fs = DriveFuseFs::new(store.clone(), cache.clone(), "alex@example.com")
            .with_upload_debounce_secs(2);
        let req = Request {
            unique: 1,
            uid: 1000,
            gid: 1000,
            pid: 100,
        };

        // 1. Partial write into clean remote file hydrates untouched bytes first
        let orig = fs.lookup(req, INODE_MY_DRIVE as u64, OsStr::new("report.txt")).await.unwrap();
        let opened = fs.open(req, orig.attr.ino, libc::O_RDWR as u32).await.unwrap();
        fs.write(req, orig.attr.ino, opened.fh, 6, b"DRIVE", 0, 0).await.unwrap();
        let read_back = fs.read(req, orig.attr.ino, opened.fh, 0, 12).await.unwrap();
        assert_eq!(read_back.data.as_ref(), b"hello DRIVE!");

        // Keep an open read handle on old report.txt while Vim/LibreOffice atomic-saves over it!
        let reader_fd = fs.open(req, orig.attr.ino, libc::O_RDONLY as u32).await.unwrap();
        fs.release(req, orig.attr.ino, opened.fh, 0, 0, true).await.unwrap();

        // 2. Atomic-save pattern: create temp sibling -> write -> close -> rename over report.txt
        let tmp = fs
            .create(req, INODE_MY_DRIVE as u64, OsStr::new(".report.txt.tmp"), 0o644, libc::O_RDWR as u32)
            .await
            .unwrap();
        fs.write(req, tmp.attr.ino, tmp.fh, 0, b"atomic v2 content", 0, 0).await.unwrap();
        fs.release(req, tmp.attr.ino, tmp.fh, 0, 0, true).await.unwrap();
        fs.rename(
            req,
            INODE_MY_DRIVE as u64,
            OsStr::new(".report.txt.tmp"),
            INODE_MY_DRIVE as u64,
            OsStr::new("report.txt"),
        )
        .await
        .unwrap();

        // Target's Drive file_id and revision base must be preserved on the new file!
        let replaced = store.lookup_child(INODE_MY_DRIVE, "report.txt").await.unwrap().unwrap();
        assert_eq!(replaced.inode, tmp.attr.ino as i64);
        assert_eq!(replaced.file_id.as_deref(), Some("cloud-report"));
        assert_eq!(replaced.base_revision_id.as_deref(), Some("rev-7"));
        assert!(replaced.is_dirty);
        assert_eq!(replaced.effective_size(), 17);

        // 3. Open-unlinked handle on old inode must STILL read the old data until closed!
        let old_read = fs.read(req, orig.attr.ino, reader_fd.fh, 0, 12).await.unwrap();
        assert_eq!(old_read.data.as_ref(), b"hello DRIVE!");
        assert!(cache.blob_path(orig.attr.ino as i64).exists());
        fs.release(req, orig.attr.ino, reader_fd.fh, 0, 0, false).await.unwrap();
        assert!(!cache.blob_path(orig.attr.ino as i64).exists());

        // 4. mkdir, nested file, truncate (setattr), unlink, rmdir
        let sub = fs.mkdir(req, INODE_MY_DRIVE as u64, OsStr::new("Drafts"), 0o755, 0).await.unwrap();
        let note = fs
            .create(req, sub.attr.ino, OsStr::new("draft.txt"), 0o644, libc::O_RDWR as u32)
            .await
            .unwrap();
        fs.write(req, note.attr.ino, note.fh, 0, b"0123456789", 0, 0).await.unwrap();
        let trunc = fs
            .setattr(
                req,
                note.attr.ino,
                Some(note.fh),
                SetAttr {
                    size: Some(4),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(trunc.attr.size, 4);
        let note_data = fs.read(req, note.attr.ino, note.fh, 0, 16).await.unwrap();
        assert_eq!(note_data.data.as_ref(), b"0123");
        fs.release(req, note.attr.ino, note.fh, 0, 0, true).await.unwrap();

        // rmdir on non-empty directory must fail with ENOTEMPTY
        assert!(fs.rmdir(req, INODE_MY_DRIVE as u64, OsStr::new("Drafts")).await.is_err());
        fs.unlink(req, sub.attr.ino, OsStr::new("draft.txt")).await.unwrap();
        fs.rmdir(req, INODE_MY_DRIVE as u64, OsStr::new("Drafts")).await.unwrap();
        assert!(store.lookup_child(INODE_MY_DRIVE, "Drafts").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn fuse_open_unlinked_clean_file_and_guards_gdoc_and_cross_drive_rename() {
        use gdrive_core::api::DriveSharedDrive;
        use gdrive_core::db::INODE_SHARED_DRIVES;
        use gdrive_core::ingest::ingest_shared_drives;
        use wiremock::matchers::{header, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/drive/v3/files/clean-bin"))
            .and(query_param("alt", "media"))
            .and(header("range", "bytes=0-9"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"0123456789".to_vec()))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();
        ingest_shared_drives(
            &store,
            &[DriveSharedDrive {
                id: "sd-1".into(),
                name: "Team".into(),
                hidden: false,
            }],
        )
        .await
        .unwrap();
        ingest_files_batch(
            &store,
            "alex@example.com",
            &[
                DriveFile {
                    id: "clean-bin".into(),
                    name: "data.bin".into(),
                    mime_type: "application/octet-stream".into(),
                    parents: vec!["root".into()],
                    drive_id: None,
                    size: Some("10".into()),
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
                },
                DriveFile {
                    id: "gdoc-1".into(),
                    name: "Plan".into(),
                    mime_type: "application/vnd.google-apps.document".into(),
                    parents: vec!["root".into()],
                    drive_id: None,
                    size: None,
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
                },
            ],
            None,
        )
        .await
        .unwrap();

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );
        let cache = SparseBlockCache::with_chunk_size(dir.path(), 16, store.clone(), client).unwrap();
        let fs = DriveFuseFs::new(store.clone(), cache.clone(), "alex@example.com");
        let req = Request {
            unique: 1,
            uid: 1000,
            gid: 1000,
            pid: 100,
        };

        // 1. Open clean uncached file, unlink it before reading, then read & close -> extents cleaned!
        let clean = fs.lookup(req, INODE_MY_DRIVE as u64, OsStr::new("data.bin")).await.unwrap();
        let fd = fs.open(req, clean.attr.ino, libc::O_RDONLY as u32).await.unwrap();
        fs.unlink(req, INODE_MY_DRIVE as u64, OsStr::new("data.bin")).await.unwrap();
        let bytes = fs.read(req, clean.attr.ino, fd.fh, 0, 10).await.unwrap();
        assert_eq!(bytes.data.as_ref(), b"0123456789");
        assert_eq!(store.total_cached_bytes().await.unwrap(), 10);
        fs.release(req, clean.attr.ino, fd.fh, 0, 0, false).await.unwrap();
        assert_eq!(store.total_cached_bytes().await.unwrap(), 0);
        assert!(!cache.blob_path(clean.attr.ino as i64).exists());

        // 2. Atomic-save over .gdoc must NOT hijack the Google Doc's file_id
        let tmp = fs
            .create(req, INODE_MY_DRIVE as u64, OsStr::new(".tmp"), 0o644, libc::O_RDWR as u32)
            .await
            .unwrap();
        fs.release(req, tmp.attr.ino, tmp.fh, 0, 0, true).await.unwrap();
        fs.rename(
            req,
            INODE_MY_DRIVE as u64,
            OsStr::new(".tmp"),
            INODE_MY_DRIVE as u64,
            OsStr::new("Plan.gdoc"),
        )
        .await
        .unwrap();
        let replaced = store.lookup_child(INODE_MY_DRIVE, "Plan.gdoc").await.unwrap().unwrap();
        assert_eq!(replaced.file_id, None); // Did NOT hijack gdoc-1!

        // 3. Cross-drive rename (My Drive -> Shared Drive) must fail with EXDEV
        let team_dir = store.lookup_child(INODE_SHARED_DRIVES, "Team").await.unwrap().unwrap();
        let xdev = fs
            .rename(
                req,
                INODE_MY_DRIVE as u64,
                OsStr::new("Plan.gdoc"),
                team_dir.inode as u64,
                OsStr::new("Plan.gdoc"),
            )
            .await;
        assert_eq!(xdev.unwrap_err(), Errno::from(libc::EXDEV));
    }
}
