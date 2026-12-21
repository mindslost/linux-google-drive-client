use std::collections::{HashMap, HashSet};
use std::path::Path;

use chrono::{DateTime, Utc};
use gdrive_ipc::types::ConflictInfo;
use sqlx::Row;

use crate::api::{DriveChange, DriveFile, DriveSharedDrive};
use crate::db::{
    enqueue_transfer_tx, AccountStore, StoreError, FOLDER_MIME_TYPE, INODE_MY_DRIVE,
    INODE_SHARED_DRIVES, INODE_SHARED_WITH_ME,
};
use crate::posix::{
    append_disambiguator, render_workspace_stub, resolve_sibling_names, sanitize_posix_name,
    workspace_stub_extension, SiblingNameInput,
};
use crate::transfer::snapshot_conflict_blob;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedEntry {
    pub inode: i64,
    pub parent_inode: i64,
    pub posix_name: String,
    pub removed: bool,
}

#[derive(Debug, Default)]
pub struct IngestSummary {
    pub upserted: usize,
    pub removed: usize,
    pub queued_downloads: usize,
    pub changed_entries: Vec<ChangedEntry>,
    pub conflicts: Vec<ConflictInfo>,
}

fn parse_rfc3339_ns(ts: Option<&str>) -> i64 {
    ts.and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .and_then(|dt| dt.timestamp_nanos_opt())
        .unwrap_or(0)
}

/// Upserts Shared Drives registry entries and ensures each visible Shared Drive has a
/// top-level virtual directory directly under `INODE_SHARED_DRIVES` (inode 3).
pub async fn ingest_shared_drives(
    store: &AccountStore,
    drives: &[DriveSharedDrive],
) -> Result<IngestSummary, StoreError> {
    let mut summary = IngestSummary::default();
    let now = Utc::now().timestamp();
    let mut tx = store.writer().begin().await?;

    let siblings: Vec<SiblingNameInput> = drives
        .iter()
        .filter(|d| !d.hidden)
        .map(|d| SiblingNameInput {
            file_id: d.id.clone(),
            created_time: String::new(),
            remote_name: d.name.clone(),
            mime_type: FOLDER_MIME_TYPE.into(),
            is_folder: true,
        })
        .collect();
    let resolved_names = resolve_sibling_names(siblings);

    for drive in drives {
        sqlx::query(
            r#"
            INSERT INTO shared_drives (drive_id, name, hidden, updated_at)
            VALUES (?1, ?2, ?3, ?4)
            ON CONFLICT(drive_id) DO UPDATE SET
                name = excluded.name,
                hidden = excluded.hidden,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(&drive.id)
        .bind(&drive.name)
        .bind(if drive.hidden { 1i64 } else { 0i64 })
        .bind(now)
        .execute(&mut *tx)
        .await?;

        if drive.hidden {
            if let Some(row) = sqlx::query(
                "SELECT inode, posix_name FROM drive_items WHERE file_id = ?1 AND trashed = 0",
            )
            .bind(&drive.id)
            .fetch_optional(&mut *tx)
            .await?
            {
                let ino: i64 = row.try_get("inode")?;
                let posix_name: String = row.try_get("posix_name")?;
                sqlx::query("UPDATE drive_items SET trashed = 1 WHERE inode = ?1")
                    .bind(ino)
                    .execute(&mut *tx)
                    .await?;
                summary.removed += 1;
                summary.changed_entries.push(ChangedEntry {
                    inode: ino,
                    parent_inode: INODE_SHARED_DRIVES,
                    posix_name,
                    removed: true,
                });
            }
            continue;
        }

        let desired_name = resolved_names
            .get(&drive.id)
            .cloned()
            .unwrap_or_else(|| sanitize_posix_name(&drive.name, FOLDER_MIME_TYPE));
        let existing_ino: i64 =
            sqlx::query_scalar("SELECT inode FROM drive_items WHERE file_id = ?1")
                .bind(&drive.id)
                .fetch_optional(&mut *tx)
                .await?
                .unwrap_or(-1);
        let posix_name = pick_unique_posix_name(
            &mut tx,
            INODE_SHARED_DRIVES,
            existing_ino,
            &desired_name,
            &drive.id,
            true,
        )
        .await?;

        sqlx::query(
            r#"
            INSERT INTO drive_items
                (file_id, drive_id, parent_inode, parent_file_id, remote_name, posix_name, mime_type, is_folder, is_google_doc, trashed, can_edit)
            VALUES (?1, ?1, ?2, NULL, ?3, ?4, ?5, 1, 0, 0, 1)
            ON CONFLICT(file_id) DO UPDATE SET
                drive_id = excluded.drive_id,
                parent_inode = excluded.parent_inode,
                remote_name = excluded.remote_name,
                posix_name = excluded.posix_name,
                trashed = 0
            "#,
        )
        .bind(&drive.id)
        .bind(INODE_SHARED_DRIVES)
        .bind(&drive.name)
        .bind(&posix_name)
        .bind(FOLDER_MIME_TYPE)
        .execute(&mut *tx)
        .await?;

        let inode: i64 = sqlx::query_scalar("SELECT inode FROM drive_items WHERE file_id = ?1")
            .bind(&drive.id)
            .fetch_one(&mut *tx)
            .await?;

        summary.upserted += 1;
        summary.changed_entries.push(ChangedEntry {
            inode,
            parent_inode: INODE_SHARED_DRIVES,
            posix_name,
            removed: false,
        });
    }

    tx.commit().await?;
    Ok(summary)
}

/// Bulk-ingests a bootstrap list of `DriveFile` items with two-pass parent resolution
/// and deterministic sibling name disambiguation (Spec §3.3).
pub async fn ingest_files_batch(
    store: &AccountStore,
    account_email: &str,
    files: &[DriveFile],
    my_drive_root_id: Option<&str>,
) -> Result<IngestSummary, StoreError> {
    ingest_files_batch_with_cache(store, account_email, files, my_drive_root_id, None).await
}

pub async fn ingest_files_batch_with_cache(
    store: &AccountStore,
    account_email: &str,
    files: &[DriveFile],
    my_drive_root_id: Option<&str>,
    cache_root: Option<&Path>,
) -> Result<IngestSummary, StoreError> {
    let mut summary = IngestSummary::default();
    if files.is_empty() {
        return Ok(summary);
    }

    // Deduplicate by file_id (keeping the last entry) and skip reserved/Shared Drive roots
    // before sibling disambiguation so skipped root events never collide with My Drive items.
    let mut deduped: HashMap<&str, &DriveFile> = HashMap::with_capacity(files.len());
    let mut dedup_order: Vec<&str> = Vec::with_capacity(files.len());
    for f in files {
        if f.id == "root"
            || my_drive_root_id == Some(f.id.as_str())
            || f.drive_id.as_deref() == Some(f.id.as_str())
        {
            continue;
        }
        if deduped.insert(f.id.as_str(), f).is_none() {
            dedup_order.push(f.id.as_str());
        }
    }
    let mut ordered: Vec<&DriveFile> = dedup_order
        .into_iter()
        .filter_map(|id| deduped.get(id).copied())
        .collect();

    // Group active files by raw parent key so sibling duplicates are deterministically disambiguated.
    let mut by_parent: HashMap<String, Vec<&DriveFile>> = HashMap::new();
    let mut all_file_ids: HashSet<&str> = HashSet::with_capacity(ordered.len());
    for f in &ordered {
        all_file_ids.insert(f.id.as_str());
    }

    for f in &ordered {
        if f.trashed {
            continue;
        }
        let parent_key = classify_parent_key(f, my_drive_root_id, &all_file_ids);
        by_parent.entry(parent_key).or_default().push(f);
    }

    let mut posix_map: HashMap<String, String> = HashMap::with_capacity(ordered.len());
    for siblings in by_parent.values() {
        let inputs = siblings
            .iter()
            .map(|f| SiblingNameInput {
                file_id: f.id.clone(),
                created_time: f.created_time.clone().unwrap_or_default(),
                remote_name: f.name.clone(),
                mime_type: f.mime_type.clone(),
                is_folder: f.mime_type == FOLDER_MIME_TYPE,
            })
            .collect();
        posix_map.extend(resolve_sibling_names(inputs));
    }

    let mut tx = store.writer().begin().await?;

    // Pass 1: insert or update items with temporary unique posix_name when parent isn't resolved yet.
    // Sort folders before files so most parents already exist in Pass 1.
    ordered.sort_by_key(|f| if f.mime_type == FOLDER_MIME_TYPE { 0u8 } else { 1u8 });

    // Load known file_id -> inode/revision/dirty mapping only for IDs referenced by this batch
    // (avoids O(N^2) full-table scans and gigabytes of churn on 100k+ item Drives).
    let mut lookup_ids: Vec<&str> = Vec::with_capacity(ordered.len() * 2);
    let mut seen_lookup: HashSet<&str> = HashSet::with_capacity(ordered.len() * 2);
    for f in &ordered {
        if seen_lookup.insert(f.id.as_str()) {
            lookup_ids.push(f.id.as_str());
        }
        if let Some(pid) = f.parents.first() {
            if seen_lookup.insert(pid.as_str()) {
                lookup_ids.push(pid.as_str());
            }
        }
        if let Some(ref did) = f.drive_id {
            if seen_lookup.insert(did.as_str()) {
                lookup_ids.push(did.as_str());
            }
        }
    }

    let mut file_id_to_inode: HashMap<String, i64> =
        HashMap::with_capacity(lookup_ids.len() + 2);
    let mut existing_revisions: HashMap<String, Option<String>> =
        HashMap::with_capacity(ordered.len());
    let mut dirty_inodes: HashMap<i64, String> = HashMap::new();

    for chunk in lookup_ids.chunks(500) {
        let placeholders = std::iter::repeat_n("?", chunk.len())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT inode, file_id, head_revision_id, is_dirty, posix_name FROM drive_items WHERE file_id IN ({placeholders})"
        );
        let mut q = sqlx::query(&sql);
        for id in chunk {
            q = q.bind(*id);
        }
        let rows = q.fetch_all(&mut *tx).await?;
        for row in rows {
            let fid: String = row.try_get("file_id")?;
            let ino: i64 = row.try_get("inode")?;
            let rev: Option<String> = row.try_get("head_revision_id")?;
            let is_dirty: i64 = row.try_get("is_dirty")?;
            file_id_to_inode.insert(fid.clone(), ino);
            existing_revisions.insert(fid, rev);
            if is_dirty != 0 {
                let pname: String = row.try_get("posix_name")?;
                dirty_inodes.insert(ino, pname);
            }
        }
    }
    if let Some(root_id) = my_drive_root_id {
        file_id_to_inode.insert(root_id.to_string(), INODE_MY_DRIVE);
    }
    file_id_to_inode.insert("root".to_string(), INODE_MY_DRIVE);

    // Track inodes that have pending conflict (dirty locally while remote changed) so Pass 2 skips clobbering them.
    let mut skipped_dirty_inodes: HashSet<i64> = HashSet::new();
    let mut pending_conflicts: Vec<(i64, &'static str, String, Option<String>)> = Vec::new();

    // First insert placeholders for all items with NULL parent_inode (safe against UNIQUE index
    // and FK ordering), then attach resolved parent_inode + final posix_name in Pass 2.
    for f in &ordered {
        if let Some(&ino) = file_id_to_inode.get(&f.id) {
            if ino <= 5 {
                continue;
            }
            if let Some(dirty_name) = dirty_inodes.get(&ino) {
                let rev_changed = existing_revisions
                    .get(&f.id)
                    .and_then(|r| r.as_deref())
                    != f.head_revision_id.as_deref();
                if f.trashed || rev_changed {
                    let conflict_type = if f.trashed { "edit_delete" } else { "edit_edit" };
                    let remote_size: i64 = f
                        .size
                        .as_deref()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let mtime_ns = parse_rfc3339_ns(f.modified_time.as_deref());
                    // Update remote metadata columns for visibility, but preserve local dirty blob/name/size!
                    sqlx::query(
                        r#"
                        UPDATE drive_items SET
                            remote_size = ?2,
                            remote_md5 = ?3,
                            remote_mtime_ns = ?4,
                            head_revision_id = ?5,
                            sync_state = 'conflict'
                        WHERE inode = ?1
                        "#,
                    )
                    .bind(ino)
                    .bind(remote_size)
                    .bind(&f.md5_checksum)
                    .bind(mtime_ns)
                    .bind(&f.head_revision_id)
                    .execute(&mut *tx)
                    .await?;
                    pending_conflicts.push((
                        ino,
                        conflict_type,
                        dirty_name.clone(),
                        f.head_revision_id.clone(),
                    ));
                }
                skipped_dirty_inodes.insert(ino);
                continue;
            }
        }
        if f.trashed {
            if let Some(&ino) = file_id_to_inode.get(&f.id) {
                sqlx::query("UPDATE drive_items SET trashed = 1 WHERE inode = ?1")
                    .bind(ino)
                    .execute(&mut *tx)
                    .await?;
                summary.removed += 1;
            }
            continue;
        }

        let is_folder = f.mime_type == FOLDER_MIME_TYPE;
        let is_gdoc = workspace_stub_extension(&f.mime_type).is_some();
        let remote_size: i64 = if is_gdoc {
            render_workspace_stub(
                &f.id,
                account_email,
                f.resource_key.as_deref(),
                &f.mime_type,
                f.web_view_link.as_deref(),
            )
            .len() as i64
        } else {
            f.size
                .as_deref()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0)
        };
        let mtime_ns = parse_rfc3339_ns(f.modified_time.as_deref());
        let can_edit = f.capabilities.as_ref().map(|c| c.can_edit).unwrap_or(true);
        let parent_file_id = f.parents.first().cloned();
        let shortcut_target_id = f.shortcut_details.as_ref().and_then(|s| s.target_id.clone());
        let shortcut_target_mime = f
            .shortcut_details
            .as_ref()
            .and_then(|s| s.target_mime_type.clone());

        let temp_posix = format!(".staging-{}", f.id);

        if let Some(&ino) = file_id_to_inode.get(&f.id) {
            let rev_changed = existing_revisions
                .get(&f.id)
                .and_then(|r| r.as_deref())
                != f.head_revision_id.as_deref();

            sqlx::query(
                r#"
                UPDATE drive_items SET
                    drive_id = ?2,
                    parent_file_id = ?3,
                    remote_name = ?4,
                    posix_name = ?5,
                    mime_type = ?6,
                    is_folder = ?7,
                    is_google_doc = ?8,
                    shortcut_target_id = ?9,
                    shortcut_target_mime = ?10,
                    remote_size = ?11,
                    remote_md5 = ?12,
                    remote_mtime_ns = ?13,
                    head_revision_id = ?14,
                    trashed = 0,
                    can_edit = ?15,
                    web_view_link = ?16,
                    resource_key = ?17,
                    base_name = ?4,
                    base_parent_id = ?3,
                    base_md5 = ?12,
                    base_mtime_ns = ?13,
                    base_revision_id = ?14
                WHERE inode = ?1
                "#,
            )
            .bind(ino)
            .bind(&f.drive_id)
            .bind(&parent_file_id)
            .bind(&f.name)
            .bind(&temp_posix)
            .bind(&f.mime_type)
            .bind(if is_folder { 1i64 } else { 0i64 })
            .bind(if is_gdoc { 1i64 } else { 0i64 })
            .bind(&shortcut_target_id)
            .bind(&shortcut_target_mime)
            .bind(remote_size)
            .bind(&f.md5_checksum)
            .bind(mtime_ns)
            .bind(&f.head_revision_id)
            .bind(if can_edit { 1i64 } else { 0i64 })
            .bind(&f.web_view_link)
            .bind(&f.resource_key)
            .execute(&mut *tx)
            .await?;

            if rev_changed {
                sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
                    .bind(ino)
                    .execute(&mut *tx)
                    .await?;
            }
        } else {
            sqlx::query(
                r#"
                INSERT INTO drive_items (
                    file_id, drive_id, parent_inode, parent_file_id,
                    remote_name, posix_name, mime_type, is_folder, is_google_doc,
                    shortcut_target_id, shortcut_target_mime,
                    remote_size, remote_md5, remote_mtime_ns, head_revision_id,
                    trashed, can_edit, web_view_link, resource_key,
                    base_name, base_parent_id, base_md5, base_mtime_ns, base_revision_id
                ) VALUES (
                    ?1, ?2, NULL, ?3,
                    ?4, ?5, ?6, ?7, ?8,
                    ?9, ?10,
                    ?11, ?12, ?13, ?14,
                    0, ?15, ?16, ?17,
                    ?4, ?3, ?12, ?13, ?14
                )
                "#,
            )
            .bind(&f.id)
            .bind(&f.drive_id)
            .bind(&parent_file_id)
            .bind(&f.name)
            .bind(&temp_posix)
            .bind(&f.mime_type)
            .bind(if is_folder { 1i64 } else { 0i64 })
            .bind(if is_gdoc { 1i64 } else { 0i64 })
            .bind(&shortcut_target_id)
            .bind(&shortcut_target_mime)
            .bind(remote_size)
            .bind(&f.md5_checksum)
            .bind(mtime_ns)
            .bind(&f.head_revision_id)
            .bind(if can_edit { 1i64 } else { 0i64 })
            .bind(&f.web_view_link)
            .bind(&f.resource_key)
            .execute(&mut *tx)
            .await?;

            let ino: i64 = sqlx::query_scalar("SELECT inode FROM drive_items WHERE file_id = ?1")
                .bind(&f.id)
                .fetch_one(&mut *tx)
                .await?;
            file_id_to_inode.insert(f.id.clone(), ino);
        }
    }

    // Pass 2: attach resolved `parent_inode`, collision-free `posix_name`, and inherit offline pins.
    for f in &ordered {
        if f.trashed {
            continue;
        }
        let Some(&ino) = file_id_to_inode.get(&f.id) else {
            continue;
        };
        if ino <= 5 || skipped_dirty_inodes.contains(&ino) {
            continue;
        }
        let parent_inode = resolve_parent_inode_opt(f, ino, &file_id_to_inode);
        let desired_name = posix_map
            .get(&f.id)
            .cloned()
            .unwrap_or_else(|| sanitize_posix_name(&f.name, &f.mime_type));

        let final_name = if let Some(pinode) = parent_inode {
            pick_unique_posix_name(
                &mut tx,
                pinode,
                ino,
                &desired_name,
                &f.id,
                f.mime_type == FOLDER_MIME_TYPE,
            )
            .await?
        } else {
            // Keep parent_inode = NULL with a unique staging name until its parent folder page arrives.
            format!(".staging-{}", f.id)
        };

        sqlx::query("UPDATE drive_items SET parent_inode = ?2, posix_name = ?3 WHERE inode = ?1")
            .bind(ino)
            .bind(parent_inode)
            .bind(&final_name)
            .execute(&mut *tx)
            .await?;

        // If this item is a folder, attach any children that arrived on earlier pages waiting for it.
        if f.mime_type == FOLDER_MIME_TYPE {
            let waiting_rows = sqlx::query(
                "SELECT inode, file_id, remote_name, mime_type, is_folder FROM drive_items WHERE parent_file_id = ?1 AND parent_inode IS NULL AND trashed = 0",
            )
            .bind(&f.id)
            .fetch_all(&mut *tx)
            .await?;
            for wrow in waiting_rows {
                let w_ino: i64 = wrow.try_get("inode")?;
                if w_ino == ino {
                    continue;
                }
                let w_fid: String = wrow.try_get("file_id")?;
                let w_rname: String = wrow.try_get("remote_name")?;
                let w_mime: String = wrow.try_get("mime_type")?;
                let w_is_folder: i64 = wrow.try_get("is_folder")?;
                let w_desired = sanitize_posix_name(&w_rname, &w_mime);
                let w_final = pick_unique_posix_name(
                    &mut tx,
                    ino,
                    w_ino,
                    &w_desired,
                    &w_fid,
                    w_is_folder != 0,
                )
                .await?;
                sqlx::query(
                    "UPDATE drive_items SET parent_inode = ?2, posix_name = ?3 WHERE inode = ?1",
                )
                .bind(w_ino)
                .bind(ino)
                .bind(&w_final)
                .execute(&mut *tx)
                .await?;
            }
        }

        let Some(parent_inode) = parent_inode else {
            continue;
        };

        // Spec §4.3: newly ingested items under a pinned folder inherit pin_mode='inherited',
        // and any pinned item (explicit OR inherited) queues background chunk hydration on create/update.
        let parent_pinned: i64 = sqlx::query_scalar(
            "SELECT COALESCE(is_pinned_offline, 0) FROM drive_items WHERE inode = ?1",
        )
        .bind(parent_inode)
        .fetch_optional(&mut *tx)
        .await?
        .unwrap_or(0);

        let row = sqlx::query(
            "SELECT pin_mode, is_pinned_offline, is_folder, is_google_doc, remote_size FROM drive_items WHERE inode = ?1",
        )
        .bind(ino)
        .fetch_one(&mut *tx)
        .await?;
        let pin_mode: String = row.try_get("pin_mode")?;
        let mut item_pinned: bool = row.try_get::<i64, _>("is_pinned_offline")? != 0;
        let is_folder: i64 = row.try_get("is_folder")?;
        let is_gdoc: i64 = row.try_get("is_google_doc")?;
        let remote_size: i64 = row.try_get("remote_size")?;

        if parent_pinned != 0 && pin_mode == "none" {
            sqlx::query(
                "UPDATE drive_items SET pin_mode = 'inherited', is_pinned_offline = 1 WHERE inode = ?1",
            )
            .bind(ino)
            .execute(&mut *tx)
            .await?;
            item_pinned = true;
        }
        if item_pinned && is_folder == 0 && is_gdoc == 0 && remote_size > 0 {
            let rev_changed = existing_revisions
                .get(&f.id)
                .and_then(|r| r.as_deref())
                != f.head_revision_id.as_deref();
            let is_new = !existing_revisions.contains_key(&f.id);
            if is_new || rev_changed || (parent_pinned != 0 && pin_mode == "none") {
                enqueue_transfer_tx(&mut tx, ino, "download", 60, remote_size as u64, 0).await?;
                summary.queued_downloads += 1;
            }
        }

        summary.upserted += 1;
        summary.changed_entries.push(ChangedEntry {
            inode: ino,
            parent_inode,
            posix_name: final_name,
            removed: false,
        });
    }

    tx.commit().await?;

    for (ino, ctype, dirty_name, remote_rev) in pending_conflicts {
        let (copy_path, local_md5) = match cache_root {
            Some(root) => snapshot_conflict_blob(root, ino, &dirty_name).await,
            None => (format!("blobs/{ino}.bin"), None),
        };
        if let Ok(Some(info)) = store
            .record_conflict(
                ino,
                ctype,
                &copy_path,
                remote_rev.as_deref(),
                local_md5.as_deref(),
            )
            .await
        {
            summary.conflicts.push(info);
        }
    }

    Ok(summary)
}

/// Applies incremental `changes.list` deltas to `AccountStore`, updating Shared Drives,
/// upserting modified items, invalidating changed chunk extents, and marking removed items trashed.
pub async fn apply_changes(
    store: &AccountStore,
    account_email: &str,
    changes: &[DriveChange],
    my_drive_root_id: Option<&str>,
) -> Result<IngestSummary, StoreError> {
    apply_changes_with_cache(store, account_email, changes, my_drive_root_id, None).await
}

pub async fn apply_changes_with_cache(
    store: &AccountStore,
    account_email: &str,
    changes: &[DriveChange],
    my_drive_root_id: Option<&str>,
    cache_root: Option<&Path>,
) -> Result<IngestSummary, StoreError> {
    let mut summary = IngestSummary::default();

    // Keep only the last change per drive_id and per file_id so remove-then-readd,
    // edit-then-delete, and duplicate pages converge cleanly.
    let mut final_drive_change: HashMap<String, Option<DriveSharedDrive>> = HashMap::new();
    let mut drive_order: Vec<String> = Vec::new();
    let mut final_file_change: HashMap<String, Option<DriveFile>> = HashMap::new();
    let mut file_order: Vec<String> = Vec::new();

    for ch in changes {
        if ch.removed {
            if let Some(ref fid) = ch.file_id {
                if !final_file_change.contains_key(fid) {
                    file_order.push(fid.clone());
                }
                final_file_change.insert(fid.clone(), None);
            } else if let Some(ref did) = ch.drive_id {
                if !final_drive_change.contains_key(did) {
                    drive_order.push(did.clone());
                }
                final_drive_change.insert(did.clone(), None);
            }
            continue;
        }
        if let Some(ref drive) = ch.drive {
            if !final_drive_change.contains_key(&drive.id) {
                drive_order.push(drive.id.clone());
            }
            final_drive_change.insert(drive.id.clone(), Some(drive.clone()));
        }
        if let Some(ref file) = ch.file {
            if !final_file_change.contains_key(&file.id) {
                file_order.push(file.id.clone());
            }
            if file.trashed {
                final_file_change.insert(file.id.clone(), None);
            } else {
                final_file_change.insert(file.id.clone(), Some(file.clone()));
            }
        }
    }

    let mut drives = Vec::new();
    let mut removed_drive_ids = Vec::new();
    for did in drive_order {
        match final_drive_change.remove(&did) {
            Some(Some(drive)) => drives.push(drive),
            Some(None) => removed_drive_ids.push(did),
            None => {}
        }
    }

    let mut upserts = Vec::new();
    let mut removed_ids = removed_drive_ids.clone();
    for fid in file_order {
        match final_file_change.remove(&fid) {
            Some(Some(file)) => upserts.push(file),
            Some(None) => removed_ids.push(fid),
            None => {}
        }
    }

    if !drives.is_empty() {
        let ds = ingest_shared_drives(store, &drives).await?;
        summary.upserted += ds.upserted;
        summary.removed += ds.removed;
        summary.changed_entries.extend(ds.changed_entries);
    }

    if !removed_ids.is_empty() {
        let now = Utc::now().timestamp();
        let mut edit_delete_conflicts: Vec<(i64, String, Option<String>)> = Vec::new();
        let mut tx = store.writer().begin().await?;
        for did in &removed_drive_ids {
            sqlx::query("UPDATE shared_drives SET hidden = 1, updated_at = ?2 WHERE drive_id = ?1")
                .bind(did)
                .bind(now)
                .execute(&mut *tx)
                .await?;
        }
        for fid in &removed_ids {
            if let Some(row) = sqlx::query(
                "SELECT inode, COALESCE(parent_inode, 2) AS parent_inode, posix_name, is_dirty, head_revision_id FROM drive_items WHERE file_id = ?1 AND trashed = 0",
            )
            .bind(fid)
            .fetch_optional(&mut *tx)
            .await?
            {
                let ino: i64 = row.try_get("inode")?;
                let parent_inode: i64 = row.try_get("parent_inode")?;
                let posix_name: String = row.try_get("posix_name")?;
                let is_dirty: i64 = row.try_get("is_dirty")?;
                let rev: Option<String> = row.try_get("head_revision_id")?;

                // Never clobber an unsynced dirty local edit when remote is deleted/trashed!
                if is_dirty != 0 {
                    sqlx::query("UPDATE drive_items SET sync_state = 'conflict' WHERE inode = ?1")
                        .bind(ino)
                        .execute(&mut *tx)
                        .await?;
                    edit_delete_conflicts.push((ino, posix_name, rev));
                    continue;
                }

                sqlx::query("UPDATE drive_items SET trashed = 1 WHERE inode = ?1")
                    .bind(ino)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("DELETE FROM cache_extents WHERE inode = ?1")
                    .bind(ino)
                    .execute(&mut *tx)
                    .await?;
                summary.removed += 1;
                summary.changed_entries.push(ChangedEntry {
                    inode: ino,
                    parent_inode,
                    posix_name,
                    removed: true,
                });
            }
        }
        tx.commit().await?;

        for (ino, dirty_name, rev) in edit_delete_conflicts {
            let (copy_path, local_md5) = match cache_root {
                Some(root) => snapshot_conflict_blob(root, ino, &dirty_name).await,
                None => (format!("blobs/{ino}.bin"), None),
            };
            if let Ok(Some(info)) = store
                .record_conflict(
                    ino,
                    "edit_delete",
                    &copy_path,
                    rev.as_deref(),
                    local_md5.as_deref(),
                )
                .await
            {
                summary.conflicts.push(info);
            }
        }
    }

    if !upserts.is_empty() {
        let us = ingest_files_batch_with_cache(
            store,
            account_email,
            &upserts,
            my_drive_root_id,
            cache_root,
        )
        .await?;
        summary.upserted += us.upserted;
        summary.removed += us.removed;
        summary.queued_downloads += us.queued_downloads;
        summary.changed_entries.extend(us.changed_entries);
        summary.conflicts.extend(us.conflicts);
    }

    Ok(summary)
}

fn classify_parent_key(
    file: &DriveFile,
    my_drive_root_id: Option<&str>,
    known_ids: &HashSet<&str>,
) -> String {
    if let Some(parent) = file.parents.first() {
        if parent == "root" || my_drive_root_id == Some(parent.as_str()) {
            return "__MY_DRIVE__".into();
        }
        if file.drive_id.as_deref() == Some(parent.as_str()) {
            return format!("__DRIVE__:{parent}");
        }
        if known_ids.contains(parent.as_str()) {
            return parent.clone();
        }
    }
    if file.shared_with_me_time.is_some() {
        return "__SHARED_WITH_ME__".into();
    }
    "__MY_DRIVE__".into()
}

fn resolve_parent_inode_opt(
    file: &DriveFile,
    self_inode: i64,
    map: &HashMap<String, i64>,
) -> Option<i64> {
    if let Some(parent_id) = file.parents.first() {
        if let Some(&ino) = map.get(parent_id) {
            if ino != self_inode {
                return Some(ino);
            }
        }
        // Parent ID is known but hasn't arrived in an earlier page yet; wait instead of dumping into My Drive root.
        return None;
    }
    if let Some(ref did) = file.drive_id {
        if let Some(&ino) = map.get(did) {
            if ino != self_inode {
                return Some(ino);
            }
        }
    }
    if file.shared_with_me_time.is_some() {
        return Some(INODE_SHARED_WITH_ME);
    }
    Some(INODE_MY_DRIVE)
}

fn resolve_parent_inode(file: &DriveFile, self_inode: i64, map: &HashMap<String, i64>) -> i64 {
    resolve_parent_inode_opt(file, self_inode, map).unwrap_or(INODE_MY_DRIVE)
}

async fn pick_unique_posix_name(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    parent_inode: i64,
    self_inode: i64,
    desired: &str,
    file_id: &str,
    is_folder: bool,
) -> Result<String, StoreError> {
    let mut candidate = desired.to_string();
    let mut attempt = 0usize;
    loop {
        let conflict: Option<i64> = sqlx::query_scalar(
            "SELECT inode FROM drive_items WHERE parent_inode = ?1 AND posix_name = ?2 AND inode != ?3 AND trashed = 0",
        )
        .bind(parent_inode)
        .bind(&candidate)
        .bind(self_inode)
        .fetch_optional(&mut **tx)
        .await?;

        if conflict.is_none() {
            return Ok(candidate);
        }
        attempt += 1;
        candidate = append_disambiguator(desired, file_id, is_folder, Some(attempt));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::DriveCapabilities;
    use tempfile::tempdir;

    #[tokio::test]
    async fn ingests_shared_drives_duplicates_and_incremental_changes() {
        let dir = tempdir().unwrap();
        let store = AccountStore::open("acc-1", &dir.path().join("acc.db"))
            .await
            .unwrap();

        let drives = vec![DriveSharedDrive {
            id: "sd-eng".into(),
            name: "Engineering Core".into(),
            hidden: false,
        }];
        ingest_shared_drives(&store, &drives).await.unwrap();

        let files = vec![
            DriveFile {
                id: "folder-1".into(),
                name: "Specs".into(),
                mime_type: FOLDER_MIME_TYPE.into(),
                parents: vec!["root".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-01-01T00:00:00Z".into()),
                modified_time: Some("2026-01-02T00:00:00Z".into()),
                head_revision_id: Some("rev-1".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
            DriveFile {
                id: "doc-old".into(),
                name: "Budget".into(),
                mime_type: "application/vnd.google-apps.spreadsheet".into(),
                parents: vec!["folder-1".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-01-01T10:00:00Z".into()),
                modified_time: Some("2026-01-02T10:00:00Z".into()),
                head_revision_id: Some("rev-a".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: Some("https://docs.google.com/spreadsheets/d/doc-old/edit".into()),
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
            DriveFile {
                id: "doc-new99".into(),
                name: "Budget".into(),
                mime_type: "application/vnd.google-apps.spreadsheet".into(),
                parents: vec!["folder-1".into()],
                drive_id: None,
                size: None,
                md5_checksum: None,
                created_time: Some("2026-02-01T10:00:00Z".into()),
                modified_time: Some("2026-02-02T10:00:00Z".into()),
                head_revision_id: Some("rev-b".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: false }),
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
            DriveFile {
                id: "sd-file".into(),
                name: "RFC-01.pdf".into(),
                mime_type: "application/pdf".into(),
                parents: vec!["sd-eng".into()],
                drive_id: Some("sd-eng".into()),
                size: Some("4096".into()),
                md5_checksum: Some("abc".into()),
                created_time: Some("2026-03-01T00:00:00Z".into()),
                modified_time: Some("2026-03-01T00:00:00Z".into()),
                head_revision_id: Some("rev-pdf".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            },
        ];

        let summary = ingest_files_batch(&store, "alex@example.com", &files, None)
            .await
            .unwrap();
        assert_eq!(summary.upserted, 4);

        let specs = store
            .lookup_child(INODE_MY_DRIVE, "Specs")
            .await
            .unwrap()
            .expect("Specs folder");
        let children = store.list_children(specs.inode).await.unwrap();
        let names: Vec<String> = children.iter().map(|c| c.posix_name.clone()).collect();
        assert_eq!(names, vec!["Budget (docnew).gsheet", "Budget.gsheet"]);
        assert!(children.iter().all(|c| c.is_google_doc && c.remote_size > 0));

        // Verify Shared Drive file is under Shared drives/Engineering Core
        let sd_dir = store
            .lookup_child(INODE_SHARED_DRIVES, "Engineering Core")
            .await
            .unwrap()
            .expect("Engineering Core");
        let rfc = store
            .lookup_child(sd_dir.inode, "RFC-01.pdf")
            .await
            .unwrap()
            .expect("RFC-01.pdf");
        assert_eq!(rfc.remote_size, 4096);

        // Apply removal delta via changes.list
        let delta = vec![DriveChange {
            file_id: Some("sd-file".into()),
            removed: true,
            file: None,
            drive_id: Some("sd-eng".into()),
            drive: None,
        }];
        let applied = apply_changes(&store, "alex@example.com", &delta, None)
            .await
            .unwrap();
        assert_eq!(applied.removed, 1);
        assert!(store
            .lookup_child(sd_dir.inode, "RFC-01.pdf")
            .await
            .unwrap()
            .is_none());

        // Replacing a deleted file with the same name must keep the clean filename
        let replacement = vec![DriveChange {
            file_id: Some("sd-file-new".into()),
            removed: false,
            file: Some(DriveFile {
                id: "sd-file-new".into(),
                name: "RFC-01.pdf".into(),
                mime_type: "application/pdf".into(),
                parents: vec!["sd-eng".into()],
                drive_id: Some("sd-eng".into()),
                size: Some("8192".into()),
                md5_checksum: None,
                created_time: Some("2026-03-02T00:00:00Z".into()),
                modified_time: Some("2026-03-02T00:00:00Z".into()),
                head_revision_id: Some("rev-pdf-2".into()),
                trashed: false,
                capabilities: Some(DriveCapabilities { can_edit: true }),
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }),
            drive_id: Some("sd-eng".into()),
            drive: None,
        }];
        apply_changes(&store, "alex@example.com", &replacement, None)
            .await
            .unwrap();
        assert!(store
            .lookup_child(sd_dir.inode, "RFC-01.pdf")
            .await
            .unwrap()
            .is_some());

        // Search must report real section/path and hide items under trashed folders
        let hits = store.search_fts("RFC", "all", 10).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].root_section, "Shared drives");
        assert_eq!(hits[0].relative_path, "Shared drives/Engineering Core/RFC-01.pdf");

        // Shared Drive root metadata update must never self-loop or hide the Shared Drive
        let sd_root_change = vec![DriveChange {
            file_id: Some("sd-eng".into()),
            removed: false,
            file: Some(DriveFile {
                id: "sd-eng".into(),
                name: "Engineering Core".into(),
                mime_type: FOLDER_MIME_TYPE.into(),
                parents: vec![],
                drive_id: Some("sd-eng".into()),
                size: None,
                md5_checksum: None,
                created_time: None,
                modified_time: None,
                head_revision_id: None,
                trashed: false,
                capabilities: None,
                web_view_link: None,
                shared_with_me_time: None,
                resource_key: None,
                shortcut_details: None,
            }),
            drive_id: Some("sd-eng".into()),
            drive: None,
        }];
        apply_changes(&store, "alex@example.com", &sd_root_change, None)
            .await
            .unwrap();
        let sd_after = store
            .lookup_child(INODE_SHARED_DRIVES, "Engineering Core")
            .await
            .unwrap()
            .expect("Shared Drive still under Shared drives/");
        assert_eq!(sd_after.parent_inode, Some(INODE_SHARED_DRIVES));

        // Edit-then-delete in one changes batch must end deleted; trashing folder hides children in search
        let folder_trash = vec![
            DriveChange {
                file_id: Some("folder-1".into()),
                removed: false,
                file: Some(DriveFile {
                    id: "folder-1".into(),
                    name: "Specs".into(),
                    mime_type: FOLDER_MIME_TYPE.into(),
                    parents: vec!["root".into()],
                    drive_id: None,
                    size: None,
                    md5_checksum: None,
                    created_time: None,
                    modified_time: None,
                    head_revision_id: Some("rev-2".into()),
                    trashed: false,
                    capabilities: None,
                    web_view_link: None,
                    shared_with_me_time: None,
                    resource_key: None,
                    shortcut_details: None,
                }),
                drive_id: None,
                drive: None,
            },
            DriveChange {
                file_id: Some("folder-1".into()),
                removed: true,
                file: None,
                drive_id: None,
                drive: None,
            },
        ];
        apply_changes(&store, "alex@example.com", &folder_trash, None)
            .await
            .unwrap();
        assert!(store.lookup_child(INODE_MY_DRIVE, "Specs").await.unwrap().is_none());
        assert!(store.search_fts("Budget", "all", 10).await.unwrap().is_empty());

        // Removing a Shared Drive must also hide it in shared_drives so polling stops
        let remove_sd = vec![DriveChange {
            file_id: None,
            removed: true,
            file: None,
            drive_id: Some("sd-eng".into()),
            drive: None,
        }];
        apply_changes(&store, "alex@example.com", &remove_sd, None)
            .await
            .unwrap();
        assert!(store.list_active_shared_drives().await.unwrap().is_empty());

        // Remove-then-readd of a Shared Drive in one batch must end active, and a second
        // Shared Drive with the same name added later must disambiguate cleanly.
        let readd_and_dup = vec![
            DriveChange {
                file_id: None,
                removed: true,
                file: None,
                drive_id: Some("sd-eng".into()),
                drive: None,
            },
            DriveChange {
                file_id: None,
                removed: false,
                file: None,
                drive_id: Some("sd-eng".into()),
                drive: Some(DriveSharedDrive {
                    id: "sd-eng".into(),
                    name: "Engineering Core".into(),
                    hidden: false,
                }),
            },
        ];
        apply_changes(&store, "alex@example.com", &readd_and_dup, None)
            .await
            .unwrap();
        assert_eq!(store.list_active_shared_drives().await.unwrap().len(), 1);

        let second_same_name = vec![DriveSharedDrive {
            id: "sd-eng2".into(),
            name: "Engineering Core".into(),
            hidden: false,
        }];
        ingest_shared_drives(&store, &second_same_name)
            .await
            .unwrap();
        let sd_children = store.list_children(INODE_SHARED_DRIVES).await.unwrap();
        assert_eq!(sd_children.len(), 2);
    }
}
