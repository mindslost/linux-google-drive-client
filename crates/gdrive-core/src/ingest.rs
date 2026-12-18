use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use sqlx::Row;

use crate::api::{DriveChange, DriveFile, DriveSharedDrive};
use crate::db::{
    AccountStore, StoreError, FOLDER_MIME_TYPE, INODE_MY_DRIVE, INODE_SHARED_DRIVES,
    INODE_SHARED_WITH_ME,
};
use crate::posix::{
    append_disambiguator, render_workspace_stub, resolve_sibling_names, sanitize_posix_name,
    workspace_stub_extension, SiblingNameInput,
};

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
    pub changed_entries: Vec<ChangedEntry>,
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

    let mut siblings: Vec<SiblingNameInput> = drives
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
    siblings.sort_by(|a, b| a.file_id.cmp(&b.file_id));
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
            continue;
        }

        let posix_name = resolved_names
            .get(&drive.id)
            .cloned()
            .unwrap_or_else(|| sanitize_posix_name(&drive.name, FOLDER_MIME_TYPE));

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
    let mut summary = IngestSummary::default();
    if files.is_empty() {
        return Ok(summary);
    }

    // Group active files by raw parent key so sibling duplicates are deterministically disambiguated.
    let mut by_parent: HashMap<String, Vec<&DriveFile>> = HashMap::new();
    let mut all_file_ids: HashSet<&str> = HashSet::with_capacity(files.len());
    for f in files {
        all_file_ids.insert(f.id.as_str());
    }

    for f in files {
        if f.trashed {
            continue;
        }
        let parent_key = classify_parent_key(f, my_drive_root_id, &all_file_ids);
        by_parent.entry(parent_key).or_default().push(f);
    }

    let mut posix_map: HashMap<String, String> = HashMap::with_capacity(files.len());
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
    // We sort folders before files so most parents already exist in Pass 1.
    let mut ordered: Vec<&DriveFile> = files.iter().collect();
    ordered.sort_by_key(|f| if f.mime_type == FOLDER_MIME_TYPE { 0u8 } else { 1u8 });

    // Load known file_id -> inode mapping
    let existing_rows =
        sqlx::query("SELECT inode, file_id, head_revision_id FROM drive_items WHERE file_id IS NOT NULL")
            .fetch_all(&mut *tx)
            .await?;
    let mut file_id_to_inode: HashMap<String, i64> = HashMap::with_capacity(existing_rows.len() + files.len());
    let mut existing_revisions: HashMap<String, Option<String>> = HashMap::with_capacity(existing_rows.len());
    for row in existing_rows {
        let fid: String = row.try_get("file_id")?;
        let ino: i64 = row.try_get("inode")?;
        let rev: Option<String> = row.try_get("head_revision_id")?;
        file_id_to_inode.insert(fid.clone(), ino);
        existing_revisions.insert(fid, rev);
    }
    if let Some(root_id) = my_drive_root_id {
        file_id_to_inode.insert(root_id.to_string(), INODE_MY_DRIVE);
    }
    file_id_to_inode.insert("root".to_string(), INODE_MY_DRIVE);

    // First insert placeholders for all items with NULL parent_inode (safe against UNIQUE(parent_inode, posix_name)
    // and FK ordering), then attach resolved parent_inode + final posix_name in Pass 2.
    for f in &ordered {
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
        let final_posix = posix_map
            .get(&f.id)
            .cloned()
            .unwrap_or_else(|| sanitize_posix_name(&f.name, &f.mime_type));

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
                    web_view_link = ?16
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
                    trashed, can_edit, web_view_link
                ) VALUES (
                    ?1, ?2, NULL, ?3,
                    ?4, ?5, ?6, ?7, ?8,
                    ?9, ?10,
                    ?11, ?12, ?13, ?14,
                    0, ?15, ?16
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
            .execute(&mut *tx)
            .await?;

            let ino: i64 = sqlx::query_scalar("SELECT inode FROM drive_items WHERE file_id = ?1")
                .bind(&f.id)
                .fetch_one(&mut *tx)
                .await?;
            file_id_to_inode.insert(f.id.clone(), ino);
        }
        let _ = final_posix;
    }

    // Pass 2: attach resolved `parent_inode` and collision-free `posix_name`.
    for f in &ordered {
        if f.trashed {
            continue;
        }
        let Some(&ino) = file_id_to_inode.get(&f.id) else {
            continue;
        };
        let parent_inode = resolve_parent_inode(f, &file_id_to_inode);
        let desired_name = posix_map
            .get(&f.id)
            .cloned()
            .unwrap_or_else(|| sanitize_posix_name(&f.name, &f.mime_type));

        let final_name = pick_unique_posix_name(
            &mut tx,
            parent_inode,
            ino,
            &desired_name,
            &f.id,
            f.mime_type == FOLDER_MIME_TYPE,
        )
        .await?;

        sqlx::query("UPDATE drive_items SET parent_inode = ?2, posix_name = ?3 WHERE inode = ?1")
            .bind(ino)
            .bind(parent_inode)
            .bind(&final_name)
            .execute(&mut *tx)
            .await?;

        summary.upserted += 1;
        summary.changed_entries.push(ChangedEntry {
            inode: ino,
            parent_inode,
            posix_name: final_name,
            removed: false,
        });
    }

    tx.commit().await?;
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
    let mut summary = IngestSummary::default();

    let mut drives = Vec::new();
    let mut upserts = Vec::new();
    let mut removed_ids = Vec::new();

    for ch in changes {
        if let Some(ref drive) = ch.drive {
            drives.push(drive.clone());
        }
        if ch.removed {
            if let Some(ref fid) = ch.file_id {
                removed_ids.push(fid.clone());
            }
            continue;
        }
        if let Some(ref file) = ch.file {
            if file.trashed {
                removed_ids.push(file.id.clone());
            } else {
                upserts.push(file.clone());
            }
        }
    }

    if !drives.is_empty() {
        let ds = ingest_shared_drives(store, &drives).await?;
        summary.upserted += ds.upserted;
        summary.changed_entries.extend(ds.changed_entries);
    }

    if !removed_ids.is_empty() {
        let mut tx = store.writer().begin().await?;
        for fid in &removed_ids {
            if let Some(row) = sqlx::query(
                "SELECT inode, COALESCE(parent_inode, 2) AS parent_inode, posix_name FROM drive_items WHERE file_id = ?1",
            )
            .bind(fid)
            .fetch_optional(&mut *tx)
            .await?
            {
                let ino: i64 = row.try_get("inode")?;
                let parent_inode: i64 = row.try_get("parent_inode")?;
                let posix_name: String = row.try_get("posix_name")?;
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
    }

    if !upserts.is_empty() {
        let us = ingest_files_batch(store, account_email, &upserts, my_drive_root_id).await?;
        summary.upserted += us.upserted;
        summary.removed += us.removed;
        summary.changed_entries.extend(us.changed_entries);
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

fn resolve_parent_inode(file: &DriveFile, map: &HashMap<String, i64>) -> i64 {
    if let Some(parent_id) = file.parents.first() {
        if let Some(&ino) = map.get(parent_id) {
            return ino;
        }
    }
    if let Some(ref did) = file.drive_id {
        if let Some(&ino) = map.get(did) {
            return ino;
        }
    }
    if file.shared_with_me_time.is_some() {
        return INODE_SHARED_WITH_ME;
    }
    INODE_MY_DRIVE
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
            "SELECT inode FROM drive_items WHERE parent_inode = ?1 AND posix_name = ?2 AND inode != ?3",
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
        let suffix = if attempt == 1 {
            file_id.to_string()
        } else {
            format!("{file_id}-{attempt}")
        };
        candidate = append_disambiguator(desired, &suffix, is_folder);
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
    }
}
