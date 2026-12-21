use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

static MANIFEST_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

use chrono::Utc;
use gdrive_ipc::types::SyncFilterRule;
use notify::event::{ModifyKind, RenameMode};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::json;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::ignore_rules::IgnoreEngine;
use crate::paths;

/// Window for pairing inotify `IN_MOVED_FROM` / `IN_MOVED_TO` events by cookie.
pub const MOVE_COOKIE_WINDOW: Duration = Duration::from_millis(250);

/// Normalized local filesystem event emitted by `MirrorWatcher`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MirrorFsEvent {
    CreatedOrModified(PathBuf),
    Removed(PathBuf),
    Moved { from: PathBuf, to: PathBuf },
    /// Raised when inotify watch limit (`ENOSPC` / `MaxFilesHard`) is hit.
    WatchLimitReached(String),
}

/// Correlates inotify rename `From`/`To` events within a 250ms window so atomic
/// moves/renames produce `MirrorFsEvent::Moved` instead of delete + create.
pub struct MoveCorrelator {
    pending: HashMap<usize, (PathBuf, Instant)>,
    window: Duration,
}

impl Default for MoveCorrelator {
    fn default() -> Self {
        Self::new(MOVE_COOKIE_WINDOW)
    }
}

impl MoveCorrelator {
    pub fn new(window: Duration) -> Self {
        Self {
            pending: HashMap::new(),
            window,
        }
    }

    pub fn on_from(&mut self, cookie: usize, path: PathBuf, now: Instant) {
        self.pending.insert(cookie, (path, now));
    }

    pub fn on_to(&mut self, cookie: usize, to: PathBuf, now: Instant) -> MirrorFsEvent {
        if let Some((from, started)) = self.pending.remove(&cookie) {
            if now.saturating_duration_since(started) <= self.window {
                return MirrorFsEvent::Moved { from, to };
            }
        }
        MirrorFsEvent::CreatedOrModified(to)
    }

    /// Flushes expired unpaired `From` events as `Removed`.
    pub fn drain_expired(&mut self, now: Instant) -> Vec<MirrorFsEvent> {
        let mut expired = Vec::new();
        self.pending.retain(|_, (path, started)| {
            if now.saturating_duration_since(*started) > self.window {
                expired.push(MirrorFsEvent::Removed(path.clone()));
                false
            } else {
                true
            }
        });
        expired
    }
}

/// Tracks local paths written by the daemon's own downloader so inotify echoes are suppressed.
#[derive(Clone, Default)]
pub struct EchoGuard {
    suppressed: Arc<Mutex<HashSet<PathBuf>>>,
}

impl EchoGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn suppress(&self, path: &Path) {
        self.suppressed
            .lock()
            .expect("echo guard lock")
            .insert(path.to_path_buf());
    }

    pub fn take_if_suppressed(&self, path: &Path) -> bool {
        self.suppressed
            .lock()
            .expect("echo guard lock")
            .remove(path)
    }
}

/// Evaluates whether a folder/file should be synced locally given `sync_filters` rules
/// and the item's ancestor remote folder IDs (ordered from root to the item itself).
/// Default is included unless matched by an `exclude` rule; a deeper `include` rule overrides.
pub fn should_sync_with_rules(rules: &[SyncFilterRule], ancestor_folder_ids: &[String]) -> bool {
    if rules.is_empty() {
        return true;
    }
    let mut included = true;
    let last_idx = ancestor_folder_ids.len().saturating_sub(1);
    for (idx, fid) in ancestor_folder_ids.iter().enumerate() {
        for rule in rules {
            if rule.remote_folder_id == *fid && (rule.recursive || idx == last_idx) {
                included = rule.rule_type != "exclude";
            }
        }
    }
    included
}

/// Percent-encodes a path for the `Path=` line of an XDG `.trashinfo` file.
fn encode_trash_path(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Safely moves a local file or directory to the XDG Trash (`$XDG_DATA_HOME/Trash`)
/// when a user excludes a folder via selective sync. Never permanently deletes user data.
pub fn move_to_xdg_trash(path: &Path) -> io::Result<PathBuf> {
    let trash_root = dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from(".local/share"))
        .join("Trash");
    move_to_xdg_trash_at(path, &trash_root)
}

pub fn move_to_xdg_trash_at(path: &Path, trash_root: &Path) -> io::Result<PathBuf> {
    if !path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "path does not exist",
        ));
    }
    let files_dir = trash_root.join("files");
    let info_dir = trash_root.join("info");
    fs::create_dir_all(&files_dir)?;
    fs::create_dir_all(&info_dir)?;

    let base_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "item".into());
    let mut candidate_name = base_name.clone();
    let mut counter = 1u32;
    while files_dir.join(&candidate_name).exists() {
        candidate_name = format!("{base_name}.{counter}");
        counter += 1;
    }

    let dest = files_dir.join(&candidate_name);
    let info_path = info_dir.join(format!("{candidate_name}.trashinfo"));
    let abs = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let encoded = encode_trash_path(&abs.to_string_lossy());
    let deletion_date = Utc::now().format("%Y-%m-%dT%H:%M:%S");
    let info = format!("[Trash Info]\nPath={encoded}\nDeletionDate={deletion_date}\n");
    fs::write(&info_path, info)?;

    match fs::rename(path, &dest) {
        Ok(()) => Ok(dest),
        Err(err) => {
            let _ = fs::remove_file(&info_path);
            Err(err)
        }
    }
}

/// Starts a recursive `notify` / inotify watcher on `root`, applying `IgnoreEngine`,
/// `EchoGuard`, and 250ms `MoveCorrelator`. Drop the returned `RecommendedWatcher` to stop.
pub fn start_mirror_watcher(
    root: PathBuf,
    ignore_raw_photos: bool,
    echo_guard: EchoGuard,
    tx: mpsc::UnboundedSender<MirrorFsEvent>,
) -> notify::Result<RecommendedWatcher> {
    let ignore = Arc::new(IgnoreEngine::for_root(&root, ignore_raw_photos));
    let correlator = Arc::new(Mutex::new(MoveCorrelator::default()));

    let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let now = Instant::now();
        match res {
            Ok(event) => {
                // Flush any expired move-from cookies first.
                let expired = correlator.lock().expect("correlator lock").drain_expired(now);
                for ev in expired {
                    let _ = tx.send(ev);
                }

                let paths = event.paths;
                if paths.is_empty() {
                    return;
                }
                match event.kind {
                    EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
                        let p = &paths[0];
                        if ignore.is_ignored(p, p.is_dir()) {
                            return;
                        }
                        if let Some(cookie) = event.attrs.tracker() {
                            correlator
                                .lock()
                                .expect("correlator lock")
                                .on_from(cookie, p.clone(), now);
                        } else {
                            let _ = tx.send(MirrorFsEvent::Removed(p.clone()));
                        }
                    }
                    EventKind::Modify(ModifyKind::Name(RenameMode::To)) => {
                        let p = &paths[0];
                        if ignore.is_ignored(p, p.is_dir()) || echo_guard.take_if_suppressed(p) {
                            return;
                        }
                        if let Some(cookie) = event.attrs.tracker() {
                            let ev = correlator
                                .lock()
                                .expect("correlator lock")
                                .on_to(cookie, p.clone(), now);
                            let _ = tx.send(ev);
                        } else {
                            let _ = tx.send(MirrorFsEvent::CreatedOrModified(p.clone()));
                        }
                    }
                    EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if paths.len() >= 2 => {
                        let from = &paths[0];
                        let to = &paths[1];
                        if ignore.is_ignored(to, to.is_dir()) {
                            return;
                        }
                        let _ = tx.send(MirrorFsEvent::Moved {
                            from: from.clone(),
                            to: to.clone(),
                        });
                    }
                    EventKind::Create(_) | EventKind::Modify(_) => {
                        for p in paths {
                            if ignore.is_ignored(&p, p.is_dir()) || echo_guard.take_if_suppressed(&p)
                            {
                                debug!(path = %p.display(), "ignored or suppressed mirror event");
                                continue;
                            }
                            let _ = tx.send(MirrorFsEvent::CreatedOrModified(p));
                        }
                    }
                    EventKind::Remove(_) => {
                        for p in paths {
                            if ignore.is_ignored(&p, false) {
                                continue;
                            }
                            let _ = tx.send(MirrorFsEvent::Removed(p));
                        }
                    }
                    _ => {}
                }
            }
            Err(err) => {
                if matches!(err.kind, notify::ErrorKind::MaxFilesWatch)
                    || err.to_string().contains("ENOSPC")
                {
                    let msg = format!(
                        "inotify watch limit reached (ENOSPC): raise fs.inotify.max_user_watches ({err})"
                    );
                    warn!("{msg}");
                    let _ = tx.send(MirrorFsEvent::WatchLimitReached(msg));
                } else {
                    warn!(error = %err, "mirror watcher error");
                }
            }
        }
    })?;

    watcher.watch(&root, RecursiveMode::Recursive)?;
    Ok(watcher)
}

/// Maintains `~/.local/share/folio/plugins/gdrive/manifest.json` (Option A in docs/progress.md)
/// so Folio context menus include hybrid/mirror local roots alongside `~/GoogleDrive/`.
/// Removes the override file when no extra roots are configured.
pub fn sync_folio_user_manifest(extra_local_dirs: &[String]) -> io::Result<()> {
    sync_folio_user_manifest_at(&paths::folio_user_plugin_dir(), extra_local_dirs)
}

pub fn sync_folio_user_manifest_at(dir: &Path, extra_local_dirs: &[String]) -> io::Result<()> {
    let manifest_path = dir.join("manifest.json");
    if extra_local_dirs.is_empty() {
        if manifest_path.exists() {
            fs::remove_file(&manifest_path)?;
        }
        return Ok(());
    }

    fs::create_dir_all(dir)?;
    let mut under = vec!["~/GoogleDrive/".to_string()];
    for d in extra_local_dirs {
        let trimmed = d.trim();
        if trimmed.is_empty() {
            continue;
        }
        let normalized = if trimmed.ends_with('/') {
            trimmed.to_string()
        } else {
            format!("{trimmed}/")
        };
        if !under.contains(&normalized) {
            under.push(normalized);
        }
    }

    let manifest = json!({
        "folio": 1,
        "requires": ["gdrive-cli"],
        "poll": { "command": ["gdrive-cli", "folio", "poll"], "every": 10 },
        "section": { "title": "Google Drive" },
        "actions": [
            {
                "id": "share-link",
                "label": "Google Drive Link",
                "menu": "share",
                "command": ["gdrive-cli", "folio", "action", "share-link"],
                "under": under,
                "single": true,
                "busy": "Getting a Google Drive link for %1…"
            },
            {
                "id": "open-web",
                "label": "Open in Google Drive",
                "menu": "main",
                "command": ["gdrive-cli", "folio", "action", "open-web"],
                "under": under,
                "single": true
            },
            {
                "id": "pin-toggle",
                "label": "Toggle Available Offline",
                "menu": "main",
                "command": ["gdrive-cli", "folio", "action", "pin-toggle"],
                "under": under
            },
            {
                "id": "mirror-locally",
                "label": "Mirror This Folder Locally…",
                "menu": "main",
                "command": ["gdrive-cli", "folio", "action", "mirror-locally"],
                "under": under,
                "types": ["inode/directory"],
                "single": true,
                "detach": true
            },
            {
                "id": "force-sync",
                "label": "Force Sync Now",
                "menu": "main",
                "command": ["gdrive-cli", "folio", "action", "force-sync"],
                "under": under
            }
        ],
        "details": {
            "command": ["gdrive-cli", "folio", "details"],
            "under": under
        }
    });

    let serialized = serde_json::to_string_pretty(&manifest)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let seq = MANIFEST_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".manifest.{}.{seq}.tmp", std::process::id()));
    fs::write(&tmp, serialized)?;
    fs::rename(&tmp, &manifest_path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn move_correlator_pairs_within_window_and_expires_old_from() {
        let mut corr = MoveCorrelator::new(Duration::from_millis(250));
        let t0 = Instant::now();
        corr.on_from(42, PathBuf::from("/a"), t0);
        let ev = corr.on_to(42, PathBuf::from("/b"), t0 + Duration::from_millis(100));
        assert_eq!(
            ev,
            MirrorFsEvent::Moved {
                from: PathBuf::from("/a"),
                to: PathBuf::from("/b"),
            }
        );

        corr.on_from(99, PathBuf::from("/stale"), t0);
        let expired = corr.drain_expired(t0 + Duration::from_millis(300));
        assert_eq!(expired, vec![MirrorFsEvent::Removed(PathBuf::from("/stale"))]);
    }

    #[test]
    fn echo_guard_suppresses_once() {
        let guard = EchoGuard::new();
        let p = PathBuf::from("/tmp/example.txt");
        guard.suppress(&p);
        assert!(guard.take_if_suppressed(&p));
        assert!(!guard.take_if_suppressed(&p));
    }

    #[test]
    fn selective_sync_rules_respect_nesting_and_recursion() {
        let rules = vec![
            SyncFilterRule {
                remote_folder_id: "media".into(),
                rule_type: "exclude".into(),
                recursive: true,
            },
            SyncFilterRule {
                remote_folder_id: "keepers".into(),
                rule_type: "include".into(),
                recursive: true,
            },
        ];

        assert!(should_sync_with_rules(&rules, &["root".into(), "docs".into()]));
        assert!(!should_sync_with_rules(&rules, &["root".into(), "media".into()]));
        assert!(!should_sync_with_rules(
            &rules,
            &["root".into(), "media".into(), "raw".into()]
        ));
        assert!(should_sync_with_rules(
            &rules,
            &["root".into(), "media".into(), "keepers".into(), "best".into()]
        ));
    }

    #[test]
    fn folio_user_manifest_writes_and_cleans_up() {
        let dir = tempdir().unwrap();
        let roots = vec!["/home/jason/Projects".to_string()];
        sync_folio_user_manifest_at(dir.path(), &roots).unwrap();
        let raw = fs::read_to_string(dir.path().join("manifest.json")).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed["folio"], 1);
        let under = parsed["details"]["under"].as_array().unwrap();
        assert_eq!(under[0], "~/GoogleDrive/");
        assert_eq!(under[1], "/home/jason/Projects/");

        sync_folio_user_manifest_at(dir.path(), &[]).unwrap();
        assert!(!dir.path().join("manifest.json").exists());
    }

    #[test]
    fn move_to_xdg_trash_encodes_spaces_and_handles_collisions() {
        let dir = tempdir().unwrap();
        let trash = dir.path().join("Trash");
        let first = dir.path().join("My Folder");
        fs::create_dir_all(&first).unwrap();
        let dest1 = move_to_xdg_trash_at(&first, &trash).unwrap();
        assert_eq!(dest1.file_name().unwrap(), "My Folder");
        let info1 = fs::read_to_string(trash.join("info/My Folder.trashinfo")).unwrap();
        assert!(info1.contains("My%20Folder"));

        // Second item with the same name gets a .1 suffix instead of overwriting.
        fs::create_dir_all(&first).unwrap();
        let dest2 = move_to_xdg_trash_at(&first, &trash).unwrap();
        assert_eq!(dest2.file_name().unwrap(), "My Folder.1");
        assert!(move_to_xdg_trash_at(&dir.path().join("missing"), &trash).is_err());
    }
}
