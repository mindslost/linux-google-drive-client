use std::path::Path;

use ignore::gitignore::{Gitignore, GitignoreBuilder};

/// Built-in transient/staging patterns ignored by Mirror and Hybrid sync roots.
pub const BUILTIN_IGNORE_PATTERNS: &[&str] = &[
    ".gdrive-tmp/",
    ".gdrive-tmp/**",
    "*.swp",
    "*.swx",
    "*.swo",
    "*.part",
    "*.crdownload",
    ".~lock.*",
    "*~",
    ".DS_Store",
    "Thumbs.db",
    "*.tmp",
    ".git/",
    ".git/**",
];

/// Optional camera RAW patterns toggled by `AppSettingsDto::ignore_raw_photos`.
pub const RAW_PHOTO_PATTERNS: &[&str] = &[
    "*.raw", "*.RAW", "*.cr2", "*.CR2", "*.cr3", "*.CR3", "*.nef", "*.NEF", "*.arw", "*.ARW",
    "*.dng", "*.DNG",
];

/// Compiled ignore rules combining built-in transient patterns, optional RAW photo patterns,
/// and any `.gdriveignore` file at the sync root.
pub struct IgnoreEngine {
    matcher: Gitignore,
}

impl IgnoreEngine {
    fn base_builder(root: &Path, ignore_raw_photos: bool) -> GitignoreBuilder {
        let mut builder = GitignoreBuilder::new(root);
        for pat in BUILTIN_IGNORE_PATTERNS {
            let _ = builder.add_line(None, pat);
        }
        if ignore_raw_photos {
            for pat in RAW_PHOTO_PATTERNS {
                let _ = builder.add_line(None, pat);
            }
        }
        builder
    }

    pub fn for_root(root: &Path, ignore_raw_photos: bool) -> Self {
        let mut builder = Self::base_builder(root, ignore_raw_photos);
        let gdriveignore = root.join(".gdriveignore");
        if gdriveignore.is_file() {
            let _ = builder.add(gdriveignore);
        }
        let matcher = builder.build().unwrap_or_else(|_| Gitignore::empty());
        Self { matcher }
    }

    pub fn from_patterns(root: &Path, extra_lines: &[&str], ignore_raw_photos: bool) -> Self {
        let mut builder = Self::base_builder(root, ignore_raw_photos);
        for line in extra_lines {
            let _ = builder.add_line(None, line);
        }
        let matcher = builder.build().unwrap_or_else(|_| Gitignore::empty());
        Self { matcher }
    }

    /// Returns `true` if `path` (absolute under root or relative) should be ignored.
    pub fn is_ignored(&self, path: &Path, is_dir: bool) -> bool {
        // Always ignore `.gdrive-tmp` anywhere inside the tree for echo suppression.
        if path
            .components()
            .any(|c| c.as_os_str() == ".gdrive-tmp")
        {
            return true;
        }
        matches!(
            self.matcher.matched_path_or_any_parents(path, is_dir),
            ignore::Match::Ignore(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn ignores_transient_files_and_respects_gdriveignore_negation() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join(".gdriveignore"),
            "*.log\nnode_modules/\n!important.log\n",
        )
        .unwrap();

        let engine = IgnoreEngine::for_root(dir.path(), true);

        assert!(engine.is_ignored(&dir.path().join(".gdrive-tmp/abc.part"), false));
        assert!(engine.is_ignored(&dir.path().join("notes.swp"), false));
        assert!(engine.is_ignored(&dir.path().join("download.crdownload"), false));
        assert!(engine.is_ignored(&dir.path().join(".~lock.report.odt#"), false));
        assert!(engine.is_ignored(&dir.path().join("debug.log"), false));
        assert!(!engine.is_ignored(&dir.path().join("important.log"), false));
        assert!(engine.is_ignored(&dir.path().join("node_modules/pkg/index.js"), false));
        assert!(engine.is_ignored(&dir.path().join("photo.CR2"), false));
        assert!(!engine.is_ignored(&dir.path().join("report.pdf"), false));
    }

    #[test]
    fn raw_photos_allowed_when_toggle_off() {
        let dir = tempdir().unwrap();
        let engine = IgnoreEngine::for_root(dir.path(), false);
        assert!(!engine.is_ignored(&dir.path().join("photo.CR2"), false));
        assert!(!engine.is_ignored(&dir.path().join("shot.dng"), false));
    }
}
