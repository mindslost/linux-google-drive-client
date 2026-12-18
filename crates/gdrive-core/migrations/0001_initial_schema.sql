-- Persistent key-value metadata (change tokens, quota, schema metadata)
CREATE TABLE IF NOT EXISTS kv_state (
    key            TEXT PRIMARY KEY NOT NULL,
    value          TEXT NOT NULL,
    updated_at     INTEGER NOT NULL
);

-- Shared Drives registry (each Shared Drive maintains its own changes.list page token)
CREATE TABLE IF NOT EXISTS shared_drives (
    drive_id       TEXT PRIMARY KEY NOT NULL,
    name           TEXT NOT NULL,
    page_token     TEXT,
    hidden         INTEGER NOT NULL DEFAULT 0,
    updated_at     INTEGER NOT NULL
);

-- Unified Drive metadata graph + FUSE inode table + 3-way sync base
CREATE TABLE IF NOT EXISTS drive_items (
    inode                INTEGER PRIMARY KEY AUTOINCREMENT, -- Stable FUSE3 inode (root = 1)
    file_id              TEXT UNIQUE,                       -- NULL only for unsynced local-only files
    drive_id             TEXT,                              -- NULL for My Drive / Shared with Me
    parent_inode         INTEGER REFERENCES drive_items(inode) ON DELETE CASCADE,
    parent_file_id       TEXT,

    -- Naming & disambiguation
    remote_name          TEXT NOT NULL,                     -- Raw Google Drive name
    posix_name           TEXT NOT NULL,                     -- Disambiguated POSIX-safe filename
    mime_type            TEXT NOT NULL,
    is_folder            INTEGER NOT NULL DEFAULT 0,
    is_google_doc        INTEGER NOT NULL DEFAULT 0,        -- .gdoc / .gsheet / .gslides stub
    shortcut_target_id   TEXT,
    shortcut_target_mime TEXT,

    -- Remote metadata
    remote_size          INTEGER NOT NULL DEFAULT 0,
    remote_md5           TEXT,
    remote_mtime_ns      INTEGER NOT NULL DEFAULT 0,
    head_revision_id     TEXT,
    trashed              INTEGER NOT NULL DEFAULT 0,
    can_edit             INTEGER NOT NULL DEFAULT 1,
    web_view_link        TEXT,
    resource_key         TEXT,

    -- Sync Base (last agreed state for 3-way reconciliation)
    base_name            TEXT,
    base_parent_id       TEXT,
    base_md5             TEXT,
    base_mtime_ns        INTEGER,
    base_revision_id     TEXT,

    -- Local state (used for Mirror mode & FUSE write-back)
    local_path           TEXT,
    local_dev            INTEGER,
    local_fs_inode       INTEGER,
    local_size           INTEGER,
    local_mtime_ns       INTEGER,
    local_md5            TEXT,

    -- Caching & Sync flags
    sync_state           TEXT NOT NULL DEFAULT 'synced',    -- synced|pending_up|pending_down|syncing|conflict|error
    is_pinned_offline    INTEGER NOT NULL DEFAULT 0,        -- fast boolean cache for explicit OR inherited pin
    pin_mode             TEXT NOT NULL DEFAULT 'none',      -- none|explicit|inherited
    mirror_mode          TEXT NOT NULL DEFAULT 'inherit',   -- inherit|include|exclude
    is_dirty             INTEGER NOT NULL DEFAULT 0,        -- Modified in FUSE cache, awaiting upload
    last_accessed_at     INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_items_parent_posix_active
    ON drive_items(parent_inode, posix_name) WHERE trashed = 0;

CREATE INDEX IF NOT EXISTS idx_items_parent ON drive_items(parent_inode);
CREATE INDEX IF NOT EXISTS idx_items_file_id ON drive_items(file_id);
CREATE INDEX IF NOT EXISTS idx_items_dirty ON drive_items(is_dirty) WHERE is_dirty = 1;
CREATE INDEX IF NOT EXISTS idx_items_sync_state ON drive_items(sync_state) WHERE sync_state != 'synced';
CREATE INDEX IF NOT EXISTS idx_items_pin_mode ON drive_items(pin_mode) WHERE pin_mode != 'none';

-- Instant local search index (SQLite WAL FTS5) for Enhanced Search (Ctrl+Alt+G)
CREATE VIRTUAL TABLE IF NOT EXISTS drive_items_fts USING fts5(
    posix_name,
    remote_name,
    mime_type,
    content='drive_items',
    content_rowid='inode',
    tokenize='unicode61'
);

CREATE TRIGGER IF NOT EXISTS drive_items_fts_ai AFTER INSERT ON drive_items BEGIN
    INSERT INTO drive_items_fts(rowid, posix_name, remote_name, mime_type)
    VALUES (new.inode, new.posix_name, new.remote_name, new.mime_type);
END;

CREATE TRIGGER IF NOT EXISTS drive_items_fts_ad AFTER DELETE ON drive_items BEGIN
    INSERT INTO drive_items_fts(drive_items_fts, rowid, posix_name, remote_name, mime_type)
    VALUES ('delete', old.inode, old.posix_name, old.remote_name, old.mime_type);
END;

CREATE TRIGGER IF NOT EXISTS drive_items_fts_au AFTER UPDATE OF posix_name, remote_name, mime_type ON drive_items BEGIN
    INSERT INTO drive_items_fts(drive_items_fts, rowid, posix_name, remote_name, mime_type)
    VALUES ('delete', old.inode, old.posix_name, old.remote_name, old.mime_type);
    INSERT INTO drive_items_fts(rowid, posix_name, remote_name, mime_type)
    VALUES (new.inode, new.posix_name, new.remote_name, new.mime_type);
END;

-- Sparse block cache tracking for FUSE3 streaming (4 MiB chunks)
CREATE TABLE IF NOT EXISTS cache_extents (
    inode          INTEGER NOT NULL REFERENCES drive_items(inode) ON DELETE CASCADE,
    chunk_index    INTEGER NOT NULL,        -- Byte offset = chunk_index * 4194304
    byte_length    INTEGER NOT NULL,
    revision_id    TEXT,                    -- Invalidated if remote head_revision_id changes
    last_read_at   INTEGER NOT NULL,
    PRIMARY KEY (inode, chunk_index)
);

-- Persistent resumable upload & transfer queue
CREATE TABLE IF NOT EXISTS transfer_queue (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    inode              INTEGER NOT NULL REFERENCES drive_items(inode) ON DELETE CASCADE,
    direction          TEXT NOT NULL,       -- upload|download|delete_remote|move_remote
    priority           INTEGER NOT NULL DEFAULT 50,
    resumable_uri      TEXT,                -- Google Drive resumable upload session URL
    bytes_transferred  INTEGER NOT NULL DEFAULT 0,
    total_bytes        INTEGER NOT NULL DEFAULT 0,
    retry_count        INTEGER NOT NULL DEFAULT 0,
    next_retry_at      INTEGER NOT NULL DEFAULT 0,
    last_error         TEXT,
    created_at         INTEGER NOT NULL
);

-- User-actionable conflicts
CREATE TABLE IF NOT EXISTS conflicts (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    inode              INTEGER NOT NULL REFERENCES drive_items(inode) ON DELETE CASCADE,
    conflict_type      TEXT NOT NULL,       -- edit_edit|edit_delete|name_collision
    local_copy_path    TEXT NOT NULL,
    remote_revision_id TEXT,
    detected_at        INTEGER NOT NULL,
    resolved           INTEGER NOT NULL DEFAULT 0
);

-- Configured local mirror & backup roots
CREATE TABLE IF NOT EXISTS sync_roots (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    root_type          TEXT NOT NULL,       -- stream_mount|mirror_drive|hybrid_folder_mirror|local_backup|usb_backup
    local_dir          TEXT NOT NULL UNIQUE,
    remote_folder_id   TEXT NOT NULL,
    direction          TEXT NOT NULL,       -- bidirectional|upload_only
    device_uuid        TEXT,                -- Populated for removable USB media via UDisks2
    enabled            INTEGER NOT NULL DEFAULT 1
);

-- Selective subfolder inclusion/exclusion rules per sync root
CREATE TABLE IF NOT EXISTS sync_filters (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    sync_root_id     INTEGER NOT NULL REFERENCES sync_roots(id) ON DELETE CASCADE,
    remote_folder_id TEXT NOT NULL,
    rule_type        TEXT NOT NULL,         -- include|exclude
    recursive        INTEGER NOT NULL DEFAULT 1,
    created_at       INTEGER NOT NULL,
    UNIQUE(sync_root_id, remote_folder_id)
);

-- Recent activity log for Home view & Omarchy Shell popover
CREATE TABLE IF NOT EXISTS activity_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    file_name       TEXT NOT NULL,
    relative_path   TEXT NOT NULL,
    action          TEXT NOT NULL,          -- uploaded|downloaded|deleted|moved|error
    mime_type       TEXT NOT NULL,
    size_bytes      INTEGER NOT NULL DEFAULT 0,
    error_message   TEXT NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_activity_created ON activity_log(created_at DESC);
