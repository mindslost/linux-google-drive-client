# **Native Google Drive Client for Omarchy 4.6 & Folio (Rust \+ Qt6)**

**Architectural Design & Technical Specification** — Version 2.1 \| Target Platform: Omarchy 4.6+ (Arch Linux, Hyprland, Folio File Manager, Qt6/Qt Quick)

## **1\. Executive Summary & Design Goals**

### **1.1 Vision & Parity Scope**

This specification defines the architecture, data models, protocols, and packaging strategy for a feature-complete native Google Drive client designed specifically for Omarchy 4.6+, where [Folio](https://github.com/omacom/folio) replaces Nautilus as the system file manager and xdg-desktop-portal file chooser (folio-chooser). The client targets functional parity with Google Drive for Desktop on Windows and macOS, supporting both **Stream Files** (virtual on-demand filesystem via FUSE3) and **Mirror Files** (bidirectional local directory synchronization), multi-account operation, Shared Drives, offline pinning, local/USB folder backup, and deep Omarchy desktop integration starting with Folio, Omarchy Shell (Quickshell), Hyprland, and Qt6/Qt Quick.

### **1.2 Core Architectural Principles**

> * **Strict Daemon / UI Decoupling:** All FUSE3 mounts, synchronization loops, local disk caching, and Google Drive API v3 communication run inside a headless Rust daemon (gdrive-daemon) managed by systemd \--user. Folio, the Qt6 companion app (gdrive-ui), the Omarchy Shell bar plugin, and CLI tools act strictly as thin clients communicating over Session D-Bus (org.gdrive.Daemon).  
> * **Omarchy-Native Design Philosophy:** Follows Omarchy 4.6 conventions—keyboard-first Qt6/Qt Quick UI, automatic live theme following (\~/.local/state/omarchy/current/theme/), live language switching, Hyprland floating window rules, and native Arch PKGBUILD / omarchy-pkgs distribution for x86\_64 and aarch64.  
> * **Folio-First File Browser Integration:** Integrates via Folio's native plugin architecture (plugins/, documented in docs/plugins.md) modeled on Folio's bundled Dropbox, Tailscale, LocalSend, and Transcode plugins, ensuring Google Drive works identically in Folio windows and folio-chooser Open/Save dialogs.  
> * **Data Safety & Fast Shutdown Compliance:** No sync error or concurrent edit silently overwrites user data. All conflicts preserve both versions deterministically, while the daemon strictly respects Omarchy 4.6's 2-second systemd \--user shutdown budget with fast SQLite WAL checkpointing and clean FUSE3 unmount handling.

### **1.3 Feature Parity Matrix**

| Drive for Desktop Feature | Omarchy 4.6 Native Implementation | Parity Status |
| :---- | :---- | :---- |
| **Stream Files (Virtual Drive)** | Async FUSE3 (rfuse3) mount at \~/GoogleDrive/\<account\> backed by sparse block cache and HTTP Range streaming. | Full Parity |
| **Mirror Files (Local Sync)** | Three-way bidirectional sync engine using notify (inotify), Drive API changes.list, and SQLite WAL state. | Full Parity |
| **Folder-Specific & Selective Sync** | Selective subfolder mirror filter tree for My Drive & Shared drives, recursive offline pin inheritance for newly added cloud files, and hybrid 1-to-1 Drive-to-local folder mappings alongside Stream mode. | Full Parity \+ Enhanced |
| **Make Available Offline** | Pin flag in SQLite triggering full background download into the FUSE cache and exempting extents from LRU eviction. | Full Parity |
| **Google Docs / Sheets / Slides** | Virtual .gdoc, .gsheet, .gslides, .gdraw JSON stubs paired with XDG MIME types opening in Google Chrome. | Full Parity |
| **Shared Drives & Shared with Me** | Top-level virtual roots with supportsAllDrives=true, includeItemsFromAllDrives=true, and per-drive change tokens. | Full Parity |
| **Local Folder & USB Backup** | Configurable sync roots mapped under Drive Computers coordinated with Omarchy 4.6's native automounter and UDisks2. | Full Parity |
| **Multi-Account Support** | Isolated OAuth2 tokens in Freedesktop Secret Service (oo7), per-account SQLite DBs, and separate mount directories. | Full Parity |
| **File Badges & Context Menus** | Native Folio plugin (plugins/gdrive) adding Sidebar entries, Share/right-click context menus, and sync state indicators over Session D-Bus (Qt6::DBus). | Full Parity (Omarchy 4.6 / Folio) |
| **Open/Save Portal Dialogs** | Works automatically inside folio-chooser (xdg-desktop-portal) via the Folio sidebar plugin and FUSE3 mount under \~/GoogleDrive. | Full Parity |
| **System Tray, Pause, Bandwidth** | Native Omarchy 4.6 Shell bar plugin (Quickshell / Qt 6.12 PluginBarApi), Qt6/Qt Quick Activity & Preferences app, token-bucket HTTP rate limiter, and system proxy detection. | Full Parity |
| **Google Photos Direct Backup** | Constrained by Google Photos Library API third-party scope restrictions. Supported only as standard Drive folder backup. | API Restricted |

 

## **2\. High-Level System Architecture**

### **2.1 Process Topology & Responsibilities**

The runtime consists of five cleanly separated OS components communicating via Session D-Bus and standard POSIX filesystem interfaces:

| Component / Binary | Lifecycle | Responsibilities |
| :---- | :---- | :---- |
| gdrive-daemon | systemd \--user service & D-Bus activatable | Owns Tokio async runtime, rfuse3 mounts, sparse disk cache, SQLite metadata DBs, bidirectional mirror engine, UDisks2 listener, Drive API v3 client, and Session D-Bus server (org.gdrive.Daemon). |
| gdrive-ui | On-demand Qt6/Qt Quick desktop companion app | Keyboard-first Omarchy-themed Activity window, Preferences dialog, OAuth onboarding wizard, and Conflict Resolution dialog floating in Hyprland (+floating-window). |
| gdrive-cli | Short-lived CLI utility | Scriptable daemon control (status, pause, pin, sync-now, link, unmount-all) and XDG handler opening .gdoc/.gsheet/.gslides stubs in Omarchy 4.6's default Google Chrome browser. |
| Folio Google Drive Plugin (plugins/gdrive) | Loaded in-process by Folio and folio-chooser | Folio C++/Qt plugin communicating asynchronously with org.gdrive.Daemon via Qt6::DBus to provide Sidebar entries, right-click actions, Share link copying, and sync status indicators. |
| Omarchy Shell Bar Plugin (omarchy-plugin-gdrive) | Loaded by Omarchy Shell bar (Quickshell) | Lightweight Quickshell / Qt 6.12 QML plugin using PluginBarApi and qs.Commons to show live sync state, transfer progress, and quick pause/resume popover in Omarchy 4.6's transparent bar. |

### **2.2 Unified Cargo \+ CMake Repository Layout**

The project is structured as a unified Cargo \+ CMake repository, matching the build and packaging standards of Omarchy 4.6 and Folio:

gdrive-omarchy/  
├── Cargo.toml                  \# Workspace root for daemon, core sync, FUSE, and CLI  
├── CMakeLists.txt              \# Top-level build orchestrator for Qt6 UI and Folio plugin  
├── crates/  
│   ├── gdrive-ipc/             \# zbus interface traits, DTOs, SyncState enums, D-Bus error types  
│   ├── gdrive-core/            \# Drive API v3 client, OAuth2 PKCE, SQLite WAL store, 3-way sync engine  
│   ├── gdrive-fuse/            \# rfuse3 Filesystem impl, inode allocator, sparse extent cache, write-back  
│   ├── gdrive-daemon/          \# Binary: headless daemon entrypoint, D-Bus service host, UDisks2 listener  
│   └── gdrive-cli/             \# Binary: clap CLI commands \+ .gdoc stub launcher  
├── ui/  
│   └── gdrive-ui/              \# CMake \+ Qt6/Qt Quick companion app (src/theme.\*, src/translator.\*, qml/Main.qml)  
├── plugins/  
│   ├── folio-gdrive/           \# Folio C++/Qt plugin (plugins/gdrive) matching omacom/folio docs/plugins.md  
│   └── omarchy-shell-gdrive/   \# Quickshell / Qt 6.12 QML bar widget (manifest.json, BarWidget.qml, Popover.qml)  
├── data/  
│   ├── systemd/                \# gdrive-daemon.service (with TimeoutStopSec=1.8s)  
│   ├── dbus/                   \# org.gdrive.Daemon.service  
│   ├── mime/                   \# gdrive-stubs.xml  
│   ├── sysctl/                 \# 90-gdrive-inotify.conf  
│   ├── hypr/                   \# gdrive-rules.lua (+floating-window rule)  
│   └── icons/                  \# Custom theme-aware SVG icons and indicators  
└── packaging/  
    ├── PKGBUILD                \# Arch Linux split package recipe (x86\_64 and aarch64)  
    └── .omarchy/               \# omacom/omarchy-pkgs metadata (package.json with upstream.watch)

### **2.3 Security, OAuth2 & Credential Storage**

> * **OAuth 2.0 Authorization Code Flow with PKCE:** The daemon binds an ephemeral loopback listener on http\://127.0.0.1:\<random\_port\>/oauth/callback, generates a cryptographic code\_verifier and S256 challenge, and opens the Google OAuth consent URL in Omarchy 4.6's default Google Chrome browser via QDesktopServices::openUrl or xdg-open. Embedded webviews are strictly prohibited per Google OAuth policy.  
> * **Restricted Scope & CASA Tier 2 Strategy:** Full Drive access (https\://www\.googleapis.com/auth/drive) is a Google Restricted Scope requiring an annual third-party CASA Tier 2 security assessment for publicly distributed client IDs. The application supports two credential profiles:  
  1. *Managed Production Client ID* (for official verified releases once CASA Tier 2 is completed).  
  2. *Bring Your Own OAuth Credentials (BYOC)* mode allowing self-hosters, developers, and community distro builds to supply their own Google Cloud Console Desktop Client ID/Secret in Preferences or \~/.config/gdrive-omarchy/oauth.toml.  
> * **Secret Storage:** Refresh tokens and short-lived access tokens are never written to SQLite or config files. All secrets are stored via the Rust oo7 crate into the Freedesktop Secret Service (GNOME Keyring / KWallet) keyed by schema \= "org.gdrive.AccountToken" and account\_id \= \<google\_sub\>.  
> * **Multi-Account Isolation:** Each authenticated Google account gets an isolated data directory under \$XDG\_DATA\_HOME/gdrive-omarchy/accounts/\<account\_id\>/ containing its own SQLite database and sparse cache directory under \$XDG\_CACHE\_HOME/gdrive-omarchy/\<account\_id\>/, preventing cross-account metadata or cache leakage.

## **3\. Data Model & Local Persistence (SQLite WAL)**

### **3.1 Three-Tree Synchronization Model**

Reliable bidirectional sync requires tracking three distinct states per item rather than comparing only current local vs. remote timestamps:

> 1. **Sync Base (Last Agreed State):** The exact md5\_checksum, head\_revision\_id, size, parent\_id, and name at the moment local and remote were last proven identical.  
> 2. **Remote State (Cloud Truth):** Updated incrementally via Drive API v3 changes.list tokens.  
> 3. **Local State (Disk Truth):** Updated via inotify events and periodic integrity scans using (local\_dev, local\_inode, local\_mtime\_ns, local\_size, local\_md5).

All databases run with PRAGMA journal\_mode \= WAL;, PRAGMA synchronous \= NORMAL;, PRAGMA foreign\_keys \= ON;, and PRAGMA busy\_timeout \= 5000;, using a dedicated write connection pool (max 1 writer) and concurrent read connections via sqlx.

### **3.2 Core SQLite Schema (Per-Account DB)**

\-- Persistent key-value metadata (change tokens, quota, schema version)  
CREATE TABLE kv\_state (  
    key            TEXT PRIMARY KEY NOT NULL,  
    value          TEXT NOT NULL,  
    updated\_at     INTEGER NOT NULL  
);

\-- Shared Drives registry (each Shared Drive maintains its own changes.list page token)  
CREATE TABLE shared\_drives (  
    drive\_id       TEXT PRIMARY KEY NOT NULL,  
    name           TEXT NOT NULL,  
    page\_token     TEXT,  
    hidden         INTEGER NOT NULL DEFAULT 0,  
    updated\_at     INTEGER NOT NULL  
);

\-- Unified Drive metadata graph \+ FUSE inode table \+ 3-way sync base  
CREATE TABLE drive\_items (  
    inode                INTEGER PRIMARY KEY AUTOINCREMENT, \-- Stable FUSE3 inode (root \= 1\)  
    file\_id              TEXT UNIQUE,                       \-- NULL only for unsynced local-only files  
    drive\_id             TEXT,                              \-- NULL for My Drive / Shared with Me  
    parent\_inode         INTEGER REFERENCES drive\_items(inode) ON DELETE CASCADE,  
    parent\_file\_id       TEXT,

    \-- Naming & disambiguation  
    remote\_name          TEXT NOT NULL,                     \-- Raw Google Drive name  
    posix\_name           TEXT NOT NULL,                     \-- Disambiguated POSIX-safe filename  
    mime\_type            TEXT NOT NULL,  
    is\_folder            INTEGER NOT NULL DEFAULT 0,  
    is\_google\_doc        INTEGER NOT NULL DEFAULT 0,        \-- .gdoc / .gsheet / .gslides stub  
    shortcut\_target\_id   TEXT,  
    shortcut\_target\_mime TEXT,

    \-- Remote metadata  
    remote\_size          INTEGER NOT NULL DEFAULT 0,  
    remote\_md5           TEXT,  
    remote\_mtime\_ns      INTEGER NOT NULL DEFAULT 0,  
    head\_revision\_id     TEXT,  
    trashed              INTEGER NOT NULL DEFAULT 0,  
    can\_edit             INTEGER NOT NULL DEFAULT 1,  
    web\_view\_link        TEXT,

    \-- Sync Base (last agreed state for 3-way reconciliation)  
    base\_name            TEXT,  
    base\_parent\_id       TEXT,  
    base\_md5             TEXT,  
    base\_mtime\_ns        INTEGER,  
    base\_revision\_id     TEXT,

    \-- Local state (used for Mirror mode & FUSE write-back)  
    local\_path           TEXT,  
    local\_dev            INTEGER,  
    local\_fs\_inode       INTEGER,  
    local\_size           INTEGER,  
    local\_mtime\_ns       INTEGER,  
    local\_md5            TEXT,

    \-- Caching & Sync flags  
    sync\_state           TEXT NOT NULL DEFAULT 'synced',    \-- synced\|pending\_up\|pending\_down\|syncing\|conflict\|error  
    is\_pinned\_offline    INTEGER NOT NULL DEFAULT 0,        \-- fast boolean cache for explicit OR inherited pin  
    pin\_mode             TEXT NOT NULL DEFAULT 'none',      \-- none\|explicit\|inherited  
    mirror\_mode          TEXT NOT NULL DEFAULT 'inherit',   \-- inherit\|include\|exclude  
    is\_dirty             INTEGER NOT NULL DEFAULT 0,        \-- Modified in FUSE cache, awaiting upload  
    last\_accessed\_at     INTEGER NOT NULL DEFAULT 0,

    UNIQUE(parent\_inode, posix\_name)  
);

CREATE INDEX idx\_items\_parent ON drive\_items(parent\_inode);  
CREATE INDEX idx\_items\_file\_id ON drive\_items(file\_id);  
CREATE INDEX idx\_items\_dirty ON drive\_items(is\_dirty) WHERE is\_dirty \= 1;  
CREATE INDEX idx\_items\_sync\_state ON drive\_items(sync\_state) WHERE sync\_state \!= 'synced';  
CREATE INDEX idx\_items\_pin\_mode ON drive\_items(pin\_mode) WHERE pin\_mode \!= 'none';

\-- Sparse block cache tracking for FUSE3 streaming (4 MiB chunks)  
CREATE TABLE cache\_extents (  
    inode          INTEGER NOT NULL REFERENCES drive\_items(inode) ON DELETE CASCADE,  
    chunk\_index    INTEGER NOT NULL,        \-- Byte offset \= chunk\_index \* 4194304  
    byte\_length    INTEGER NOT NULL,  
    revision\_id    TEXT,                    \-- Invalidated if remote head\_revision\_id changes  
    last\_read\_at   INTEGER NOT NULL,  
    PRIMARY KEY (inode, chunk\_index)  
);

\-- Persistent resumable upload & transfer queue  
CREATE TABLE transfer\_queue (  
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,  
    inode              INTEGER NOT NULL REFERENCES drive\_items(inode) ON DELETE CASCADE,  
    direction          TEXT NOT NULL,       \-- upload\|download\|delete\_remote\|move\_remote  
    priority           INTEGER NOT NULL DEFAULT 50,  
    resumable\_uri      TEXT,                \-- Google Drive resumable upload session URL  
    bytes\_transferred  INTEGER NOT NULL DEFAULT 0,  
    total\_bytes        INTEGER NOT NULL DEFAULT 0,  
    retry\_count        INTEGER NOT NULL DEFAULT 0,  
    next\_retry\_at      INTEGER NOT NULL DEFAULT 0,  
    last\_error         TEXT,  
    created\_at         INTEGER NOT NULL  
);

\-- User-actionable conflicts  
CREATE TABLE conflicts (  
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,  
    inode              INTEGER NOT NULL REFERENCES drive\_items(inode) ON DELETE CASCADE,  
    conflict\_type      TEXT NOT NULL,       \-- edit\_edit\|edit\_delete\|name\_collision  
    local\_copy\_path    TEXT NOT NULL,  
    remote\_revision\_id TEXT,  
    detected\_at        INTEGER NOT NULL,  
    resolved           INTEGER NOT NULL DEFAULT 0  
);

\-- Configured local mirror & backup roots  
CREATE TABLE sync\_roots (  
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,  
    root\_type          TEXT NOT NULL,       \-- stream\_mount\|mirror\_drive\|hybrid\_folder\_mirror\|local\_backup\|usb\_backup  
    local\_dir          TEXT NOT NULL UNIQUE,  
    remote\_folder\_id   TEXT NOT NULL,  
    direction          TEXT NOT NULL,       \-- bidirectional\|upload\_only  
    device\_uuid        TEXT,                \-- Populated for removable USB media via UDisks2  
    enabled            INTEGER NOT NULL DEFAULT 1  
);

\-- Selective subfolder inclusion/exclusion rules per sync root  
CREATE TABLE sync\_filters (  
    id               INTEGER PRIMARY KEY AUTOINCREMENT,  
    sync\_root\_id     INTEGER NOT NULL REFERENCES sync\_roots(id) ON DELETE CASCADE,  
    remote\_folder\_id TEXT NOT NULL,  
    rule\_type        TEXT NOT NULL, \-- include\|exclude  
    recursive        INTEGER NOT NULL DEFAULT 1,  
    created\_at       INTEGER NOT NULL,  
    UNIQUE(sync\_root\_id, remote\_folder\_id)  
);

### **3.3 Non-POSIX Impedance Bridging Rules**

Google Drive is an object-ID directed graph, whereas Linux expects a strict POSIX hierarchy. The daemon enforces deterministic translation rules inside gdrive-core:

> * **Duplicate Filenames in One Folder:** Google Drive allows multiple siblings named Budget.xlsx. When ingesting remote metadata, items are ordered by createdTime ASC, file\_id ASC. The earliest item claims Budget.xlsx; subsequent duplicates receive a deterministic disambiguated posix\_name using their short ID suffix (e.g., Budget (a8f3c1).xlsx) while preserving the original remote\_name. Renaming a disambiguated file locally updates its remote\_name cleanly.  
> * **Illegal POSIX Characters:** Forward slashes (/) and NUL bytes in Drive names are mapped to Unicode visual equivalents (∕ U+2215) in posix\_name, while . and .. are escaped with a trailing underscore.  
> * **Google Workspace Native Docs:** Files with MIME types application/vnd.google-apps.document, spreadsheet, presentation, drawing, or form have zero binary size on Drive. The daemon projects them as small read-only virtual JSON files with extensions .gdoc, .gsheet, .gslides, .gdraw, and .gform.  
> * **Drive Shortcuts:** Shortcuts (application/vnd.google-apps.shortcut) are exposed as POSIX symlinks if their target exists within the mounted Drive tree, or as virtual stub files opening the browser link if the target lies outside the user's visible tree.

## **4\. FUSE3 Virtual Filesystem & Streaming Cache (gdrive-fuse)**

### **4.1 Virtual Mount Layout**

Each account configured in Stream Files mode mounts via unprivileged fusermount3 at \~/GoogleDrive/\<email\>/ (or a user-selected directory) with the following reserved root inodes:

> * inode 1: Mount root (\~/GoogleDrive/\<email\>/)  
> * inode 2: My Drive/ (maps to Drive alias root)  
> * inode 3: Shared drives/ (virtual directory listing all entries from shared\_drives)  
> * inode 4: Shared with me/ (virtual directory of items where sharedWithMe \= true)  
> * inode 5: Computers/ (read/write view of backed-up machines)

### **4.2 Async rfuse3 Operation & Kernel Cache Coherency**

gdrive-fuse implements the rfuse3::raw::Filesystem trait natively on the daemon's Tokio runtime with allow\_other \= false, default\_permissions \= true, and readdirplus enabled for fast directory browsing in Folio.

> * **Metadata TTLs:** Directory entries and inode attributes are returned with a 30-second kernel TTL (entry\_ttl \= 30s, attr\_ttl \= 30s) to avoid hammering SQLite during stat() bursts.  
> * **Proactive Kernel Invalidation:** Whenever the remote changes.list poller updates or deletes an item, the daemon issues explicit FUSE kernel notifications (notify\_inval\_inode and notify\_inval\_entry) so open file managers and applications immediately see remote changes without waiting for TTL expiry.  
> * **Permissions Mapping:** Files with can\_edit \= 1 present mode 0644 (directories 0755); read-only shared files present 0444 (directories 0555\) so desktop apps and Folio display read-only status accurately.  
> * **Folio Quick Look & Thumbnailing Optimization:** Folio's Space Quick Look previewer (images, video, audio, PDFs, Markdown, archive listings) and shared \~/.cache/thumbnails thumbnailer benefit directly from rfuse3 byte-range streaming and sequential read-ahead, preventing multi-GB cloud files from downloading in full just to preview or thumbnail them.

### **4.3 Sparse Block Disk Cache & Range Streaming**

Opening a 4 GB video or ISO inside the FUSE mount must never block until the entire file downloads. gdrive-fuse stores cached content as sparse files under \$XDG\_CACHE\_HOME/gdrive-omarchy/\<account\_id\>/blobs/\<inode\>.bin:

> 1. **Chunk Geometry:** Files are logically partitioned into fixed **4 MiB chunks**. On read(inode, offset, size), the cache manager maps \[offset, offset \+ size) onto required chunk indices.  
> 2. **On-Demand Fetch & Coalescing:** Missing chunks are fetched via GET /drive/v3/files/{fileId}?alt=media with HTTP Range: bytes=start-end. Concurrent reads requesting the same missing chunk await a single in-flight Tokio Shared future (single-flight deduplication).  
> 3. **Sequential Read-Ahead:** When sequential chunk access is detected (2 consecutive chunks read in order), the cache spawns a background prefetch of the next 2 chunks (8 MiB ahead) to keep video playback and archive extraction smooth.  
> 4. **Offline Pinning, Recursive Inheritance & LRU Eviction:** A background janitor task monitors total cache disk usage against the user-configured cap (default: 10 GiB or 10% of free disk space). It evicts clean chunks ordered by last\_accessed\_at ASC, strictly skipping any inode where is\_pinned\_offline \= 1 or is\_dirty \= 1\. Pinning a folder sets pin\_mode \= 'explicit' on the folder and propagates pin\_mode \= 'inherited' to all descendants. When changes.list ingests newly created remote files under any folder with pin\_mode IN ('explicit', 'inherited'), they automatically inherit pin\_mode \= 'inherited' (is\_pinned\_offline \= 1\) and queue for background chunk hydration. Unpinning a folder clears only inherited descendants while preserving explicitly pinned children.

### **4.4 Write-Back Caching & Atomic Save Semantics**

Linux desktop applications (LibreOffice, Vim, VS Code, GIMP) rarely overwrite files in place; they write to a temporary sibling file (e.g., .report.odt.tmp) and call rename() over the target. A naive FUSE implementation that maps rename() directly to Drive delete \+ create destroys Google Drive sharing permissions and revision history.  
**Solution:**

> * **Local Write-Back Buffer:** All write() operations materialize the file locally in the blob cache (hydrating missing chunks first if partially overwritten), mark is\_dirty \= 1, and return immediately to the caller.  
> * **Atomic Replace Preservation:** When rename(old\_parent, temp\_name, new\_parent, target\_name) overwrites an existing tracked file with a newly created unsynced temp file (file\_id IS NULL), the FUSE layer **transfers the target's existing file\_id and Drive metadata** onto the new blob instead of deleting the remote file, then queues an in-place content update (PATCH /upload/drive/v3/files/{fileId}?uploadType=resumable).  
> * **Upload Debouncing & Resumability:** On release() (last file descriptor closed), the daemon waits a 2-second debounce window before starting a Google Drive **resumable upload session** in 8 MiB chunks. Persisting resumable\_uri in transfer\_queue allows interrupted multi-gigabyte uploads to resume cleanly after sleep or network loss.

## **5\. Bidirectional Mirror Sync & External Backup Engine (gdrive-core)**

### **5.1 Remote Change Ingestion**

After an initial paginated bootstrap scan (files.list with explicit fields projection to minimize payload size), the daemon never performs full recursive cloud crawls:

> * **My Drive Polling:** Calls changes.list with the persisted startPageToken, includeItemsFromAllDrives=true, and supportsAllDrives=true.  
> * **Shared Drives Polling:** Because Google Drive API v3 scopes Shared Drive change feeds separately when users are not domain-wide viewers, the poller iterates over active entries in shared\_drives using each drive's stored page\_token and driveId parameter.  
> * **Adaptive Polling Cadence:** Polls every 15 seconds while the desktop session is active and recent changes occurred, backing off smoothly to 60 seconds during idle periods, and waking immediately on local user activity or NetworkManager online events.

### **5.2 Local Change Detection & inotify Engineering**

> * **Recursive Watching:** Uses the Rust notify crate backed by Linux inotify across all Mirror and Local Backup roots.  
> * **Move Correlation & Coalescing:** Pairs IN\_MOVED\_FROM and IN\_MOVED\_TO events by kernel cookie within a 250ms debounce window so local folder renames translate into a single fast Drive metadata PATCH rather than a delete \+ re-upload.  
> * **Self-Write Echo Suppression:** Before the sync engine writes a downloaded file into a mirrored folder, it downloads into a hidden staging directory (.gdrive-tmp/) and registers the target path in an in-memory suppression set so the final atomic rename() does not trigger a feedback upload loop.  
> * **Watch Limit Management:** The native package installs /usr/lib/sysctl.d/90-gdrive-inotify.conf raising fs.inotify.max\_user\_watches \= 524288\. At runtime, if ENOSPC is encountered, the daemon emits a structured D-Bus warning displayed in gdrive-ui and the Omarchy Shell bar plugin.

### **5.3 Three-Way Reconciliation Decision Matrix**

For each dirty item in Mirror mode, the reconciler compares Local (L), Remote (R), and Sync Base (B):

| Local vs. Base | Remote vs. Base | Reconciliation Action   |
| :---- | :---- | :---- |
| Unchanged | Unchanged | No-op. |
| Modified / Created | Unchanged / Absent | Queue resumable upload; update Base on success. |
| Unchanged / Absent | Modified / Created | Download to staging dir, verify MD5, atomic replace locally, update Base. |
| Deleted | Unchanged | Move remote item to Google Drive Trash (trashed \= true); never hard-delete automatically. |
| Unchanged | Deleted / Trashed | Move local file to XDG Desktop Trash (\~/.local/share/Trash) via trash crate. |
| Modified | Modified (Different MD5) | **Edit-Edit Conflict:** Preserve local copy as name (Conflict hostname YYYY-MM-DD).ext, download remote version to original path, record row in conflicts table, emit notification. |
| Modified | Deleted | **Edit-Delete Conflict:** Re-upload local modified file as a new item or restore remote, preserving user edits; notify user. |
| Deleted | Modified | **Delete-Edit Conflict:** Restore the newer remote version locally and notify user. |

### **5.4 Folder-Specific Sync, Local/USB Backup & Ignore Rules**

> * **Selective Subfolder Mirroring:** In Mirror mode, users choose specific My Drive and Shared drives folders via sync\_filters. Excluded folders and subtrees are never materialized on local disk, skipped during changes.list download dispatch, and safely moved to XDG Trash locally if unchecked later (while leaving remote cloud copies untouched).  
> * **Hybrid Per-Folder Mapping (1-to-1 Native Mirrors):** Users can keep \~/GoogleDrive in Stream Files (FUSE3) mode while binding individual high-priority Drive folders to arbitrary native local directories via sync\_roots (root\_type \= 'hybrid\_folder\_mirror', supporting bidirectional or upload\_only sync) for zero-FUSE-overhead local performance.  
> * **External Media Detection:** The daemon subscribes to org.freedesktop.UDisks2 over System D-Bus (InterfacesAdded), coordinating cleanly with Omarchy 4.6's native drive automounter and Folio (src/disks.cpp) to avoid mount races. When a removable device mounts, the daemon checks sync\_roots.device\_uuid. Known devices begin configured backup automatically; unknown USB drives trigger an Omarchy notification asking if the user wants to back up photos/files to Google Drive.  
> * **Ignore Engine:** Built-in exclusions skip transient system files (.git/objects optional, \*\~, .\*.swp, .\~lock.\*\#, .Trash-\*, node\_modules optional) plus user-defined glob rules in .gdriveignore (gitignore syntax via the ignore crate).

## **6\. Inter-Process Communication (Session D-Bus Specification)**

### **6.1 Bus Naming & Object Paths**

> * **Well-Known Bus Name:** org.gdrive.Daemon  
> * **Root Manager Path:** /org/gdrive/Daemon (implements org.gdrive.Daemon1 and org.gdrive.FileStatus1)  
> * **Per-Account Paths:** /org/gdrive/Accounts/\<sanitized\_id\> (implements org.gdrive.Account1)

### **6.2 Shared zbus Interface Specification (gdrive-ipc)**

\#\[zbus::interface(name \= "org.gdrive.Daemon1")\]  
impl DaemonInterface {  
    async fn list\_accounts(\&self) \-\> zbus::fdo::Result\<Vec\<AccountSummary\>\>;  
    async fn get\_sidebar\_roots(\&self) \-\> zbus::fdo::Result\<Vec\<SidebarRootDto\>\>;  
    async fn start\_oauth\_login(\&self, custom\_client\_id: Option\<String\>) \-\> zbus::fdo::Result\<String\>;  
    async fn remove\_account(\&self, account\_id: \&str, delete\_local\_cache: bool) \-\> zbus::fdo::Result\<()\>;  
    async fn set\_global\_paused(\&self, paused: bool) \-\> zbus::fdo::Result\<()\>;  
    async fn get\_recent\_activity(\&self, limit: u32) \-\> zbus::fdo::Result\<Vec\<ActivityEntry\>\>;  
    async fn get\_unresolved\_conflicts(\&self) \-\> zbus::fdo::Result\<Vec\<ConflictInfo\>\>;  
    async fn resolve\_conflict(\&self, conflict\_id: i64, resolution: \&str) \-\> zbus::fdo::Result\<()\>;  
    async fn set\_bandwidth\_limits(\&self, upload\_kbps: u64, download\_kbps: u64) \-\> zbus::fdo::Result\<()\>;  
    async fn list\_remote\_folder\_tree(\&self, account\_id: \&str, parent\_file\_id: \&str) \-\> zbus::fdo::Result\<Vec\<RemoteFolderNode\>\>;  
    async fn set\_selective\_sync\_rules(\&self, root\_id: i64, rules: Vec\<SyncFilterRule\>) \-\> zbus::fdo::Result\<()\>;  
    async fn add\_hybrid\_folder\_mapping(\&self, account\_id: \&str, remote\_folder\_id: \&str, local\_dir: \&str, direction: \&str) \-\> zbus::fdo::Result\<i64\>;  
    async fn remove\_sync\_root(\&self, root\_id: i64, keep\_local\_files: bool) \-\> zbus::fdo::Result\<()\>;

    \#\[zbus(signal)\]  
    async fn transfer\_progress(ctx: \&SignalEmitter\<'\_\>, progress: TransferProgress) \-\> zbus::Result\<()\>;

    \#\[zbus(signal)\]  
    async fn conflict\_detected(ctx: \&SignalEmitter\<'\_\>, conflict: ConflictInfo) \-\> zbus::Result\<()\>;  
}

// High-throughput interface dedicated to Folio / File Manager file status queries and actions  
\#\[zbus::interface(name \= "org.gdrive.FileStatus1")\]  
impl FileStatusInterface {  
    /// Batch query sync states for directory listings to avoid per-file D-Bus round trips  
    async fn get\_paths\_status(\&self, paths: Vec\<String\>) \-\> zbus::fdo::Result\<Vec\<FileStatusDto\>\>;  
    async fn set\_offline\_pin(\&self, path: \&str, pinned: bool) \-\> zbus::fdo::Result\<()\>;  
    async fn get\_web\_link(\&self, path: \&str) \-\> zbus::fdo::Result\<String\>;  
    async fn get\_share\_link(\&self, path: \&str) \-\> zbus::fdo::Result\<String\>;  
    async fn force\_sync\_path(\&self, path: \&str) \-\> zbus::fdo::Result\<()\>;

    \#\[zbus(signal)\]  
    async fn path\_status\_changed(ctx: \&SignalEmitter\<'\_\>, path: \&str, state: \&str, pinned: bool) \-\> zbus::Result\<()\>;  
}

### **6.3 Fast Path Optimization for File Managers**

When a user opens a folder with thousands of files in Folio, synchronous per-file D-Bus calls would stall Qt Quick rendering. The daemon maintains a lock-free path-prefix filter in memory (ignoring paths outside managed mounts in sub-microsecond time), while Folio's lazy folder model (src/foldermodel.cpp) queries org.gdrive.FileStatus1.GetPathsStatus asynchronously over Qt6::DBus, coalescing requests into 50ms batches and updating status indicators dynamically via PathStatusChanged signals.

## **7\. Omarchy 4.6 Frontend, Folio Plugin & Shell Integration**

### **7.1 Native Folio File Manager Plugin (plugins/folio-gdrive)**

Folio ([https\://github.com/omacom/folio](https://github.com/omacom/folio)) is Omarchy 4.6's fast, keyboard-first, native Qt6/Qt Quick file manager and xdg-desktop-portal file chooser. The Google Drive plugin integrates directly via Folio's plugin system (plugins/, src/plugins.cpp, docs/plugins.md), following the proven design of Folio's bundled Dropbox, Tailscale, LocalSend, and Transcode plugins:

> * **Sidebar Integration (src/places.cpp):** The plugin queries get\_sidebar\_roots() from org.gdrive.Daemon1 and injects a dedicated "Google Drive" section into Folio's sidebar with configured accounts, My Drive, Shared drives, Shared with me, and Computers roots. These entries appear identically in standalone Folio windows and inside folio-chooser Open/Save dialogs across all desktop applications.  
> * **Right-Click & Share Menu Actions:** Right-clicking (or pressing Alt+Enter) on any Drive-managed file or folder exposes native context items: Share Google Drive Link (fetches URL and copies directly to Wayland clipboard), Open in Google Drive (launches the document or folder in Google Chrome), Make Available Offline / Free Up Local Space (toggles pinning), Pin Folder Recursively (Offline), Mirror This Folder Locally... (which opens gdrive-ui's hybrid folder mapping picker pre-filled with that remote folder), and Force Sync Now.  
> * **Live Sync Status Indicators:** Subscribes to org.gdrive.FileStatus1.PathStatusChanged over Qt6::DBus to display compact, theme-aware sync states (Online-Only, Available Offline/Mirrored, Syncing, Conflict) across Folio's list, column, and grid views—keeping sidebar rows clean and uncluttered in line with Folio's design philosophy.  
> * **Interoperability via org.freedesktop.FileManager1:** Clicking "Open Folder" anywhere in gdrive-ui or the Omarchy Shell bar popover calls org.freedesktop.FileManager1.ShowItems, ensuring files and folders consistently open inside Folio.

### **7.2 Qt6 / Qt Quick Companion App (gdrive-ui)**

The companion desktop application is built with Qt6 and Qt Quick (Qt6::Core, Qt6::Gui, Qt6::Qml, Qt6::Quick, Qt6::QuickControls2, Qt6::DBus), sharing core architecture with Omarchy first-party apps (Folio, Omaview, Plain, Omawrite):

> * **Live Theming & Localization:** Watches Omarchy's active theme state (\~/.local/state/omarchy/current/theme/ via src/theme.cpp and theme.json tokens) and language setting (src/translator.cpp), honoring Omarchy's "No animations" toggle and dark/light palette switches instantly without application restart.  
> * **Keyboard-First UI:** Full keyboard navigation (Esc to close, Tab/Shift+Tab between panes, Ctrl+, for Preferences, ? shortcut overlay), structured around three focused views: Activity & Live Transfers, Notifications & Conflict Resolver, and Preferences (My Computer backups, Stream vs. Mirror mode, cache cap, bandwidth caps, BYOC OAuth, Selective Folder Sync Tree checkable remote directory tree for Mirror mode, and Hybrid Folder Mappings list pairing individual Drive folders to native local directories).  
> * **Hyprland Floating Rules:** Uses dedicated Wayland app ID gdrive-ui with default floating geometry (875×600, matching folio-chooser) configured in \~/.config/hypr/hyprland.lua via o.window("gdrive-ui", { tag \= "+floating-window" }).

### **7.3 Omarchy 4.6 Shell Bar Plugin (omarchy-plugin-gdrive)**

The status widget integrates directly into Omarchy 4.6's Shell bar (Quickshell / Qt 6.12 QML), adhering strictly to Omarchy 4.6+ plugin guidelines:

> * **Scoped Facades & Lazy Initialization:** Uses scoped PluginBarApi facades (never internal host objects) and handles lazy service-before-widget initialization cleanly.  
> * **Qualified Imports & Bar Adaptability:** Qualifies import qs.Commons as Commons (using Commons.Color, Style.space(), Style.font.\*) to prevent Qt 6.12 palette shadowing. Supports vertical, transparent (Omarchy 4.6 default), and 6-section bars (defaultSection: "tray" or "right"), honoring root.vertical, root.fixedEdge, and root.barForeground.  
> * **Monochrome Indicator & Quick Popover:** Displays a theme-aware status icon (Synced, Syncing with animated indicator, Paused, Conflict/Error) and a compact popover with cloud quota progress bar, recent transfers, Pause/Resume toggle, Open in Folio button, and Launch Preferences shortcut. Validated in CI with omarchy plugin validate and qmllint \-I "\$OMARCHY\_PATH/shell".

### **7.4 Google Workspace Stub Format & XDG MIME Registration**

Stub files match the official Drive for Desktop JSON format for cross-platform compatibility:

{  
  "doc\_id": "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms",  
  "email": "user@example.com",  
  "resource\_key": "",  
  "url": "https\://docs.google.com/document/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit"  
}

The package registers /usr/share/mime/packages/gdrive-stubs.xml mapping \*.gdoc, \*.gsheet, \*.gslides, \*.gdraw, and \*.gform to custom MIME types (application/x-gdrive-gdoc, etc.), bound to /usr/share/applications/gdrive-open.desktop (NoDisplay=true, Exec=/usr/bin/gdrive-cli open %f). Double-clicking any stub in Folio parses the JSON and opens the document URL directly in Google Chrome (Omarchy 4.6's default browser) via xdg-open.

## **8\. Build System, Omarchy Packaging & Distribution**

### **8.1 Cargo \+ CMake Unified Build**

The build pipeline combines standard Rust tooling for the daemon and CMake for Qt6/Folio components:

> 1. cargo build \--release \--workspace compiles gdrive-daemon and gdrive-cli.  
> 2. CMake (matching bin/build and bin/test in omacom/folio) builds gdrive-ui and the Folio plugin against qt6-base, qt6-declarative, qt6-svg, qt6-wayland, and glib2/gio.  
> 3. Installs all binaries, systemd units, D-Bus activation files, MIME XMLs, desktop entries, icons, and sysctl drop-ins under DESTDIR.

### **8.2 Systemd User Service (2-Second Stop Budget) & Sysctl Drop-In**

\# /usr/lib/systemd/user/gdrive-daemon.service  
\[Unit\]  
Description=Google Drive Native Omarchy Sync & FUSE3 Daemon  
After=graphical-session.target network-online.target dbus.socket  
Wants=network-online.target

\[Service\]  
Type=dbus  
BusName=org.gdrive.Daemon  
ExecStart=/usr/bin/gdrive-daemon  
ExecStopPost=-/usr/bin/gdrive-cli unmount-all \--lazy  
Restart=on-failure  
RestartSec=5  
TimeoutStopSec=1.8s  
MemoryHigh=1G  
OOMPolicy=continue

\[Install\]  
WantedBy=graphical-session.target

\# /usr/lib/sysctl.d/90-gdrive-inotify.conf  
fs.inotify.max\_user\_watches \= 524288  
fs.inotify.max\_user\_instances \= 1024

To comply with Omarchy 4.6's strict 2-second user service shutdown cap, gdrive-daemon implements a dedicated SIGTERM handler in Rust: it immediately cancels active HTTP requests, persists active resumable\_uri chunk offsets, runs PRAGMA wal\_checkpoint(PASSIVE), and unmounts all active FUSE3 mounts within 1.5 seconds. ExecStopPost provides an emergency lazy unmount fallback.

### **8.3 Native Arch Linux & omarchy-pkgs Distribution**

Release artifacts are distributed as native Arch Linux split packages built via PKGBUILD / makepkg targeting both x86\_64 and aarch64 (covering x86 PCs, NVIDIA DGX/RTX Spark, Snapdragon laptops, and Apple Silicon Omarchy installs):

| Package | Contents | Arch Dependencies |
| :---- | :---- | :---- |
| gdrive-omarchy-daemon | gdrive-daemon, gdrive-cli, systemd user unit, D-Bus service, MIME XML, sysctl drop-in | fuse3, libsecret, ca-certificates |
| gdrive-omarchy-ui | gdrive-ui binary, desktop entries, theme-aware icons, Hyprland window rules drop-in | gdrive-omarchy-daemon, qt6-base, qt6-declarative, qt6-wayland, qt6-svg |
| gdrive-omarchy-folio | Folio plugin payload (plugins/gdrive) integrating into Folio sidebar and menus | gdrive-omarchy-daemon, folio |

The Omarchy Shell bar plugin is distributed via omarchy plugin add \<repo-url\> \--enable (and indexed in the Omarchy Plugin Marketplace). Upstream integration is managed in omacom/omarchy-pkgs under pkgbuilds/gdrive-omarchy/ with automated upstream.watch promoting across edge → rc → stable channels.

## **9\. Reliability, Observability & Testing Strategy**

### **9.1 API Quotas, Rate Limiting & Networking**

> * **Backoff & Retry Policy:** HTTP 429, 403 userRateLimitExceeded, and 5xx responses trigger truncated exponential backoff with full jitter (base 1s, max 64s, max 8 retries) while honoring Google's Retry-After header.  
> * **Bandwidth Throttling:** A shared async token-bucket limiter wraps reqwest upload/download byte streams so users can cap upstream/downstream throughput in real time without restarting active transfers.  
> * **Proxy & Offline Detection:** Automatically reads HTTP\_PROXY / HTTPS\_PROXY and GNOME gsettings proxy keys, and monitors org.freedesktop.NetworkManager connectivity state to pause retries cleanly when offline.

### **9.2 Crash Recovery & Observability**

> * **Stale FUSE Mount Recovery:** On startup, before mounting \~/GoogleDrive/\<email\>, the daemon checks /proc/self/mountinfo for dead FUSE mountpoints left by a prior SIGKILL/power loss and automatically runs fusermount3 \-uz before remounting.  
> * **Structured Telemetry:** Uses the Rust tracing crate writing structured logs to systemd-journald (tracing-journald) plus a rotating local diagnostic log file exportable from the Preferences window (automatically scrubbing OAuth tokens and file contents).

### **9.3 Verification & Testing Pyramid**

> 1. **Mock Drive API Harness (wiremock):** Simulates Drive API v3 pagination, changes.list deltas, duplicate filenames, rate-limit bursts, and interrupted resumable uploads in CI without live Google accounts.  
> 2. **Property-Based Sync Testing (proptest):** Generates randomized concurrent local and remote mutation sequences (creates, edits, moves, deletes, conflicts) and asserts convergence and zero data loss across the three-way state machine.  
> 3. **FUSE POSIX Compliance:** Runs targeted suites from pjdfstest and real desktop editor save tests (LibreOffice, Vim, VS Code atomic-save simulations) against a mounted local FUSE3 instance.  
> 4. **Offscreen Qt Quick & Plugin CI Harness:** Runs automated headless tests (QT\_QPA\_PLATFORM=offscreen, Qt6::Test, QT\_FORCE\_STDERR\_LOGGING=1) verifying live theme changes (\~/.local/state/omarchy/current/theme/) and language switching without text clipping. Omarchy Shell widgets are validated via omarchy plugin validate and qmllint.  
> 5. **Arch / Omarchy Packaging Smoke Tests:** Automated clean-chroot makepkg tests on both x86\_64 and aarch64 verifying Folio plugin loading, folio-chooser portal visibility, and clean daemon shutdown within \<1.5 seconds.

## **10\. Phased Implementation Roadmap**

| Phase | Scope & Deliverables | Exit Criteria   |
| :---- | :---- | :---- |
| **Phase 1: Foundation & Read-Only Stream** | Cargo \+ CMake workspace, OAuth2 PKCE \+ oo7 Secret Service, SQLite WAL schema, Drive API v3 client, changes.list poller, read-only rfuse3 mount with 4 MiB sparse cache, .gdoc MIME handler. | Mount multi-GB My Drive & Shared Drives under \~/GoogleDrive, stream video without full download, open .gdoc files in browser. |
| **Phase 2: Write-Back FUSE & Offline Pinning** | FUSE3 write-back cache, atomic-save file\_id preservation, resumable upload queue, LRU cache janitor, offline pinning with recursive inheritance, conflict detection, D-Bus FileStatus1 API. | Edit and save LibreOffice/VS Code files directly on FUSE mount without losing Drive revision history; full offline access to pinned folders. |
| **Phase 3: Mirror Sync & Local/USB Backup** | Three-way bidirectional sync engine, selective subfolder mirroring, hybrid 1-to-1 folder mappings, notify/inotify watcher with move correlation, .gdriveignore, Computers folder backup, UDisks2 removable media monitor, bandwidth limiter. | Passes proptest sync convergence suite; zero data loss under concurrent edits and offline/online transitions. |
| **Phase 4: Folio Plugin, Qt6 UI, Omarchy Shell Widget & omarchy-pkgs Packaging** | Folio plugin (plugins/gdrive), gdrive-ui (Qt6/Qt Quick with live Omarchy theming & Hyprland floating rules), omarchy-plugin-gdrive (Quickshell bar widget), \<1.5s shutdown validation, and Arch PKGBUILD / omarchy-pkgs release for x86\_64 & aarch64. | Clean installation on Omarchy 4.6 (x86\_64 and aarch64) with live Folio badges, context menus, folio-chooser integration, and transparent bar shell widget. |

