# Implementation Progress — Native Google Drive Client for Omarchy 4.6 & Folio

**Last Updated:** 2026-12-20  
**Current Phase:** Phase 5 Packaging Complete (live host tests deferred)  
**Primary Spec:** [Architectural Design & Specification (v2.1)](./specs/Native%20Google%20Drive%20Client%20for%20Omarchy%204.6%20%26%20Folio%20%28Rust%20%2B%20Qt6%29%20%E2%80%94%20Architectural%20Design%20%26%20Specification.md)  
**Interactive UI Mockup:** [omarchy-gdrive.html](./mockups/omarchy-gdrive.html)

---

## Confirmed Architectural Decisions

1. **Folio 0.8.7 Plugin API (`folio: 1`):** Implemented as an out-of-process JSON plugin bundle (`/usr/share/folio/plugins/gdrive/`) backed by `gdrive-cli folio {poll,details,action}` over Session D-Bus rather than an in-process C++/Qt shared library. Provides sidebar section, `places` indicators, right-click/Share actions, and Details column sync status in both Folio and `folio-chooser`. Inline per-row badges live in `gdrive-ui`'s Drive Browser.
2. **Hybrid Folder Paths in Folio Context Menus (Option A):** `gdrive-daemon` dynamically maintains a user override manifest at `~/.local/share/folio/plugins/gdrive/manifest.json` updating `"under"` path prefixes whenever hybrid or local mirror roots change, falling back to `/usr/share/folio/plugins/gdrive/` when none are configured.
3. **OAuth2 & Expanded IPC/DB Contracts:** OAuth2 PKCE supports both `BYOC` (`~/.config/gdrive-omarchy/oauth.toml`) and `Managed` Client ID profiles, using BYOC as the primary live dev/test flow in Phases 1–4. SQLite FTS5 (`drive_items_fts`) and full `org.gdrive.Daemon1` / `org.gdrive.Account1` / `org.gdrive.FileStatus1` contracts are built in from Phase 0.
4. **Living Mockup:** Repaired the JS splice in `docs/mockups/omarchy-gdrive.html` so all 6 views, modals, and themes run cleanly in a browser.

---

## Phase Overview

| Phase | Scope | Status |
| :--- | :--- | :--- |
| **Phase 0** | Workspace bootstrap, IPC contracts, SQLite WAL + FTS5 schema, `wiremock` harness, Qt6 shell | **Completed** |
| **Phase 1** | OAuth2 PKCE + `oo7`, Drive API v3 client & poller, POSIX bridging + `.gdoc` stubs, read-only `rfuse3` + 4 MiB sparse cache | **Completed** |
| **Phase 2** | Write-back FUSE3, atomic-save `file_id` preservation, 8 MiB resumable uploads, recursive offline pinning, LRU janitor, `FileStatus1`, `<1.5s` shutdown | **Completed** |
| **Phase 3** | Three-way Mirror sync (`proptest`), `notify`/inotify move correlation & echo suppression, selective sync tree, hybrid 1-to-1 mappings, `.gdriveignore`, local & UDisks2 USB backup, bandwidth/proxy/NetworkManager | **Core Complete** (live watcher loop & UDisks2 listener deferred) |
| **Phase 4** | Folio v1 plugin (`gdrive-cli folio`), 6-tab Qt6/Qt Quick `gdrive-ui`, Omarchy 4.6 Quickshell bar widget (`omarchy-plugin-gdrive`) | **Core Complete** (live Folio/Quickshell verification & full modals deferred) |
| **Phase 5** | Systemd/D-Bus/MIME/Hyprland integration tests, `pjdfstest` + editor save tests, Arch split `PKGBUILD` (`x86_64`/`aarch64`), `omarchy-pkgs` metadata | **Packaging Complete** (`makepkg` & live `pjdfstest` deferred) |

---

## Detailed Checklist

### Phase 0: Workspace Bootstrap, IPC Contracts & Test Harness
- [x] Repair JS splice in `docs/mockups/omarchy-gdrive.html` (verified clean with Node)
- [x] Create unified Cargo workspace (`Cargo.toml`) with `gdrive-ipc`, `gdrive-core`, `gdrive-fuse`, `gdrive-daemon`, `gdrive-cli`
- [x] Create top-level `CMakeLists.txt` and `.gitignore`
- [x] Implement D-Bus IPC contracts (`org.gdrive.Daemon1`, `org.gdrive.Account1`, `org.gdrive.FileStatus1`) and Qt6-friendly DTOs in `crates/gdrive-ipc`
- [x] Author initial SQLite WAL + FTS5 schema migration (`crates/gdrive-core/migrations/0001_initial_schema.sql`) and single-writer/multi-reader `AccountStore` (`crates/gdrive-core/src/db.rs`)
- [x] Set up offline `wiremock` Drive API v3 test harness (`crates/gdrive-core/src/mock_drive.rs`)
- [x] Scaffold minimal Qt6/Qt Quick `gdrive-ui` with `QML_SINGLETON` `ThemeManager` and offscreen `Qt6::Test` (`ui/gdrive-ui/`)
- [x] Add initial system payloads under `data/` (`systemd`, `dbus`, `mime`, `desktop`, `sysctl`, `hypr`) and Folio v1 plugin scaffold under `plugins/folio-gdrive/`
- [x] Verify full Rust & CMake/Qt6 builds, `qmllint`, and automated tests

### Phase 1: Foundation, Auth, Drive API v3 & Read-Only FUSE3 Stream
- [x] OAuth2 PKCE loopback flow (`127.0.0.1:<ephemeral_port>/oauth/callback`) with `BYOC` (`oauth.toml`) and `Managed` profile abstraction (`crates/gdrive-core/src/auth.rs`)
- [x] `oo7` Freedesktop Secret Service integration (`org.gdrive.AccountToken`) + token redaction in tracing/Debug logs (`crates/gdrive-core/src/secrets.rs`)
- [x] Google Drive API v3 HTTP client (bootstrap `files.list`, `drives.list`, `changes.list` for My Drive & per-Shared Drive, exponential backoff + jitter + `Retry-After`) (`crates/gdrive-core/src/api.rs`, `crates/gdrive-core/src/poller.rs`)
- [x] Non-POSIX impedance bridging (deterministic duplicate disambiguation, illegal POSIX char escaping, `.gdoc`/`.gsheet`/`.gslides`/`.gdraw`/`.gform` stubs, Drive shortcuts) (`crates/gdrive-core/src/posix.rs`, `crates/gdrive-core/src/ingest.rs`)
- [x] Read-only `rfuse3` filesystem (`readdirplus`, reserved inodes 1..5, 30s TTL, permission bits, `statfs` quota reporting, stale mount recovery via `/proc/self/mountinfo`) (`crates/gdrive-fuse/src/fs.rs`, `crates/gdrive-fuse/src/mount.rs`)
- [x] 4 MiB sparse block cache (`cache_extents`), HTTP `Range` single-flight coalescing, sequential 2-chunk (8 MiB) read-ahead (`crates/gdrive-fuse/src/cache.rs`)
- [x] `gdrive-daemon` Session D-Bus host (`Daemon1`/`FileStatus1`, account lifecycle, `SIGTERM` unmount + WAL checkpoint) and `gdrive-cli` commands (`login`, `status`, `accounts`, `pause`, `resume`, `search`, `open <stub>`, `unmount-all`, `folio`)
- [x] Phase 1 `wiremock` + sparse cache + FUSE unit & integration tests (0 compiler warnings, 19/19 Rust tests passing)

### Phase 2: Write-Back FUSE3, Offline Pinning, `FileStatus1` & Fast Shutdown
- [x] FUSE3 write-back materialization (`write`, `truncate`, `create`, `mkdir`, `unlink`, `rmdir`, `setattr`, `rename`, `rename2`, `flush`, `fsync`, `release`) (`crates/gdrive-fuse/src/fs.rs`, `crates/gdrive-fuse/src/cache.rs`, `crates/gdrive-fuse/src/mount.rs`)
- [x] Atomic-save `rename()` `file_id` preservation (Vim / LibreOffice / VS Code patterns, guarded against `.gdoc`/shortcut/read-only hijacking & cross-drive `EXDEV`) + open-unlinked handle safety (`crates/gdrive-core/src/db.rs`, `crates/gdrive-fuse/src/fs.rs`)
- [x] 2s upload debounce + 8 MiB chunked resumable upload queue (`transfer_queue.resumable_uri` + `308` resume probe + transactional mid-upload edit/unlink protection) (`crates/gdrive-core/src/api.rs`, `crates/gdrive-core/src/transfer.rs`)
- [x] Recursive offline pinning (`pin_mode`: `none` / `explicit` / `inherited`) + auto-hydration of new/updated remote files under pinned folders & cross-folder pin transitions (`crates/gdrive-core/src/db.rs`, `crates/gdrive-core/src/ingest.rs`, `crates/gdrive-core/src/transfer.rs`)
- [x] Background LRU cache janitor (paginated past open handles, atomic clean-only check under striped `InodeLocks`) + persisted `SetCacheCap` + `PurgeCleanCache` (`crates/gdrive-fuse/src/cache.rs`, `crates/gdrive-daemon/src/state.rs`)
- [x] Remote revision conflict detection (`edit_edit` / `edit_delete`) + deduplicated `conflicts` recording & local snapshot copies + `ConflictDetected` D-Bus signal (`crates/gdrive-core/src/transfer.rs`, `crates/gdrive-core/src/ingest.rs`, `crates/gdrive-daemon/src/dbus_service.rs`)
- [x] `org.gdrive.FileStatus1` D-Bus service with copy-on-write mount-prefix filter, batch `GetPathsStatus`, `SetOfflinePin`, `GetWebLink`, `GetShareLink`, `ForceSyncPath`, `PathStatusChanged`, plus per-account `org.gdrive.Account1` exports & `gdrive-cli` `pin`/`unpin`/`purge-cache`/`folio pin-toggle` (`crates/gdrive-daemon/src/dbus_service.rs`, `crates/gdrive-daemon/src/state.rs`, `crates/gdrive-cli/src/main.rs`)
- [x] `<1.5s` `SIGTERM` graceful shutdown (`CancellationToken`, immediate HTTP abort, worker abort handles, bounded FUSE unmount with lazy fallback, `wal_checkpoint(PASSIVE)`) (`crates/gdrive-daemon/src/state.rs`, `crates/gdrive-daemon/src/main.rs`)

### Phase 3: Bidirectional Mirror Sync, Selective Tree, Hybrid Mappings & USB Backup
- [x] Three-way Local vs. Base vs. Remote reconciliation state machine + conflict resolution actions (`keep_local`, `keep_remote`, `keep_both`) (`crates/gdrive-core/src/reconcile.rs`, `crates/gdrive-core/src/db.rs`, `crates/gdrive-daemon/src/state.rs`)
- [x] `proptest` randomized concurrent mutation convergence & zero-data-loss test suite (`crates/gdrive-core/src/reconcile.rs`)
- [x] `notify` / inotify recursive watcher with 250ms move-cookie correlation, `.gdrive-tmp/` echo suppression, and `ENOSPC` warning event (`crates/gdrive-core/src/mirror.rs`) *(continuous daemon watcher loop deferred)*
- [x] `.gdriveignore` + built-in transient ignore engine (`ignore` crate) (`crates/gdrive-core/src/ignore_rules.rs`)
- [x] Selective subfolder mirroring (`sync_filters`), single-query `list_remote_folder_tree`, and percent-encoded XDG Trash helper (`crates/gdrive-core/src/db.rs`, `crates/gdrive-core/src/mirror.rs`)
- [x] Hybrid 1-to-1 native folder mappings & local backup roots (`sync_roots`) + dynamic Folio user manifest sync (`~/.local/share/folio/plugins/gdrive/manifest.json`) (`crates/gdrive-core/src/mirror.rs`, `crates/gdrive-daemon/src/state.rs`)
- [x] USB prompt lifecycle D-Bus handlers (`list_usb_prompts`, `list_usb_devices`, `respond_usb_prompt`) *(live `org.freedesktop.UDisks2` listener deferred)*
- [x] Live token-bucket bandwidth throttling wired into `TransferWorker`, persisted `settings.json`, proxy resolution, and `org.freedesktop.NetworkManager` check (`crates/gdrive-core/src/network.rs`, `crates/gdrive-core/src/transfer.rs`, `crates/gdrive-daemon/src/state.rs`)

### Phase 4: Native Omarchy 4.6 Desktop Experience
- [x] **4A. Folio v1 Plugin (`plugins/folio-gdrive`):** Wire `gdrive-cli folio {poll,details,action}` over Session D-Bus including `mirror-locally` with proper error reporting (`crates/gdrive-cli/src/main.rs`) *(live Folio & `folio-chooser` smoke test deferred)*
- [x] **4B. Qt6 Companion App (`ui/gdrive-ui`):** `DaemonClient` (`Qt6::DBus`) unpacking `ListAccounts`/`GetRecentActivity`/`GetUnresolvedConflicts`/`SearchItems` + async `StartOauthLogin`, `--view`/`--mirror-path` CLI args, live `ThemeManager`, 6 views (`Home`, `Drive`, `Sync`, `Backup`, `Conflicts`, `Settings`), conflict resolution buttons, error banner, validated bandwidth fields, keyboard shortcuts (`1–6`, `/`, `P`, `?`, `Esc`), 0-warning `qmllint` *(full mockup modals & `DaemonClient` tests deferred)*
- [x] **4C. Omarchy Shell Bar Widget (`plugins/omarchy-shell-gdrive`):** Quickshell widget (`manifest.json` + `BarWidget.qml`) with prefix-matched status polling, non-zero exit offline state, and serialized pause/resume toggle *(live `omarchy plugin validate` deferred)*

### Phase 5: Packaging, System Integration & Release Hardening
- [ ] `pjdfstest` POSIX compliance subset + real editor save harness on live FUSE3 mount *(run on target Omarchy 4.6 host)*
- [x] Automated `<1.5s` `SIGTERM` shutdown timing test under stalled transfers (`crates/gdrive-daemon/src/state.rs`, `scripts/verify-release.sh`)
- [x] Arch Linux split `PKGBUILD` (`gdrive-omarchy-daemon`, `gdrive-omarchy-ui`, `gdrive-omarchy-folio`) for `x86_64` & `aarch64` + root `LICENSE` (`packaging/PKGBUILD`, `LICENSE`)
- [x] `packaging/.omarchy/package.json` metadata (`upstream.watch`) for `omacom/omarchy-pkgs` (`packaging/.omarchy/package.json`)
- [ ] Clean-chroot `makepkg` (after cutting `v0.1.0` tag and replacing `sha256sums`) & end-to-end Omarchy 4.6 installation smoke tests

---

## Latest Verification Log

- **2026-12-20 (Mirror Watcher Task, UDisks2 Listener & `search_items` Determinism):**
  - Wired continuous `notify` mirror-watcher task per account in `gdrive-daemon` (`spawn_account_runtime`), optional `org.freedesktop.UDisks2` `InterfacesAdded` listener on system D-Bus (`spawn_udisks2_monitor`), and deterministic/validated `search_items` across multiple accounts.
  - `./scripts/verify-release.sh`: **PASS** (44/44 Rust tests, 0 warnings, Qt6 build, 0 `qmllint` warnings, 2/2 offscreen `Qt6::Test`).
- **2026-12-20 (Multi-Account `account_id` IPC Safety + Clean-Subagent `ponytail-review` Fixes):**
  - Added `account_id` parameter to `resolve_conflict`, `set_selective_sync_rules`, and `remove_sync_root` across `gdrive-ipc`, `gdrive-daemon`, and `gdrive-ui`; hardened `respond_usb_prompt` (validate before mutating, deterministic account selection, propagate DB errors), `list_remote_folder_tree`/`list_sync_roots` determinism & error checks, `DaemonClient::refresh()` error reporting, and global error banner in `Main.qml`.
- **2026-12-20 (Remaining Items + Live Tooling Validation):**
  - `omarchy plugin validate plugins/omarchy-shell-gdrive`: **PASS** (exit 0 after adding `schemaVersion: 1`, `kinds`, `entryPoints`, and switching id from reserved `omarchy.gdrive` to `gdrive.status`)
  - `./scripts/verify-release.sh`: **PASS** (JSON/XML validation, 44/44 Rust tests, 0 warnings, Qt6 build, 0 `qmllint` warnings, 2/2 offscreen `Qt6::Test` including new `gdrive-ui-daemon-client`)
  - Aligned `CMakeLists.txt` Hyprland rules install path to `${CMAKE_INSTALL_DATADIR}/omarchy/hypr`
- **2026-12-20 (Phase 5 Packaging + Clean-Subagent `ponytail-review` Fixes):**
  - `bash -n packaging/PKGBUILD && ./scripts/verify-release.sh`: **PASS** (JSON/XML validation, 44/44 Rust tests with 0 warnings, Qt6 build, 0 `qmllint` warnings, 1/1 offscreen `Qt6::Test`)
- **2026-12-20 (Phase 4 Core + Clean-Subagent `ponytail-review` Fixes):**
  - `~/.cargo/bin/cargo test -p gdrive-cli --offline`: **PASS** (2/2 tests; 0 warnings)
  - `cmake --build build && cmake --build build --target gdrive-ui_qmllint && ctest --test-dir build --output-on-failure`: **PASS** (0 `qmllint` warnings, 1/1 offscreen `Qt6::Test`)
- **2026-12-20 (Phase 3 Core + Clean-Subagent `ponytail-review` Fixes):**
  - `/home/jason/.cargo/bin/cargo test --workspace --offline`: **PASS** (0 compiler warnings; 44/44 tests across `gdrive-ipc` 3, `gdrive-core` 27, `gdrive-fuse` 9, `gdrive-daemon` 3, `gdrive-cli` 2 — covering `IgnoreEngine` + `.gdriveignore` negation + RAW toggle, 3-way reconciler + `proptest` convergence/idempotence, `MoveCorrelator` + `EchoGuard` + selective sync rules + XDG Trash percent-encoding/collision + Folio user manifest sync, `TokenBucketLimiter` wired into `TransferWorker` + proxy resolution, single-query `list_remote_folder_tree`, `set_selective_sync_rules` stale `mirror_mode` reset, conflict resolution (`keep_local`/`keep_remote`/`keep_both`), persisted `settings.json`, sync mode persistence, and USB prompt lifecycle)
- **2026-12-17 (Phase 2 + Clean-Subagent `ponytail-review` Hardening):**
  - `/home/jason/.cargo/bin/cargo test --workspace --offline`: **PASS** (0 compiler warnings; 32/32 tests across `gdrive-ipc` 3, `gdrive-core` 16, `gdrive-fuse` 9, `gdrive-daemon` 2, `gdrive-cli` 2 — covering 8 MiB resumable upload start/chunk/`308` probe/cancellation/0-byte/mid-upload edit preservation, nested folder creation, My Drive root rename & remote trash, remote revision `edit_edit`/`edit_delete` conflict preservation, recursive offline pinning & auto-hydration, FUSE write-back + atomic-save `file_id` preservation + open-unlinked clean/dirty handle safety + cross-drive `EXDEV`, LRU janitor & `PurgeCleanCache` respecting pinned/dirty/open inodes, `FileStatus1` prefix filter, and `<1.5s` shutdown under stalled 10s HTTP requests)
  - `cmake --build build && cmake --build build --target gdrive-ui_qmllint && ctest --test-dir build --output-on-failure`: **PASS** (0 `qmllint` warnings, 1/1 offscreen `Qt6::Test`)
- **2026-12-17 (Phase 1 Hardening — clean-subagent `ponytail-review`):**
  - `/home/jason/.cargo/bin/cargo test --workspace --offline`: **PASS** (0 compiler warnings; 23/23 tests across `gdrive-ipc` 3, `gdrive-core` 11, `gdrive-fuse` 6, `gdrive-daemon` 1, `gdrive-cli` 2 — covering 6-char ID collision disambiguation, `OAuthTokenProvider` caching/refresh & stray loopback requests, `my_drive_root_id` bootstrap, Shared Drive dedup/removal/name collisions, active-only `UNIQUE` index, paginated FTS5 search path resolution, spawned single-flight chunk retry/cleanup, FUSE shortcuts & `resource_key` stubs, path-traversal guards, `global_paused`, and non-activating `unmount-all`)
  - `cmake --build build && cmake --build build --target gdrive-ui_qmllint && ctest --test-dir build --output-on-failure`: **PASS** (0 `qmllint` warnings, 1/1 isolated offscreen `Qt6::Test`)
- **2026-12-17 (Phase 1):**
  - `/home/jason/.cargo/bin/cargo test --workspace --offline`: **PASS** (0 compiler warnings; 19/19 tests across `gdrive-ipc` 3, `gdrive-core` 10, `gdrive-fuse` 4, `gdrive-cli` 2 — covering PKCE loopback auth + refresh, `oo7`/memory secret redaction, Drive API v3 retry & paginated `changes.list`, POSIX disambiguation & stub synthesis, two-pass bootstrap & delta ingestion, 5-reader single-flight sparse cache coalescing + 2-chunk sequential read-ahead, `/proc/self/mountinfo` stale mount detection, and `rfuse3` `lookup`/`getattr`/`read`/`readdirplus`/`EROFS`)
  - `cmake --build build && cmake --build build --target gdrive-ui_qmllint && ctest --test-dir build --output-on-failure`: **PASS** (0 `qmllint` warnings, 1/1 offscreen `Qt6::Test`)
- **2026-12-17 (Phase 0):**
  - `node` syntax check on `docs/mockups/omarchy-gdrive.html`: **PASS** (1,530 lines)
  - `/home/jason/.cargo/bin/cargo test --workspace --offline`: **PASS** (8/8 unit & integration tests across `gdrive-ipc`, `gdrive-core`, `gdrive-fuse`, `gdrive-cli`, including SQLite WAL + FTS5 triggers and `wiremock` Drive v3 harness)
  - `cmake --build build && cmake --build build --target gdrive-ui_qmllint && ctest --test-dir build --output-on-failure`: **PASS** (0 `qmllint` warnings, 1/1 offscreen `Qt6::Test`)

## Environment & Build Notes
- Cargo/Rust toolchain (`rustc 1.100.1`, `cargo 1.100.1`) lives in `~/.cargo/bin`.
- Loopback `wiremock` clients in tests use `reqwest::Client::builder().no_proxy()` so `HTTP_PROXY` env vars never interfere with local test servers.
- Qt6 QML types exposed from C++ use `QML_ELEMENT` / `QML_SINGLETON` (never untyped `setContextProperty`) to keep `gdrive-ui_qmllint` warning-free.
