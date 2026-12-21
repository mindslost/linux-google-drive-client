# Native Google Drive Client for Omarchy 4.6 & Folio

A native Linux Google Drive client built in **Rust** and **Qt6/Qt Quick**, targeting Omarchy 4.6+ (Arch Linux, Hyprland, [Folio](https://github.com/omacom/folio), and Omarchy Shell).

## Architecture

The project uses a strict daemon/UI split over Session D-Bus (`org.gdrive.Daemon`) in a unified Cargo + CMake workspace:

| Path | Role |
| :--- | :--- |
| `crates/gdrive-ipc` | Shared `zbus` D-Bus contracts (`org.gdrive.Daemon1`, `org.gdrive.Account1`, `org.gdrive.FileStatus1`) and Qt6-friendly DTOs |
| `crates/gdrive-core` | OAuth2 PKCE + `oo7` Secret Service storage, Drive API v3 client (range streaming & 8 MiB resumable uploads), SQLite WAL + FTS5 metadata store, incremental `changes.list` poller, and `TransferWorker` |
| `crates/gdrive-fuse` | Async read-write FUSE3 (`rfuse3`) virtual filesystem with 4 MiB sparse block cache, sequential read-ahead, write-back materialization, atomic-save `file_id` preservation, and LRU cache janitor |
| `crates/gdrive-daemon` | Headless `systemd --user` daemon hosting FUSE3 mounts, background sync/transfer workers, and Session D-Bus services with `<1.5s` `SIGTERM` shutdown |
| `crates/gdrive-cli` | CLI control tool (`login`, `status`, `accounts`, `pause`, `resume`, `search`, `pin`, `unpin`, `purge-cache`, `open`, `unmount-all`) and Folio v1 plugin helper |
| `ui/gdrive-ui` | Qt6/Qt Quick companion desktop application with live Omarchy theming |
| `plugins/folio-gdrive` | Out-of-process Folio v1 (`folio: 1`) plugin bundle |
| `data/` | `systemd --user`, D-Bus activation, XDG MIME stub definitions, `.desktop` entries, `sysctl`, and Hyprland rules |
| `docs/` | [Architectural Design & Specification](./docs/specs/Native%20Google%20Drive%20Client%20for%20Omarchy%204.6%20%26%20Folio%20%28Rust%20%2B%20Qt6%29%20%E2%80%94%20Architectural%20Design%20%26%20Specification.md), [Implementation Progress](./docs/progress.md), and interactive UI mockup |

## Status

See [docs/progress.md](./docs/progress.md) for the full roadmap and checklist.

- **Phase 0 (Completed):** Cargo + CMake workspace, D-Bus IPC contracts, SQLite WAL + FTS5 schema, offline `wiremock` harness, minimal Qt6/QML shell, system payloads.
- **Phase 1 (Completed):** OAuth2 PKCE + `oo7` Secret Service, Drive API v3 client & poller, POSIX bridging & `.gdoc`/`.gsheet`/`.gslides` stubs, read-only `rfuse3` stream + 4 MiB sparse cache.
- **Phase 2 (Completed):** Read-write write-back FUSE3, atomic-save `file_id` preservation, open-unlinked handle safety, 2s debounced 8 MiB resumable uploads, recursive offline pinning & auto-hydration, paginated LRU cache janitor & `PurgeCleanCache`, remote revision conflict detection, `FileStatus1` / `Account1` D-Bus services, and `<1.5s` `SIGTERM` shutdown.
- **Phase 3 (Completed):** Three-way bidirectional Mirror reconciler (`proptest`), `notify`/inotify move correlation & echo suppression, `.gdriveignore`, selective sync tree, hybrid 1-to-1 folder mappings & dynamic Folio user manifest, XDG Trash helper, persisted settings, live token-bucket bandwidth throttling wired into `TransferWorker`, continuous mirror-watcher loop, and optional `org.freedesktop.UDisks2` listener.
- **Phase 4 (Completed):** Folio v1 `gdrive-cli folio` actions (including `mirror-locally`), Folio-styled 6-tab Qt6 `gdrive-ui` (`JetBrainsMono Nerd Font`, Omarchy `colors.toml` live theming, regular Drive file browser with double-click open, interactive Selective Sync/Hybrid mappings, Backup/USB tab, full Settings toggles, Conflicts resolver, keyboard shortcuts `1–6`/`/`/`P`/`?`/`Esc`), and validated Omarchy Shell Quickshell bar widget (`gdrive.status`).
- **Phase 5 (Completed):** Arch Linux split `PKGBUILD` (`gdrive-omarchy-daemon`, `gdrive-omarchy-ui`, `gdrive-omarchy-folio`) for `x86_64`/`aarch64`, root `LICENSE`, `packaging/.omarchy/package.json` (`upstream.watch`), `scripts/verify-release.sh`, streaming per-page SQLite bootstrap with resumable `bootstrap_user_page_token` and deferred parent attachment, and `.gdoc`/`.gsheet`/`.gslides` MIME stub browser-open fix.

## Installing (`v0.1.0` Arch / Omarchy Packages)

Download the split `.pkg.tar.zst` packages from the [v0.1.0 release](https://github.com/mindslost/linux-google-drive-client/releases/tag/v0.1.0) (or build them locally in `packaging/` with `makepkg`):

```bash
sudo pacman -U \
  gdrive-omarchy-daemon-0.1.0-1-x86_64.pkg.tar.zst \
  gdrive-omarchy-ui-0.1.0-1-x86_64.pkg.tar.zst \
  gdrive-omarchy-folio-0.1.0-1-x86_64.pkg.tar.zst

systemctl --user enable --now gdrive-daemon.service
```

## Building & Testing

### Prerequisites

- Rust toolchain (`cargo` / `rustc`)
- CMake, Ninja, Qt6 (`qt6-base`, `qt6-declarative`, `qt6-svg`, `qt6-wayland`)
- `fuse3` (for live mounts) and a Freedesktop Secret Service keyring (optional; falls back to in-memory store when unavailable)

### Rust Workspace

```bash
cargo build --workspace
cargo test --workspace
```

### Qt6 Companion App

```bash
cmake -B build -G Ninja
cmake --build build
cmake --build build --target gdrive-ui_qmllint
ctest --test-dir build --output-on-failure
```

## OAuth2 Configuration (BYOC)

To connect a live Google account during development, create `~/.config/gdrive-omarchy/oauth.toml` with a Google Cloud Console **Desktop App** OAuth client:

```toml
mode = "byoc"
byoc_client_id = "YOUR_CLIENT_ID.apps.googleusercontent.com"
byoc_client_secret = "YOUR_CLIENT_SECRET"
```

Then start the daemon and sign in:

```bash
cargo run -p gdrive-daemon
cargo run -p gdrive-cli -- login
cargo run -p gdrive-cli -- status
```

## License

MIT
