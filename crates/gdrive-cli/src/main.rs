use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use gdrive_ipc::dbus::{Account1Proxy, Daemon1Proxy, FileStatus1Proxy};
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Parser)]
#[command(
    name = "gdrive-cli",
    about = "CLI, stub opener & Folio v1 plugin helper for Google Drive on Omarchy 4.6"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Print daemon and account sync status
    Status,
    /// Authenticate a Google account via OAuth2 PKCE in the default browser
    Login {
        /// Optional BYOC Google Cloud Desktop Client ID override
        #[arg(long)]
        client_id: Option<String>,
    },
    /// List connected Google accounts
    Accounts {
        #[arg(long)]
        json: bool,
    },
    /// Pause all background sync activity
    Pause,
    /// Resume background sync activity
    Resume,
    /// Pin a file or folder recursively for offline availability
    Pin {
        path: PathBuf,
    },
    /// Remove offline pin from a file or folder
    Unpin {
        path: PathBuf,
    },
    /// Purge all clean, unpinned cached blobs for all (or one) accounts
    PurgeCache {
        #[arg(long)]
        account_id: Option<String>,
    },
    /// Instant local FTS5 search across indexed Drive metadata
    Search {
        query: String,
        #[arg(long, default_value = "all")]
        filter: String,
        #[arg(long, default_value_t = 25)]
        limit: u32,
    },
    /// Open a .gdoc/.gsheet/.gslides/.gdraw/.gform stub in Google Chrome / default browser
    Open {
        /// Path to the stub file
        file: PathBuf,
        /// Print URL without launching xdg-open
        #[arg(long)]
        dry_run: bool,
    },
    /// Unmount all active FUSE3 Google Drive mounts
    UnmountAll {
        #[arg(long)]
        lazy: bool,
    },
    /// Folio v1 plugin JSON helpers
    Folio {
        #[command(subcommand)]
        sub: FolioCommands,
    },
}

#[derive(Debug, Subcommand)]
enum FolioCommands {
    /// Emit Folio poll JSON (items, places, actions)
    Poll,
    /// Emit Folio details column JSON for a file path
    Details { path: PathBuf },
    /// Execute a Folio context-menu action
    Action { id: String, paths: Vec<PathBuf> },
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct WorkspaceStub {
    pub doc_id: String,
    #[serde(default)]
    pub email: String,
    #[serde(default)]
    pub resource_key: String,
    pub url: String,
}

pub fn parse_workspace_stub(raw: &str) -> Result<WorkspaceStub> {
    let stub: WorkspaceStub = serde_json::from_str(raw)?;
    anyhow::ensure!(
        stub.url.starts_with("https://"),
        "refusing to open non-HTTPS Google Workspace URL"
    );
    Ok(stub)
}

async fn connect_daemon() -> Result<Daemon1Proxy<'static>> {
    let conn = zbus::Connection::session()
        .await
        .context("connect to Session D-Bus")?;
    let proxy = Daemon1Proxy::new(&conn)
        .await
        .context("create org.gdrive.Daemon1 proxy")?;
    Ok(proxy)
}

async fn connect_file_status() -> Result<FileStatus1Proxy<'static>> {
    let conn = zbus::Connection::session()
        .await
        .context("connect to Session D-Bus")?;
    let proxy = FileStatus1Proxy::new(&conn)
        .await
        .context("create org.gdrive.FileStatus1 proxy")?;
    Ok(proxy)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Status => {
            let daemon = connect_daemon().await?;
            let paused = daemon.get_global_paused().await?;
            let accounts = daemon.list_accounts().await?;
            println!(
                "gdrive-daemon: {} ({} account(s))",
                if paused { "paused" } else { "active" },
                accounts.len()
            );
            for acc in accounts {
                println!(
                    "  {} [{}] mount={} cache={}B",
                    acc.email, acc.status, acc.mount_path, acc.cache_used_bytes
                );
            }
        }
        Commands::Login { client_id } => {
            let daemon = connect_daemon().await?;
            let email = daemon
                .start_oauth_login(client_id.as_deref().unwrap_or(""))
                .await?;
            println!("Signed in and mounted: {email}");
        }
        Commands::Accounts { json: as_json } => {
            let daemon = connect_daemon().await?;
            let accounts = daemon.list_accounts().await?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&accounts)?);
            } else {
                for acc in accounts {
                    println!("{}\t{}\t{}", acc.account_id, acc.email, acc.mount_path);
                }
            }
        }
        Commands::Pause => {
            connect_daemon().await?.set_global_paused(true).await?;
            println!("Sync paused");
        }
        Commands::Resume => {
            connect_daemon().await?.set_global_paused(false).await?;
            println!("Sync resumed");
        }
        Commands::Pin { path } => {
            let abs = std::fs::canonicalize(&path).unwrap_or(path);
            connect_file_status()
                .await?
                .set_offline_pin(&abs.display().to_string(), true)
                .await?;
            println!("Pinned offline: {}", abs.display());
        }
        Commands::Unpin { path } => {
            let abs = std::fs::canonicalize(&path).unwrap_or(path);
            connect_file_status()
                .await?
                .set_offline_pin(&abs.display().to_string(), false)
                .await?;
            println!("Unpinned offline: {}", abs.display());
        }
        Commands::PurgeCache { account_id } => {
            let conn = zbus::Connection::session()
                .await
                .context("connect to Session D-Bus")?;
            let daemon = Daemon1Proxy::new(&conn).await?;
            let accounts = daemon.list_accounts().await?;
            let mut total_freed = 0u64;
            for acc in accounts {
                if account_id.as_deref().is_some_and(|id| id != acc.account_id) {
                    continue;
                }
                let obj_path = gdrive_ipc::account_object_path(&acc.account_id);
                let proxy = Account1Proxy::builder(&conn)
                    .path(obj_path.as_str())?
                    .build()
                    .await?;
                let freed = proxy.purge_clean_cache().await?;
                total_freed = total_freed.saturating_add(freed);
                println!("{}: freed {} bytes", acc.email, freed);
            }
            println!("Total clean cache freed: {total_freed} bytes");
        }
        Commands::Search {
            query,
            filter,
            limit,
        } => {
            let hits = connect_daemon()
                .await?
                .search_items("", &query, &filter, limit)
                .await?;
            for hit in hits {
                println!("{}\t[{}]\t{}", hit.posix_name, hit.sync_state, hit.mime_type);
            }
        }
        Commands::Open { file, dry_run } => {
            let contents = std::fs::read_to_string(&file)
                .with_context(|| format!("read stub file {}", file.display()))?;
            let stub = parse_workspace_stub(&contents)?;
            if dry_run {
                println!("{}", stub.url);
            } else {
                Command::new("xdg-open")
                    .arg(&stub.url)
                    .spawn()
                    .context("launch xdg-open")?;
            }
        }
        Commands::UnmountAll { lazy } => {
            // Only contact the daemon if it already owns the bus name; never D-Bus-activate
            // gdrive-daemon.service during systemd ExecStopPost or manual unmount.
            if let Ok(conn) = zbus::Connection::session().await {
                let has_owner = match (
                    zbus::fdo::DBusProxy::new(&conn).await,
                    gdrive_ipc::DBUS_BUS_NAME.try_into(),
                ) {
                    (Ok(dbus), Ok(name)) => dbus.name_has_owner(name).await.unwrap_or(false),
                    _ => false,
                };
                if has_owner {
                    if let Ok(daemon) = Daemon1Proxy::new(&conn).await {
                        if daemon.unmount_all(lazy).await.is_ok() {
                            return Ok(());
                        }
                    }
                }
            }
            // Fallback for systemd ExecStopPost when daemon already exited
            if let Some(home) = dirs::home_dir() {
                let root = home.join("GoogleDrive");
                if let Ok(entries) = std::fs::read_dir(&root) {
                    let flag = if lazy { "-uz" } else { "-u" };
                    for entry in entries.flatten() {
                        let _ = Command::new("fusermount3")
                            .arg(flag)
                            .arg(entry.path())
                            .status();
                    }
                }
            }
        }
        Commands::Folio { sub } => handle_folio(sub).await,
    }
    Ok(())
}

async fn handle_folio(sub: FolioCommands) {
    match sub {
        FolioCommands::Poll => {
            let Ok(daemon) = connect_daemon().await else {
                println!("{{\"items\":[],\"actions\":[]}}");
                return;
            };
            let Ok(roots) = daemon.get_sidebar_roots().await else {
                println!("{{\"items\":[],\"actions\":[]}}");
                return;
            };
            let items: Vec<_> = roots
                .iter()
                .map(|r| {
                    json!({
                        "id": r.id,
                        "name": r.label,
                        "icon": r.icon,
                        "subtitle": r.subtitle,
                        "open": { "path": r.local_path }
                    })
                })
                .collect();
            let places: Vec<_> = roots
                .iter()
                .map(|r| {
                    let mut obj = json!({
                        "path": r.local_path,
                        "icon": r.icon,
                    });
                    if !r.status.is_empty() {
                        obj["status"] = json!(r.status);
                        obj["tone"] = json!(r.tone);
                    }
                    obj
                })
                .collect();
            let payload = json!({
                "items": items,
                "places": places,
                "actions": ["share-link", "open-web", "pin-toggle", "mirror-locally", "force-sync"]
            });
            println!("{payload}");
        }
        FolioCommands::Details { path } => {
            let Ok(fs_proxy) = connect_file_status().await else {
                println!("[]");
                return;
            };
            let p = path.display().to_string();
            let Ok(statuses) = fs_proxy.get_paths_status(vec![p]).await else {
                println!("[]");
                return;
            };
            if let Some(st) = statuses.into_iter().next().filter(|s| s.managed) {
                let mut rows = vec![vec!["Google Drive", st.sync_state.as_str()]];
                if st.is_pinned_offline {
                    rows.push(vec!["Offline", st.pin_mode.as_str()]);
                }
                println!("{}", json!(rows));
            } else {
                println!("[]");
            }
        }
        FolioCommands::Action { id, paths } => {
            let Ok(fs_proxy) = connect_file_status().await else {
                println!("{{\"error\":\"Google Drive daemon is not running.\"}}");
                return;
            };
            let first = paths
                .first()
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            match id.as_str() {
                "share-link" => match fs_proxy.get_share_link(&first).await {
                    Ok(link) if !link.is_empty() => {
                        println!("{}", json!({ "copy": link, "notice": "Google Drive link copied." }));
                    }
                    _ => println!("{{\"error\":\"Couldn't retrieve Google Drive link.\"}}"),
                },
                "open-web" => match fs_proxy.get_web_link(&first).await {
                    Ok(url) if url.starts_with("https://") => {
                        let _ = Command::new("xdg-open").arg(&url).spawn();
                        println!("{{\"notice\":\"Opened in Google Drive.\"}}");
                    }
                    _ => println!("{{\"error\":\"Couldn't resolve Google Drive URL.\"}}"),
                },
                "pin-toggle" => {
                    if paths.is_empty() {
                        println!("{{}}");
                        return;
                    }
                    let statuses = fs_proxy
                        .get_paths_status(vec![first.clone()])
                        .await
                        .unwrap_or_default();
                    let currently_pinned = statuses
                        .first()
                        .map(|s| s.is_pinned_offline)
                        .unwrap_or(false);
                    let next_pinned = !currently_pinned;
                    let mut ok = true;
                    for p in paths {
                        if fs_proxy
                            .set_offline_pin(&p.display().to_string(), next_pinned)
                            .await
                            .is_err()
                        {
                            ok = false;
                        }
                    }
                    if ok {
                        let msg = if next_pinned {
                            "Marked available offline."
                        } else {
                            "Removed offline pin."
                        };
                        println!("{}", json!({ "notice": msg }));
                    } else {
                        println!("{{\"error\":\"Couldn't update offline pin state.\"}}");
                    }
                }
                "force-sync" => {
                    let mut failed = false;
                    for p in paths {
                        if fs_proxy.force_sync_path(&p.display().to_string()).await.is_err() {
                            failed = true;
                        }
                    }
                    if failed {
                        println!("{{\"error\":\"Couldn't trigger sync for one or more paths.\"}}");
                    } else {
                        println!("{{\"notice\":\"Sync triggered.\"}}");
                    }
                }
                "mirror-locally" => {
                    if first.is_empty() {
                        println!("{{\"error\":\"No folder selected.\"}}");
                    } else {
                        // Launch companion UI focused on Sync view for picking the local mirror root.
                        match Command::new("gdrive-ui")
                            .args(["--view", "sync", "--mirror-path", &first])
                            .spawn()
                        {
                            Ok(_) => println!("{{\"notice\":\"Opened Google Drive mirror setup.\"}}"),
                            Err(err) => println!(
                                "{}",
                                json!({ "error": format!("Couldn't launch gdrive-ui: {err}") })
                            ),
                        }
                    }
                }
                _ => println!("{{}}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_workspace_stub_json() {
        let json = r#"{
            "doc_id": "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms",
            "email": "user@example.com",
            "resource_key": "",
            "url": "https://docs.google.com/document/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit"
        }"#;
        let stub = parse_workspace_stub(json).expect("valid stub");
        assert_eq!(stub.doc_id, "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms");
        assert!(stub.url.starts_with("https://docs.google.com/"));
    }

    #[test]
    fn rejects_non_https_stub_url() {
        let json = r#"{"doc_id":"x","url":"javascript:alert(1)"}"#;
        assert!(parse_workspace_stub(json).is_err());
    }
}
