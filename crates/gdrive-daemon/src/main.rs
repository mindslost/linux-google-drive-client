mod dbus_service;
mod state;

use std::sync::Arc;

use anyhow::Result;
use gdrive_core::auth::OAuthConfig;
use gdrive_core::secrets::{MemorySecretStore, Oo7SecretStore, SecretStore};
use gdrive_ipc::{DBUS_BUS_NAME, DBUS_ROOT_PATH};
use tracing::{info, warn};

use crate::dbus_service::{DaemonService, FileStatusService};
use crate::state::DaemonState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gdrive_daemon=info,gdrive_core=info,gdrive_fuse=info".into()),
        )
        .init();

    let oauth_cfg_path = OAuthConfig::default_path();
    let oauth_config = OAuthConfig::load_from(&oauth_cfg_path).unwrap_or_default();

    let secrets: Arc<dyn SecretStore> = match Oo7SecretStore::connect().await {
        Ok(store) => {
            info!("connected to Freedesktop Secret Service via oo7");
            Arc::new(store)
        }
        Err(err) => {
            warn!(
                error = %err,
                "Secret Service unavailable; falling back to ephemeral in-memory secret store"
            );
            Arc::new(MemorySecretStore::new())
        }
    };

    let state = Arc::new(DaemonState::new(secrets, oauth_config)?);

    let connection = zbus::connection::Builder::session()?
        .name(DBUS_BUS_NAME)?
        .serve_at(DBUS_ROOT_PATH, DaemonService::new(state.clone()))?
        .serve_at(DBUS_ROOT_PATH, FileStatusService::new(state.clone()))?
        .build()
        .await?;

    info!(bus = DBUS_BUS_NAME, path = DBUS_ROOT_PATH, "Session D-Bus service active");
    state.set_dbus_connection(connection.clone()).await;

    if let Err(err) = state.load_existing_accounts().await {
        warn!(error = %err, "error loading stored accounts on startup");
    }

    let _udisks_task = state.spawn_udisks2_monitor();

    wait_for_shutdown_signal().await;
    let shutdown_start = std::time::Instant::now();
    info!("shutdown signal received; cancelling transfers, unmounting FUSE3, and checkpointing SQLite WAL");
    state.graceful_shutdown(false).await;
    info!(
        elapsed_ms = shutdown_start.elapsed().as_millis() as u64,
        "gdrive-daemon shutdown complete"
    );
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
        let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => {},
            _ = sigint.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
