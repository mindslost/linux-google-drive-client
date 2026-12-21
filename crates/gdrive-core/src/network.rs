use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

/// Live-updatable token-bucket rate limiter (0 kbps = unlimited).
/// Shared between upload and download workers so `SetBandwidthLimits` takes effect immediately.
#[derive(Clone)]
pub struct TokenBucketLimiter {
    bytes_per_sec: Arc<AtomicU64>,
    state: Arc<Mutex<BucketState>>,
}

struct BucketState {
    available: f64,
    last_refill: Instant,
}

impl Default for TokenBucketLimiter {
    fn default() -> Self {
        Self::new(0)
    }
}

impl TokenBucketLimiter {
    pub fn new(kbps: u64) -> Self {
        let bps = kbps.saturating_mul(1024);
        Self {
            bytes_per_sec: Arc::new(AtomicU64::new(bps)),
            state: Arc::new(Mutex::new(BucketState {
                available: bps as f64,
                last_refill: Instant::now(),
            })),
        }
    }

    pub fn set_limit_kbps(&self, kbps: u64) {
        self.bytes_per_sec
            .store(kbps.saturating_mul(1024), Ordering::Relaxed);
    }

    pub fn limit_kbps(&self) -> u64 {
        self.bytes_per_sec.load(Ordering::Relaxed) / 1024
    }

    /// Consumes `bytes` from the bucket, sleeping if needed when a limit is active.
    pub async fn consume(&self, bytes: u64) {
        let bps = self.bytes_per_sec.load(Ordering::Relaxed);
        if bps == 0 || bytes == 0 {
            return;
        }
        let sleep_dur = {
            let mut st = self.state.lock().await;
            let now = Instant::now();
            let elapsed = now.saturating_duration_since(st.last_refill).as_secs_f64();
            st.last_refill = now;
            let cap = bps as f64;
            st.available = (st.available + elapsed * cap).min(cap);
            st.available -= bytes as f64;
            if st.available < 0.0 {
                let deficit = -st.available;
                Duration::from_secs_f64((deficit / cap).min(5.0))
            } else {
                Duration::ZERO
            }
        };
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur).await;
        }
    }
}

/// Resolves an optional proxy URL from `AppSettingsDto::proxy_mode` and standard env vars.
pub fn resolve_proxy_url(proxy_mode: &str) -> Option<String> {
    match proxy_mode.trim() {
        "none" | "direct" => None,
        "auto" | "" => std::env::var("HTTPS_PROXY")
            .or_else(|_| std::env::var("https_proxy"))
            .or_else(|_| std::env::var("ALL_PROXY"))
            .or_else(|_| std::env::var("all_proxy"))
            .ok()
            .filter(|v| !v.trim().is_empty()),
        custom if custom.starts_with("http://")
            || custom.starts_with("https://")
            || custom.starts_with("socks5://") =>
        {
            Some(custom.to_string())
        }
        _ => None,
    }
}

/// Queries `org.freedesktop.NetworkManager` over system D-Bus to detect offline state.
/// Defaults to `true` (online) when NetworkManager is unavailable (containers, headless tests).
pub async fn is_network_online() -> bool {
    let Ok(conn) = zbus::Connection::system().await else {
        return true;
    };
    let Ok(reply) = conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            "/org/freedesktop/NetworkManager",
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &("org.freedesktop.NetworkManager", "State"),
        )
        .await
    else {
        return true;
    };
    // NMState: 50=CONNECTED_LOCAL, 60=CONNECTED_SITE, 70=CONNECTED_GLOBAL.
    // Consider >= 50 connected; lower values (10=ASLEEP, 20=DISCONNECTED) offline.
    reply
        .body()
        .deserialize::<zbus::zvariant::OwnedValue>()
        .ok()
        .and_then(|v| u32::try_from(v).ok())
        .map(|state| state >= 50)
        .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn token_bucket_unlimited_is_instant_and_updates_live() {
        let limiter = TokenBucketLimiter::new(0);
        let start = Instant::now();
        limiter.consume(1_000_000).await;
        assert!(start.elapsed() < Duration::from_millis(50));

        limiter.set_limit_kbps(512);
        assert_eq!(limiter.limit_kbps(), 512);
    }

    #[test]
    fn proxy_resolution_respects_mode() {
        assert_eq!(resolve_proxy_url("none"), None);
        assert_eq!(resolve_proxy_url("direct"), None);
        assert_eq!(
            resolve_proxy_url("http://127.0.0.1:8080"),
            Some("http://127.0.0.1:8080".into())
        );
        assert_eq!(resolve_proxy_url("invalid-url"), None);
    }
}
