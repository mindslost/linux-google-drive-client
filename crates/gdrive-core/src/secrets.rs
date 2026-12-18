use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::RwLock;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const SECRET_SCHEMA: &str = "org.gdrive.AccountToken";

#[derive(Debug, Error)]
pub enum SecretError {
    #[error("secret service error: {0}")]
    Keyring(String),
    #[error("token serialization error: {0}")]
    Serde(#[from] serde_json::Error),
}

/// OAuth2 token payload stored exclusively in Freedesktop Secret Service (`oo7`).
/// Custom `Debug` implementation guarantees tokens are never printed to logs.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTokens {
    pub account_id: String,
    pub email: String,
    #[serde(default)]
    pub display_name: String,
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at_unix: i64,
    #[serde(default = "default_token_type")]
    pub token_type: String,
}

fn default_token_type() -> String {
    "Bearer".to_string()
}

impl StoredTokens {
    pub fn is_expired(&self, now_unix: i64, skew_secs: i64) -> bool {
        self.expires_at_unix <= now_unix + skew_secs
    }
}

impl fmt::Debug for StoredTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredTokens")
            .field("account_id", &self.account_id)
            .field("email", &self.email)
            .field("display_name", &self.display_name)
            .field("access_token", &"[REDACTED]")
            .field("refresh_token", &"[REDACTED]")
            .field("expires_at_unix", &self.expires_at_unix)
            .field("token_type", &self.token_type)
            .finish()
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Abstraction over secret storage (Freedesktop Secret Service in production,
/// in-memory store in offline CI tests).
pub trait SecretStore: Send + Sync {
    fn store_tokens<'a>(&'a self, tokens: &'a StoredTokens) -> BoxFuture<'a, Result<(), SecretError>>;
    fn load_tokens<'a>(&'a self, account_id: &'a str) -> BoxFuture<'a, Result<Option<StoredTokens>, SecretError>>;
    fn delete_tokens<'a>(&'a self, account_id: &'a str) -> BoxFuture<'a, Result<(), SecretError>>;
    fn list_account_ids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, SecretError>>;
}

/// Freedesktop Secret Service (GNOME Keyring / KWallet) backend powered by `oo7`.
pub struct Oo7SecretStore {
    keyring: oo7::Keyring,
}

impl Oo7SecretStore {
    pub async fn connect() -> Result<Self, SecretError> {
        let keyring = oo7::Keyring::new()
            .await
            .map_err(|e| SecretError::Keyring(e.to_string()))?;
        if keyring
            .is_locked()
            .await
            .map_err(|e| SecretError::Keyring(e.to_string()))?
        {
            keyring
                .unlock()
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
        }
        Ok(Self { keyring })
    }
}

impl SecretStore for Oo7SecretStore {
    fn store_tokens<'a>(&'a self, tokens: &'a StoredTokens) -> BoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            let payload = serde_json::to_vec(tokens)?;
            let label = format!("Google Drive ({})", tokens.email);
            let attrs = HashMap::from([
                ("xdg:schema", SECRET_SCHEMA),
                ("account_id", tokens.account_id.as_str()),
                ("email", tokens.email.as_str()),
            ]);
            self.keyring
                .create_item(&label, &attrs, payload, true)
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
            Ok(())
        })
    }

    fn load_tokens<'a>(
        &'a self,
        account_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredTokens>, SecretError>> {
        Box::pin(async move {
            let attrs = HashMap::from([
                ("xdg:schema", SECRET_SCHEMA),
                ("account_id", account_id),
            ]);
            let items = self
                .keyring
                .search_items(&attrs)
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
            let Some(item) = items.into_iter().next() else {
                return Ok(None);
            };
            let secret = item
                .secret()
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
            let parsed: StoredTokens = serde_json::from_slice(secret.as_bytes())?;
            Ok(Some(parsed))
        })
    }

    fn delete_tokens<'a>(&'a self, account_id: &'a str) -> BoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            let attrs = HashMap::from([
                ("xdg:schema", SECRET_SCHEMA),
                ("account_id", account_id),
            ]);
            self.keyring
                .delete(&attrs)
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
            Ok(())
        })
    }

    fn list_account_ids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, SecretError>> {
        Box::pin(async move {
            let attrs = HashMap::from([("xdg:schema", SECRET_SCHEMA)]);
            let items = self
                .keyring
                .search_items(&attrs)
                .await
                .map_err(|e| SecretError::Keyring(e.to_string()))?;
            let mut ids = Vec::with_capacity(items.len());
            for item in items {
                let item_attrs = item
                    .attributes()
                    .await
                    .map_err(|e| SecretError::Keyring(e.to_string()))?;
                if let Some(id) = item_attrs.get("account_id") {
                    ids.push(id.clone());
                }
            }
            ids.sort();
            ids.dedup();
            Ok(ids)
        })
    }
}

/// In-memory secret store for deterministic unit & integration testing.
#[derive(Default)]
pub struct MemorySecretStore {
    inner: RwLock<HashMap<String, StoredTokens>>,
}

impl MemorySecretStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SecretStore for MemorySecretStore {
    fn store_tokens<'a>(&'a self, tokens: &'a StoredTokens) -> BoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            let mut guard = self.inner.write().expect("secret lock");
            guard.insert(tokens.account_id.clone(), tokens.clone());
            Ok(())
        })
    }

    fn load_tokens<'a>(
        &'a self,
        account_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredTokens>, SecretError>> {
        Box::pin(async move {
            let guard = self.inner.read().expect("secret lock");
            Ok(guard.get(account_id).cloned())
        })
    }

    fn delete_tokens<'a>(&'a self, account_id: &'a str) -> BoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            let mut guard = self.inner.write().expect("secret lock");
            guard.remove(account_id);
            Ok(())
        })
    }

    fn list_account_ids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, SecretError>> {
        Box::pin(async move {
            let guard = self.inner.read().expect("secret lock");
            let mut ids: Vec<String> = guard.keys().cloned().collect();
            ids.sort();
            Ok(ids)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn debug_redacts_tokens_and_memory_store_roundtrips() {
        let tokens = StoredTokens {
            account_id: "sub-123".into(),
            email: "alex@example.com".into(),
            display_name: "Alex Chen".into(),
            access_token: "ya29.super-secret-access".into(),
            refresh_token: "1//super-secret-refresh".into(),
            expires_at_unix: 1_900_000_000,
            token_type: "Bearer".into(),
        };

        let debug_str = format!("{tokens:?}");
        assert!(!debug_str.contains("ya29.super-secret-access"));
        assert!(!debug_str.contains("1//super-secret-refresh"));
        assert!(debug_str.contains("[REDACTED]"));

        let store = MemorySecretStore::new();
        store.store_tokens(&tokens).await.expect("store");
        assert_eq!(store.list_account_ids().await.expect("list"), vec!["sub-123"]);
        assert_eq!(store.load_tokens("sub-123").await.expect("load"), Some(tokens));
        store.delete_tokens("sub-123").await.expect("delete");
        assert_eq!(store.load_tokens("sub-123").await.expect("load after delete"), None);
    }
}
