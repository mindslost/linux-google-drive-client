use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

use crate::paths;
use crate::secrets::{SecretError, StoredTokens};

pub const GOOGLE_AUTH_ENDPOINT: &str = "https://accounts.google.com/o/oauth2/v2/auth";
pub const GOOGLE_TOKEN_ENDPOINT: &str = "https://oauth2.googleapis.com/token";
pub const GOOGLE_USERINFO_ENDPOINT: &str = "https://openidconnect.googleapis.com/v1/userinfo";
pub const DRIVE_OAUTH_SCOPES: &str =
    "https://www.googleapis.com/auth/drive openid email profile";

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("OAuth client ID is not configured; set BYOC credentials in ~/.config/gdrive-omarchy/oauth.toml")]
    MissingClientId,
    #[error("OAuth callback timed out after {0}s")]
    CallbackTimeout(u64),
    #[error("OAuth callback state mismatch (CSRF protection)")]
    StateMismatch,
    #[error("OAuth provider returned error: {0}")]
    ProviderError(String),
    #[error("malformed OAuth callback HTTP request")]
    MalformedCallback,
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("TOML config error: {0}")]
    Toml(String),
    #[error("secret storage error: {0}")]
    Secret(#[from] SecretError),
    #[error("account {0} has no stored credentials")]
    AccountNotAuthenticated(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OAuthProfileMode {
    Managed,
    Byoc,
}

impl Default for OAuthProfileMode {
    fn default() -> Self {
        Self::Byoc
    }
}

/// Persisted at `~/.config/gdrive-omarchy/oauth.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OAuthConfig {
    #[serde(default)]
    pub mode: OAuthProfileMode,
    #[serde(default)]
    pub byoc_client_id: String,
    #[serde(default)]
    pub byoc_client_secret: String,
    #[serde(default)]
    pub managed_client_id: String,
    #[serde(default)]
    pub managed_client_secret: String,
}

impl OAuthConfig {
    pub fn default_path() -> PathBuf {
        paths::config_dir().join("oauth.toml")
    }

    pub fn load_from(path: &Path) -> Result<Self, AuthError> {
        if !path.exists() {
            let mut cfg = Self::default();
            if let Ok(id) = std::env::var("GDRIVE_CLIENT_ID") {
                cfg.byoc_client_id = id;
                cfg.mode = OAuthProfileMode::Byoc;
            }
            if let Ok(secret) = std::env::var("GDRIVE_CLIENT_SECRET") {
                cfg.byoc_client_secret = secret;
            }
            return Ok(cfg);
        }
        let raw = std::fs::read_to_string(path)?;
        toml::from_str(&raw).map_err(|e| AuthError::Toml(e.to_string()))
    }

    pub fn save_to(&self, path: &Path) -> Result<(), AuthError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let raw = toml::to_string_pretty(self).map_err(|e| AuthError::Toml(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(path)?;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            file.write_all(raw.as_bytes())?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(path, raw)?;
        }
        Ok(())
    }

    pub fn active_credentials(&self, override_client_id: Option<&str>) -> Result<(String, Option<String>), AuthError> {
        if let Some(id) = override_client_id.filter(|s| !s.trim().is_empty()) {
            let secret = (!self.byoc_client_secret.is_empty()).then(|| self.byoc_client_secret.clone());
            return Ok((id.trim().to_string(), secret));
        }

        let (id, secret) = match self.mode {
            OAuthProfileMode::Byoc => (&self.byoc_client_id, &self.byoc_client_secret),
            OAuthProfileMode::Managed => {
                if !self.managed_client_id.is_empty() {
                    (&self.managed_client_id, &self.managed_client_secret)
                } else {
                    (&self.byoc_client_id, &self.byoc_client_secret)
                }
            }
        };

        if id.trim().is_empty() {
            return Err(AuthError::MissingClientId);
        }

        let opt_secret = (!secret.trim().is_empty()).then(|| secret.trim().to_string());
        Ok((id.trim().to_string(), opt_secret))
    }
}

/// Cryptographic PKCE verifier + S256 challenge + CSRF state.
#[derive(Clone)]
pub struct PkceSession {
    pub code_verifier: String,
    pub code_challenge: String,
    pub state: String,
}

impl PkceSession {
    pub fn generate() -> Self {
        let mut verifier_bytes = [0u8; 48];
        let mut state_bytes = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut verifier_bytes);
        rand::thread_rng().fill_bytes(&mut state_bytes);

        let code_verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
        let challenge_hash = Sha256::digest(code_verifier.as_bytes());
        let code_challenge = URL_SAFE_NO_PAD.encode(challenge_hash);
        let state = URL_SAFE_NO_PAD.encode(state_bytes);

        Self {
            code_verifier,
            code_challenge,
            state,
        }
    }
}

/// Ephemeral loopback listener on `127.0.0.1:<random_port>/oauth/callback`.
pub struct LoopbackOAuthListener {
    listener: TcpListener,
    redirect_uri: String,
}

impl LoopbackOAuthListener {
    pub async fn bind() -> Result<Self, AuthError> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let redirect_uri = format!("http://127.0.0.1:{port}/oauth/callback");
        Ok(Self {
            listener,
            redirect_uri,
        })
    }

    pub fn redirect_uri(&self) -> &str {
        &self.redirect_uri
    }

    /// Waits for a valid `/oauth/callback` request, ignoring speculative browser preconnects
    /// and unrelated paths like `/favicon.ico` until `timeout` expires.
    pub async fn wait_for_code(
        self,
        expected_state: &str,
        timeout: Duration,
    ) -> Result<String, AuthError> {
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(AuthError::CallbackTimeout(timeout.as_secs()));
            }

            let accept_res = tokio::time::timeout(remaining, self.listener.accept())
                .await
                .map_err(|_| AuthError::CallbackTimeout(timeout.as_secs()))?;
            let (mut stream, _) = accept_res?;

            let read_remaining = deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .min(Duration::from_secs(2));
            let mut buf = vec![0u8; 8192];
            let n = match tokio::time::timeout(read_remaining, stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => n,
                _ => continue,
            };

            let request_text = String::from_utf8_lossy(&buf[..n]);
            let Some(target) = request_text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
            else {
                continue;
            };

            let Ok(parsed) = Url::parse(&format!("http://127.0.0.1{target}")) else {
                continue;
            };

            if parsed.path() != "/oauth/callback" {
                let _ = write_http_response(&mut stream, 404, "Not Found", "Invalid OAuth callback path.").await;
                continue;
            }

            let mut code = None;
            let mut state = None;
            let mut error = None;
            for (k, v) in parsed.query_pairs() {
                match k.as_ref() {
                    "code" => code = Some(v.into_owned()),
                    "state" => state = Some(v.into_owned()),
                    "error" => error = Some(v.into_owned()),
                    _ => {}
                }
            }

            if let Some(err) = error {
                let _ = write_http_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    "Google authorization was cancelled or denied. You may close this tab.",
                )
                .await;
                return Err(AuthError::ProviderError(err));
            }

            if state.as_deref() != Some(expected_state) {
                let _ = write_http_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    "Invalid OAuth state parameter. Please retry sign-in.",
                )
                .await;
                return Err(AuthError::StateMismatch);
            }

            let auth_code = code.ok_or(AuthError::MalformedCallback)?;
            let _ = write_http_response(
                &mut stream,
                200,
                "OK",
                "Signed in to Google Drive for Omarchy. You may close this tab and return to your desktop.",
            )
            .await;
            return Ok(auth_code);
        }
    }
}

async fn write_http_response(
    stream: &mut tokio::net::TcpStream,
    status: u16,
    reason: &str,
    message: &str,
) -> std::io::Result<()> {
    let body = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Google Drive for Omarchy</title>\
        <style>body{{background:#1a1b26;color:#c0caf5;font-family:system-ui,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;}}\
        .card{{background:#16161e;border:1px solid #7aa2f7;border-radius:6px;padding:24px 28px;max-width:440px;}}\
        h1{{margin:0 0 8px;font-size:16px;color:#7aa2f7;}}p{{margin:0;font-size:13px;line-height:1.5;}}</style></head>\
        <body><div class=\"card\"><h1>Google Drive • Omarchy</h1><p>{message}</p></div></body></html>"
    );
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}

#[derive(Debug, Clone)]
pub struct OAuthEndpoints {
    pub auth_url: String,
    pub token_url: String,
    pub userinfo_url: String,
}

impl Default for OAuthEndpoints {
    fn default() -> Self {
        Self {
            auth_url: GOOGLE_AUTH_ENDPOINT.into(),
            token_url: GOOGLE_TOKEN_ENDPOINT.into(),
            userinfo_url: GOOGLE_USERINFO_ENDPOINT.into(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    expires_in: i64,
    #[serde(default = "default_bearer")]
    token_type: String,
}

fn default_bearer() -> String {
    "Bearer".to_string()
}

#[derive(Debug, Deserialize)]
struct UserInfoResponse {
    sub: String,
    email: String,
    #[serde(default)]
    name: String,
}

/// OAuth2 PKCE client handling authorization URL generation, token exchange,
/// userinfo lookup, and automatic token refresh backed by `SecretStore`.
pub struct OAuthClient {
    http: reqwest::Client,
    endpoints: OAuthEndpoints,
}

impl OAuthClient {
    pub fn new(http: reqwest::Client) -> Self {
        Self {
            http,
            endpoints: OAuthEndpoints::default(),
        }
    }

    pub fn with_endpoints(http: reqwest::Client, endpoints: OAuthEndpoints) -> Self {
        Self { http, endpoints }
    }

    pub fn build_authorization_url(
        &self,
        client_id: &str,
        redirect_uri: &str,
        pkce: &PkceSession,
    ) -> Result<String, AuthError> {
        let mut url = Url::parse(&self.endpoints.auth_url)
            .map_err(|e| AuthError::ProviderError(e.to_string()))?;
        url.query_pairs_mut()
            .append_pair("client_id", client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("response_type", "code")
            .append_pair("scope", DRIVE_OAUTH_SCOPES)
            .append_pair("access_type", "offline")
            .append_pair("prompt", "consent")
            .append_pair("code_challenge", &pkce.code_challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", &pkce.state);
        Ok(url.into())
    }

    pub async fn exchange_code(
        &self,
        client_id: &str,
        client_secret: Option<&str>,
        redirect_uri: &str,
        code: &str,
        code_verifier: &str,
    ) -> Result<StoredTokens, AuthError> {
        let mut params = vec![
            ("grant_type", "authorization_code"),
            ("client_id", client_id),
            ("redirect_uri", redirect_uri),
            ("code", code),
            ("code_verifier", code_verifier),
        ];
        if let Some(secret) = client_secret {
            params.push(("client_secret", secret));
        }

        let resp = self
            .http
            .post(&self.endpoints.token_url)
            .form(&params)
            .send()
            .await?
            .error_for_status()?
            .json::<TokenResponse>()
            .await?;

        let userinfo = self
            .http
            .get(&self.endpoints.userinfo_url)
            .bearer_auth(&resp.access_token)
            .send()
            .await?
            .error_for_status()?
            .json::<UserInfoResponse>()
            .await?;

        let now = Utc::now().timestamp();
        Ok(StoredTokens {
            account_id: userinfo.sub,
            email: userinfo.email,
            display_name: userinfo.name,
            access_token: resp.access_token,
            refresh_token: resp.refresh_token.unwrap_or_default(),
            expires_at_unix: now + resp.expires_in,
            token_type: resp.token_type,
        })
    }

    pub async fn refresh_tokens(
        &self,
        client_id: &str,
        client_secret: Option<&str>,
        existing: &StoredTokens,
    ) -> Result<StoredTokens, AuthError> {
        let mut params = vec![
            ("grant_type", "refresh_token"),
            ("client_id", client_id),
            ("refresh_token", existing.refresh_token.as_str()),
        ];
        if let Some(secret) = client_secret {
            params.push(("client_secret", secret));
        }

        let resp = self
            .http
            .post(&self.endpoints.token_url)
            .form(&params)
            .send()
            .await?
            .error_for_status()?
            .json::<TokenResponse>()
            .await?;

        let now = Utc::now().timestamp();
        let mut updated = existing.clone();
        updated.access_token = resp.access_token;
        if let Some(new_refresh) = resp.refresh_token.filter(|s| !s.is_empty()) {
            updated.refresh_token = new_refresh;
        }
        updated.expires_at_unix = now + resp.expires_in;
        updated.token_type = resp.token_type;
        Ok(updated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use crate::api::{OAuthTokenProvider, TokenProvider};
    use crate::secrets::{MemorySecretStore, SecretStore};
    use serde_json::json;
    use tempfile::tempdir;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn full_pkce_loopback_exchange_and_refresh_flow() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "ya29.initial-token",
                "refresh_token": "1//refresh-token-xyz",
                "expires_in": 3600,
                "token_type": "Bearer"
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/userinfo"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sub": "google-sub-42",
                "email": "alex.chen@gmail.com",
                "name": "Alex Chen"
            })))
            .mount(&server)
            .await;

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let oauth = OAuthClient::with_endpoints(
            http.clone(),
            OAuthEndpoints {
                auth_url: format!("{}/auth", server.uri()),
                token_url: format!("{}/token", server.uri()),
                userinfo_url: format!("{}/userinfo", server.uri()),
            },
        );

        let pkce = PkceSession::generate();
        let listener = LoopbackOAuthListener::bind().await.unwrap();
        let redirect_uri = listener.redirect_uri().to_string();

        let auth_url = oauth
            .build_authorization_url("byoc-client-123", &redirect_uri, &pkce)
            .unwrap();
        assert!(auth_url.contains("code_challenge_method=S256"));
        assert!(auth_url.contains(&pkce.state));

        // Simulate browser callback hitting loopback server
        let callback_url = format!("{redirect_uri}?code=auth-code-999&state={}", pkce.state);
        let expected_state = pkce.state.clone();
        let wait_task = tokio::spawn(async move {
            listener
                .wait_for_code(&expected_state, Duration::from_secs(5))
                .await
        });

        // Simulate a stray /favicon.ico request and empty TCP preconnect before the real callback
        let base_loopback = redirect_uri.trim_end_matches("/oauth/callback");
        let addr: std::net::SocketAddr = base_loopback
            .trim_start_matches("http://")
            .parse()
            .unwrap();
        drop(tokio::net::TcpStream::connect(addr).await.unwrap());
        let favicon_resp = http
            .get(format!("{base_loopback}/favicon.ico"))
            .send()
            .await
            .unwrap();
        assert_eq!(favicon_resp.status(), reqwest::StatusCode::NOT_FOUND);

        let browser_resp = http.get(&callback_url).send().await.unwrap();
        assert_eq!(browser_resp.status(), reqwest::StatusCode::OK);

        let received_code = wait_task.await.unwrap().unwrap();
        assert_eq!(received_code, "auth-code-999");

        let stored = oauth
            .exchange_code(
                "byoc-client-123",
                None,
                &redirect_uri,
                &received_code,
                &pkce.code_verifier,
            )
            .await
            .unwrap();
        assert_eq!(stored.account_id, "google-sub-42");
        assert_eq!(stored.email, "alex.chen@gmail.com");

        let secrets = Arc::new(MemorySecretStore::new());
        secrets.store_tokens(&stored).await.unwrap();

        // Force expiry and test refresh + in-memory caching via OAuthTokenProvider
        let mut expired = stored.clone();
        expired.expires_at_unix = 0;
        secrets.store_tokens(&expired).await.unwrap();

        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "ya29.refreshed-token",
                "expires_in": 3600,
                "token_type": "Bearer"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("oauth.toml");
        let cfg = OAuthConfig {
            mode: OAuthProfileMode::Byoc,
            byoc_client_id: "byoc-client-123".into(),
            ..Default::default()
        };
        cfg.save_to(&cfg_path).unwrap();
        let reloaded = Arc::new(OAuthConfig::load_from(&cfg_path).unwrap());

        let provider = OAuthTokenProvider::new(
            Arc::new(oauth),
            secrets.clone(),
            reloaded,
            "google-sub-42",
        );
        let fresh = provider.access_token().await.unwrap();
        assert_eq!(fresh, "ya29.refreshed-token");
        // Verify refreshed token was persisted to SecretStore
        assert_eq!(
            secrets.load_tokens("google-sub-42").await.unwrap().unwrap().access_token,
            "ya29.refreshed-token"
        );
        // Second call must hit the in-memory cache without touching SecretStore or /token
        secrets.delete_tokens("google-sub-42").await.unwrap();
        assert_eq!(provider.access_token().await.unwrap(), "ya29.refreshed-token");
    }
}
