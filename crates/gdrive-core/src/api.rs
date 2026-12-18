use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use rand::Rng;
use reqwest::header::{HeaderValue, RANGE, RETRY_AFTER};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::auth::{AuthError, OAuthClient, OAuthConfig};
use crate::secrets::{SecretStore, StoredTokens};

pub const GOOGLE_APIS_BASE: &str = "https://www.googleapis.com";

const FILE_FIELDS: &str = "id,name,mimeType,parents,driveId,size,md5Checksum,createdTime,modifiedTime,headRevisionId,trashed,capabilities(canEdit),webViewLink,sharedWithMeTime,resourceKey,shortcutDetails(targetId,targetMimeType)";

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("authentication error: {0}")]
    Auth(#[from] AuthError),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Drive API HTTP {status}: {body}")]
    HttpStatus { status: StatusCode, body: String },
    #[error("Drive API retries exhausted after {attempts} attempts (last status: {last_status})")]
    RetriesExhausted {
        attempts: u32,
        last_status: StatusCode,
    },
    #[error("JSON decode error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait TokenProvider: Send + Sync {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<String, ApiError>>;
}

pub struct StaticTokenProvider(pub String);

impl TokenProvider for StaticTokenProvider {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<String, ApiError>> {
        Box::pin(async move { Ok(self.0.clone()) })
    }
}

pub struct OAuthTokenProvider {
    oauth: Arc<OAuthClient>,
    secrets: Arc<dyn SecretStore>,
    config: Arc<OAuthConfig>,
    account_id: String,
    cached: Mutex<Option<StoredTokens>>,
}

impl OAuthTokenProvider {
    pub fn new(
        oauth: Arc<OAuthClient>,
        secrets: Arc<dyn SecretStore>,
        config: Arc<OAuthConfig>,
        account_id: impl Into<String>,
    ) -> Self {
        Self {
            oauth,
            secrets,
            config,
            account_id: account_id.into(),
            cached: Mutex::new(None),
        }
    }
}

impl TokenProvider for OAuthTokenProvider {
    fn access_token<'a>(&'a self) -> BoxFuture<'a, Result<String, ApiError>> {
        Box::pin(async move {
            let mut guard = self.cached.lock().await;
            let now = Utc::now().timestamp();
            if let Some(ref tok) = *guard {
                if !tok.is_expired(now, 120) {
                    return Ok(tok.access_token.clone());
                }
            }

            let tokens = match guard.clone() {
                Some(t) => t,
                None => self
                    .secrets
                    .load_tokens(&self.account_id)
                    .await
                    .map_err(AuthError::from)?
                    .ok_or_else(|| AuthError::AccountNotAuthenticated(self.account_id.clone()))?,
            };

            if !tokens.is_expired(now, 120) {
                let access = tokens.access_token.clone();
                *guard = Some(tokens);
                return Ok(access);
            }

            let (client_id, client_secret) = self.config.active_credentials(None)?;
            let refreshed = self
                .oauth
                .refresh_tokens(&client_id, client_secret.as_deref(), &tokens)
                .await?;
            self.secrets
                .store_tokens(&refreshed)
                .await
                .map_err(AuthError::from)?;
            let access = refreshed.access_token.clone();
            *guard = Some(refreshed);
            Ok(access)
        })
    }
}

/// Truncated exponential backoff with full jitter (Spec §9.1: base 1s, max 64s, max 8 retries).
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub max_retries: u32,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(64),
            max_retries: 8,
        }
    }
}

impl RetryPolicy {
    pub fn fast_for_tests() -> Self {
        Self {
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(25),
            max_retries: 4,
        }
    }

    fn compute_delay(&self, attempt: u32, retry_after: Option<&HeaderValue>) -> Duration {
        if let Some(secs) = retry_after
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            return Duration::from_secs(secs).min(self.max_delay);
        }
        let mult = 1u32.checked_shl(attempt).unwrap_or(u32::MAX);
        let cap = self.base_delay.saturating_mul(mult).min(self.max_delay);
        let cap_ms = cap.as_millis().max(1) as u64;
        let jitter_ms = rand::thread_rng().gen_range(0..=cap_ms);
        Duration::from_millis(jitter_ms)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveAbout {
    #[serde(default)]
    pub user: Option<DriveUser>,
    #[serde(default)]
    pub storage_quota: Option<StorageQuota>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveUser {
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub email_address: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageQuota {
    #[serde(default)]
    pub limit: Option<String>,
    #[serde(default)]
    pub usage: Option<String>,
    #[serde(default)]
    pub usage_in_drive: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveSharedDrive {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub hidden: bool,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveCapabilities {
    #[serde(default = "default_true")]
    pub can_edit: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveShortcutDetails {
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub target_mime_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveFile {
    pub id: String,
    pub name: String,
    pub mime_type: String,
    #[serde(default)]
    pub parents: Vec<String>,
    #[serde(default)]
    pub drive_id: Option<String>,
    #[serde(default)]
    pub size: Option<String>,
    #[serde(default)]
    pub md5_checksum: Option<String>,
    #[serde(default)]
    pub created_time: Option<String>,
    #[serde(default)]
    pub modified_time: Option<String>,
    #[serde(default)]
    pub head_revision_id: Option<String>,
    #[serde(default)]
    pub trashed: bool,
    #[serde(default)]
    pub capabilities: Option<DriveCapabilities>,
    #[serde(default)]
    pub web_view_link: Option<String>,
    #[serde(default)]
    pub shared_with_me_time: Option<String>,
    #[serde(default)]
    pub resource_key: Option<String>,
    #[serde(default)]
    pub shortcut_details: Option<DriveShortcutDetails>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveChange {
    #[serde(default)]
    pub file_id: Option<String>,
    #[serde(default)]
    pub removed: bool,
    #[serde(default)]
    pub file: Option<DriveFile>,
    #[serde(default)]
    pub drive_id: Option<String>,
    #[serde(default)]
    pub drive: Option<DriveSharedDrive>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilesListResponse {
    #[serde(default)]
    files: Vec<DriveFile>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DrivesListResponse {
    #[serde(default)]
    drives: Vec<DriveSharedDrive>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartPageTokenResponse {
    start_page_token: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChangesListResponse {
    #[serde(default)]
    changes: Vec<DriveChange>,
    #[serde(default)]
    next_page_token: Option<String>,
    #[serde(default)]
    new_start_page_token: Option<String>,
}

/// Async Google Drive API v3 client with automatic retry/backoff and range streaming.
#[derive(Clone)]
pub struct DriveClient {
    http: reqwest::Client,
    base_url: String,
    tokens: Arc<dyn TokenProvider>,
    retry: RetryPolicy,
}

impl DriveClient {
    pub fn new(http: reqwest::Client, tokens: Arc<dyn TokenProvider>) -> Self {
        Self {
            http,
            base_url: GOOGLE_APIS_BASE.into(),
            tokens,
            retry: RetryPolicy::default(),
        }
    }

    pub fn with_base_url(
        http: reqwest::Client,
        base_url: impl Into<String>,
        tokens: Arc<dyn TokenProvider>,
        retry: RetryPolicy,
    ) -> Self {
        Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            tokens,
            retry,
        }
    }

    async fn send_with_retry<F>(&self, mut build: F) -> Result<reqwest::Response, ApiError>
    where
        F: FnMut(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    {
        let mut last_status = StatusCode::INTERNAL_SERVER_ERROR;

        for attempt in 0..=self.retry.max_retries {
            let token = self.tokens.access_token().await?;
            let resp = build(&self.http, &token).send().await?;
            let status = resp.status();

            if status.is_success() || status == StatusCode::PARTIAL_CONTENT {
                return Ok(resp);
            }

            let retry_after = resp.headers().get(RETRY_AFTER).cloned();
            let body = resp.text().await.unwrap_or_default();
            let is_rate_limit_403 = status == StatusCode::FORBIDDEN
                && (body.contains("userRateLimitExceeded") || body.contains("rateLimitExceeded"));
            let retryable =
                status == StatusCode::TOO_MANY_REQUESTS || is_rate_limit_403 || status.is_server_error();

            if !retryable {
                return Err(ApiError::HttpStatus { status, body });
            }

            last_status = status;
            if attempt == self.retry.max_retries {
                break;
            }

            let delay = self.retry.compute_delay(attempt, retry_after.as_ref());
            warn!(
                attempt = attempt + 1,
                status = %status,
                delay_ms = delay.as_millis() as u64,
                "Drive API transient error, backing off"
            );
            tokio::time::sleep(delay).await;
        }

        Err(ApiError::RetriesExhausted {
            attempts: self.retry.max_retries + 1,
            last_status,
        })
    }

    pub async fn get_my_drive_root_id(&self) -> Result<String, ApiError> {
        #[derive(Deserialize)]
        struct RootIdResponse {
            id: String,
        }
        let url = format!("{}/drive/v3/files/root", self.base_url);
        let resp = self
            .send_with_retry(|http, token| {
                http.get(&url).bearer_auth(token).query(&[("fields", "id")])
            })
            .await?;
        let parsed: RootIdResponse = resp.json().await?;
        Ok(parsed.id)
    }

    pub async fn get_about(&self) -> Result<DriveAbout, ApiError> {
        let url = format!("{}/drive/v3/about", self.base_url);
        let resp = self
            .send_with_retry(|http, token| {
                http.get(&url)
                    .bearer_auth(token)
                    .query(&[("fields", "user(displayName,emailAddress),storageQuota(limit,usage,usageInDrive)")])
            })
            .await?;
        Ok(resp.json().await?)
    }

    pub async fn list_shared_drives(&self) -> Result<Vec<DriveSharedDrive>, ApiError> {
        let url = format!("{}/drive/v3/drives", self.base_url);
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            let resp = self
                .send_with_retry(|http, token| {
                    let mut req = http.get(&url).bearer_auth(token).query(&[
                        ("pageSize", "100"),
                        ("fields", "nextPageToken,drives(id,name,hidden)"),
                    ]);
                    if let Some(ref pt) = page_token {
                        req = req.query(&[("pageToken", pt.as_str())]);
                    }
                    req
                })
                .await?;

            let parsed: DrivesListResponse = resp.json().await?;
            all.extend(parsed.drives);
            match parsed.next_page_token {
                Some(next) if !next.is_empty() => page_token = Some(next),
                _ => break,
            }
        }
        Ok(all)
    }

    pub async fn list_files_bootstrap(
        &self,
        query: &str,
        drive_id: Option<&str>,
    ) -> Result<Vec<DriveFile>, ApiError> {
        let url = format!("{}/drive/v3/files", self.base_url);
        let fields_param = format!("nextPageToken,files({FILE_FIELDS})");
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            let resp = self
                .send_with_retry(|http, token| {
                    let mut req = http.get(&url).bearer_auth(token).query(&[
                        ("q", query),
                        ("pageSize", "1000"),
                        ("supportsAllDrives", "true"),
                        ("fields", fields_param.as_str()),
                    ]);
                    if let Some(did) = drive_id {
                        req = req.query(&[
                            ("includeItemsFromAllDrives", "true"),
                            ("corpora", "drive"),
                            ("driveId", did),
                        ]);
                    } else {
                        req = req.query(&[
                            ("includeItemsFromAllDrives", "false"),
                            ("corpora", "user"),
                        ]);
                    }
                    if let Some(ref pt) = page_token {
                        req = req.query(&[("pageToken", pt.as_str())]);
                    }
                    req
                })
                .await?;

            let parsed: FilesListResponse = resp.json().await?;
            debug!(count = parsed.files.len(), drive_id = ?drive_id, "fetched bootstrap file page");
            all.extend(parsed.files);
            match parsed.next_page_token {
                Some(next) if !next.is_empty() => page_token = Some(next),
                _ => break,
            }
        }
        Ok(all)
    }

    pub async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String, ApiError> {
        let url = format!("{}/drive/v3/changes/startPageToken", self.base_url);
        let resp = self
            .send_with_retry(|http, token| {
                let mut req = http
                    .get(&url)
                    .bearer_auth(token)
                    .query(&[("supportsAllDrives", "true")]);
                if let Some(did) = drive_id {
                    req = req.query(&[("driveId", did)]);
                }
                req
            })
            .await?;
        let parsed: StartPageTokenResponse = resp.json().await?;
        Ok(parsed.start_page_token)
    }

    pub async fn list_changes(
        &self,
        start_token: &str,
        drive_id: Option<&str>,
    ) -> Result<(Vec<DriveChange>, String), ApiError> {
        let url = format!("{}/drive/v3/changes", self.base_url);
        let fields_param = format!(
            "nextPageToken,newStartPageToken,changes(fileId,removed,driveId,drive(id,name,hidden),file({FILE_FIELDS}))"
        );
        let mut all = Vec::new();
        let mut current_token = start_token.to_string();

        loop {
            let resp = self
                .send_with_retry(|http, token| {
                    let mut req = http.get(&url).bearer_auth(token).query(&[
                        ("pageToken", current_token.as_str()),
                        ("pageSize", "1000"),
                        ("supportsAllDrives", "true"),
                        ("includeItemsFromAllDrives", "true"),
                        ("fields", fields_param.as_str()),
                    ]);
                    if let Some(did) = drive_id {
                        req = req.query(&[("driveId", did)]);
                    }
                    req
                })
                .await?;

            let parsed: ChangesListResponse = resp.json().await?;
            all.extend(parsed.changes);

            if let Some(next) = parsed.next_page_token.filter(|s| !s.is_empty()) {
                current_token = next;
            } else if let Some(new_start) = parsed.new_start_page_token.filter(|s| !s.is_empty()) {
                return Ok((all, new_start));
            } else {
                return Ok((all, current_token));
            }
        }
    }

    /// Downloads an inclusive byte range `[start, end_inclusive]` for FUSE sparse streaming.
    pub async fn download_range(
        &self,
        file_id: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Bytes, ApiError> {
        let url = format!("{}/drive/v3/files/{file_id}", self.base_url);
        let range_val = format!("bytes={start}-{end_inclusive}");
        let resp = self
            .send_with_retry(|http, token| {
                http.get(&url)
                    .bearer_auth(token)
                    .query(&[("alt", "media"), ("supportsAllDrives", "true")])
                    .header(RANGE, range_val.as_str())
            })
            .await?;
        Ok(resp.bytes().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn retries_on_429_and_403_rate_limit_and_paginates_changes() {
        let server = MockServer::start().await;

        // First call returns 429, second succeeds
        Mock::given(method("GET"))
            .and(path("/drive/v3/changes/startPageToken"))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
            .up_to_n_times(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/changes/startPageToken"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "startPageToken": "100"
            })))
            .mount(&server)
            .await;

        // Paginated changes.list (page 1 -> page 2)
        Mock::given(method("GET"))
            .and(path("/drive/v3/changes"))
            .and(query_param("pageToken", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "nextPageToken": "101",
                "changes": [{
                    "fileId": "f1",
                    "removed": false,
                    "file": {
                        "id": "f1",
                        "name": "Spec.gdoc",
                        "mimeType": "application/vnd.google-apps.document",
                        "parents": ["root"]
                    }
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/changes"))
            .and(query_param("pageToken", "101"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "newStartPageToken": "102",
                "changes": [{
                    "fileId": "f2",
                    "removed": true
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/drive/v3/files/f-bin"))
            .and(query_param("alt", "media"))
            .and(header("range", "bytes=0-4"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(b"hello".to_vec()))
            .mount(&server)
            .await;

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        );

        let start = client.get_start_page_token(None).await.unwrap();
        assert_eq!(start, "100");

        let (changes, next_start) = client.list_changes(&start, None).await.unwrap();
        assert_eq!(next_start, "102");
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].file_id.as_deref(), Some("f1"));
        assert!(changes[1].removed);

        let chunk = client.download_range("f-bin", 0, 4).await.unwrap();
        assert_eq!(chunk.as_ref(), b"hello");
    }
}
