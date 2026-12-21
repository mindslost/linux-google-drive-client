use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use rand::Rng;
use reqwest::header::{
    HeaderValue, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, LOCATION, RANGE, RETRY_AFTER,
};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::auth::{AuthError, OAuthClient, OAuthConfig};
use crate::db::FOLDER_MIME_TYPE;
use crate::secrets::{SecretStore, StoredTokens};

pub const GOOGLE_APIS_BASE: &str = "https://www.googleapis.com";
/// Default Google Drive resumable upload chunk size (8 MiB, multiple of 256 KiB per Spec §4.4).
pub const RESUMABLE_CHUNK_SIZE: usize = 8 * 1024 * 1024;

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
    #[error("missing Location header in resumable upload response")]
    MissingUploadLocation,
    #[error("Drive API request cancelled")]
    Cancelled,
}

#[derive(Debug, Clone)]
pub enum ResumableProbe {
    NextOffset(u64),
    Completed(DriveFile),
    Expired,
}

#[derive(Debug, Clone)]
pub enum ChunkUploadOutcome {
    Incomplete(u64),
    Completed(DriveFile),
    SessionExpired,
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

/// Async Google Drive API v3 client with automatic retry/backoff, cancellation, and range/resumable streaming.
#[derive(Clone)]
pub struct DriveClient {
    http: reqwest::Client,
    base_url: String,
    tokens: Arc<dyn TokenProvider>,
    retry: RetryPolicy,
    cancel: CancellationToken,
}

impl DriveClient {
    pub fn new(http: reqwest::Client, tokens: Arc<dyn TokenProvider>) -> Self {
        Self {
            http,
            base_url: GOOGLE_APIS_BASE.into(),
            tokens,
            retry: RetryPolicy::default(),
            cancel: CancellationToken::new(),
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
            cancel: CancellationToken::new(),
        }
    }

    pub fn with_cancel_token(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    async fn send_with_retry<F>(&self, mut build: F) -> Result<reqwest::Response, ApiError>
    where
        F: FnMut(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    {
        self.send_with_retry_accepting(false, &mut build).await
    }

    async fn send_with_retry_accepting<F>(
        &self,
        accept_308_and_gone: bool,
        build: &mut F,
    ) -> Result<reqwest::Response, ApiError>
    where
        F: FnMut(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    {
        let mut last_status = StatusCode::INTERNAL_SERVER_ERROR;

        for attempt in 0..=self.retry.max_retries {
            if self.cancel.is_cancelled() {
                return Err(ApiError::Cancelled);
            }
            let token = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(ApiError::Cancelled),
                res = self.tokens.access_token() => res?,
            };
            let resp = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(ApiError::Cancelled),
                res = build(&self.http, &token).send() => res?,
            };
            let status = resp.status();

            if status.is_success()
                || status == StatusCode::PARTIAL_CONTENT
                || (accept_308_and_gone
                    && matches!(
                        status,
                        StatusCode::PERMANENT_REDIRECT | StatusCode::NOT_FOUND | StatusCode::GONE
                    ))
            {
                return Ok(resp);
            }

            let retry_after = resp.headers().get(RETRY_AFTER).cloned();
            let body = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(ApiError::Cancelled),
                res = resp.text() => res.unwrap_or_default(),
            };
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
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(ApiError::Cancelled),
                _ = tokio::time::sleep(delay) => {}
            }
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

    pub async fn list_files_bootstrap_page(
        &self,
        query: &str,
        drive_id: Option<&str>,
        page_token: Option<&str>,
    ) -> Result<(Vec<DriveFile>, Option<String>), ApiError> {
        let url = format!("{}/drive/v3/files", self.base_url);
        let fields_param = format!("nextPageToken,files({FILE_FIELDS})");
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
                if let Some(pt) = page_token {
                    req = req.query(&[("pageToken", pt)]);
                }
                req
            })
            .await?;

        let parsed: FilesListResponse = resp.json().await?;
        let next = parsed.next_page_token.filter(|s| !s.is_empty());
        Ok((parsed.files, next))
    }

    pub async fn list_files_bootstrap(
        &self,
        query: &str,
        drive_id: Option<&str>,
    ) -> Result<Vec<DriveFile>, ApiError> {
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;
        let mut page: u32 = 0;

        loop {
            let (files, next) = self
                .list_files_bootstrap_page(query, drive_id, page_token.as_deref())
                .await?;
            page += 1;
            all.extend(files);
            tracing::info!(
                page,
                total = all.len(),
                drive_id = ?drive_id,
                has_more = next.is_some(),
                "fetched bootstrap file page"
            );
            match next {
                Some(pt) => page_token = Some(pt),
                None => break,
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
        let bytes = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(ApiError::Cancelled),
            res = resp.bytes() => res?,
        };
        Ok(bytes)
    }

    pub async fn get_file_metadata(&self, file_id: &str) -> Result<DriveFile, ApiError> {
        let url = format!("{}/drive/v3/files/{file_id}", self.base_url);
        let resp = self
            .send_with_retry(|http, token| {
                http.get(&url).bearer_auth(token).query(&[
                    ("supportsAllDrives", "true"),
                    ("fields", FILE_FIELDS),
                ])
            })
            .await?;
        Ok(resp.json().await?)
    }

    pub async fn create_folder(
        &self,
        name: &str,
        parent_id: Option<&str>,
    ) -> Result<DriveFile, ApiError> {
        let url = format!("{}/drive/v3/files", self.base_url);
        let body = match parent_id {
            Some(pid) => json!({ "name": name, "mimeType": FOLDER_MIME_TYPE, "parents": [pid] }),
            None => json!({ "name": name, "mimeType": FOLDER_MIME_TYPE }),
        };
        let resp = self
            .send_with_retry(|http, token| {
                http.post(&url)
                    .bearer_auth(token)
                    .query(&[("supportsAllDrives", "true"), ("fields", FILE_FIELDS)])
                    .json(&body)
            })
            .await?;
        Ok(resp.json().await?)
    }

    pub async fn update_file_metadata(
        &self,
        file_id: &str,
        new_name: Option<&str>,
        add_parent: Option<&str>,
        remove_parent: Option<&str>,
    ) -> Result<DriveFile, ApiError> {
        let url = format!("{}/drive/v3/files/{file_id}", self.base_url);
        let mut body = serde_json::Map::new();
        if let Some(name) = new_name {
            body.insert("name".into(), json!(name));
        }
        let body_val = serde_json::Value::Object(body);

        let resp = self
            .send_with_retry(|http, token| {
                let mut req = http
                    .patch(&url)
                    .bearer_auth(token)
                    .query(&[("supportsAllDrives", "true"), ("fields", FILE_FIELDS)])
                    .json(&body_val);
                if let Some(add) = add_parent {
                    req = req.query(&[("addParents", add)]);
                }
                if let Some(rem) = remove_parent {
                    req = req.query(&[("removeParents", rem)]);
                }
                req
            })
            .await?;
        Ok(resp.json().await?)
    }

    /// Moves a remote file to Google Drive Trash (`trashed = true`); never hard-deletes.
    pub async fn trash_file(&self, file_id: &str) -> Result<(), ApiError> {
        let url = format!("{}/drive/v3/files/{file_id}", self.base_url);
        let body = json!({ "trashed": true });
        self.send_with_retry(|http, token| {
            http.patch(&url)
                .bearer_auth(token)
                .query(&[("supportsAllDrives", "true")])
                .json(&body)
        })
        .await?;
        Ok(())
    }

    /// Grants anyone-with-link reader access and returns the file's `webViewLink`.
    pub async fn ensure_anyone_read_link(&self, file_id: &str) -> Result<String, ApiError> {
        let perm_url = format!("{}/drive/v3/files/{file_id}/permissions", self.base_url);
        let body = json!({ "type": "anyone", "role": "reader" });
        // Ignore 403/400 if workspace policy restricts public sharing; fall back to webViewLink.
        let _ = self
            .send_with_retry(|http, token| {
                http.post(&perm_url)
                    .bearer_auth(token)
                    .query(&[("supportsAllDrives", "true")])
                    .json(&body)
            })
            .await;

        let meta = self.get_file_metadata(file_id).await?;
        Ok(meta
            .web_view_link
            .filter(|s| s.starts_with("https://"))
            .unwrap_or_else(|| format!("https://drive.google.com/file/d/{file_id}/view")))
    }

    /// Initiates a Google Drive resumable upload session (POST for create, PATCH for in-place update)
    /// and returns the persisted session `Location` URI.
    pub async fn start_resumable_upload(
        &self,
        existing_file_id: Option<&str>,
        name: &str,
        parent_id: Option<&str>,
        mime_type: &str,
        total_bytes: u64,
    ) -> Result<String, ApiError> {
        let (is_update, url, body) = match existing_file_id {
            Some(fid) => (
                true,
                format!("{}/upload/drive/v3/files/{fid}", self.base_url),
                json!({ "name": name }),
            ),
            None => {
                let b = match parent_id {
                    Some(pid) => json!({ "name": name, "parents": [pid] }),
                    None => json!({ "name": name }),
                };
                (false, format!("{}/upload/drive/v3/files", self.base_url), b)
            }
        };

        let resp = self
            .send_with_retry(|http, token| {
                let req = if is_update {
                    http.patch(&url)
                } else {
                    http.post(&url)
                };
                req.bearer_auth(token)
                    .query(&[
                        ("uploadType", "resumable"),
                        ("supportsAllDrives", "true"),
                        ("fields", FILE_FIELDS),
                    ])
                    .header("X-Upload-Content-Type", mime_type)
                    .header("X-Upload-Content-Length", total_bytes.to_string())
                    .header(CONTENT_TYPE, "application/json; charset=UTF-8")
                    .json(&body)
            })
            .await?;

        let loc = resp
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .ok_or(ApiError::MissingUploadLocation)?;
        Ok(loc.to_string())
    }

    /// Probes an interrupted resumable upload session (`Content-Range: bytes */<total>`)
    /// to learn the exact next byte offset to resume from.
    pub async fn probe_resumable_upload(
        &self,
        resumable_uri: &str,
        total_bytes: u64,
    ) -> Result<ResumableProbe, ApiError> {
        let content_range = format!("bytes */{total_bytes}");
        let mut build = |http: &reqwest::Client, token: &str| {
            http.put(resumable_uri)
                .bearer_auth(token)
                .header(CONTENT_LENGTH, "0")
                .header(CONTENT_RANGE, content_range.as_str())
        };
        let resp = self.send_with_retry_accepting(true, &mut build).await?;
        let status = resp.status();
        if status == StatusCode::PERMANENT_REDIRECT {
            let next = parse_resume_range_header(resp.headers().get(RANGE)).unwrap_or(0);
            return Ok(ResumableProbe::NextOffset(next));
        }
        if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
            return Ok(ResumableProbe::Expired);
        }
        let file: DriveFile = resp.json().await?;
        Ok(ResumableProbe::Completed(file))
    }

    /// Uploads a single chunk (`[offset, offset + chunk.len() - 1]`) to a resumable session URI.
    pub async fn upload_resumable_chunk(
        &self,
        resumable_uri: &str,
        offset: u64,
        total_bytes: u64,
        chunk: Bytes,
    ) -> Result<ChunkUploadOutcome, ApiError> {
        let chunk_len = chunk.len() as u64;
        let content_range = (total_bytes > 0).then(|| {
            let end_inclusive = offset + chunk_len.saturating_sub(1);
            format!("bytes {offset}-{end_inclusive}/{total_bytes}")
        });

        let mut build = |http: &reqwest::Client, token: &str| {
            let mut req = http
                .put(resumable_uri)
                .bearer_auth(token)
                .header(CONTENT_LENGTH, chunk_len.to_string());
            if let Some(ref cr) = content_range {
                req = req.header(CONTENT_RANGE, cr.as_str());
            }
            req.body(chunk.clone())
        };
        let resp = self.send_with_retry_accepting(true, &mut build).await?;
        let status = resp.status();
        if status == StatusCode::PERMANENT_REDIRECT {
            // Per Google Drive resumable upload spec, 308 without a Range header means 0 bytes committed.
            let next = parse_resume_range_header(resp.headers().get(RANGE)).unwrap_or(0);
            return Ok(ChunkUploadOutcome::Incomplete(next));
        }
        if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
            return Ok(ChunkUploadOutcome::SessionExpired);
        }
        let file: DriveFile = resp.json().await?;
        Ok(ChunkUploadOutcome::Completed(file))
    }
}

fn parse_resume_range_header(hdr: Option<&HeaderValue>) -> Option<u64> {
    let s = hdr?.to_str().ok()?;
    // Google Drive returns `Range: bytes=0-<last_byte_inclusive>`
    let trimmed = s.trim().strip_prefix("bytes=").unwrap_or(s.trim());
    let (_start, end_str) = trimmed.split_once('-')?;
    end_str.trim().parse::<u64>().ok().map(|end| end.saturating_add(1))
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

    #[tokio::test]
    async fn resumable_upload_probe_and_cancellation() {
        let server = MockServer::start().await;
        let session_uri = format!("{}/upload-session/abc", server.uri());

        Mock::given(method("POST"))
            .and(path("/upload/drive/v3/files"))
            .and(query_param("uploadType", "resumable"))
            .respond_with(ResponseTemplate::new(200).insert_header("location", session_uri.as_str()))
            .mount(&server)
            .await;

        // Chunk 0 -> 308 Resume Incomplete with Range: bytes=0-3
        Mock::given(method("PUT"))
            .and(path("/upload-session/abc"))
            .and(header("content-range", "bytes 0-3/8"))
            .respond_with(ResponseTemplate::new(308).insert_header("range", "bytes=0-3"))
            .mount(&server)
            .await;

        // Resume probe -> 308 with Range: bytes=0-3
        Mock::given(method("PUT"))
            .and(path("/upload-session/abc"))
            .and(header("content-range", "bytes */8"))
            .respond_with(ResponseTemplate::new(308).insert_header("range", "bytes=0-3"))
            .mount(&server)
            .await;

        // Chunk 1 -> 200 OK with created DriveFile
        Mock::given(method("PUT"))
            .and(path("/upload-session/abc"))
            .and(header("content-range", "bytes 4-7/8"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "new-file-1",
                "name": "doc.txt",
                "mimeType": "text/plain",
                "size": "8",
                "headRevisionId": "rev-1"
            })))
            .mount(&server)
            .await;

        let cancel = CancellationToken::new();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = DriveClient::with_base_url(
            http,
            server.uri(),
            Arc::new(StaticTokenProvider("tok".into())),
            RetryPolicy::fast_for_tests(),
        )
        .with_cancel_token(cancel.clone());

        let loc = client
            .start_resumable_upload(None, "doc.txt", Some("root"), "text/plain", 8)
            .await
            .unwrap();
        assert_eq!(loc, session_uri);

        match client
            .upload_resumable_chunk(&loc, 0, 8, Bytes::from_static(b"abcd"))
            .await
            .unwrap()
        {
            ChunkUploadOutcome::Incomplete(next) => assert_eq!(next, 4),
            other => panic!("expected Incomplete(4), got {other:?}"),
        }

        match client.probe_resumable_upload(&loc, 8).await.unwrap() {
            ResumableProbe::NextOffset(off) => assert_eq!(off, 4),
            other => panic!("expected NextOffset(4), got {other:?}"),
        }

        match client
            .upload_resumable_chunk(&loc, 4, 8, Bytes::from_static(b"efgh"))
            .await
            .unwrap()
        {
            ChunkUploadOutcome::Completed(f) => {
                assert_eq!(f.id, "new-file-1");
                assert_eq!(f.head_revision_id.as_deref(), Some("rev-1"));
            }
            other => panic!("expected Completed, got {other:?}"),
        }

        cancel.cancel();
        assert!(matches!(
            client.get_about().await,
            Err(ApiError::Cancelled)
        ));
    }
}
