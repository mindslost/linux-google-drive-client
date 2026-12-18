use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Reusable offline Google Drive API v3 mock server for deterministic CI tests.
pub struct MockDriveServer {
    pub server: MockServer,
}

impl MockDriveServer {
    pub async fn start() -> Self {
        let server = MockServer::start().await;
        Self { server }
    }

    pub fn base_url(&self) -> String {
        self.server.uri()
    }

    pub async fn mount_start_page_token(&self, token: &str) {
        Mock::given(method("GET"))
            .and(path("/drive/v3/changes/startPageToken"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "kind": "drive#startPageToken",
                "startPageToken": token
            })))
            .mount(&self.server)
            .await;
    }

    pub async fn mount_range_download(&self, file_id: &str, range_header: &str, bytes: Vec<u8>) {
        Mock::given(method("GET"))
            .and(path(format!("/drive/v3/files/{file_id}")))
            .and(query_param("alt", "media"))
            .and(header("range", range_header))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(bytes))
            .mount(&self.server)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wiremock_harness_serves_drive_v3_endpoints() {
        let mock = MockDriveServer::start().await;
        mock.mount_start_page_token("42001").await;
        mock.mount_range_download("file-abc", "bytes=0-3", b"rust".to_vec())
            .await;

        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("reqwest client");
        let token_resp: serde_json::Value = client
            .get(format!("{}/drive/v3/changes/startPageToken", mock.base_url()))
            .send()
            .await
            .expect("startPageToken request")
            .json()
            .await
            .expect("json");
        assert_eq!(token_resp["startPageToken"], "42001");

        let chunk = client
            .get(format!("{}/drive/v3/files/file-abc?alt=media", mock.base_url()))
            .header("Range", "bytes=0-3")
            .send()
            .await
            .expect("range request");
        assert_eq!(chunk.status(), reqwest::StatusCode::PARTIAL_CONTENT);
        assert_eq!(chunk.bytes().await.expect("bytes").as_ref(), b"rust");
    }
}
