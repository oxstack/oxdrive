use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use reqwest::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, IF_MATCH, LOCATION, RANGE,
    RETRY_AFTER,
};
use reqwest::{Body, Client, RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use tracing::warn;
use url::Url;

use crate::error::{CoreError, Result};
use crate::model::{Capabilities, ContentVersion};

pub const GOOGLE_DRIVE_API_BASE: &str = "https://www.googleapis.com/drive/v3";
pub const GOOGLE_DRIVE_UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";

const FILE_FIELDS: &str = "id,name,mimeType,parents,driveId,size,md5Checksum,sha256Checksum,version,headRevisionId,webViewLink,trashed,modifiedTime,capabilities(canDownload,canEdit,canRename,canTrash,canAddChildren),shortcutDetails(targetId,targetMimeType,targetResourceKey)";

const MAX_HTTP_RETRIES: usize = 4;

/// Payload source for resumable uploads: stream directly from a local file on disk to avoid
/// buffering multi-GB files in RAM, or pass small in-memory bytes for probes/tests.
#[derive(Debug, Clone)]
pub enum UploadPayload {
    Bytes(Vec<u8>),
    File(PathBuf),
}

impl UploadPayload {
    pub fn len_bytes(&self) -> Result<u64> {
        match self {
            Self::Bytes(b) => Ok(b.len() as u64),
            Self::File(path) => Ok(std::fs::metadata(path)?.len()),
        }
    }

    pub async fn into_body(self) -> Result<(Body, u64)> {
        match self {
            Self::Bytes(b) => {
                let len = b.len() as u64;
                Ok((Body::from(b), len))
            }
            Self::File(path) => {
                let file = tokio::fs::File::open(&path).await?;
                let len = file.metadata().await?.len();
                Ok((Body::from(file), len))
            }
        }
    }

    pub async fn into_body_from_offset(self, offset: u64) -> Result<(Body, u64)> {
        match self {
            Self::Bytes(b) => {
                let start = (offset as usize).min(b.len());
                let slice = b[start..].to_vec();
                let len = slice.len() as u64;
                Ok((Body::from(slice), len))
            }
            Self::File(path) => {
                use tokio::io::{AsyncSeekExt, SeekFrom};
                let mut file = tokio::fs::File::open(&path).await?;
                let total = file.metadata().await?.len();
                let start = offset.min(total);
                file.seek(SeekFrom::Start(start)).await?;
                Ok((Body::from(file), total - start))
            }
        }
    }

    pub fn read_all_bytes(&self) -> Result<Vec<u8>> {
        match self {
            Self::Bytes(b) => Ok(b.clone()),
            Self::File(path) => Ok(std::fs::read(path)?),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DriveClient {
    http: Client,
    stream_http: Client,
    access_token: String,
    api_base: String,
    upload_base: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AboutResponse {
    pub user: AboutUser,
    #[serde(default)]
    pub storage_quota: Option<StorageQuota>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AboutUser {
    #[serde(default)]
    pub display_name: Option<String>,
    pub email_address: String,
    #[serde(default)]
    pub permission_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageQuota {
    #[serde(default)]
    pub limit: Option<String>,
    #[serde(default)]
    pub usage: Option<String>,
    #[serde(default)]
    pub usage_in_drive: Option<String>,
    #[serde(default)]
    pub usage_in_drive_trash: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveCapabilitiesDto {
    #[serde(default)]
    pub can_download: bool,
    #[serde(default)]
    pub can_edit: bool,
    #[serde(default)]
    pub can_rename: bool,
    #[serde(default)]
    pub can_trash: bool,
    #[serde(default)]
    pub can_add_children: bool,
}

impl From<&DriveCapabilitiesDto> for Capabilities {
    fn from(dto: &DriveCapabilitiesDto) -> Self {
        Self {
            can_download: dto.can_download,
            can_edit: dto.can_edit,
            can_rename: dto.can_rename,
            can_trash: dto.can_trash,
            can_add_children: dto.can_add_children,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShortcutDetailsDto {
    pub target_id: String,
    #[serde(default)]
    pub target_mime_type: Option<String>,
    #[serde(default)]
    pub target_resource_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub sha256_checksum: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub head_revision_id: Option<String>,
    #[serde(default)]
    pub web_view_link: Option<String>,
    #[serde(default)]
    pub trashed: bool,
    #[serde(default)]
    pub modified_time: Option<DateTime<Utc>>,
    #[serde(default)]
    pub capabilities: Option<DriveCapabilitiesDto>,
    #[serde(default)]
    pub shortcut_details: Option<ShortcutDetailsDto>,
}

impl DriveFile {
    pub fn parsed_size(&self) -> Option<u64> {
        self.size.as_deref().and_then(|s| s.parse::<u64>().ok())
    }

    pub fn parsed_version(&self) -> Option<i64> {
        self.version.as_deref().and_then(|v| v.parse::<i64>().ok())
    }

    pub fn content_version(&self) -> ContentVersion {
        ContentVersion {
            head_revision_id: self.head_revision_id.clone(),
            checksum: self
                .sha256_checksum
                .clone()
                .or_else(|| self.md5_checksum.clone()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveRevision {
    pub id: String,
    #[serde(default)]
    pub mime_type: Option<String>,
    #[serde(default)]
    pub modified_time: Option<DateTime<Utc>>,
    #[serde(default)]
    pub md5_checksum: Option<String>,
    #[serde(default)]
    pub size: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RevisionListResponse {
    #[serde(default)]
    pub revisions: Vec<DriveRevision>,
    #[serde(default)]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone)]
pub struct FileWithEtag {
    pub file: DriveFile,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ListFilesParams {
    pub query: Option<String>,
    pub page_token: Option<String>,
    pub page_size: Option<u32>,
    pub corpora: Option<String>,
    pub drive_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileListResponse {
    #[serde(default)]
    pub files: Vec<DriveFile>,
    #[serde(default)]
    pub next_page_token: Option<String>,
    #[serde(default)]
    pub incomplete_search: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedDrive {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub hidden: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveListResponse {
    #[serde(default)]
    pub drives: Vec<SharedDrive>,
    #[serde(default)]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartPageTokenResponse {
    pub start_page_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeItem {
    #[serde(default)]
    pub change_type: Option<String>,
    #[serde(default)]
    pub file_id: Option<String>,
    #[serde(default)]
    pub drive_id: Option<String>,
    #[serde(default)]
    pub removed: bool,
    #[serde(default)]
    pub file: Option<DriveFile>,
    #[serde(default)]
    pub drive: Option<SharedDrive>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeListResponse {
    #[serde(default)]
    pub changes: Vec<ChangeItem>,
    #[serde(default)]
    pub next_page_token: Option<String>,
    #[serde(default)]
    pub new_start_page_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneratedIdsResponse {
    pub ids: Vec<String>,
    #[serde(default)]
    pub space: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateFileMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub parents: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateFileMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trashed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modified_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub enum ResumableStatus {
    /// Upload already finalized on Drive (200/201).
    Completed(Box<FileWithEtag>),
    /// Server confirmed bytes `0..next_offset` (`308 Resume Incomplete`).
    Incomplete { next_offset: u64 },
    /// Upload session expired or unknown (`404`/`410`).
    Expired,
}

#[derive(Debug, Clone)]
pub enum UploadOutcome {
    Committed(Box<FileWithEtag>),
    PreconditionFailed { status: u16, body: String },
}

/// Abstract Google Drive v3 API boundary.
/// All sync logic talks exclusively to `DriveApi` so tests can run against
/// the deterministic in-memory `FakeDrive` simulator with fault injection.
#[async_trait]
pub trait DriveApi: Send + Sync {
    async fn about(&self) -> Result<AboutResponse>;
    async fn list_files(&self, params: &ListFilesParams) -> Result<FileListResponse>;
    async fn get_file(&self, file_id: &str) -> Result<FileWithEtag>;
    async fn download_file(&self, file_id: &str) -> Result<Bytes>;
    async fn download_range(&self, file_id: &str, start: u64, end_inclusive: u64) -> Result<Bytes>;
    async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>>;
    async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse>;
    async fn download_revision_stream(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>>;
    async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse>;
    async fn list_shared_drives(&self, page_token: Option<&str>) -> Result<DriveListResponse>;
    async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String>;
    async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> Result<ChangeListResponse>;
    async fn create_folder(&self, metadata: &CreateFileMetadata) -> Result<FileWithEtag>;
    async fn update_metadata(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        add_parents: Option<&str>,
        remove_parents: Option<&str>,
    ) -> Result<FileWithEtag>;
    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: UploadPayload,
    ) -> Result<FileWithEtag>;
    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: u64,
        if_match: Option<&str>,
    ) -> Result<Result<String>>;
    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome>;
    async fn query_resumable_upload_status(
        &self,
        session_uri: &str,
        total_len: u64,
    ) -> Result<ResumableStatus>;
    async fn commit_resumable_upload_from_offset(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        offset: u64,
        total_len: u64,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome>;
    async fn trash_file(&self, file_id: &str) -> Result<FileWithEtag>;
    async fn delete_file_permanent(&self, file_id: &str) -> Result<()>;
}

impl DriveClient {
    pub fn new(access_token: impl Into<String>) -> Self {
        Self::with_bases(
            access_token,
            GOOGLE_DRIVE_API_BASE,
            GOOGLE_DRIVE_UPLOAD_BASE,
        )
    }

    pub fn with_bases(
        access_token: impl Into<String>,
        api_base: impl Into<String>,
        upload_base: impl Into<String>,
    ) -> Self {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(120))
            .build()
            .unwrap_or_else(|_| Client::new());
        let stream_http = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            http,
            stream_http,
            access_token: access_token.into(),
            api_base: api_base.into().trim_end_matches('/').to_string(),
            upload_base: upload_base.into().trim_end_matches('/').to_string(),
        }
    }

    fn bearer(&self) -> String {
        format!("Bearer {}", self.access_token)
    }

    /// Sends a repeatable request with exponential backoff + `Retry-After` on 429 / 5xx / transient errors.
    async fn send_with_retry<F>(&self, mut build: F) -> Result<Response>
    where
        F: FnMut() -> RequestBuilder,
    {
        let mut backoff_ms = 200u64;
        for attempt in 1..=MAX_HTTP_RETRIES {
            match build().send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
                        && attempt < MAX_HTTP_RETRIES
                    {
                        let wait = parse_retry_after(&resp)
                            .unwrap_or_else(|| Duration::from_millis(backoff_ms));
                        warn!(
                            status = status.as_u16(),
                            attempt,
                            wait_ms = wait.as_millis(),
                            "transient Drive HTTP status; retrying"
                        );
                        tokio::time::sleep(wait).await;
                        backoff_ms = (backoff_ms * 2).min(4_000);
                        continue;
                    }
                    return Ok(resp);
                }
                Err(e) if (e.is_timeout() || e.is_connect()) && attempt < MAX_HTTP_RETRIES => {
                    warn!(attempt, error = %e, "transient Drive transport error; retrying");
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(4_000);
                }
                Err(e) => return Err(CoreError::Http(e)),
            }
        }
        unreachable!("loop returns on final attempt")
    }

    pub async fn about(&self) -> Result<AboutResponse> {
        let mut url = Url::parse(&format!("{}/about", self.api_base))?;
        url.query_pairs_mut().append_pair(
            "fields",
            "user(displayName,emailAddress,permissionId),storageQuota",
        );
        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_json_response(resp).await
    }

    pub async fn list_files(&self, params: &ListFilesParams) -> Result<FileListResponse> {
        let mut url = Url::parse(&format!("{}/files", self.api_base))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("supportsAllDrives", "true")
                .append_pair("includeItemsFromAllDrives", "true")
                .append_pair(
                    "fields",
                    &format!("nextPageToken,incompleteSearch,files({FILE_FIELDS})"),
                );
            if let Some(query) = &params.query {
                q.append_pair("q", query);
            }
            if let Some(token) = &params.page_token {
                q.append_pair("pageToken", token);
            }
            if let Some(size) = params.page_size {
                q.append_pair("pageSize", &size.to_string());
            }
            if let Some(corpora) = &params.corpora {
                q.append_pair("corpora", corpora);
            }
            if let Some(drive_id) = &params.drive_id {
                q.append_pair("driveId", drive_id);
            }
        }

        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_json_response(resp).await
    }

    pub async fn get_file(&self, file_id: &str) -> Result<FileWithEtag> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_file_with_etag(resp).await
    }

    pub async fn download_file(&self, file_id: &str) -> Result<Bytes> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("alt", "media")
            .append_pair("supportsAllDrives", "true");

        let resp = self
            .send_with_retry(|| {
                self.stream_http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::DriveApi {
                status: status.as_u16(),
                message: body,
            });
        }
        Ok(resp.bytes().await?)
    }

    /// Fetches a specific inclusive byte range (`Range: bytes=start-end_inclusive`) for
    /// sniff-budget header reads and seek-to-end trailers without hydrating the whole file.
    pub async fn download_range(
        &self,
        file_id: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Bytes> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("alt", "media")
            .append_pair("supportsAllDrives", "true");
        let range_hdr = format!("bytes={start}-{end_inclusive}");

        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .header(RANGE, &range_hdr)
            })
            .await?;
        let status = resp.status();
        if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::DriveApi {
                status: status.as_u16(),
                message: body,
            });
        }
        Ok(resp.bytes().await?)
    }

    pub async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("alt", "media")
            .append_pair("supportsAllDrives", "true");

        let mut resp = self
            .send_with_retry(|| {
                self.stream_http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::DriveApi {
                status: status.as_u16(),
                message: body,
            });
        }

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if tx.send(Ok(chunk)).await.is_err() {
                            // Downstream cancelled (e.g. last unpinned reader closed).
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(CoreError::Http(e))).await;
                        break;
                    }
                }
            }
        });
        Ok(rx)
    }

    /// Paginates through ALL pages of `revisions.list` so interleaved-revision detection never
    /// misses revisions past page 1.
    pub async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse> {
        let mut all_revisions = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let mut url = Url::parse(&format!("{}/files/{file_id}/revisions", self.api_base))?;
            {
                let mut q = url.query_pairs_mut();
                q.append_pair(
                    "fields",
                    "nextPageToken,revisions(id,mimeType,modifiedTime,md5Checksum,size)",
                )
                .append_pair("pageSize", "1000");
                if let Some(tok) = &page_token {
                    q.append_pair("pageToken", tok);
                }
            }

            let resp = self
                .send_with_retry(|| {
                    self.http
                        .get(url.clone())
                        .header(AUTHORIZATION, self.bearer())
                })
                .await?;
            let page: RevisionListResponse = parse_json_response(resp).await?;
            all_revisions.extend(page.revisions);
            page_token = page.next_page_token;
            if page_token.is_none() {
                break;
            }
        }
        Ok(RevisionListResponse {
            revisions: all_revisions,
            next_page_token: None,
        })
    }

    pub async fn download_revision_stream(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        let mut url = Url::parse(&format!(
            "{}/files/{file_id}/revisions/{revision_id}",
            self.api_base
        ))?;
        url.query_pairs_mut().append_pair("alt", "media");

        let mut resp = self
            .send_with_retry(|| {
                self.stream_http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::DriveApi {
                status: status.as_u16(),
                message: body,
            });
        }

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if tx.send(Ok(chunk)).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(CoreError::Http(e))).await;
                        break;
                    }
                }
            }
        });
        Ok(rx)
    }

    pub async fn create_folder(&self, metadata: &CreateFileMetadata) -> Result<FileWithEtag> {
        let mut url = Url::parse(&format!("{}/files", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);
        let resp = self
            .send_with_retry(|| {
                self.http
                    .post(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .json(metadata)
            })
            .await?;
        parse_file_with_etag(resp).await
    }

    pub async fn update_metadata(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        add_parents: Option<&str>,
        remove_parents: Option<&str>,
    ) -> Result<FileWithEtag> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("supportsAllDrives", "true")
                .append_pair("fields", FILE_FIELDS);
            if let Some(add) = add_parents {
                q.append_pair("addParents", add);
            }
            if let Some(rem) = remove_parents {
                q.append_pair("removeParents", rem);
            }
        }
        let resp = self
            .send_with_retry(|| {
                self.http
                    .patch(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .json(metadata)
            })
            .await?;
        parse_file_with_etag(resp).await
    }

    pub async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse> {
        let mut url = Url::parse(&format!("{}/files/generateIds", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("count", &count.to_string())
            .append_pair("space", "drive");

        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_json_response(resp).await
    }

    pub async fn list_shared_drives(&self, page_token: Option<&str>) -> Result<DriveListResponse> {
        let mut url = Url::parse(&format!("{}/drives", self.api_base))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("pageSize", "100");
            if let Some(token) = page_token {
                q.append_pair("pageToken", token);
            }
        }
        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_json_response(resp).await
    }

    pub async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String> {
        let mut url = Url::parse(&format!("{}/changes/startPageToken", self.api_base))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("supportsAllDrives", "true");
            if let Some(id) = drive_id {
                q.append_pair("driveId", id);
            }
        }
        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        let parsed: StartPageTokenResponse = parse_json_response(resp).await?;
        Ok(parsed.start_page_token)
    }

    pub async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> Result<ChangeListResponse> {
        let mut url = Url::parse(&format!("{}/changes", self.api_base))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("pageToken", page_token)
                .append_pair("supportsAllDrives", "true")
                .append_pair("includeItemsFromAllDrives", "true")
                .append_pair("includeCorpusRemovals", "true")
                .append_pair(
                    "fields",
                    &format!(
                        "nextPageToken,newStartPageToken,changes(changeType,fileId,driveId,removed,file({FILE_FIELDS}),drive(id,name,hidden))"
                    ),
                );
            if let Some(id) = drive_id {
                q.append_pair("driveId", id);
            }
        }
        let resp = self
            .send_with_retry(|| {
                self.http
                    .get(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        parse_json_response(resp).await
    }

    pub async fn initiate_create_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        content_len: u64,
    ) -> Result<String> {
        let mut url = Url::parse(&format!("{}/files", self.upload_base))?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let resp = self
            .send_with_retry(|| {
                self.http
                    .post(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .header("X-Upload-Content-Type", content_type)
                    .header("X-Upload-Content-Length", content_len.to_string())
                    .json(metadata)
            })
            .await?;
        extract_session_uri(resp).await
    }

    pub async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: u64,
        if_match: Option<&str>,
    ) -> Result<Result<String>> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.upload_base))?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let resp = self
            .send_with_retry(|| {
                let mut req = self
                    .http
                    .patch(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .header("X-Upload-Content-Type", content_type)
                    .header("X-Upload-Content-Length", content_len.to_string())
                    .json(metadata);
                if let Some(etag) = if_match {
                    req = req.header(IF_MATCH, etag);
                }
                req
            })
            .await?;
        if resp.status() == StatusCode::PRECONDITION_FAILED {
            let body = resp.text().await.unwrap_or_default();
            return Ok(Err(CoreError::Conflict {
                item_id: file_id.to_string(),
                reason: format!("precondition failed at session init (412): {body}"),
            }));
        }
        Ok(Ok(extract_session_uri(resp).await?))
    }

    /// Commits a streaming file or byte payload to an active resumable upload session URI.
    pub async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        let (body, len) = payload.into_body().await?;
        let mut req = self
            .stream_http
            .put(session_uri)
            .header(AUTHORIZATION, self.bearer())
            .header(CONTENT_TYPE, content_type)
            .header(CONTENT_LENGTH, len.to_string())
            .body(body);
        if let Some(etag) = if_match {
            req = req.header(IF_MATCH, etag);
        }

        let resp = req.send().await?;
        if resp.status() == StatusCode::PRECONDITION_FAILED {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Ok(UploadOutcome::PreconditionFailed { status, body });
        }
        let committed = parse_file_with_etag(resp).await?;
        Ok(UploadOutcome::Committed(Box::new(committed)))
    }

    /// Queries an active Google Drive resumable upload session (`Content-Range: bytes */<total>`)
    /// so interrupted uploads resume from the last confirmed byte instead of restarting from 0.
    pub async fn query_resumable_upload_status(
        &self,
        session_uri: &str,
        total_len: u64,
    ) -> Result<ResumableStatus> {
        let resp = self
            .send_with_retry(|| {
                self.http
                    .put(session_uri)
                    .header(AUTHORIZATION, self.bearer())
                    .header(CONTENT_LENGTH, "0")
                    .header(CONTENT_RANGE, format!("bytes */{total_len}"))
            })
            .await?;
        let status = resp.status();
        if status.as_u16() == 308 {
            let next_offset = resp
                .headers()
                .get(RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_committed_range_end)
                .map(|last| last.saturating_add(1))
                .unwrap_or(0);
            return Ok(ResumableStatus::Incomplete { next_offset });
        }
        if status == StatusCode::NOT_FOUND || status == StatusCode::GONE {
            return Ok(ResumableStatus::Expired);
        }
        if status.is_success() {
            let committed = parse_file_with_etag(resp).await?;
            return Ok(ResumableStatus::Completed(Box::new(committed)));
        }
        let body = resp.text().await.unwrap_or_default();
        Err(CoreError::DriveApi {
            status: status.as_u16(),
            message: body,
        })
    }

    /// Resumes streaming a file/byte payload from byte `offset` using `Content-Range`.
    pub async fn commit_resumable_upload_from_offset(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        offset: u64,
        total_len: u64,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        if offset == 0 {
            return self
                .commit_resumable_upload(session_uri, content_type, payload, if_match)
                .await;
        }
        let (body, remaining_len) = payload.into_body_from_offset(offset).await?;
        let end_inclusive = total_len.saturating_sub(1);
        let mut req = self
            .stream_http
            .put(session_uri)
            .header(AUTHORIZATION, self.bearer())
            .header(CONTENT_TYPE, content_type)
            .header(CONTENT_LENGTH, remaining_len.to_string())
            .header(
                CONTENT_RANGE,
                format!("bytes {offset}-{end_inclusive}/{total_len}"),
            )
            .body(body);
        if let Some(etag) = if_match {
            req = req.header(IF_MATCH, etag);
        }
        let resp = req.send().await?;
        if resp.status() == StatusCode::PRECONDITION_FAILED {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Ok(UploadOutcome::PreconditionFailed { status, body });
        }
        let committed = parse_file_with_etag(resp).await?;
        Ok(UploadOutcome::Committed(Box::new(committed)))
    }

    pub async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: UploadPayload,
    ) -> Result<FileWithEtag> {
        let len = payload.len_bytes()?;
        let session = self
            .initiate_create_resumable(metadata, content_type, len)
            .await?;
        match self
            .commit_resumable_upload(&session, content_type, payload, None)
            .await?
        {
            UploadOutcome::Committed(file) => Ok(*file),
            UploadOutcome::PreconditionFailed { status, body } => Err(CoreError::DriveApi {
                status,
                message: body,
            }),
        }
    }

    pub async fn trash_file(&self, file_id: &str) -> Result<FileWithEtag> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);
        let body = UpdateFileMetadata {
            trashed: Some(true),
            ..Default::default()
        };
        let resp = self
            .send_with_retry(|| {
                self.http
                    .patch(url.clone())
                    .header(AUTHORIZATION, self.bearer())
                    .json(&body)
            })
            .await?;
        parse_file_with_etag(resp).await
    }

    /// Permanent delete (intended only for cleaning up Phase 0 probe artifacts).
    pub async fn delete_file_permanent(&self, file_id: &str) -> Result<()> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true");
        let resp = self
            .send_with_retry(|| {
                self.http
                    .delete(url.clone())
                    .header(AUTHORIZATION, self.bearer())
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::DriveApi {
                status: status.as_u16(),
                message: body,
            });
        }
        Ok(())
    }
}

#[async_trait]
impl DriveApi for DriveClient {
    async fn about(&self) -> Result<AboutResponse> {
        self.about().await
    }

    async fn list_files(&self, params: &ListFilesParams) -> Result<FileListResponse> {
        self.list_files(params).await
    }

    async fn get_file(&self, file_id: &str) -> Result<FileWithEtag> {
        self.get_file(file_id).await
    }

    async fn download_file(&self, file_id: &str) -> Result<Bytes> {
        self.download_file(file_id).await
    }

    async fn download_range(&self, file_id: &str, start: u64, end_inclusive: u64) -> Result<Bytes> {
        self.download_range(file_id, start, end_inclusive).await
    }

    async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        self.download_stream(file_id).await
    }

    async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse> {
        self.list_revisions(file_id).await
    }

    async fn download_revision_stream(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        self.download_revision_stream(file_id, revision_id).await
    }

    async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse> {
        self.generate_ids(count).await
    }

    async fn list_shared_drives(&self, page_token: Option<&str>) -> Result<DriveListResponse> {
        self.list_shared_drives(page_token).await
    }

    async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String> {
        self.get_start_page_token(drive_id).await
    }

    async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> Result<ChangeListResponse> {
        self.list_changes(page_token, drive_id).await
    }

    async fn create_folder(&self, metadata: &CreateFileMetadata) -> Result<FileWithEtag> {
        self.create_folder(metadata).await
    }

    async fn update_metadata(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        add_parents: Option<&str>,
        remove_parents: Option<&str>,
    ) -> Result<FileWithEtag> {
        self.update_metadata(file_id, metadata, add_parents, remove_parents)
            .await
    }

    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: UploadPayload,
    ) -> Result<FileWithEtag> {
        self.create_file_resumable(metadata, content_type, payload)
            .await
    }

    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: u64,
        if_match: Option<&str>,
    ) -> Result<Result<String>> {
        self.initiate_update_resumable(file_id, metadata, content_type, content_len, if_match)
            .await
    }

    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        self.commit_resumable_upload(session_uri, content_type, payload, if_match)
            .await
    }

    async fn query_resumable_upload_status(
        &self,
        session_uri: &str,
        total_len: u64,
    ) -> Result<ResumableStatus> {
        self.query_resumable_upload_status(session_uri, total_len)
            .await
    }

    async fn commit_resumable_upload_from_offset(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        offset: u64,
        total_len: u64,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        self.commit_resumable_upload_from_offset(
            session_uri,
            content_type,
            payload,
            offset,
            total_len,
            if_match,
        )
        .await
    }

    async fn trash_file(&self, file_id: &str) -> Result<FileWithEtag> {
        self.trash_file(file_id).await
    }

    async fn delete_file_permanent(&self, file_id: &str) -> Result<()> {
        self.delete_file_permanent(file_id).await
    }
}

fn parse_committed_range_end(hdr: &str) -> Option<u64> {
    let range = hdr.strip_prefix("bytes=")?;
    let (_, end_str) = range.split_once('-')?;
    end_str.trim().parse::<u64>().ok()
}

fn parse_retry_after(resp: &Response) -> Option<Duration> {
    let val = resp.headers().get(RETRY_AFTER)?.to_str().ok()?.trim();
    val.parse::<u64>()
        .ok()
        .map(|secs| Duration::from_secs(secs.min(30)))
}

async fn extract_session_uri(resp: Response) -> Result<String> {
    let status = resp.status();
    let location = resp
        .headers()
        .get(LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(CoreError::DriveApi {
            status: status.as_u16(),
            message: body,
        });
    }
    location.ok_or_else(|| CoreError::DriveApi {
        status: status.as_u16(),
        message: "resumable initiation succeeded without Location header".into(),
    })
}

async fn parse_json_response<T: serde::de::DeserializeOwned>(resp: Response) -> Result<T> {
    let status = resp.status();
    let body = resp.text().await?;
    if !status.is_success() {
        return Err(CoreError::DriveApi {
            status: status.as_u16(),
            message: body,
        });
    }
    Ok(serde_json::from_str(&body)?)
}

async fn parse_file_with_etag(resp: Response) -> Result<FileWithEtag> {
    let status = resp.status();
    let etag = resp
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let body = resp.text().await?;
    if !status.is_success() {
        return Err(CoreError::DriveApi {
            status: status.as_u16(),
            message: body,
        });
    }
    let file: DriveFile = serde_json::from_str(&body)?;
    Ok(FileWithEtag { file, etag })
}
