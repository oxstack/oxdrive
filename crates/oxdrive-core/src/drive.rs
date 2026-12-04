use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG, IF_MATCH, LOCATION};
use reqwest::{Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::{CoreError, Result};
use crate::model::{Capabilities, ContentVersion};

pub const GOOGLE_DRIVE_API_BASE: &str = "https://www.googleapis.com/drive/v3";
pub const GOOGLE_DRIVE_UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";

const FILE_FIELDS: &str = "id,name,mimeType,parents,driveId,size,md5Checksum,sha256Checksum,version,headRevisionId,webViewLink,trashed,modifiedTime,capabilities(canDownload,canEdit,canRename,canTrash,canAddChildren),shortcutDetails(targetId,targetMimeType,targetResourceKey)";

#[derive(Debug, Clone)]
pub struct DriveClient {
    http: Client,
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
    async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>>;
    async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse>;
    async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse>;
    async fn list_shared_drives(&self, page_token: Option<&str>) -> Result<DriveListResponse>;
    async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String>;
    async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> Result<ChangeListResponse>;
    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: Vec<u8>,
    ) -> Result<FileWithEtag>;
    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: usize,
        if_match: Option<&str>,
    ) -> Result<Result<String>>;
    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: Vec<u8>,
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
        Self {
            http: Client::new(),
            access_token: access_token.into(),
            api_base: api_base.into().trim_end_matches('/').to_string(),
            upload_base: upload_base.into().trim_end_matches('/').to_string(),
        }
    }

    fn bearer(&self) -> String {
        format!("Bearer {}", self.access_token)
    }

    pub async fn about(&self) -> Result<AboutResponse> {
        let mut url = Url::parse(&format!("{}/about", self.api_base))?;
        url.query_pairs_mut().append_pair(
            "fields",
            "user(displayName,emailAddress,permissionId),storageQuota",
        );
        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
            .await?;
        parse_json_response(resp).await
    }

    pub async fn get_file(&self, file_id: &str) -> Result<FileWithEtag> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
            .await?;
        parse_file_with_etag(resp).await
    }

    pub async fn download_file(&self, file_id: &str) -> Result<Bytes> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("alt", "media")
            .append_pair("supportsAllDrives", "true");

        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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

    pub async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("alt", "media")
            .append_pair("supportsAllDrives", "true");

        let mut resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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

    pub async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse> {
        let mut url = Url::parse(&format!("{}/files/{file_id}/revisions", self.api_base))?;
        url.query_pairs_mut().append_pair(
            "fields",
            "nextPageToken,revisions(id,mimeType,modifiedTime,md5Checksum,size)",
        );

        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
            .await?;
        parse_json_response(resp).await
    }

    pub async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse> {
        let mut url = Url::parse(&format!("{}/files/generateIds", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("count", &count.to_string())
            .append_pair("space", "drive");

        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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
            .http
            .get(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
            .await?;
        parse_json_response(resp).await
    }

    /// Initiates a resumable create session and returns the upload session URI.
    pub async fn initiate_create_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        content_len: usize,
    ) -> Result<String> {
        let mut url = Url::parse(&format!("{}/files", self.upload_base))?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let resp = self
            .http
            .post(url)
            .header(AUTHORIZATION, self.bearer())
            .header("X-Upload-Content-Type", content_type)
            .header("X-Upload-Content-Length", content_len.to_string())
            .json(metadata)
            .send()
            .await?;
        extract_session_uri(resp).await
    }

    /// Initiates a resumable update session on an existing file, optionally sending `If-Match`.
    pub async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: usize,
        if_match: Option<&str>,
    ) -> Result<Result<String>> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.upload_base))?;
        url.query_pairs_mut()
            .append_pair("uploadType", "resumable")
            .append_pair("supportsAllDrives", "true")
            .append_pair("fields", FILE_FIELDS);

        let mut req = self
            .http
            .patch(url)
            .header(AUTHORIZATION, self.bearer())
            .header("X-Upload-Content-Type", content_type)
            .header("X-Upload-Content-Length", content_len.to_string())
            .json(metadata);
        if let Some(etag) = if_match {
            req = req.header(IF_MATCH, etag);
        }

        let resp = req.send().await?;
        if resp.status() == StatusCode::PRECONDITION_FAILED {
            let body = resp.text().await.unwrap_or_default();
            return Ok(Err(CoreError::Conflict {
                item_id: file_id.to_string(),
                reason: format!("precondition failed at session init (412): {body}"),
            }));
        }
        Ok(Ok(extract_session_uri(resp).await?))
    }

    /// Commits bytes to an active resumable upload session URI.
    pub async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: Vec<u8>,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        let mut req = self
            .http
            .put(session_uri)
            .header(AUTHORIZATION, self.bearer())
            .header(CONTENT_TYPE, content_type)
            .header(CONTENT_LENGTH, payload.len().to_string())
            .body(payload);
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

    /// Convenience helper: create a file in Drive using the 2-step resumable upload protocol.
    pub async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: Vec<u8>,
    ) -> Result<FileWithEtag> {
        let session = self
            .initiate_create_resumable(metadata, content_type, payload.len())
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
        let resp = self
            .http
            .patch(url)
            .header(AUTHORIZATION, self.bearer())
            .json(&UpdateFileMetadata {
                trashed: Some(true),
                ..Default::default()
            })
            .send()
            .await?;
        parse_file_with_etag(resp).await
    }

    /// Permanent delete (intended only for cleaning up Phase 0 probe artifacts).
    pub async fn delete_file_permanent(&self, file_id: &str) -> Result<()> {
        let mut url = Url::parse(&format!("{}/files/{file_id}", self.api_base))?;
        url.query_pairs_mut()
            .append_pair("supportsAllDrives", "true");
        let resp = self
            .http
            .delete(url)
            .header(AUTHORIZATION, self.bearer())
            .send()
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

    async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        self.download_stream(file_id).await
    }

    async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse> {
        self.list_revisions(file_id).await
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

    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: Vec<u8>,
    ) -> Result<FileWithEtag> {
        self.create_file_resumable(metadata, content_type, payload)
            .await
    }

    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: usize,
        if_match: Option<&str>,
    ) -> Result<Result<String>> {
        self.initiate_update_resumable(file_id, metadata, content_type, content_len, if_match)
            .await
    }

    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: Vec<u8>,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        self.commit_resumable_upload(session_uri, content_type, payload, if_match)
            .await
    }

    async fn trash_file(&self, file_id: &str) -> Result<FileWithEtag> {
        self.trash_file(file_id).await
    }

    async fn delete_file_permanent(&self, file_id: &str) -> Result<()> {
        self.delete_file_permanent(file_id).await
    }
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
