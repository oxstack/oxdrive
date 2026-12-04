use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use sha2::{Digest, Sha256};

use crate::drive::{
    AboutResponse, AboutUser, ChangeItem, ChangeListResponse, CreateFileMetadata, DriveApi,
    DriveCapabilitiesDto, DriveFile, DriveListResponse, DriveRevision, FileListResponse,
    FileWithEtag, GeneratedIdsResponse, ListFilesParams, ResumableStatus, RevisionListResponse,
    SharedDrive, ShortcutDetailsDto, StorageQuota, UpdateFileMetadata, UploadOutcome,
    UploadPayload,
};
use crate::error::{CoreError, Result};

#[derive(Debug, Clone, Default)]
pub struct FaultConfig {
    /// Whether resumable upload commits enforce `If-Match` (Drive v3 defaults to no CAS).
    pub enforce_if_match: bool,
    /// Fail the next N download requests with HTTP 503.
    pub fail_next_downloads: usize,
    /// Fail a streaming download mid-transfer after sending the first chunk.
    pub fail_mid_stream: bool,
    /// Chunk size used by `download_stream` (default 64 KiB).
    pub stream_chunk_size: usize,
    /// Fail the next N change list requests with HTTP 500.
    pub fail_next_changes: usize,
    /// Maximum items returned per `list_files` page (0 = unlimited).
    pub max_list_page_size: usize,
    /// Fail the next N `list_files` crawl pages with HTTP 500.
    pub fail_next_list_files: usize,
    /// Fail a specific 1-based `list_files` call (e.g. fail page 2 after page 1 succeeds).
    pub fail_list_after_pages: Option<usize>,
    /// Return HTTP 410 (expired page token) on the next `list_changes` call.
    pub expire_next_page_token: bool,
    /// Optional delay between streaming chunks (to test concurrent FUSE non-blocking reads!).
    pub stream_chunk_delay_ms: u64,
    /// Permanently fail downloads for specific file IDs (to test hydrator per-item backoff).
    pub failing_file_ids: Vec<String>,
    /// Fail the next N write/upload calls (`create_file`, `create_folder`, `update_metadata`,
    /// `commit_resumable_upload`, `trash_file`) with HTTP 503 BEFORE applying remotely.
    pub fail_next_uploads: usize,
    /// Apply the next N write/upload calls remotely, then return a simulated lost-response
    /// transport error (HTTP 504) to test idempotent retry & pregenerated-ID recovery!
    pub lose_next_upload_response: usize,
    /// Inject a concurrent remote write `(file_id, bytes)` immediately before
    /// `commit_resumable_upload` commits on that `file_id`, exercising the no-CAS
    /// post-upload `revisions.list` interleaved-revision recovery path!
    pub interleave_remote_write: Option<(String, Bytes)>,
    /// Duplicate change items on the next `list_changes` response.
    pub duplicate_next_changes: bool,
    /// Reverse/reorder change items on the next `list_changes` response.
    pub reorder_next_changes: bool,
    /// Simulate an interrupted resumable upload that accepts only `N` bytes into the session
    /// buffer and returns a transient 503 so the client can resume from byte `N`!
    pub interrupt_upload_after_bytes: Option<usize>,
}

#[derive(Debug, Clone)]
struct StoredEntry {
    file: DriveFile,
    etag: String,
    body: Bytes,
    revisions: Vec<(DriveRevision, Bytes)>,
    shared_with_me: bool,
    owned_by_me: bool,
}

#[derive(Debug, Clone)]
struct PendingSession {
    file_id: String,
    metadata: UpdateFileMetadata,
    received: Vec<u8>,
    completed: Option<FileWithEtag>,
}

struct FakeDriveState {
    email: String,
    next_id: u64,
    next_rev: u64,
    next_session: u64,
    files: BTreeMap<String, StoredEntry>,
    shared_drives: Vec<SharedDrive>,
    changes: Vec<ChangeItem>,
    drive_changes: HashMap<String, Vec<ChangeItem>>,
    revoked_file_ids: std::collections::HashSet<String>,
    failing_shared_drives: std::collections::HashSet<String>,
    omitted_from_list: std::collections::HashSet<String>,
    sessions: HashMap<String, PendingSession>,
    faults: FaultConfig,
    range_requests: u64,
    stream_downloads: u64,
    shared_with_me_list_calls: u64,
}

/// Deterministic, in-memory Google Drive v3 simulator implementing `DriveApi`.
///
/// Supports change feeds, revision history, checksums, Shared Drives, `sharedWithMe`,
/// and configurable fault injection for Section 9 invariant testing.
pub struct FakeDrive {
    state: Mutex<FakeDriveState>,
}

impl FakeDrive {
    pub fn new(email: impl Into<String>) -> Self {
        let mut files = BTreeMap::new();
        let root_file = DriveFile {
            id: "fake-root".into(),
            name: "My Drive".into(),
            mime_type: "application/vnd.google-apps.folder".into(),
            parents: Vec::new(),
            drive_id: None,
            size: None,
            md5_checksum: None,
            sha256_checksum: None,
            version: Some("1".into()),
            head_revision_id: None,
            web_view_link: None,
            trashed: false,
            modified_time: Some(Utc::now()),
            capabilities: Some(DriveCapabilitiesDto {
                can_download: false,
                can_edit: true,
                can_rename: false,
                can_trash: false,
                can_add_children: true,
            }),
            shortcut_details: None,
        };
        files.insert(
            "fake-root".into(),
            StoredEntry {
                file: root_file,
                etag: "\"fake-root-v1\"".into(),
                body: Bytes::new(),
                revisions: Vec::new(),
                shared_with_me: false,
                owned_by_me: true,
            },
        );
        Self {
            state: Mutex::new(FakeDriveState {
                email: email.into(),
                next_id: 1,
                next_rev: 1,
                next_session: 1,
                files,
                shared_drives: Vec::new(),
                changes: Vec::new(),
                drive_changes: HashMap::new(),
                revoked_file_ids: std::collections::HashSet::new(),
                failing_shared_drives: std::collections::HashSet::new(),
                omitted_from_list: std::collections::HashSet::new(),
                sessions: HashMap::new(),
                faults: FaultConfig::default(),
                range_requests: 0,
                stream_downloads: 0,
                shared_with_me_list_calls: 0,
            }),
        }
    }

    pub fn shared_with_me_list_call_count(&self) -> u64 {
        self.state.lock().unwrap().shared_with_me_list_calls
    }

    pub fn remove_shared_drive(&self, drive_id: &str) {
        let mut s = self.state.lock().unwrap();
        s.shared_drives.retain(|d| d.id != drive_id);
    }

    pub fn set_fail_shared_drive(&self, drive_id: &str, fail: bool) {
        let mut s = self.state.lock().unwrap();
        if fail {
            s.failing_shared_drives.insert(drive_id.to_string());
        } else {
            s.failing_shared_drives.remove(drive_id);
        }
    }

    pub fn set_omit_from_list(&self, file_id: &str, omit: bool) {
        let mut s = self.state.lock().unwrap();
        if omit {
            s.omitted_from_list.insert(file_id.to_string());
        } else {
            s.omitted_from_list.remove(file_id);
        }
    }

    /// Seeds an accessible file reachable only via `files.get(id)` (omitted from `files.list`
    /// listings), simulating an external link-shared shortcut target outside the replica.
    pub fn seed_external_file(
        &self,
        id: impl Into<String>,
        name: impl Into<String>,
        body: impl Into<Bytes>,
    ) -> DriveFile {
        let f = self.seed_direct_share(
            Some(id.into()),
            name,
            "text/plain",
            None,
            vec!["external-parent".into()],
            body,
            DriveCapabilitiesDto {
                can_download: true,
                can_edit: false,
                can_rename: false,
                can_trash: false,
                can_add_children: false,
            },
        );
        self.set_omit_from_list(&f.id, true);
        f
    }

    pub fn range_request_count(&self) -> u64 {
        self.state.lock().unwrap().range_requests
    }

    pub fn stream_download_count(&self) -> u64 {
        self.state.lock().unwrap().stream_downloads
    }

    pub fn root_id(&self) -> &'static str {
        "fake-root"
    }

    pub fn set_faults(&self, faults: FaultConfig) {
        self.state.lock().unwrap().faults = faults;
    }

    pub fn add_shared_drive(&self, id: impl Into<String>, name: impl Into<String>) {
        let id = id.into();
        let name = name.into();
        let mut s = self.state.lock().unwrap();
        s.shared_drives.push(SharedDrive {
            id: id.clone(),
            name,
            hidden: false,
        });
        s.drive_changes.entry(id).or_default();
    }

    /// Seeds a file or folder inside a member Shared Drive (emitted on that drive's dedicated
    /// `changes.list(driveId=...)` feed, NOT on the user feed!).
    #[allow(clippy::too_many_arguments)]
    pub fn seed_shared_drive_file(
        &self,
        drive_id: &str,
        id: Option<String>,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        parents: Vec<String>,
        body: impl Into<Bytes>,
        capabilities: DriveCapabilitiesDto,
    ) -> DriveFile {
        let mut s = self.state.lock().unwrap();
        let file_id = id.unwrap_or_else(|| {
            let n = s.next_id;
            s.next_id += 1;
            format!("fake-sd-file-{n}")
        });
        let rev_id = {
            let r = s.next_rev;
            s.next_rev += 1;
            format!("rev-{r}")
        };
        let body = body.into();
        let is_folder = mime_type.into();
        let sha256 = if is_folder == "application/vnd.google-apps.folder" {
            None
        } else {
            Some(hex::encode(Sha256::digest(&body)))
        };
        let now = Utc::now();
        let file = DriveFile {
            id: file_id.clone(),
            name: name.into(),
            mime_type: is_folder.clone(),
            parents,
            drive_id: Some(drive_id.to_string()),
            size: if is_folder == "application/vnd.google-apps.folder" {
                None
            } else {
                Some(body.len().to_string())
            },
            md5_checksum: None,
            sha256_checksum: sha256,
            version: Some("1".into()),
            head_revision_id: if is_folder == "application/vnd.google-apps.folder" {
                None
            } else {
                Some(rev_id.clone())
            },
            web_view_link: Some(format!("https://drive.google.com/file/d/{file_id}/view")),
            trashed: false,
            modified_time: Some(now),
            capabilities: Some(capabilities),
            shortcut_details: None,
        };
        let revisions = if is_folder == "application/vnd.google-apps.folder" {
            Vec::new()
        } else {
            vec![(
                DriveRevision {
                    id: rev_id,
                    mime_type: Some(file.mime_type.clone()),
                    modified_time: Some(now),
                    md5_checksum: None,
                    size: file.size.clone(),
                },
                body.clone(),
            )]
        };
        let etag = format!("\"{file_id}-v1\"");
        s.files.insert(
            file_id.clone(),
            StoredEntry {
                file: file.clone(),
                etag,
                body,
                revisions,
                shared_with_me: false,
                owned_by_me: false,
            },
        );
        s.drive_changes
            .entry(drive_id.to_string())
            .or_default()
            .push(ChangeItem {
                change_type: Some("file".into()),
                file_id: Some(file_id),
                drive_id: Some(drive_id.to_string()),
                removed: false,
                file: Some(file.clone()),
                drive: None,
            });
        file
    }

    /// Seeds a direct non-member share or inaccessible-parent item visible via `sharedWithMe`.
    #[allow(clippy::too_many_arguments)]
    pub fn seed_direct_share(
        &self,
        id: Option<String>,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        foreign_drive_id: Option<String>,
        parents: Vec<String>,
        body: impl Into<Bytes>,
        capabilities: DriveCapabilitiesDto,
    ) -> DriveFile {
        let mut s = self.state.lock().unwrap();
        let file_id = id.unwrap_or_else(|| {
            let n = s.next_id;
            s.next_id += 1;
            format!("fake-share-{n}")
        });
        let rev_id = {
            let r = s.next_rev;
            s.next_rev += 1;
            format!("rev-{r}")
        };
        let body = body.into();
        let mime = mime_type.into();
        let is_folder = mime == "application/vnd.google-apps.folder";
        let sha256 = if is_folder {
            None
        } else {
            Some(hex::encode(Sha256::digest(&body)))
        };
        let now = Utc::now();
        let file = DriveFile {
            id: file_id.clone(),
            name: name.into(),
            mime_type: mime,
            parents,
            drive_id: foreign_drive_id.clone(),
            size: if is_folder {
                None
            } else {
                Some(body.len().to_string())
            },
            md5_checksum: None,
            sha256_checksum: sha256,
            version: Some("1".into()),
            head_revision_id: if is_folder {
                None
            } else {
                Some(rev_id.clone())
            },
            web_view_link: Some(format!("https://drive.google.com/file/d/{file_id}/view")),
            trashed: false,
            modified_time: Some(now),
            capabilities: Some(capabilities),
            shortcut_details: None,
        };
        let revisions = if is_folder {
            Vec::new()
        } else {
            vec![(
                DriveRevision {
                    id: rev_id,
                    mime_type: Some(file.mime_type.clone()),
                    modified_time: Some(now),
                    md5_checksum: None,
                    size: file.size.clone(),
                },
                body.clone(),
            )]
        };
        let etag = format!("\"{file_id}-v1\"");
        s.files.insert(
            file_id.clone(),
            StoredEntry {
                file: file.clone(),
                etag,
                body,
                revisions,
                shared_with_me: true,
                owned_by_me: false,
            },
        );
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id),
            drive_id: foreign_drive_id,
            removed: false,
            file: Some(file.clone()),
            drive: None,
        });
        file
    }

    /// Seeds a Google Drive shortcut pointing to `target_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn seed_shortcut(
        &self,
        id: Option<String>,
        name: impl Into<String>,
        parents: Vec<String>,
        drive_id: Option<String>,
        target_id: impl Into<String>,
        target_mime_type: Option<String>,
        shared_with_me: bool,
    ) -> DriveFile {
        let mut s = self.state.lock().unwrap();
        let file_id = id.unwrap_or_else(|| {
            let n = s.next_id;
            s.next_id += 1;
            format!("fake-shortcut-{n}")
        });
        let now = Utc::now();
        let file = DriveFile {
            id: file_id.clone(),
            name: name.into(),
            mime_type: "application/vnd.google-apps.shortcut".into(),
            parents,
            drive_id: drive_id.clone(),
            size: None,
            md5_checksum: None,
            sha256_checksum: None,
            version: Some("1".into()),
            head_revision_id: None,
            web_view_link: Some(format!("https://drive.google.com/file/d/{file_id}/view")),
            trashed: false,
            modified_time: Some(now),
            capabilities: Some(DriveCapabilitiesDto {
                can_download: true,
                can_edit: false,
                can_rename: true,
                can_trash: true,
                can_add_children: false,
            }),
            shortcut_details: Some(ShortcutDetailsDto {
                target_id: target_id.into(),
                target_mime_type,
                target_resource_key: None,
            }),
        };
        let etag = format!("\"{file_id}-v1\"");
        s.files.insert(
            file_id.clone(),
            StoredEntry {
                file: file.clone(),
                etag,
                body: Bytes::new(),
                revisions: Vec::new(),
                shared_with_me,
                owned_by_me: !shared_with_me && drive_id.is_none(),
            },
        );
        let ch = ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id),
            drive_id: drive_id.clone(),
            removed: false,
            file: Some(file.clone()),
            drive: None,
        };
        if let Some(did) = drive_id
            && s.drive_changes.contains_key(&did)
        {
            s.drive_changes.get_mut(&did).unwrap().push(ch);
        } else {
            s.changes.push(ch);
        }
        file
    }

    /// Simulates revoking the user's access to `file_id`: emits `removed = true` on its feed
    /// and causes subsequent Drive API calls for `file_id` to fail with HTTP 403!
    pub fn revoke_access(&self, file_id: &str) {
        let mut s = self.state.lock().unwrap();
        s.revoked_file_ids.insert(file_id.to_string());
        let drive_id = if let Some(entry) = s.files.get_mut(file_id) {
            entry.shared_with_me = false;
            entry.file.drive_id.clone()
        } else {
            None
        };
        let ch = ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.to_string()),
            drive_id: drive_id.clone(),
            removed: true,
            file: None,
            drive: None,
        };
        if let Some(did) = drive_id
            && s.drive_changes.contains_key(&did)
        {
            s.drive_changes.get_mut(&did).unwrap().push(ch);
        } else {
            s.changes.push(ch);
        }
    }

    /// Simulates Google Drive pruning the oldest revision of `file_id` (to test pruned-base
    /// revision conflict detection!).
    pub fn prune_oldest_revision(&self, file_id: &str) {
        let mut s = self.state.lock().unwrap();
        if let Some(entry) = s.files.get_mut(file_id)
            && entry.revisions.len() > 1
        {
            entry.revisions.remove(0);
        }
    }

    /// Updates the Drive capability flags for `file_id` (and emits a change event).
    pub fn set_file_capabilities(&self, file_id: &str, caps: DriveCapabilitiesDto) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        let entry = s
            .files
            .get_mut(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        entry.file.capabilities = Some(caps);
        let updated = entry.file.clone();
        let ch = ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.to_string()),
            drive_id: updated.drive_id.clone(),
            removed: false,
            file: Some(updated.clone()),
            drive: None,
        };
        if let Some(did) = updated.drive_id
            && s.drive_changes.contains_key(&did)
        {
            s.drive_changes.get_mut(&did).unwrap().push(ch);
        } else {
            s.changes.push(ch);
        }
        Ok(())
    }

    /// Returns the raw remote body for a given `file_id` (for simulator invariant assertions).
    pub fn get_body(&self, file_id: &str) -> Option<Bytes> {
        let s = self.state.lock().unwrap();
        s.files.get(file_id).map(|e| e.body.clone())
    }

    /// Returns all SHA-256 checksums across every live file AND every historical revision
    /// ever committed on `FakeDrive` (so simulator tests can verify Invariant 1 even when a
    /// clean remote edit later supersedes an already-acknowledged local save!).
    pub fn all_revision_shas(&self) -> std::collections::HashSet<String> {
        let s = self.state.lock().unwrap();
        let mut shas = std::collections::HashSet::new();
        for (id, e) in &s.files {
            if id == "fake-root" || e.shared_with_me {
                continue;
            }
            shas.insert(hex::encode(Sha256::digest(&e.body)));
            for (_, rev_body) in &e.revisions {
                shas.insert(hex::encode(Sha256::digest(rev_body)));
            }
        }
        shas
    }

    /// Returns a snapshot of all non-trashed, non-root files in `FakeDrive` `(file_id -> (DriveFile, Bytes))`.
    pub fn snapshot_live_files(&self) -> BTreeMap<String, (DriveFile, Bytes)> {
        let s = self.state.lock().unwrap();
        s.files
            .iter()
            .filter(|(id, e)| id.as_str() != "fake-root" && !e.file.trashed && !e.shared_with_me)
            .map(|(id, e)| (id.clone(), (e.file.clone(), e.body.clone())))
            .collect()
    }

    /// Directly seeds a folder on the simulated Drive.
    pub fn seed_folder(
        &self,
        id: Option<String>,
        name: impl Into<String>,
        parents: Vec<String>,
    ) -> DriveFile {
        let mut s = self.state.lock().unwrap();
        let file_id = id.unwrap_or_else(|| {
            let n = s.next_id;
            s.next_id += 1;
            format!("fake-folder-{n}")
        });
        let now = Utc::now();
        let file = DriveFile {
            id: file_id.clone(),
            name: name.into(),
            mime_type: "application/vnd.google-apps.folder".into(),
            parents,
            drive_id: None,
            size: None,
            md5_checksum: None,
            sha256_checksum: None,
            version: Some("1".into()),
            head_revision_id: None,
            web_view_link: Some(format!("https://drive.google.com/drive/folders/{file_id}")),
            trashed: false,
            modified_time: Some(now),
            capabilities: Some(DriveCapabilitiesDto {
                can_download: false,
                can_edit: true,
                can_rename: true,
                can_trash: true,
                can_add_children: true,
            }),
            shortcut_details: None,
        };
        let etag = format!("\"{file_id}-v1\"");
        s.files.insert(
            file_id.clone(),
            StoredEntry {
                file: file.clone(),
                etag,
                body: Bytes::new(),
                revisions: Vec::new(),
                shared_with_me: false,
                owned_by_me: true,
            },
        );
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id),
            drive_id: None,
            removed: false,
            file: Some(file.clone()),
            drive: None,
        });
        file
    }

    /// Directly seeds a file owned by `me` (or sharedWithMe) on the simulated Drive.
    pub fn seed_file(
        &self,
        id: Option<String>,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        parents: Vec<String>,
        body: impl Into<Bytes>,
        shared_with_me: bool,
    ) -> DriveFile {
        self.seed_file_with_owner(
            id,
            name,
            mime_type,
            parents,
            body,
            shared_with_me,
            !shared_with_me,
        )
    }

    /// Seeds a file with explicit ownership (e.g. a collaborator-owned file inside one of your folders!).
    #[allow(clippy::too_many_arguments)]
    pub fn seed_file_with_owner(
        &self,
        id: Option<String>,
        name: impl Into<String>,
        mime_type: impl Into<String>,
        parents: Vec<String>,
        body: impl Into<Bytes>,
        shared_with_me: bool,
        owned_by_me: bool,
    ) -> DriveFile {
        let mut s = self.state.lock().unwrap();
        let file_id = id.unwrap_or_else(|| {
            let n = s.next_id;
            s.next_id += 1;
            format!("fake-file-{n}")
        });
        let rev_id = {
            let r = s.next_rev;
            s.next_rev += 1;
            format!("rev-{r}")
        };
        let body = body.into();
        let sha256 = hex::encode(Sha256::digest(&body));
        let now = Utc::now();
        let file = DriveFile {
            id: file_id.clone(),
            name: name.into(),
            mime_type: mime_type.into(),
            parents,
            drive_id: None,
            size: Some(body.len().to_string()),
            md5_checksum: None,
            sha256_checksum: Some(sha256),
            version: Some("1".into()),
            head_revision_id: Some(rev_id.clone()),
            web_view_link: Some(format!("https://drive.google.com/file/d/{file_id}/view")),
            trashed: false,
            modified_time: Some(now),
            capabilities: Some(DriveCapabilitiesDto {
                can_download: true,
                can_edit: !shared_with_me,
                can_rename: !shared_with_me,
                can_trash: !shared_with_me,
                can_add_children: !shared_with_me,
            }),
            shortcut_details: None,
        };
        let rev = DriveRevision {
            id: rev_id,
            mime_type: Some(file.mime_type.clone()),
            modified_time: Some(now),
            md5_checksum: None,
            size: file.size.clone(),
        };
        let etag = format!("\"{file_id}-v1\"");
        s.files.insert(
            file_id.clone(),
            StoredEntry {
                file: file.clone(),
                etag,
                body: body.clone(),
                revisions: vec![(rev, body)],
                shared_with_me,
                owned_by_me,
            },
        );
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id),
            drive_id: None,
            removed: false,
            file: Some(file.clone()),
            drive: None,
        });
        file
    }

    /// Simulates a concurrent remote content update by another client.
    pub fn remote_update_body(
        &self,
        file_id: &str,
        new_body: impl Into<Bytes>,
    ) -> Result<DriveFile> {
        let mut s = self.state.lock().unwrap();
        let rev_id = {
            let r = s.next_rev;
            s.next_rev += 1;
            format!("rev-{r}")
        };
        let entry = s
            .files
            .get_mut(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        let new_body = new_body.into();
        let sha256 = hex::encode(Sha256::digest(&new_body));
        let next_ver = entry.file.parsed_version().unwrap_or(1) + 1;
        let now = Utc::now();

        entry.body = new_body.clone();
        entry.file.size = Some(new_body.len().to_string());
        entry.file.sha256_checksum = Some(sha256);
        entry.file.version = Some(next_ver.to_string());
        entry.file.head_revision_id = Some(rev_id.clone());
        entry.file.modified_time = Some(now);
        entry.etag = format!("\"{file_id}-v{next_ver}\"");
        entry.revisions.push((
            DriveRevision {
                id: rev_id,
                mime_type: Some(entry.file.mime_type.clone()),
                modified_time: Some(now),
                md5_checksum: None,
                size: entry.file.size.clone(),
            },
            new_body,
        ));
        let updated = entry.file.clone();
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.into()),
            drive_id: updated.drive_id.clone(),
            removed: false,
            file: Some(updated.clone()),
            drive: None,
        });
        Ok(updated)
    }

    /// Simulates moving a file remotely to a new parent (including an unknown/inaccessible parent!).
    pub fn remote_move(
        &self,
        file_id: &str,
        new_parents: Vec<String>,
        new_name: Option<String>,
    ) -> Result<DriveFile> {
        let mut s = self.state.lock().unwrap();
        let entry = s
            .files
            .get_mut(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        entry.file.parents = new_parents;
        if let Some(n) = new_name {
            entry.file.name = n;
        }
        let next_ver = entry.file.parsed_version().unwrap_or(1) + 1;
        entry.file.version = Some(next_ver.to_string());
        entry.file.modified_time = Some(Utc::now());
        let updated = entry.file.clone();
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.into()),
            drive_id: updated.drive_id.clone(),
            removed: false,
            file: Some(updated.clone()),
            drive: None,
        });
        Ok(updated)
    }
}

#[async_trait]
impl DriveApi for FakeDrive {
    async fn about(&self) -> Result<AboutResponse> {
        let s = self.state.lock().unwrap();
        let usage: u64 = s.files.values().map(|e| e.body.len() as u64).sum();
        Ok(AboutResponse {
            user: AboutUser {
                display_name: Some("Fake User".into()),
                email_address: s.email.clone(),
                permission_id: Some("fake-perm-1".into()),
            },
            storage_quota: Some(StorageQuota {
                limit: Some((15 * 1024 * 1024 * 1024u64).to_string()),
                usage: Some(usage.to_string()),
                usage_in_drive: Some(usage.to_string()),
                usage_in_drive_trash: Some("0".into()),
            }),
        })
    }

    async fn list_files(&self, params: &ListFilesParams) -> Result<FileListResponse> {
        let mut s = self.state.lock().unwrap();
        if s.faults.fail_next_list_files > 0 {
            s.faults.fail_next_list_files -= 1;
            return Err(CoreError::DriveApi {
                status: 500,
                message: "injected list_files fault".into(),
            });
        }
        if let Some(after) = s.faults.fail_list_after_pages {
            if after == 0 {
                s.faults.fail_list_after_pages = None;
                return Err(CoreError::DriveApi {
                    status: 500,
                    message: "injected mid-crawl page fault".into(),
                });
            }
            s.faults.fail_list_after_pages = Some(after - 1);
        }
        let want_shared = params
            .query
            .as_deref()
            .is_some_and(|q| q.contains("sharedWithMe"));
        if want_shared {
            s.shared_with_me_list_calls += 1;
        }
        let want_only_owned = params
            .query
            .as_deref()
            .is_some_and(|q| q.contains("'me' in owners"));
        let want_drive = (params.corpora.as_deref() == Some("drive"))
            .then_some(params.drive_id.as_deref())
            .flatten();
        if let Some(did) = want_drive
            && s.failing_shared_drives.contains(did)
        {
            return Err(CoreError::DriveApi {
                status: 500,
                message: format!("injected shared drive failure for {did}"),
            });
        }
        let all_files: Vec<DriveFile> = s
            .files
            .values()
            .filter(|e| e.file.id != "fake-root")
            .filter(|e| !e.file.trashed)
            .filter(|e| !s.revoked_file_ids.contains(&e.file.id))
            .filter(|e| !s.omitted_from_list.contains(&e.file.id))
            .filter(|e| {
                if let Some(did) = want_drive {
                    e.file.drive_id.as_deref() == Some(did) && e.file.id != did
                } else if want_shared {
                    e.shared_with_me
                } else if want_only_owned {
                    e.owned_by_me && !e.shared_with_me && e.file.drive_id.is_none()
                } else {
                    !e.shared_with_me && e.file.drive_id.is_none()
                }
            })
            .map(|e| e.file.clone())
            .collect();

        let start = params
            .page_token
            .as_deref()
            .and_then(|t| t.parse::<usize>().ok())
            .unwrap_or(0);
        let page_cap = if s.faults.max_list_page_size > 0 {
            s.faults.max_list_page_size
        } else {
            params.page_size.unwrap_or(1000) as usize
        };
        let end = (start + page_cap).min(all_files.len());
        let files = if start < all_files.len() {
            all_files[start..end].to_vec()
        } else {
            Vec::new()
        };
        let next_page_token = if end < all_files.len() {
            Some(end.to_string())
        } else {
            None
        };
        Ok(FileListResponse {
            files,
            next_page_token,
            incomplete_search: false,
        })
    }

    async fn get_file(&self, file_id: &str) -> Result<FileWithEtag> {
        let s = self.state.lock().unwrap();
        if s.revoked_file_ids.contains(file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {file_id}"),
            });
        }
        let resolved_id = if file_id == "root" {
            "fake-root"
        } else {
            file_id
        };
        let entry = s
            .files
            .get(resolved_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        Ok(FileWithEtag {
            file: entry.file.clone(),
            etag: Some(entry.etag.clone()),
        })
    }

    async fn download_file(&self, file_id: &str) -> Result<Bytes> {
        let mut s = self.state.lock().unwrap();
        if s.revoked_file_ids.contains(file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {file_id}"),
            });
        }
        if s.faults.failing_file_ids.iter().any(|id| id == file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: "injected per-file permanent download failure".into(),
            });
        }
        if s.faults.fail_next_downloads > 0 {
            s.faults.fail_next_downloads -= 1;
            return Err(CoreError::DriveApi {
                status: 503,
                message: "injected download fault".into(),
            });
        }
        let entry = s
            .files
            .get(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        Ok(entry.body.clone())
    }

    async fn download_range(&self, file_id: &str, start: u64, end_inclusive: u64) -> Result<Bytes> {
        let mut s = self.state.lock().unwrap();
        if s.faults.failing_file_ids.iter().any(|id| id == file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: "injected per-file permanent download failure".into(),
            });
        }
        if s.faults.fail_next_downloads > 0 {
            s.faults.fail_next_downloads -= 1;
            return Err(CoreError::DriveApi {
                status: 503,
                message: "injected range download fault".into(),
            });
        }
        s.range_requests += 1;
        let entry = s
            .files
            .get(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        let start_idx = (start as usize).min(entry.body.len());
        let end_excl = (end_inclusive.saturating_add(1) as usize).min(entry.body.len());
        if start_idx >= end_excl {
            return Ok(Bytes::new());
        }
        Ok(entry.body.slice(start_idx..end_excl))
    }

    async fn download_stream(
        &self,
        file_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        let (body, chunk_size, fail_mid, delay_ms) = {
            let mut s = self.state.lock().unwrap();
            if s.revoked_file_ids.contains(file_id) {
                return Err(CoreError::DriveApi {
                    status: 403,
                    message: format!("access revoked for {file_id}"),
                });
            }
            if s.faults.failing_file_ids.iter().any(|id| id == file_id) {
                return Err(CoreError::DriveApi {
                    status: 403,
                    message: "injected per-file permanent download failure".into(),
                });
            }
            if s.faults.fail_next_downloads > 0 {
                s.faults.fail_next_downloads -= 1;
                return Err(CoreError::DriveApi {
                    status: 503,
                    message: "injected download fault".into(),
                });
            }
            s.stream_downloads += 1;
            let entry = s
                .files
                .get(file_id)
                .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
            let chunk_size = if s.faults.stream_chunk_size == 0 {
                64 * 1024
            } else {
                s.faults.stream_chunk_size
            };
            (
                entry.body.clone(),
                chunk_size,
                s.faults.fail_mid_stream,
                s.faults.stream_chunk_delay_ms,
            )
        };

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let mut offset = 0usize;
            while offset < body.len() {
                if delay_ms > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                let end = (offset + chunk_size).min(body.len());
                let chunk = body.slice(offset..end);
                if tx.send(Ok(chunk)).await.is_err() {
                    return;
                }
                offset = end;
                if fail_mid && offset < body.len() {
                    let _ = tx
                        .send(Err(CoreError::DriveApi {
                            status: 503,
                            message: "injected mid-stream failure".into(),
                        }))
                        .await;
                    return;
                }
            }
        });
        Ok(rx)
    }

    async fn list_revisions(&self, file_id: &str) -> Result<RevisionListResponse> {
        let s = self.state.lock().unwrap();
        let entry = s
            .files
            .get(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        Ok(RevisionListResponse {
            revisions: entry.revisions.iter().map(|(r, _)| r.clone()).collect(),
            next_page_token: None,
        })
    }

    async fn download_revision_stream(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> Result<tokio::sync::mpsc::Receiver<Result<Bytes>>> {
        let (body, chunk_size) = {
            let s = self.state.lock().unwrap();
            let entry = s
                .files
                .get(file_id)
                .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
            let (_, rev_body) = entry
                .revisions
                .iter()
                .find(|(r, _)| r.id == revision_id)
                .ok_or_else(|| CoreError::NotFound(format!("{file_id}@{revision_id}")))?;
            let chunk_size = if s.faults.stream_chunk_size == 0 {
                64 * 1024
            } else {
                s.faults.stream_chunk_size
            };
            (rev_body.clone(), chunk_size)
        };
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let mut offset = 0usize;
            while offset < body.len() {
                let end = (offset + chunk_size).min(body.len());
                if tx.send(Ok(body.slice(offset..end))).await.is_err() {
                    return;
                }
                offset = end;
            }
        });
        Ok(rx)
    }

    async fn generate_ids(&self, count: u32) -> Result<GeneratedIdsResponse> {
        let mut s = self.state.lock().unwrap();
        let mut ids = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let n = s.next_id;
            s.next_id += 1;
            ids.push(format!("fake-gen-{n}"));
        }
        Ok(GeneratedIdsResponse {
            ids,
            space: Some("drive".into()),
        })
    }

    async fn list_shared_drives(&self, _page_token: Option<&str>) -> Result<DriveListResponse> {
        let s = self.state.lock().unwrap();
        Ok(DriveListResponse {
            drives: s.shared_drives.clone(),
            next_page_token: None,
        })
    }

    async fn get_start_page_token(&self, drive_id: Option<&str>) -> Result<String> {
        let s = self.state.lock().unwrap();
        let len = match drive_id {
            Some(did) => s.drive_changes.get(did).map(Vec::len).unwrap_or(0),
            None => s.changes.len(),
        };
        Ok((len + 1).to_string())
    }

    async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> Result<ChangeListResponse> {
        let mut s = self.state.lock().unwrap();
        if let Some(did) = drive_id
            && s.failing_shared_drives.contains(did)
        {
            return Err(CoreError::DriveApi {
                status: 500,
                message: format!("injected shared drive changes failure for {did}"),
            });
        }
        if s.faults.expire_next_page_token {
            s.faults.expire_next_page_token = false;
            return Err(CoreError::DriveApi {
                status: 410,
                message: "Invalid or expired pageToken".into(),
            });
        }
        if s.faults.fail_next_changes > 0 {
            s.faults.fail_next_changes -= 1;
            return Err(CoreError::DriveApi {
                status: 500,
                message: "injected changes poll fault".into(),
            });
        }
        let start_idx = page_token.parse::<usize>().unwrap_or(1).saturating_sub(1);
        let feed_vec: &[ChangeItem] = match drive_id {
            Some(did) => s.drive_changes.get(did).map(Vec::as_slice).unwrap_or(&[]),
            None => s.changes.as_slice(),
        };
        let mut changes = if start_idx < feed_vec.len() {
            feed_vec[start_idx..].to_vec()
        } else {
            Vec::new()
        };
        let new_start = (feed_vec.len() + 1).to_string();
        if s.faults.reorder_next_changes && changes.len() > 1 {
            s.faults.reorder_next_changes = false;
            changes.reverse();
        }
        if s.faults.duplicate_next_changes && !changes.is_empty() {
            s.faults.duplicate_next_changes = false;
            let dup = changes.clone();
            changes.extend(dup);
        }
        Ok(ChangeListResponse {
            changes,
            next_page_token: None,
            new_start_page_token: Some(new_start),
        })
    }

    async fn create_folder(&self, metadata: &CreateFileMetadata) -> Result<FileWithEtag> {
        let lose_resp = {
            let mut s = self.state.lock().unwrap();
            if s.faults.fail_next_uploads > 0 {
                s.faults.fail_next_uploads -= 1;
                return Err(CoreError::DriveApi {
                    status: 503,
                    message: "injected create_folder fault".into(),
                });
            }
            if let Some(id) = &metadata.id
                && s.files.contains_key(id)
            {
                return Err(CoreError::DriveApi {
                    status: 409,
                    message: format!("duplicate file id {id}"),
                });
            }
            if s.faults.lose_next_upload_response > 0 {
                s.faults.lose_next_upload_response -= 1;
                true
            } else {
                false
            }
        };
        let file = self.seed_folder(
            metadata.id.clone(),
            metadata.name.clone(),
            metadata.parents.clone(),
        );
        if lose_resp {
            return Err(CoreError::DriveApi {
                status: 504,
                message: "injected lost response after create_folder commit".into(),
            });
        }
        self.get_file(&file.id).await
    }

    async fn update_metadata(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        add_parents: Option<&str>,
        remove_parents: Option<&str>,
    ) -> Result<FileWithEtag> {
        let mut s = self.state.lock().unwrap();
        if s.revoked_file_ids.contains(file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {file_id}"),
            });
        }
        if s.faults.fail_next_uploads > 0 {
            s.faults.fail_next_uploads -= 1;
            return Err(CoreError::DriveApi {
                status: 503,
                message: "injected update_metadata fault".into(),
            });
        }
        let lose_resp = if s.faults.lose_next_upload_response > 0 {
            s.faults.lose_next_upload_response -= 1;
            true
        } else {
            false
        };
        let entry = s
            .files
            .get_mut(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        if metadata.name.is_some()
            && entry
                .file
                .capabilities
                .as_ref()
                .is_some_and(|c| !c.can_rename)
        {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("canRename denied for {file_id}"),
            });
        }
        if let Some(name) = &metadata.name {
            entry.file.name = name.clone();
        }
        if let Some(mime) = &metadata.mime_type {
            entry.file.mime_type = mime.clone();
        }
        if let Some(trashed) = metadata.trashed {
            entry.file.trashed = trashed;
        }
        if let Some(rem) = remove_parents {
            for r in rem.split(',').filter(|x| !x.is_empty()) {
                entry.file.parents.retain(|p| p != r);
            }
        }
        if let Some(add) = add_parents {
            for a in add.split(',').filter(|x| !x.is_empty()) {
                if !entry.file.parents.iter().any(|p| p == a) {
                    entry.file.parents.push(a.to_string());
                }
            }
        }
        let next_ver = entry.file.parsed_version().unwrap_or(1) + 1;
        entry.file.version = Some(next_ver.to_string());
        entry.file.modified_time = Some(Utc::now());
        entry.etag = format!("\"{file_id}-v{next_ver}\"");
        let res = FileWithEtag {
            file: entry.file.clone(),
            etag: Some(entry.etag.clone()),
        };
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.into()),
            drive_id: res.file.drive_id.clone(),
            removed: false,
            file: Some(res.file.clone()),
            drive: None,
        });
        if lose_resp {
            return Err(CoreError::DriveApi {
                status: 504,
                message: "injected lost response after update_metadata commit".into(),
            });
        }
        Ok(res)
    }

    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: UploadPayload,
    ) -> Result<FileWithEtag> {
        let bytes = payload.read_all_bytes()?;
        let lose_resp = {
            let mut s = self.state.lock().unwrap();
            if s.faults.fail_next_uploads > 0 {
                s.faults.fail_next_uploads -= 1;
                return Err(CoreError::DriveApi {
                    status: 503,
                    message: "injected create_file fault".into(),
                });
            }
            if let Some(id) = &metadata.id
                && s.files.contains_key(id)
            {
                return Err(CoreError::DriveApi {
                    status: 409,
                    message: format!("duplicate file id {id}"),
                });
            }
            if s.faults.lose_next_upload_response > 0 {
                s.faults.lose_next_upload_response -= 1;
                true
            } else {
                false
            }
        };
        let mime = metadata
            .mime_type
            .clone()
            .unwrap_or_else(|| content_type.to_string());
        let file = self.seed_file(
            metadata.id.clone(),
            metadata.name.clone(),
            mime,
            metadata.parents.clone(),
            Bytes::from(bytes),
            false,
        );
        if let Some(mt) = metadata.modified_time {
            let mut s = self.state.lock().unwrap();
            if let Some(entry) = s.files.get_mut(&file.id) {
                entry.file.modified_time = Some(mt);
            }
        }
        if lose_resp {
            return Err(CoreError::DriveApi {
                status: 504,
                message: "injected lost response after create_file commit".into(),
            });
        }
        self.get_file(&file.id).await
    }

    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        _content_type: &str,
        _content_len: u64,
        _if_match: Option<&str>,
    ) -> Result<Result<String>> {
        let mut s = self.state.lock().unwrap();
        if s.revoked_file_ids.contains(file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {file_id}"),
            });
        }
        if !s.files.contains_key(file_id) {
            return Err(CoreError::NotFound(file_id.into()));
        }
        let sid = s.next_session;
        s.next_session += 1;
        let uri = format!("fake://session/{sid}");
        s.sessions.insert(
            uri.clone(),
            PendingSession {
                file_id: file_id.to_string(),
                metadata: metadata.clone(),
                received: Vec::new(),
                completed: None,
            },
        );
        Ok(Ok(uri))
    }

    async fn query_resumable_upload_status(
        &self,
        session_uri: &str,
        _total_len: u64,
    ) -> Result<ResumableStatus> {
        let s = self.state.lock().unwrap();
        let Some(sess) = s.sessions.get(session_uri) else {
            return Ok(ResumableStatus::Expired);
        };
        if let Some(done) = &sess.completed {
            return Ok(ResumableStatus::Completed(Box::new(done.clone())));
        }
        Ok(ResumableStatus::Incomplete {
            next_offset: sess.received.len() as u64,
        })
    }

    async fn commit_resumable_upload_from_offset(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        offset: u64,
        _total_len: u64,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        let all_bytes = payload.read_all_bytes()?;
        let start = (offset as usize).min(all_bytes.len());
        let remaining = &all_bytes[start..];

        let to_commit: Vec<u8> = {
            let mut s = self.state.lock().unwrap();
            if let Some(cut) = s.faults.interrupt_upload_after_bytes.take() {
                if let Some(sess) = s.sessions.get_mut(session_uri) {
                    let take = cut.min(remaining.len());
                    sess.received.extend_from_slice(&remaining[..take]);
                }
                return Err(CoreError::DriveApi {
                    status: 503,
                    message: format!("injected partial upload interrupt after {cut} bytes"),
                });
            }
            if offset > 0
                && let Some(sess) = s.sessions.get_mut(session_uri)
            {
                sess.received.truncate(start);
                sess.received.extend_from_slice(remaining);
                std::mem::take(&mut sess.received)
            } else {
                all_bytes
            }
        };
        self.commit_resumable_upload(
            session_uri,
            content_type,
            UploadPayload::Bytes(to_commit),
            if_match,
        )
        .await
    }

    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        _content_type: &str,
        payload: UploadPayload,
        if_match: Option<&str>,
    ) -> Result<UploadOutcome> {
        let payload_bytes = payload.read_all_bytes()?;
        let mut s = self.state.lock().unwrap();
        if s.faults.fail_next_uploads > 0 {
            s.faults.fail_next_uploads -= 1;
            return Err(CoreError::DriveApi {
                status: 503,
                message: "injected upload commit fault".into(),
            });
        }
        let session = s
            .sessions
            .remove(session_uri)
            .ok_or_else(|| CoreError::NotFound(session_uri.into()))?;
        if s.revoked_file_ids.contains(&session.file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {}", session.file_id),
            });
        }

        // Simulate a concurrent remote writer committing right in the race window between
        // the client's pre-upload `files.get` and our `commit_resumable_upload`!
        let interleave = s
            .faults
            .interleave_remote_write
            .take_if(|(fid, _)| fid == &session.file_id);
        if let Some((fid, remote_bytes)) = interleave {
            let inter_rev_id = {
                let r = s.next_rev;
                s.next_rev += 1;
                format!("rev-{r}")
            };
            if let Some(entry) = s.files.get_mut(&fid) {
                let sha256 = hex::encode(Sha256::digest(&remote_bytes));
                let next_ver = entry.file.parsed_version().unwrap_or(1) + 1;
                let now = Utc::now();
                entry.body = remote_bytes.clone();
                entry.file.size = Some(remote_bytes.len().to_string());
                entry.file.sha256_checksum = Some(sha256);
                entry.file.version = Some(next_ver.to_string());
                entry.file.head_revision_id = Some(inter_rev_id.clone());
                entry.file.modified_time = Some(now);
                entry.etag = format!("\"{fid}-v{next_ver}\"");
                entry.revisions.push((
                    DriveRevision {
                        id: inter_rev_id,
                        mime_type: Some(entry.file.mime_type.clone()),
                        modified_time: Some(now),
                        md5_checksum: None,
                        size: entry.file.size.clone(),
                    },
                    remote_bytes,
                ));
                let updated = entry.file.clone();
                s.changes.push(ChangeItem {
                    change_type: Some("file".into()),
                    file_id: Some(fid),
                    drive_id: updated.drive_id.clone(),
                    removed: false,
                    file: Some(updated),
                    drive: None,
                });
            }
        }

        let enforce = s.faults.enforce_if_match;
        let lose_resp = if s.faults.lose_next_upload_response > 0 {
            s.faults.lose_next_upload_response -= 1;
            true
        } else {
            false
        };

        if enforce
            && let Some(expected_etag) = if_match
            && let Some(entry) = s.files.get(&session.file_id)
            && entry.etag != expected_etag
        {
            return Ok(UploadOutcome::PreconditionFailed {
                status: 412,
                body: "etag mismatch".into(),
            });
        }

        let rev_id = {
            let r = s.next_rev;
            s.next_rev += 1;
            format!("rev-{r}")
        };
        let entry = s
            .files
            .get_mut(&session.file_id)
            .ok_or_else(|| CoreError::NotFound(session.file_id.clone()))?;

        let body = Bytes::from(payload_bytes);
        let sha256 = hex::encode(Sha256::digest(&body));
        let next_ver = entry.file.parsed_version().unwrap_or(1) + 1;
        let now = Utc::now();

        if let Some(name) = session.metadata.name {
            entry.file.name = name;
        }
        if let Some(trashed) = session.metadata.trashed {
            entry.file.trashed = trashed;
        }
        entry.body = body.clone();
        entry.file.size = Some(body.len().to_string());
        entry.file.sha256_checksum = Some(sha256);
        entry.file.version = Some(next_ver.to_string());
        entry.file.head_revision_id = Some(rev_id.clone());
        entry.file.modified_time = Some(session.metadata.modified_time.unwrap_or(now));
        entry.etag = format!("\"{}-v{next_ver}\"", session.file_id);
        entry.revisions.push((
            DriveRevision {
                id: rev_id,
                mime_type: Some(entry.file.mime_type.clone()),
                modified_time: Some(now),
                md5_checksum: None,
                size: entry.file.size.clone(),
            },
            body,
        ));
        let committed = FileWithEtag {
            file: entry.file.clone(),
            etag: Some(entry.etag.clone()),
        };
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(session.file_id),
            drive_id: committed.file.drive_id.clone(),
            removed: false,
            file: Some(committed.file.clone()),
            drive: None,
        });
        if lose_resp {
            return Err(CoreError::DriveApi {
                status: 504,
                message: "injected lost response after upload commit".into(),
            });
        }
        Ok(UploadOutcome::Committed(Box::new(committed)))
    }

    async fn trash_file(&self, file_id: &str) -> Result<FileWithEtag> {
        let mut s = self.state.lock().unwrap();
        if s.revoked_file_ids.contains(file_id) {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("access revoked for {file_id}"),
            });
        }
        if s.faults.fail_next_uploads > 0 {
            s.faults.fail_next_uploads -= 1;
            return Err(CoreError::DriveApi {
                status: 503,
                message: "injected trash_file fault".into(),
            });
        }
        let lose_resp = if s.faults.lose_next_upload_response > 0 {
            s.faults.lose_next_upload_response -= 1;
            true
        } else {
            false
        };
        let entry = s
            .files
            .get_mut(file_id)
            .ok_or_else(|| CoreError::NotFound(file_id.into()))?;
        if entry
            .file
            .capabilities
            .as_ref()
            .is_some_and(|c| !c.can_trash)
        {
            return Err(CoreError::DriveApi {
                status: 403,
                message: format!("canTrash denied for {file_id}"),
            });
        }
        entry.file.trashed = true;
        let res = FileWithEtag {
            file: entry.file.clone(),
            etag: Some(entry.etag.clone()),
        };
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.into()),
            drive_id: res.file.drive_id.clone(),
            removed: false,
            file: Some(res.file.clone()),
            drive: None,
        });
        if lose_resp {
            return Err(CoreError::DriveApi {
                status: 504,
                message: "injected lost response after trash_file commit".into(),
            });
        }
        Ok(res)
    }

    async fn delete_file_permanent(&self, file_id: &str) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.files.remove(file_id);
        s.changes.push(ChangeItem {
            change_type: Some("file".into()),
            file_id: Some(file_id.into()),
            drive_id: None,
            removed: true,
            file: None,
            drive: None,
        });
        Ok(())
    }
}
