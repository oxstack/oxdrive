use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Stable local identity allocated by SQLite (`INTEGER PRIMARY KEY AUTOINCREMENT`, never reused).
/// Doubles as the FUSE inode number and future macOS File Provider item identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LocalItemId(pub i64);

impl LocalItemId {
    pub const ROOT: Self = Self(1);

    pub fn as_i64(self) -> i64 {
        self.0
    }

    pub fn as_u64(self) -> u64 {
        self.0 as u64
    }
}

impl std::fmt::Display for LocalItemId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Opaque content identity used for conflict detection and cache matching.
/// Never derived from Google Drive's `version` integer (which increments on metadata changes).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContentVersion {
    pub head_revision_id: Option<String>,
    /// Prefers `sha256Checksum`, falling back to `md5Checksum` when Drive omits SHA-256.
    pub checksum: Option<String>,
}

impl ContentVersion {
    pub fn is_empty(&self) -> bool {
        self.head_revision_id.is_none() && self.checksum.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemKind {
    File,
    Folder,
    GoogleDoc,
    Shortcut,
}

impl ItemKind {
    pub fn from_mime(mime: &str) -> Self {
        match mime {
            "application/vnd.google-apps.folder" => Self::Folder,
            "application/vnd.google-apps.shortcut" => Self::Shortcut,
            m if m.starts_with("application/vnd.google-apps.") => Self::GoogleDoc,
            _ => Self::File,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Folder => "folder",
            Self::GoogleDoc => "google_doc",
            Self::Shortcut => "shortcut",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeKind {
    MyDrive,
    SharedDrive,
    SharedWithMe,
}

impl ScopeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MyDrive => "my_drive",
            Self::SharedDrive => "shared_drive",
            Self::SharedWithMe => "shared_with_me",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PinPolicy {
    Pinned,
    OnlineOnly,
    Excluded,
}

impl PinPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pinned => "pinned",
            Self::OnlineOnly => "online_only",
            Self::Excluded => "excluded",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    pub can_download: bool,
    pub can_edit: bool,
    pub can_rename: bool,
    pub can_trash: bool,
    pub can_add_children: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemRecord {
    pub local_id: LocalItemId,
    pub account_id: String,
    pub remote_file_id: Option<String>,
    pub parent_remote_id: Option<String>,
    pub drive_id: Option<String>,
    pub kind: ItemKind,
    pub mime_type: String,
    pub raw_name: String,
    pub size: Option<u64>,
    pub md5_checksum: Option<String>,
    pub sha256_checksum: Option<String>,
    pub head_revision_id: Option<String>,
    /// Diagnostic only; never decides a conflict.
    pub remote_version: Option<i64>,
    pub web_view_link: Option<String>,
    pub trashed: bool,
    pub created_local_only: bool,
    pub capabilities: Capabilities,
    pub modified_time: Option<DateTime<Utc>>,
}

impl ItemRecord {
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
pub struct LocalChangeEvent {
    pub seq: i64,
    pub local_id: LocalItemId,
    pub change_kind: String,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
}
