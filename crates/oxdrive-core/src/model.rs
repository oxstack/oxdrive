use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Stable local identity for an item (exists even before Google Drive assigns a remote ID).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LocalItemId(pub Uuid);

impl LocalItemId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for LocalItemId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for LocalItemId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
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
    pub drive_id: Option<String>,
    pub kind: ItemKind,
    pub mime_type: String,
    pub raw_name: String,
    pub size: Option<u64>,
    pub md5_checksum: Option<String>,
    pub remote_version: Option<i64>,
    pub head_revision_id: Option<String>,
    pub web_view_link: Option<String>,
    pub trashed: bool,
    pub created_local_only: bool,
    pub capabilities: Capabilities,
    pub modified_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalChangeEvent {
    pub seq: i64,
    pub local_id: LocalItemId,
    pub change_kind: String,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
}
