use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const IPC_PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcRequest {
    Ping,
    Status,
    SubscribeEvents { after_seq: Option<i64> },
    Pin { path: String, recursive: bool },
    Unpin { path: String, recursive: bool },
    SyncNow { wait: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcResponse {
    Pong { protocol_version: u32 },
    Status(DaemonStatus),
    Ack,
    Error { code: String, message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub protocol_version: u32,
    pub account_email: Option<String>,
    pub mount_path: String,
    pub mounted: bool,
    pub sync_state: SyncState,
    pub pending_uploads: u64,
    pub active_downloads: u64,
    pub conflicts: u64,
    pub latest_event_seq: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    Idle,
    Syncing,
    Paused,
    Offline,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpcEvent {
    pub seq: i64,
    pub timestamp: DateTime<Utc>,
    pub kind: IpcEventKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcEventKind {
    SyncStateChanged { state: SyncState },
    TransferProgress { item_id: String, direction: String, bytes: u64, total: Option<u64> },
    ConflictDetected { item_id: String, path: String, reason: String },
    PolicyChanged { item_id: String, policy: String },
}
