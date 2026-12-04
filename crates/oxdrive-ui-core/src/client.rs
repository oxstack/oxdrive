//! Transport-agnostic daemon client facade so Linux Unix sockets, future macOS XPC, or
//! remote Tailscale/HTTP mobile bridges can share the exact same UI controller logic.

use std::path::PathBuf;

use async_trait::async_trait;
use oxdrive_ipc::{
    ConflictInfo, ConflictStrategy, DaemonStatus, DurableEvent, FolderEntry, IpcError, IpcRequest,
    IpcResponse, PinRuleInfo, StorageStats,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("ipc transport error: {0}")]
    Ipc(#[from] IpcError),
    #[error("daemon returned error ({code}): {message}")]
    Daemon { code: String, message: String },
    #[error("unexpected daemon response: {0}")]
    UnexpectedResponse(String),
}

#[derive(Debug, Clone)]
pub struct DaemonSnapshot {
    pub status: DaemonStatus,
    pub storage: StorageStats,
    pub pins: Vec<PinRuleInfo>,
    pub conflicts: Vec<ConflictInfo>,
    pub root_children: Vec<FolderEntry>,
    pub activity: Vec<DurableEvent>,
}

/// High-level user actions emitted by any frontend (GPUI desktop, future mobile, CLI).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UiAction {
    RefreshAll,
    ListChildren {
        path: String,
    },
    Pin {
        path: String,
        recursive: bool,
    },
    Unpin {
        path: String,
        reclaim: bool,
    },
    SyncNow,
    SetPaused {
        paused: bool,
    },
    EvictCache,
    ResolveConflict {
        conflict_id: String,
        strategy: ConflictStrategy,
    },
}

#[async_trait]
pub trait DaemonClient: Send + Sync {
    async fn send(&self, request: IpcRequest) -> Result<IpcResponse, ClientError>;

    async fn fetch_snapshot(&self) -> Result<DaemonSnapshot, ClientError> {
        let status = match self.send(IpcRequest::Status).await? {
            IpcResponse::Status(s) => s,
            IpcResponse::Error { code, message } => {
                return Err(ClientError::Daemon { code, message });
            }
            other => return Err(ClientError::UnexpectedResponse(format!("{other:?}"))),
        };
        let storage = match self.send(IpcRequest::StorageStats).await? {
            IpcResponse::Storage(s) => s,
            IpcResponse::Error { code, message } => {
                return Err(ClientError::Daemon { code, message });
            }
            other => return Err(ClientError::UnexpectedResponse(format!("{other:?}"))),
        };
        let pins = match self.send(IpcRequest::ListPins).await? {
            IpcResponse::Pins(p) => p,
            IpcResponse::Error { code, message } => {
                return Err(ClientError::Daemon { code, message });
            }
            other => return Err(ClientError::UnexpectedResponse(format!("{other:?}"))),
        };
        let conflicts = match self
            .send(IpcRequest::ListConflicts {
                include_resolved: false,
            })
            .await?
        {
            IpcResponse::Conflicts(c) => c,
            IpcResponse::Error { code, message } => {
                return Err(ClientError::Daemon { code, message });
            }
            other => return Err(ClientError::UnexpectedResponse(format!("{other:?}"))),
        };
        let root_children = match self
            .send(IpcRequest::ListChildren { path: "/".into() })
            .await
        {
            Ok(IpcResponse::Children(entries)) => entries,
            _ => Vec::new(),
        };
        let activity = match self.send(IpcRequest::RecentActivity { limit: 40 }).await {
            Ok(IpcResponse::Activity(events)) => events,
            _ => Vec::new(),
        };
        Ok(DaemonSnapshot {
            status,
            storage,
            pins,
            conflicts,
            root_children,
            activity,
        })
    }

    async fn list_children(&self, path: &str) -> Result<Vec<FolderEntry>, ClientError> {
        match self
            .send(IpcRequest::ListChildren {
                path: path.to_string(),
            })
            .await?
        {
            IpcResponse::Children(entries) => Ok(entries),
            IpcResponse::Error { code, message } => Err(ClientError::Daemon { code, message }),
            other => Err(ClientError::UnexpectedResponse(format!("{other:?}"))),
        }
    }
}

#[cfg(unix)]
#[derive(Debug, Clone)]
pub struct UnixDaemonClient {
    socket_path: PathBuf,
}

#[cfg(unix)]
impl UnixDaemonClient {
    pub fn new(socket_path: PathBuf) -> Self {
        Self { socket_path }
    }

    pub fn socket_path(&self) -> &std::path::Path {
        &self.socket_path
    }
}

#[cfg(unix)]
#[async_trait]
impl DaemonClient for UnixDaemonClient {
    async fn send(&self, request: IpcRequest) -> Result<IpcResponse, ClientError> {
        Ok(oxdrive_ipc::send_request(&self.socket_path, request).await?)
    }
}
