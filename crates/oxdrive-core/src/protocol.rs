use std::path::PathBuf;

use async_trait::async_trait;

use crate::error::Result;
use crate::model::{ItemRecord, LocalChangeEvent, LocalItemId};

/// Namespace mutations accepted by `oxdrive-core` from any platform adapter
/// (Linux FUSE3 or macOS Replicated File Provider).
#[derive(Debug, Clone)]
pub enum NamespaceOp {
    CreateFile {
        parent_id: LocalItemId,
        name: String,
        staging: bool,
    },
    CreateFolder {
        parent_id: LocalItemId,
        name: String,
    },
    Rename {
        item_id: LocalItemId,
        new_parent_id: LocalItemId,
        new_name: String,
        replace_target: Option<LocalItemId>,
    },
    Trash {
        item_id: LocalItemId,
    },
}

/// Platform-agnostic item protocol exposed by `oxdrive-core`.
/// Intentionally contains zero POSIX inodes, file descriptors, FUSE flags,
/// or Apple File Provider types.
#[async_trait]
pub trait ReplicaStore: Send + Sync {
    async fn list_children(&self, parent_id: LocalItemId) -> Result<Vec<ItemRecord>>;
    async fn get_item(&self, item_id: LocalItemId) -> Result<ItemRecord>;
    async fn fetch_content(&self, item_id: LocalItemId, content_version: Option<i64>) -> Result<PathBuf>;
    async fn commit_content(
        &self,
        item_id: LocalItemId,
        base_version: Option<i64>,
        staged_path: PathBuf,
    ) -> Result<i64>;
    async fn apply_namespace_op(&self, op: NamespaceOp) -> Result<ItemRecord>;
    async fn enumerate_changes(&self, local_anchor: i64, limit: usize) -> Result<Vec<LocalChangeEvent>>;
}
