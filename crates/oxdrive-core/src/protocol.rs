use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::model::{ContentVersion, ItemRecord, LocalChangeEvent, LocalItemId};

/// Lease pinning a hydrated blob on disk against LRU eviction until dropped.
pub struct ContentLease {
    blob_id: String,
    path: PathBuf,
    _guard: Option<Arc<dyn Send + Sync>>,
}

impl std::fmt::Debug for ContentLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContentLease")
            .field("blob_id", &self.blob_id)
            .field("path", &self.path)
            .finish()
    }
}

impl ContentLease {
    pub fn new(blob_id: String, path: PathBuf, guard: Option<Arc<dyn Send + Sync>>) -> Self {
        Self {
            blob_id,
            path,
            _guard: guard,
        }
    }

    pub fn blob_id(&self) -> &str {
        &self.blob_id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Namespace mutations accepted by `oxdrive-core` from any platform adapter.
#[derive(Debug, Clone)]
pub enum NamespaceOp {
    CreateFile {
        parent_id: LocalItemId,
        name: String,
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
///
/// Metadata calls (`list_children`, `get_item`, `enumerate_changes`, `apply_namespace_op`)
/// are synchronous SQLite operations; only network/content calls are async.
/// Contains zero POSIX file descriptors, FUSE flags, or Apple File Provider types.
#[async_trait]
pub trait ReplicaStore: Send + Sync {
    fn list_children(&self, parent_id: LocalItemId) -> Result<Vec<ItemRecord>>;
    fn get_item(&self, item_id: LocalItemId) -> Result<ItemRecord>;
    fn apply_namespace_op(&self, op: NamespaceOp) -> Result<ItemRecord>;
    fn enumerate_changes(&self, local_anchor: i64, limit: usize) -> Result<Vec<LocalChangeEvent>>;

    async fn fetch_content(
        &self,
        item_id: LocalItemId,
        content_version: &ContentVersion,
    ) -> Result<ContentLease>;

    async fn commit_content(
        &self,
        item_id: LocalItemId,
        base: ContentVersion,
        staged_path: PathBuf,
    ) -> Result<i64>;
}
