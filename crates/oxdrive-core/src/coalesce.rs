//! Phase 3 settle-window namespace mutations & operation coalescer (DESIGN.md Section 3).
//!
//! Namespace mutations are local-immediate and remote-deferred by a settle window (default 3 s).
//! Coalescing handles every editor save pattern (VS Code atomic rename-over-target, Vim default
//! swap+truncate, Vim `backupcopy=no` backup-rename, in-place `O_TRUNC`, lock/swap churn) with
//! one general state machine — never relying on `*.tmp` heuristics to decide file identity.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Utc};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use uuid::Uuid;

use crate::db::{ConflictRow, DirtyMarkerRow, GenerationRow, OperationRow, ReplicaDb};
use crate::error::{CoreError, Result};
use crate::model::{ContentVersion, ItemRecord, LocalItemId};

/// Maximum seconds a steadily `fsync()`-ing open established file waits before snapshotting
/// anyway, preventing starvation when an app calls `fsync()` faster than `DEFAULT_SETTLE_SECS`.
pub const DEFAULT_MAX_OPEN_FSYNC_WAIT_SECS: i64 = 10;

pub const DEFAULT_SETTLE_SECS: i64 = 3;

/// Per-item working-file lock registry shared between the VFS adapter and `UploadWorker`.
///
/// Writers acquire `lock_for(local_id)` while mutating or renaming a working file, and
/// `UploadWorker` acquires the same lock while re-verifying `open_writers == 0` and copying
/// the working file into staging — structurally preventing torn mid-write snapshots!
#[derive(Debug, Default)]
pub struct WorkingFileLocks {
    locks: Mutex<HashMap<LocalItemId, Arc<Mutex<()>>>>,
}

impl WorkingFileLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn lock_for(&self, id: LocalItemId) -> Arc<Mutex<()>> {
        let mut map = self.locks.lock().unwrap();
        Arc::clone(map.entry(id).or_insert_with(|| Arc::new(Mutex::new(()))))
    }
}

/// Result of `ReplicaDb::local_rename`, informing the VFS whether an atomic rename-over-target
/// absorbed a local-only staging item into an established item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenameResult {
    pub surviving_id: LocalItemId,
    pub absorbed_src_id: Option<LocalItemId>,
}

/// Small ignore list for known editor lock/swap probe files that stay local-only even if
/// they outlive the settle window (derived from real traces in `tests/traces/`).
pub fn is_ephemeral_name(name: &str) -> bool {
    if name == "4913" {
        return true;
    }
    if name.starts_with(".~lock.") && name.ends_with('#') {
        return true;
    }
    if (name.starts_with('#') && name.ends_with('#')) || name.starts_with(".#") {
        return true;
    }
    if name.starts_with('.')
        && (name.ends_with(".swp")
            || name.ends_with(".swx")
            || name.ends_with(".swo")
            || name.ends_with(".swn"))
    {
        return true;
    }
    false
}

impl ReplicaDb {
    /// Creates a new local-only file at `(parent_id, name)`.
    ///
    /// If an established Drive item recently left `(parent_id, name)` within the settle window
    /// (Vim's backup-rename pattern: `rename(file -> file~)` then `create(file)`), identity is
    /// seamlessly preserved on the new file at `(parent_id, name)` while the displaced backup
    /// (`file~`) becomes local-only.
    pub fn local_create_file(
        &mut self,
        account_id: &str,
        parent_id: LocalItemId,
        name: &str,
        settle_secs: i64,
    ) -> Result<ItemRecord> {
        self.local_create_file_at(account_id, parent_id, name, settle_secs, Utc::now())
    }

    pub fn local_create_file_at(
        &mut self,
        account_id: &str,
        parent_id: LocalItemId,
        name: &str,
        settle_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<ItemRecord> {
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs)).to_rfc3339();

        let local_id = {
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;

            let parent_meta: Option<(Option<String>, Option<String>, i32)> = tx
                .query_row(
                    "SELECT remote_file_id, drive_id, can_add_children FROM items WHERE local_id = ?1",
                    params![parent_id.0],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let (parent_remote, parent_drive_id, parent_can_add) =
                parent_meta.ok_or_else(|| CoreError::NotFound(format!("parent {parent_id}")))?;
            if parent_can_add == 0 {
                return Err(CoreError::PermissionDenied(format!(
                    "parent {parent_id} does not allow adding children"
                )));
            }

            // Vim backup-rename coalescing: did an established item leave `(parent_id, name)`
            // via an unexecuted pending `rename` op?
            let displaced: Option<(String, i64, Option<i64>, Option<String>)> =
                if !is_ephemeral_name(name) {
                    tx.query_row(
                        "SELECT o.op_id, o.local_id, o.target_parent_id, o.target_name
                         FROM operations o
                         JOIN items i ON i.local_id = o.local_id
                         WHERE o.op_type = 'rename'
                           AND o.origin_parent_id = ?1
                           AND o.origin_name = ?2
                           AND i.remote_file_id IS NOT NULL
                         ORDER BY o.created_at DESC
                         LIMIT 1",
                        params![parent_id.0, name],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?
                } else {
                    None
                };

            if let Some((rename_op_id, established_id, backup_parent_opt, backup_name_opt)) =
                displaced
            {
                let backup_parent = backup_parent_opt.unwrap_or(parent_id.0);
                let backup_name = backup_name_opt.unwrap_or_else(|| format!("{name}~"));

                tx.execute(
                    "DELETE FROM operations WHERE op_id = ?1",
                    params![rename_op_id],
                )?;
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![established_id],
                )?;

                // Displaced backup (`file~`) becomes local-only.
                tx.execute(
                    "INSERT INTO items (
                        account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time, updated_at
                     ) VALUES (
                        ?1, NULL, NULL, ?2,
                        'file', 'application/octet-stream', ?3, 0, 0, 1,
                        1, 1, 1, 1, 0,
                        ?4, ?4
                     )",
                    params![account_id, parent_drive_id, backup_name, now_str],
                )?;
                let backup_local_id = tx.last_insert_rowid();
                tx.execute(
                    "UPDATE items SET born_local = 1 WHERE local_id = ?1",
                    params![backup_local_id],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
                     VALUES (?1, ?2, ?3)",
                    params![backup_parent, backup_name, backup_local_id],
                )?;
                if !is_ephemeral_name(&backup_name) {
                    tx.execute(
                        "INSERT INTO operations (
                            op_id, op_type, local_id, target_parent_id, target_name,
                            not_before, created_at, updated_at
                         ) VALUES (?1, 'create_file', ?2, ?3, ?4, ?5, ?6, ?6)",
                        params![
                            Uuid::new_v4().to_string(),
                            backup_local_id,
                            backup_parent,
                            backup_name,
                            not_before,
                            now_str
                        ],
                    )?;
                }

                // Restore established item back to `(parent_id, name)` preserving its Drive ID
                // and base revision lineage, ready to receive the editor's new bytes.
                tx.execute(
                    "UPDATE items
                     SET raw_name = ?2, parent_remote_id = ?3, size = 0, modified_time = ?4, updated_at = ?4
                     WHERE local_id = ?1",
                    params![established_id, name, parent_remote, now_str],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
                     VALUES (?1, ?2, ?3)",
                    params![parent_id.0, name, established_id],
                )?;
                tx.commit()?;
                LocalItemId(established_id)
            } else {
                tx.execute(
                    "INSERT INTO items (
                        account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time, updated_at
                     ) VALUES (
                        ?1, NULL, ?2, ?3,
                        'file', 'application/octet-stream', ?4, 0, 0, 1,
                        1, 1, 1, 1, 0,
                        ?5, ?5
                     )",
                    params![account_id, parent_remote, parent_drive_id, name, now_str],
                )?;
                let new_id = tx.last_insert_rowid();
                tx.execute(
                    "UPDATE items SET born_local = 1 WHERE local_id = ?1",
                    params![new_id],
                )?;
                tx.execute(
                    "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
                     VALUES (?1, ?2, ?3)",
                    params![parent_id.0, name, new_id],
                )?;

                if !is_ephemeral_name(name) {
                    tx.execute(
                        "INSERT INTO operations (
                            op_id, op_type, local_id, target_parent_id, target_name,
                            not_before, created_at, updated_at
                         ) VALUES (?1, 'create_file', ?2, ?3, ?4, ?5, ?6, ?6)",
                        params![
                            Uuid::new_v4().to_string(),
                            new_id,
                            parent_id.0,
                            name,
                            not_before,
                            now_str
                        ],
                    )?;
                }
                tx.commit()?;
                LocalItemId(new_id)
            }
        };

        self.get_item(local_id)?
            .ok_or_else(|| CoreError::NotFound(format!("created item {local_id}")))
    }

    /// Creates a new local-only folder at `(parent_id, name)` and queues a deferred `create_folder` op.
    pub fn local_create_folder(
        &mut self,
        account_id: &str,
        parent_id: LocalItemId,
        name: &str,
        settle_secs: i64,
    ) -> Result<ItemRecord> {
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs)).to_rfc3339();

        let local_id = {
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let parent_meta: Option<(Option<String>, Option<String>, i32)> = tx
                .query_row(
                    "SELECT remote_file_id, drive_id, can_add_children FROM items WHERE local_id = ?1",
                    params![parent_id.0],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            let (parent_remote, parent_drive_id, parent_can_add) =
                parent_meta.ok_or_else(|| CoreError::NotFound(format!("parent {parent_id}")))?;
            if parent_can_add == 0 {
                return Err(CoreError::PermissionDenied(format!(
                    "parent {parent_id} does not allow adding children"
                )));
            }

            tx.execute(
                "INSERT INTO items (
                    account_id, remote_file_id, parent_remote_id, drive_id,
                    kind, mime_type, raw_name, size, trashed, created_local_only,
                    can_download, can_edit, can_rename, can_trash, can_add_children,
                    modified_time, updated_at
                 ) VALUES (
                    ?1, NULL, ?2, ?3,
                    'folder', 'application/vnd.google-apps.folder', ?4, NULL, 0, 1,
                    0, 1, 1, 1, 1,
                    ?5, ?5
                 )",
                params![account_id, parent_remote, parent_drive_id, name, now_str],
            )?;
            let new_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO dirents (parent_local_id, display_name, child_local_id)
                 VALUES (?1, ?2, ?3)",
                params![parent_id.0, name, new_id],
            )?;
            tx.execute(
                "INSERT INTO operations (
                    op_id, op_type, local_id, target_parent_id, target_name,
                    not_before, created_at, updated_at
                 ) VALUES (?1, 'create_folder', ?2, ?3, ?4, ?5, ?6, ?6)",
                params![
                    Uuid::new_v4().to_string(),
                    new_id,
                    parent_id.0,
                    name,
                    not_before,
                    now_str
                ],
            )?;
            tx.commit()?;
            LocalItemId(new_id)
        };

        self.get_item(local_id)?
            .ok_or_else(|| CoreError::NotFound(format!("created folder {local_id}")))
    }

    /// Renames or moves `(old_parent, old_name)` -> `(new_parent, new_name)` with settle-window
    /// coalescing.
    ///
    /// - Atomic rename-over-target (local-only `src` -> established `dst`) absorbs `src`'s bytes
    ///   into `dst`, preserving `dst`'s `remote_file_id`, base revision lineage, and sharing links.
    /// - Rename chains collapse to their net effect (and back-to-origin cancels the op).
    /// - Cross-scope moves return `CoreError::CrossScopeUnsupported` (`EXDEV`).
    pub fn local_rename(
        &mut self,
        old_parent: LocalItemId,
        old_name: &str,
        new_parent: LocalItemId,
        new_name: &str,
        settle_secs: i64,
    ) -> Result<RenameResult> {
        self.local_rename_at(
            old_parent,
            old_name,
            new_parent,
            new_name,
            settle_secs,
            Utc::now(),
        )
    }

    pub fn local_rename_at(
        &mut self,
        old_parent: LocalItemId,
        old_name: &str,
        new_parent: LocalItemId,
        new_name: &str,
        settle_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<RenameResult> {
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs)).to_rfc3339();

        // Compute scope keys BEFORE opening the write transaction so cross-scope moves
        // (My Drive <-> Shared drive, Shared drive A <-> B, Shared with me <-> My Drive)
        // all return `CrossScopeUnsupported` (`EXDEV`).
        let src_lookup_id: Option<LocalItemId> = self
            .lookup_child(old_parent, old_name)?
            .map(|d| d.item.local_id);
        if let Some(sid) = src_lookup_id {
            let src_scope = self.item_scope_key(sid)?;
            let dst_scope = self.item_scope_key(new_parent)?;
            if src_scope != dst_scope {
                return Err(CoreError::CrossScopeUnsupported(format!(
                    "{src_scope} -> {dst_scope}"
                )));
            }
        }

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        struct RenameSourceRow {
            local_id: i64,
            remote_file_id: Option<String>,
            drive_id: Option<String>,
            kind: String,
            size: Option<i64>,
            can_rename: i32,
            can_trash: i32,
            born_local: i32,
        }

        let src: RenameSourceRow = tx
            .query_row(
                "SELECT i.local_id, i.remote_file_id, i.drive_id, i.kind, i.size, i.can_rename,
                        i.can_trash, i.born_local
                 FROM dirents d JOIN items i ON i.local_id = d.child_local_id
                 WHERE d.parent_local_id = ?1 AND d.display_name = ?2",
                params![old_parent.0, old_name],
                |r| {
                    Ok(RenameSourceRow {
                        local_id: r.get(0)?,
                        remote_file_id: r.get(1)?,
                        drive_id: r.get(2)?,
                        kind: r.get(3)?,
                        size: r.get(4)?,
                        can_rename: r.get(5)?,
                        can_trash: r.get(6)?,
                        born_local: r.get(7)?,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| CoreError::NotFound(format!("rename source {old_name}")))?;

        let new_parent_meta: Option<(Option<String>, Option<String>, i32)> = tx
            .query_row(
                "SELECT remote_file_id, drive_id, can_add_children FROM items WHERE local_id = ?1",
                params![new_parent.0],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let (new_parent_remote, new_parent_drive_id, new_parent_can_add) = new_parent_meta
            .ok_or_else(|| CoreError::NotFound(format!("rename target parent {new_parent}")))?;

        let RenameSourceRow {
            local_id: src_id,
            remote_file_id: src_remote,
            drive_id: src_drive_id,
            kind: src_kind,
            size: src_size,
            can_rename: src_can_rename,
            can_trash: src_can_trash,
            born_local: src_born_local,
        } = src;
        if src_drive_id != new_parent_drive_id {
            return Err(CoreError::CrossScopeUnsupported(format!(
                "{} -> {}",
                src_drive_id.unwrap_or_else(|| "my_drive".into()),
                new_parent_drive_id.unwrap_or_else(|| "my_drive".into()),
            )));
        }
        if src_remote.is_some() && src_can_rename == 0 {
            return Err(CoreError::PermissionDenied(format!(
                "item {old_name} does not have canRename capability"
            )));
        }
        if new_parent != old_parent && new_parent_can_add == 0 {
            return Err(CoreError::PermissionDenied(format!(
                "target parent {new_parent} does not allow adding children"
            )));
        }

        struct RenameTargetRow {
            local_id: i64,
            remote_file_id: Option<String>,
            kind: String,
            head_revision_id: Option<String>,
            checksum: Option<String>,
            can_edit: i32,
            can_trash: i32,
        }

        let dst: Option<RenameTargetRow> = tx
            .query_row(
                "SELECT i.local_id, i.remote_file_id, i.kind, i.head_revision_id,
                        COALESCE(i.sha256_checksum, i.md5_checksum), i.can_edit, i.can_trash
                 FROM dirents d JOIN items i ON i.local_id = d.child_local_id
                 WHERE d.parent_local_id = ?1 AND d.display_name = ?2",
                params![new_parent.0, new_name],
                |r| {
                    Ok(RenameTargetRow {
                        local_id: r.get(0)?,
                        remote_file_id: r.get(1)?,
                        kind: r.get(2)?,
                        head_revision_id: r.get(3)?,
                        checksum: r.get(4)?,
                        can_edit: r.get(5)?,
                        can_trash: r.get(6)?,
                    })
                },
            )
            .optional()?;

        if let Some(RenameTargetRow {
            local_id: dst_id,
            remote_file_id: dst_remote,
            kind: dst_kind,
            head_revision_id: dst_rev,
            checksum: dst_checksum,
            can_edit: dst_can_edit,
            can_trash: dst_can_trash,
        }) = dst
        {
            if src_id == dst_id {
                tx.commit()?;
                return Ok(RenameResult {
                    surviving_id: LocalItemId(dst_id),
                    absorbed_src_id: None,
                });
            }

            // A file created on this machine that was already uploaded (the rename arrived
            // after the settle window) still counts as a save of the target, provided its bytes
            // are still on local disk (dirty marker or generation blob) and it may be trashed.
            // Decided by provenance, never by elapsed time.
            let src_uploaded_local_save = src_remote.is_some()
                && src_born_local != 0
                && src_can_trash != 0
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM dirty_markers WHERE local_id = ?1)
                         OR EXISTS(
                             SELECT 1 FROM generations g
                             JOIN blobs b ON b.blob_id = g.blob_id
                             WHERE g.local_id = ?1
                               AND g.gen_num = (SELECT MAX(gen_num) FROM generations WHERE local_id = ?1)
                         )",
                    params![src_id],
                    |r| r.get::<_, bool>(0),
                )?;

            // Case A: Atomic safe-save — a locally created file replacing an established file!
            if (src_remote.is_none() || src_uploaded_local_save)
                && dst_remote.is_some()
                && src_kind == "file"
                && dst_kind == "file"
            {
                if dst_can_edit == 0 {
                    return Err(CoreError::PermissionDenied(format!(
                        "target {new_name} does not have canEdit capability"
                    )));
                }
                // Preserve `dst`'s original base version if `dst` already had a dirty marker,
                // otherwise use `dst`'s synced remote head revision / checksum.
                let existing_dst_base: Option<(Option<String>, Option<String>)> = tx
                    .query_row(
                        "SELECT base_head_revision, base_checksum FROM dirty_markers WHERE local_id = ?1",
                        params![dst_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                let (base_rev, base_chk) = existing_dst_base.unwrap_or((dst_rev, dst_checksum));

                // Transfer dirty marker from `src` -> `dst` (retaining `dst`'s remote base
                // and preserving open_writers / closed_at state!).
                let src_dirty: Option<(String, String, Option<String>, i64)> = tx
                    .query_row(
                        "SELECT working_path, fsynced_at, closed_at, open_writers FROM dirty_markers WHERE local_id = ?1",
                        params![src_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?;
                if let Some((working_path, fsynced_at, closed_at, open_writers)) = src_dirty {
                    tx.execute(
                        "DELETE FROM dirty_markers WHERE local_id = ?1",
                        params![src_id],
                    )?;
                    tx.execute(
                        "INSERT INTO dirty_markers (local_id, working_path, base_head_revision, base_checksum, fsynced_at, closed_at, open_writers)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                         ON CONFLICT(local_id) DO UPDATE SET
                           working_path = excluded.working_path,
                           fsynced_at = excluded.fsynced_at,
                           closed_at = excluded.closed_at,
                           open_writers = excluded.open_writers",
                        params![
                            dst_id,
                            working_path,
                            base_rev,
                            base_chk,
                            fsynced_at,
                            closed_at,
                            open_writers
                        ],
                    )?;
                    // Supersede any older unsent generation/upload on `dst` so it cannot race
                    // ahead of `src`'s newer dirty marker and advance `dst`'s remote revision.
                    tx.execute(
                        "UPDATE generations SET state = 'superseded'
                         WHERE local_id = ?1 AND state = 'local_dirty'",
                        params![dst_id],
                    )?;
                    tx.execute(
                        "DELETE FROM operations WHERE local_id = ?1 AND op_type = 'upload_content'",
                        params![dst_id],
                    )?;
                } else {
                    // `src` has no active dirty marker — transfer its latest generation blob
                    // (only if that blob still exists in `blobs`) as a new `local_dirty`
                    // generation on `dst`, and drop any stale `dirty_markers` row on `dst` so
                    // old unsnapshotted edits on `dst` cannot overwrite the renamed bytes.
                    let src_gen_blob: Option<String> = tx
                        .query_row(
                            "SELECT g.blob_id
                             FROM generations g
                             JOIN blobs b ON b.blob_id = g.blob_id
                             WHERE g.local_id = ?1
                               AND g.gen_num = (SELECT MAX(gen_num) FROM generations WHERE local_id = ?1)",
                            params![src_id],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if let Some(blob_id) = src_gen_blob {
                        tx.execute(
                            "DELETE FROM dirty_markers WHERE local_id = ?1",
                            params![dst_id],
                        )?;
                        let next_gen: i64 = tx.query_row(
                            "SELECT COALESCE(MAX(gen_num), 0) + 1 FROM generations WHERE local_id = ?1",
                            params![dst_id],
                            |r| r.get(0),
                        )?;
                        // `'dirty'` keeps the blob out of LRU eviction until `dst`'s upload is acked
                        // (it may already be `'cached'` if `src` was uploaded before the rename).
                        tx.execute(
                            "UPDATE blobs
                             SET local_id = ?2, state = 'dirty', content_rev = NULL, content_checksum = NULL
                             WHERE blob_id = ?1",
                            params![blob_id, dst_id],
                        )?;
                        tx.execute(
                            "UPDATE generations SET state = 'superseded'
                             WHERE local_id = ?1 AND state = 'local_dirty'",
                            params![dst_id],
                        )?;
                        tx.execute(
                            "INSERT INTO generations (local_id, gen_num, blob_id, base_head_revision, base_checksum, state, created_at)
                             VALUES (?1, ?2, ?3, ?4, ?5, 'local_dirty', ?6)",
                            params![dst_id, next_gen, blob_id, base_rev, base_chk, now_str],
                        )?;
                        upsert_upload_content_op_tx(&tx, dst_id, next_gen, &not_before, &now_str)?;
                    }
                }

                if let Some(sz) = src_size {
                    tx.execute(
                        "UPDATE items SET size = ?2, modified_time = ?3, updated_at = ?3 WHERE local_id = ?1",
                        params![dst_id, sz, now_str],
                    )?;
                }

                // Absorb `src`: remove dirent, ops, generations, and item row (zero stray files!).
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![src_id],
                )?;
                tx.execute(
                    "DELETE FROM operations WHERE local_id = ?1",
                    params![src_id],
                )?;
                tx.execute(
                    "DELETE FROM generations WHERE local_id = ?1",
                    params![src_id],
                )?;
                if src_remote.is_none() {
                    tx.execute("DELETE FROM items WHERE local_id = ?1", params![src_id])?;
                } else {
                    // `src` already exists on Drive: its bytes now belong to `dst`, so trash the
                    // uploaded temp remotely instead of leaving a stray file (Invariant 4).
                    tx.execute(
                        "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                        params![src_id, now_str],
                    )?;
                    tx.execute(
                        "INSERT INTO operations (op_id, op_type, local_id, not_before, created_at, updated_at)
                         VALUES (?1, 'trash', ?2, ?3, ?4, ?4)",
                        params![Uuid::new_v4().to_string(), src_id, not_before, now_str],
                    )?;
                }

                tx.commit()?;
                return Ok(RenameResult {
                    surviving_id: LocalItemId(dst_id),
                    absorbed_src_id: Some(LocalItemId(src_id)),
                });
            }

            // Case B: Overwriting another local-only item -> discard `dst` cleanly.
            if dst_remote.is_none() {
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute(
                    "DELETE FROM operations WHERE local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute(
                    "DELETE FROM dirty_markers WHERE local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute(
                    "DELETE FROM generations WHERE local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute("DELETE FROM items WHERE local_id = ?1", params![dst_id])?;
            } else {
                // Case C: Established `src` replacing established `dst` -> trash `dst`.
                if dst_can_trash == 0 {
                    return Err(CoreError::PermissionDenied(format!(
                        "target {new_name} does not have canTrash capability"
                    )));
                }
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute(
                    "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                    params![dst_id, now_str],
                )?;
                tx.execute(
                    "DELETE FROM operations WHERE local_id = ?1 AND op_type IN ('rename', 'upload_content')",
                    params![dst_id],
                )?;
                tx.execute(
                    "DELETE FROM dirty_markers WHERE local_id = ?1",
                    params![dst_id],
                )?;
                tx.execute(
                    "INSERT INTO operations (op_id, op_type, local_id, not_before, created_at, updated_at)
                     VALUES (?1, 'trash', ?2, ?3, ?4, ?4)",
                    params![Uuid::new_v4().to_string(), dst_id, not_before, now_str],
                )?;
            }
        }

        // Case D: Move `src` to `(new_parent, new_name)`.
        tx.execute(
            "DELETE FROM dirents WHERE child_local_id = ?1",
            params![src_id],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
             VALUES (?1, ?2, ?3)",
            params![new_parent.0, new_name, src_id],
        )?;
        tx.execute(
            "UPDATE items SET raw_name = ?2, parent_remote_id = ?3, updated_at = ?4 WHERE local_id = ?1",
            params![src_id, new_name, new_parent_remote, now_str],
        )?;

        if src_remote.is_none() {
            // Local-only item: update or create/cancel its `create_file`/`create_folder` op.
            let existing_create: Option<String> = tx
                .query_row(
                    "SELECT op_id FROM operations
                     WHERE local_id = ?1 AND op_type IN ('create_file', 'create_folder')
                     LIMIT 1",
                    params![src_id],
                    |r| r.get(0),
                )
                .optional()?;
            if is_ephemeral_name(new_name) && src_kind == "file" {
                if let Some(op_id) = existing_create {
                    tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op_id])?;
                }
            } else if let Some(op_id) = existing_create {
                tx.execute(
                    "UPDATE operations
                     SET target_parent_id = ?2, target_name = ?3, not_before = ?4, updated_at = ?5
                     WHERE op_id = ?1",
                    params![op_id, new_parent.0, new_name, not_before, now_str],
                )?;
            } else {
                let op_type = if src_kind == "folder" {
                    "create_folder"
                } else {
                    "create_file"
                };
                let latest_gen: Option<i64> = tx
                    .query_row(
                        "SELECT MAX(gen_num) FROM generations WHERE local_id = ?1 AND state = 'local_dirty'",
                        params![src_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .flatten();
                tx.execute(
                    "INSERT INTO operations (
                        op_id, op_type, local_id, target_parent_id, target_name,
                        generation, not_before, created_at, updated_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
                    params![
                        Uuid::new_v4().to_string(),
                        op_type,
                        src_id,
                        new_parent.0,
                        new_name,
                        latest_gen,
                        not_before,
                        now_str
                    ],
                )?;
            }
        } else {
            // Established item: collapse rename chains and cancel no-op round-trips!
            let existing_rename: Option<(String, Option<i64>, Option<String>)> = tx
                .query_row(
                    "SELECT op_id, origin_parent_id, origin_name
                     FROM operations
                     WHERE local_id = ?1 AND op_type = 'rename'
                     LIMIT 1",
                    params![src_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((op_id, origin_parent, origin_name)) = existing_rename {
                if origin_parent == Some(new_parent.0) && origin_name.as_deref() == Some(new_name) {
                    tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op_id])?;
                } else {
                    tx.execute(
                        "UPDATE operations
                         SET target_parent_id = ?2, target_name = ?3, not_before = ?4, updated_at = ?5
                         WHERE op_id = ?1",
                        params![op_id, new_parent.0, new_name, not_before, now_str],
                    )?;
                }
            } else {
                tx.execute(
                    "INSERT INTO operations (
                        op_id, op_type, local_id, origin_parent_id, origin_name,
                        target_parent_id, target_name, not_before, created_at, updated_at
                     ) VALUES (?1, 'rename', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
                    params![
                        Uuid::new_v4().to_string(),
                        src_id,
                        old_parent.0,
                        old_name,
                        new_parent.0,
                        new_name,
                        not_before,
                        now_str
                    ],
                )?;
            }
        }

        tx.commit()?;
        Ok(RenameResult {
            surviving_id: LocalItemId(src_id),
            absorbed_src_id: None,
        })
    }

    /// Unlinks a file at `(parent_id, name)`.
    ///
    /// Local-only items created and deleted within the settle window are purged immediately
    /// (zero remote ops). Established items are marked trashed locally and queue a deferred
    /// `trash` operation.
    pub fn local_unlink(
        &mut self,
        parent_id: LocalItemId,
        name: &str,
        settle_secs: i64,
    ) -> Result<LocalItemId> {
        self.local_remove_entry(parent_id, name, false, settle_secs)
    }

    /// Removes an empty folder at `(parent_id, name)`.
    pub fn local_rmdir(
        &mut self,
        parent_id: LocalItemId,
        name: &str,
        settle_secs: i64,
    ) -> Result<LocalItemId> {
        self.local_remove_entry(parent_id, name, true, settle_secs)
    }

    fn local_remove_entry(
        &mut self,
        parent_id: LocalItemId,
        name: &str,
        expect_folder: bool,
        settle_secs: i64,
    ) -> Result<LocalItemId> {
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs)).to_rfc3339();

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let target: (i64, Option<String>, String, i32) = tx
            .query_row(
                "SELECT i.local_id, i.remote_file_id, i.kind, i.can_trash
                 FROM dirents d JOIN items i ON i.local_id = d.child_local_id
                 WHERE d.parent_local_id = ?1 AND d.display_name = ?2",
                params![parent_id.0, name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or_else(|| CoreError::NotFound(format!("remove target {name}")))?;

        let (target_id, remote_id, kind, can_trash) = target;
        if remote_id.is_some() && can_trash == 0 {
            return Err(CoreError::PermissionDenied(format!(
                "item {name} does not have canTrash capability"
            )));
        }
        if expect_folder {
            if kind != "folder" {
                return Err(CoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotADirectory,
                    format!("{name} is not a directory"),
                )));
            }
            let children: i64 = tx.query_row(
                "SELECT COUNT(*) FROM dirents WHERE parent_local_id = ?1",
                params![target_id],
                |r| r.get(0),
            )?;
            if children > 0 {
                return Err(CoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::DirectoryNotEmpty,
                    format!("{name} is not empty"),
                )));
            }
        } else if kind == "folder" {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::IsADirectory,
                format!("{name} is a directory"),
            )));
        }

        tx.execute(
            "DELETE FROM dirents WHERE child_local_id = ?1",
            params![target_id],
        )?;

        if remote_id.is_none() {
            // Local-only item never reached Drive -> purge with zero remote ops!
            tx.execute(
                "DELETE FROM operations WHERE local_id = ?1",
                params![target_id],
            )?;
            tx.execute(
                "DELETE FROM dirty_markers WHERE local_id = ?1",
                params![target_id],
            )?;
            tx.execute(
                "DELETE FROM generations WHERE local_id = ?1",
                params![target_id],
            )?;
            tx.execute("DELETE FROM items WHERE local_id = ?1", params![target_id])?;
        } else {
            tx.execute(
                "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                params![target_id, now_str],
            )?;
            tx.execute(
                "DELETE FROM operations WHERE local_id = ?1 AND op_type IN ('rename', 'upload_content')",
                params![target_id],
            )?;
            tx.execute(
                "DELETE FROM dirty_markers WHERE local_id = ?1",
                params![target_id],
            )?;
            let has_trash: i64 = tx.query_row(
                "SELECT COUNT(*) FROM operations WHERE local_id = ?1 AND op_type = 'trash'",
                params![target_id],
                |r| r.get(0),
            )?;
            if has_trash == 0 {
                tx.execute(
                    "INSERT INTO operations (op_id, op_type, local_id, not_before, created_at, updated_at)
                     VALUES (?1, 'trash', ?2, ?3, ?4, ?4)",
                    params![Uuid::new_v4().to_string(), target_id, not_before, now_str],
                )?;
            }
        }

        tx.commit()?;
        Ok(LocalItemId(target_id))
    }

    /// Records that a writer has opened `local_id` for writing.
    ///
    /// Increments `dirty_markers.open_writers` and clears `closed_at` so `UploadWorker` skips
    /// this item for BOTH snapshots and `create_file` until all writers close!
    pub fn mark_open_for_write(
        &mut self,
        local_id: LocalItemId,
        working_path: &str,
        base: &ContentVersion,
    ) -> Result<()> {
        self.mark_open_for_write_at(local_id, working_path, base, Utc::now())
    }

    pub fn mark_open_for_write_at(
        &mut self,
        local_id: LocalItemId,
        working_path: &str,
        base: &ContentVersion,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let now_str = now.to_rfc3339();
        self.conn_mut().execute(
            "INSERT INTO dirty_markers (local_id, working_path, base_head_revision, base_checksum, fsynced_at, closed_at, open_writers, dirty_since_fsync)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, 1, 1)
             ON CONFLICT(local_id) DO UPDATE SET
               working_path = excluded.working_path,
               base_head_revision = COALESCE(dirty_markers.base_head_revision, excluded.base_head_revision),
               base_checksum = COALESCE(dirty_markers.base_checksum, excluded.base_checksum),
               closed_at = NULL,
               open_writers = dirty_markers.open_writers + 1,
               dirty_since_fsync = 1",
            params![
                local_id.0,
                working_path,
                base.head_revision_id,
                base.checksum,
                now_str
            ],
        )?;
        Ok(())
    }

    /// Marks an open dirty file as having un-fsynced bytes written since the last `fsync()`
    /// so `UploadWorker` never snapshots a mid-write buffer between two `fsync()` calls (Invariant 9).
    pub fn mark_dirty_written(&mut self, local_id: LocalItemId) -> Result<()> {
        self.conn_mut().execute(
            "UPDATE dirty_markers SET dirty_since_fsync = 1 WHERE local_id = ?1",
            params![local_id.0],
        )?;
        Ok(())
    }

    /// Updates an item's local `modified_time` (e.g. `utimensat` / `rsync -a` / `cp -p`).
    pub fn local_set_mtime(&mut self, local_id: LocalItemId, mtime: DateTime<Utc>) -> Result<()> {
        let now_str = Utc::now().to_rfc3339();
        self.conn_mut().execute(
            "UPDATE items SET modified_time = ?2, updated_at = ?3 WHERE local_id = ?1",
            params![local_id.0, mtime.to_rfc3339(), now_str],
        )?;
        Ok(())
    }

    /// Durable `fsync` semantics (DESIGN.md Section 3): records a `dirty_markers` row without
    /// cutting a generation or moving the working file. Preserves the original remote base
    /// `ContentVersion` and current `open_writers` count across repeated writes/fsyncs.
    pub fn mark_dirty_fsync(
        &mut self,
        local_id: LocalItemId,
        working_path: &str,
        base: &ContentVersion,
        size_bytes: u64,
    ) -> Result<()> {
        self.mark_dirty_fsync_at(local_id, working_path, base, size_bytes, Utc::now())
    }

    pub fn mark_dirty_fsync_at(
        &mut self,
        local_id: LocalItemId,
        working_path: &str,
        base: &ContentVersion,
        size_bytes: u64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let now_str = now.to_rfc3339();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO dirty_markers (local_id, working_path, base_head_revision, base_checksum, fsynced_at, closed_at, open_writers, dirty_since_fsync, first_dirty_at)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, 0, 0, ?5)
             ON CONFLICT(local_id) DO UPDATE SET
               working_path = excluded.working_path,
               base_head_revision = COALESCE(dirty_markers.base_head_revision, excluded.base_head_revision),
               base_checksum = COALESCE(dirty_markers.base_checksum, excluded.base_checksum),
               fsynced_at = excluded.fsynced_at,
               closed_at = NULL,
               dirty_since_fsync = 0,
               first_dirty_at = COALESCE(dirty_markers.first_dirty_at, excluded.fsynced_at)",
            params![
                local_id.0,
                working_path,
                base.head_revision_id,
                base.checksum,
                now_str
            ],
        )?;
        tx.execute(
            "UPDATE items SET size = ?2, modified_time = ?3, updated_at = ?3 WHERE local_id = ?1",
            params![local_id.0, size_bytes as i64, now_str],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Records that a writer handle for `local_id` has closed. Decrements `open_writers`; when
    /// the last writer closes (`open_writers == 0`), sets `closed_at = now` and resets any
    /// pending `create_file` settle deadline to `now + settle_secs` so slow temp-then-rename
    /// saves never upload prematurely!
    pub fn mark_dirty_closed(&mut self, local_id: LocalItemId, size_bytes: u64) -> Result<()> {
        self.mark_dirty_closed_at(local_id, size_bytes, DEFAULT_SETTLE_SECS, Utc::now())
    }

    pub fn mark_dirty_closed_with_settle(
        &mut self,
        local_id: LocalItemId,
        size_bytes: u64,
        settle_secs: i64,
    ) -> Result<()> {
        self.mark_dirty_closed_at(local_id, size_bytes, settle_secs, Utc::now())
    }

    pub fn mark_dirty_closed_at(
        &mut self,
        local_id: LocalItemId,
        size_bytes: u64,
        settle_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs.max(0))).to_rfc3339();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE dirty_markers
             SET open_writers = MAX(open_writers - 1, 0),
                 closed_at = CASE WHEN MAX(open_writers - 1, 0) = 0 THEN ?2 ELSE NULL END
             WHERE local_id = ?1",
            params![local_id.0, now_str],
        )?;
        // If the last writer closed with NO new writes since an already-snapshotted `fsync()`,
        // drop the clean marker so we don't upload an identical duplicate generation on close.
        tx.execute(
            "DELETE FROM dirty_markers
             WHERE local_id = ?1
               AND open_writers = 0
               AND dirty_since_fsync = 0
               AND snapshotted_fsynced_at IS NOT NULL
               AND snapshotted_fsynced_at >= fsynced_at",
            params![local_id.0],
        )?;
        // Reset settle deadline on pending `create_file` so the quiet window runs AFTER close!
        tx.execute(
            "UPDATE operations
             SET not_before = ?2, updated_at = ?3
             WHERE local_id = ?1 AND op_type = 'create_file'",
            params![local_id.0, not_before, now_str],
        )?;
        tx.execute(
            "UPDATE items SET size = ?2, modified_time = ?3, updated_at = ?3 WHERE local_id = ?1",
            params![local_id.0, size_bytes as i64, now_str],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Startup crash recovery ONLY (must run before any new FUSE writer handles can open):
    /// resets leftover `open_writers` to `0` and marks unclosed dirty markers ready so every
    /// `fsync`ed working file left behind by a prior daemon crash is snapshotted and uploaded!
    pub fn recover_crashed_dirty_markers(&mut self) -> Result<usize> {
        let n = self.conn_mut().execute(
            "UPDATE dirty_markers
             SET open_writers = 0,
                 dirty_since_fsync = 0,
                 closed_at = COALESCE(closed_at, fsynced_at)",
            [],
        )?;
        Ok(n)
    }

    pub fn get_dirty_marker(&self, local_id: LocalItemId) -> Result<Option<DirtyMarkerRow>> {
        let row = self
            .conn()
            .query_row(
                "SELECT local_id, working_path, base_head_revision, base_checksum,
                        fsynced_at, closed_at, open_writers, dirty_since_fsync,
                        snapshotted_fsynced_at, first_dirty_at
                 FROM dirty_markers WHERE local_id = ?1",
                params![local_id.0],
                |r| {
                    let fsynced: String = r.get(4)?;
                    let closed: Option<String> = r.get(5)?;
                    let snap: Option<String> = r.get(8)?;
                    let first_dirty: Option<String> = r.get(9)?;
                    Ok(DirtyMarkerRow {
                        local_id: LocalItemId(r.get(0)?),
                        working_path: r.get(1)?,
                        base_head_revision: r.get(2)?,
                        base_checksum: r.get(3)?,
                        fsynced_at: parse_rfc3339(&fsynced),
                        closed_at: closed.as_deref().map(parse_rfc3339),
                        open_writers: r.get(6)?,
                        dirty_since_fsync: r.get::<_, i32>(7)? != 0,
                        snapshotted_fsynced_at: snap.as_deref().map(parse_rfc3339),
                        first_dirty_at: first_dirty.as_deref().map(parse_rfc3339),
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Returns the latest unacknowledged local generation `(row, rel_path, size)` for `local_id`,
    /// so reads immediately serve local edits between generation cut and Drive ack (Invariant 7).
    pub fn get_latest_unacked_generation(
        &self,
        local_id: LocalItemId,
    ) -> Result<Option<(GenerationRow, String, u64)>> {
        let row = self
            .conn()
            .query_row(
                "SELECT g.local_id, g.gen_num, g.blob_id, g.base_head_revision, g.base_checksum,
                        g.state, g.created_at, b.rel_path, b.size
                 FROM generations g
                 JOIN blobs b ON b.blob_id = g.blob_id
                 WHERE g.local_id = ?1 AND g.state IN ('local_dirty', 'uploading')
                 ORDER BY g.gen_num DESC
                 LIMIT 1",
                params![local_id.0],
                |r| {
                    let created: String = r.get(6)?;
                    let size: i64 = r.get(8)?;
                    Ok((
                        GenerationRow {
                            local_id: LocalItemId(r.get(0)?),
                            gen_num: r.get(1)?,
                            blob_id: r.get(2)?,
                            base_head_revision: r.get(3)?,
                            base_checksum: r.get(4)?,
                            state: r.get(5)?,
                            created_at: parse_rfc3339(&created),
                        },
                        r.get::<_, String>(7)?,
                        size.max(0) as u64,
                    ))
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Lists dirty markers eligible for generation snapshotting.
    ///
    /// Lists dirty markers eligible for generation snapshotting:
    /// 1. Closed files (`open_writers == 0 AND closed_at IS NOT NULL`) past the settle window.
    /// 2. Long-lived open **established** files (`remote_file_id IS NOT NULL`) that were
    ///    explicitly `fsync()`'d (`dirty_since_fsync == 0`) past the settle window and haven't
    ///    already been snapshotted for that `fsynced_at` — upholding Invariant 9 while letting
    ///    long-running apps upload fsynced saves without closing the fd!
    ///
    /// Temp/new files (`remote_file_id IS NULL`) and un-fsynced open files (`dirty_since_fsync = 1`)
    /// are NEVER snapshotted while open.
    pub fn list_ready_dirty_markers(
        &self,
        settle_secs: i64,
        ignore_settle: bool,
    ) -> Result<Vec<DirtyMarkerRow>> {
        self.list_ready_dirty_markers_at(Utc::now(), settle_secs, ignore_settle)
    }

    pub fn list_ready_dirty_markers_at(
        &self,
        now: DateTime<Utc>,
        settle_secs: i64,
        ignore_settle: bool,
    ) -> Result<Vec<DirtyMarkerRow>> {
        let cutoff = (now - Duration::seconds(settle_secs.max(0))).to_rfc3339();
        let max_wait = settle_secs.max(DEFAULT_MAX_OPEN_FSYNC_WAIT_SECS);
        let max_wait_cutoff = (now - Duration::seconds(max_wait)).to_rfc3339();
        let sql = if ignore_settle {
            "SELECT dm.local_id, dm.working_path, dm.base_head_revision, dm.base_checksum,
                    dm.fsynced_at, dm.closed_at, dm.open_writers, dm.dirty_since_fsync,
                    dm.snapshotted_fsynced_at, dm.first_dirty_at
             FROM dirty_markers dm
             JOIN items i ON i.local_id = dm.local_id
             WHERE (dm.open_writers = 0 AND dm.closed_at IS NOT NULL)
                OR (
                    dm.open_writers > 0
                    AND i.remote_file_id IS NOT NULL
                    AND dm.dirty_since_fsync = 0
                    AND (dm.snapshotted_fsynced_at IS NULL OR dm.snapshotted_fsynced_at < dm.fsynced_at)
                )
             ORDER BY COALESCE(dm.closed_at, dm.fsynced_at) ASC"
        } else {
            "SELECT dm.local_id, dm.working_path, dm.base_head_revision, dm.base_checksum,
                    dm.fsynced_at, dm.closed_at, dm.open_writers, dm.dirty_since_fsync,
                    dm.snapshotted_fsynced_at, dm.first_dirty_at
             FROM dirty_markers dm
             JOIN items i ON i.local_id = dm.local_id
             WHERE (dm.open_writers = 0 AND dm.closed_at IS NOT NULL AND dm.closed_at <= ?1)
                OR (
                    dm.open_writers > 0
                    AND i.remote_file_id IS NOT NULL
                    AND dm.dirty_since_fsync = 0
                    AND (
                        dm.fsynced_at <= ?1
                        OR (dm.first_dirty_at IS NOT NULL AND dm.first_dirty_at <= ?2)
                    )
                    AND (dm.snapshotted_fsynced_at IS NULL OR dm.snapshotted_fsynced_at < dm.fsynced_at)
                )
             ORDER BY COALESCE(dm.closed_at, dm.fsynced_at) ASC"
        };
        let mut stmt = self.conn().prepare(sql)?;
        let mut rows = if ignore_settle {
            stmt.query([])?
        } else {
            stmt.query(params![cutoff, max_wait_cutoff])?
        };
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let fsynced: String = r.get(4)?;
            let closed: Option<String> = r.get(5)?;
            let snap: Option<String> = r.get(8)?;
            let first_dirty: Option<String> = r.get(9)?;
            out.push(DirtyMarkerRow {
                local_id: LocalItemId(r.get(0)?),
                working_path: r.get(1)?,
                base_head_revision: r.get(2)?,
                base_checksum: r.get(3)?,
                fsynced_at: parse_rfc3339(&fsynced),
                closed_at: closed.as_deref().map(parse_rfc3339),
                open_writers: r.get(6)?,
                dirty_since_fsync: r.get::<_, i32>(7)? != 0,
                snapshotted_fsynced_at: snap.as_deref().map(parse_rfc3339),
                first_dirty_at: first_dirty.as_deref().map(parse_rfc3339),
            });
        }
        Ok(out)
    }

    /// Step 4 of DESIGN.md Section 3 crash-safe generation commit order:
    /// atomically records the immutable blob, new generation, outbound upload intent,
    /// and clears the matching `dirty_markers` row in one SQLite WAL transaction.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_generation_and_queue_upload(
        &mut self,
        local_id: LocalItemId,
        blob_id: &str,
        rel_path: &str,
        size: u64,
        sha256: &str,
        base: &ContentVersion,
        settle_secs: i64,
        expected_fsynced_at: DateTime<Utc>,
    ) -> Result<i64> {
        self.commit_generation_and_queue_upload_at(
            local_id,
            blob_id,
            rel_path,
            size,
            sha256,
            base,
            settle_secs,
            expected_fsynced_at,
            Utc::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_generation_and_queue_upload_at(
        &mut self,
        local_id: LocalItemId,
        blob_id: &str,
        rel_path: &str,
        size: u64,
        sha256: &str,
        base: &ContentVersion,
        settle_secs: i64,
        expected_fsynced_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<i64> {
        let now_str = now.to_rfc3339();
        let not_before = (now + Duration::seconds(settle_secs.max(0))).to_rfc3339();
        let expected_fsynced_str = expected_fsynced_at.to_rfc3339();

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let item_meta: Option<(Option<String>, String, i32)> = tx
            .query_row(
                "SELECT remote_file_id, raw_name, trashed FROM items WHERE local_id = ?1",
                params![local_id.0],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((remote_file_id, raw_name, trashed)) = item_meta else {
            tx.execute(
                "DELETE FROM dirty_markers WHERE local_id = ?1",
                params![local_id.0],
            )?;
            tx.commit()?;
            return Ok(0);
        };

        tx.execute(
            "INSERT INTO blobs (blob_id, local_id, content_rev, content_checksum, rel_path, size, sha256, state, last_accessed, created_at)
             VALUES (?1, ?2, NULL, NULL, ?3, ?4, ?5, 'dirty', ?6, ?6)",
            params![blob_id, local_id.0, rel_path, size as i64, sha256, now_str],
        )?;

        let next_gen: i64 = tx.query_row(
            "SELECT COALESCE(MAX(gen_num), 0) + 1 FROM generations WHERE local_id = ?1",
            params![local_id.0],
            |r| r.get(0),
        )?;

        // Intermediate generations that never started uploading may be skipped.
        tx.execute(
            "UPDATE generations SET state = 'superseded'
             WHERE local_id = ?1 AND state = 'local_dirty'",
            params![local_id.0],
        )?;

        tx.execute(
            "INSERT INTO generations (local_id, gen_num, blob_id, base_head_revision, base_checksum, state, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'local_dirty', ?6)",
            params![
                local_id.0,
                next_gen,
                blob_id,
                base.head_revision_id,
                base.checksum,
                now_str
            ],
        )?;

        tx.execute(
            "UPDATE items SET size = ?2, modified_time = ?3, updated_at = ?3 WHERE local_id = ?1",
            params![local_id.0, size as i64, now_str],
        )?;

        // Always queue upload for established items even if `trashed == 1` (e.g., remote
        // revocation arrived while a dirty working file was waiting to snapshot), so
        // `UploadWorker` rescues the fsynced bytes into a My Drive conflict copy (Invariant 1)!
        if remote_file_id.is_none() {
            if trashed == 0 && !is_ephemeral_name(&raw_name) {
                let updated = tx.execute(
                    "UPDATE operations
                     SET generation = ?2, updated_at = ?3
                     WHERE local_id = ?1 AND op_type = 'create_file'",
                    params![local_id.0, next_gen, now_str],
                )?;
                if updated == 0 {
                    let parent_id: Option<i64> = tx
                        .query_row(
                            "SELECT parent_local_id FROM dirents WHERE child_local_id = ?1",
                            params![local_id.0],
                            |r| r.get(0),
                        )
                        .optional()?;
                    tx.execute(
                        "INSERT INTO operations (
                            op_id, op_type, local_id, target_parent_id, target_name,
                            generation, not_before, created_at, updated_at
                         ) VALUES (?1, 'create_file', ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                        params![
                            Uuid::new_v4().to_string(),
                            local_id.0,
                            parent_id,
                            raw_name,
                            next_gen,
                            not_before,
                            now_str
                        ],
                    )?;
                }
            }
        } else {
            upsert_upload_content_op_tx(&tx, local_id.0, next_gen, &not_before, &now_str)?;
        }

        // If closed with no newer fsync, clear the dirty marker; if still held open by a
        // long-lived writer, keep `open_writers` intact and record `snapshotted_fsynced_at` so
        // this checkpoint is uploaded once without re-snapshotting until another fsync occurs.
        tx.execute(
            "DELETE FROM dirty_markers
             WHERE local_id = ?1 AND fsynced_at = ?2 AND open_writers = 0",
            params![local_id.0, expected_fsynced_str],
        )?;
        tx.execute(
            "UPDATE dirty_markers
             SET snapshotted_fsynced_at = ?2,
                 first_dirty_at = NULL
             WHERE local_id = ?1 AND fsynced_at = ?2 AND open_writers > 0",
            params![local_id.0, expected_fsynced_str],
        )?;

        tx.execute(
            "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
             VALUES (?1, 'generation_queued', ?2, ?3)",
            params![
                local_id.0,
                serde_json::json!({ "gen_num": next_gen, "size": size }).to_string(),
                now_str
            ],
        )?;

        tx.commit()?;
        Ok(next_gen)
    }

    pub fn list_pending_operations(&self, ignore_settle: bool) -> Result<Vec<OperationRow>> {
        self.list_pending_operations_at(Utc::now(), ignore_settle)
    }

    /// Lists outbound operations ready to run at `now`.
    ///
    /// Lists outbound operations ready to run at `now`.
    ///
    /// **SKIPS** `create_file` / namespace ops whose item has `dirty_markers.open_writers > 0`
    /// so slow temp-then-rename saves never upload prematurely, while allowing already-snapshotted
    /// immutable `upload_content` generations on established open files to upload cleanly!
    pub fn list_pending_operations_at(
        &self,
        now: DateTime<Utc>,
        ignore_settle: bool,
    ) -> Result<Vec<OperationRow>> {
        let now_str = now.to_rfc3339();
        let sql = if ignore_settle {
            "SELECT o.op_id, o.op_type, o.local_id, o.origin_parent_id, o.origin_name,
                    o.target_parent_id, o.target_name, o.depends_on, o.generation, o.not_before,
                    o.pregenerated_remote_id, o.conflict_pregenerated_id, o.resumable_session_uri,
                    o.attempts, o.next_retry_at, o.last_error
             FROM operations o
             WHERE o.op_type = 'upload_content'
                OR NOT EXISTS (
                    SELECT 1 FROM dirty_markers dm
                    WHERE dm.local_id = o.local_id AND dm.open_writers > 0
                )
             ORDER BY o.created_at ASC"
        } else {
            "SELECT o.op_id, o.op_type, o.local_id, o.origin_parent_id, o.origin_name,
                    o.target_parent_id, o.target_name, o.depends_on, o.generation, o.not_before,
                    o.pregenerated_remote_id, o.conflict_pregenerated_id, o.resumable_session_uri,
                    o.attempts, o.next_retry_at, o.last_error
             FROM operations o
             WHERE o.not_before <= ?1
               AND (o.next_retry_at IS NULL OR o.next_retry_at <= ?1)
               AND (
                   o.op_type = 'upload_content'
                   OR NOT EXISTS (
                       SELECT 1 FROM dirty_markers dm
                       WHERE dm.local_id = o.local_id AND dm.open_writers > 0
                   )
               )
             ORDER BY o.created_at ASC"
        };
        let mut stmt = self.conn().prepare(sql)?;
        let mut rows = if ignore_settle {
            stmt.query([])?
        } else {
            stmt.query(params![now_str])?
        };
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let not_before: String = r.get(9)?;
            let next_retry: Option<String> = r.get(14)?;
            out.push(OperationRow {
                op_id: r.get(0)?,
                op_type: r.get(1)?,
                local_id: LocalItemId(r.get(2)?),
                origin_parent_id: r.get::<_, Option<i64>>(3)?.map(LocalItemId),
                origin_name: r.get(4)?,
                target_parent_id: r.get::<_, Option<i64>>(5)?.map(LocalItemId),
                target_name: r.get(6)?,
                depends_on: r.get(7)?,
                generation: r.get(8)?,
                not_before: parse_rfc3339(&not_before),
                pregenerated_remote_id: r.get(10)?,
                conflict_pregenerated_id: r.get(11)?,
                resumable_session_uri: r.get(12)?,
                attempts: r.get(13)?,
                next_retry_at: next_retry.as_deref().map(parse_rfc3339),
                last_error: r.get(15)?,
            });
        }
        Ok(out)
    }

    pub fn list_conflicts(&self, include_resolved: bool) -> Result<Vec<ConflictRow>> {
        let sql = if include_resolved {
            "SELECT conflict_id, local_id, path, conflict_copy_remote_id, conflict_blob_id, reason, resolved, created_at
             FROM conflicts ORDER BY created_at DESC"
        } else {
            "SELECT conflict_id, local_id, path, conflict_copy_remote_id, conflict_blob_id, reason, resolved, created_at
             FROM conflicts WHERE resolved = 0 ORDER BY created_at DESC"
        };
        let mut stmt = self.conn().prepare(sql)?;
        let rows = stmt.query_map([], |r| {
            let created: String = r.get(7)?;
            Ok(ConflictRow {
                conflict_id: r.get(0)?,
                local_id: LocalItemId(r.get(1)?),
                path: r.get(2)?,
                conflict_copy_remote_id: r.get(3)?,
                conflict_blob_id: r.get(4)?,
                reason: r.get(5)?,
                resolved: r.get::<_, i32>(6)? != 0,
                created_at: parse_rfc3339(&created),
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn record_conflict(
        &mut self,
        local_id: LocalItemId,
        path: &str,
        conflict_copy_remote_id: Option<&str>,
        conflict_blob_id: Option<&str>,
        reason: &str,
    ) -> Result<(String, i64)> {
        let conflict_id = Uuid::new_v4().to_string();
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO conflicts (conflict_id, local_id, path, conflict_copy_remote_id, conflict_blob_id, reason, resolved, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7)",
            params![
                conflict_id,
                local_id.0,
                path,
                conflict_copy_remote_id,
                conflict_blob_id,
                reason,
                now
            ],
        )?;
        tx.execute(
            "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
             VALUES (?1, 'conflict_detected', ?2, ?3)",
            params![
                local_id.0,
                serde_json::json!({
                    "conflict_id": conflict_id,
                    "path": path,
                    "reason": reason,
                })
                .to_string(),
                now
            ],
        )?;
        let seq = tx.last_insert_rowid();
        tx.commit()?;
        Ok((conflict_id, seq))
    }

    pub fn resolve_conflict(&mut self, conflict_id: &str) -> Result<bool> {
        let n = self.conn_mut().execute(
            "UPDATE conflicts SET resolved = 1 WHERE conflict_id = ?1",
            params![conflict_id],
        )?;
        Ok(n > 0)
    }
}

fn upsert_upload_content_op_tx(
    tx: &rusqlite::Transaction<'_>,
    local_id: i64,
    gen_num: i64,
    not_before: &str,
    now_str: &str,
) -> Result<()> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT op_id FROM operations WHERE local_id = ?1 AND op_type = 'upload_content' LIMIT 1",
            params![local_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(op_id) = existing {
        tx.execute(
            "UPDATE operations
             SET generation = ?2, resumable_session_uri = NULL, not_before = ?3, updated_at = ?4
             WHERE op_id = ?1",
            params![op_id, gen_num, not_before, now_str],
        )?;
    } else {
        tx.execute(
            "INSERT INTO operations (
                op_id, op_type, local_id, generation, not_before, created_at, updated_at
             ) VALUES (?1, 'upload_content', ?2, ?3, ?4, ?5, ?5)",
            params![
                Uuid::new_v4().to_string(),
                local_id,
                gen_num,
                not_before,
                now_str
            ],
        )?;
    }
    Ok(())
}

fn parse_rfc3339(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}
