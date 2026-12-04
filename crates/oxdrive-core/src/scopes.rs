//! Phase 4 Shared Namespace management: `scopes`, `scope_items`, `view_entries`, and
//! `shortcut_targets` (DESIGN.md Section 4 & Section 5.2–5.3).

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::db::{ReplicaDb, reconcile_single_dirent_tx};
use crate::drive::SharedDrive;
use crate::error::Result;
use crate::model::{ItemKind, ItemRecord, LocalItemId};

pub const SCOPE_MY_DRIVE: &str = "my_drive";
pub const SCOPE_SHARED_WITH_ME: &str = "shared_with_me";
pub const SYNTHETIC_SHARED_DRIVES_REMOTE_ID: &str = "__oxdrive_shared_drives__";
pub const SYNTHETIC_SHARED_WITH_ME_REMOTE_ID: &str = "__oxdrive_shared_with_me__";

pub fn shared_drive_scope_key(drive_id: &str) -> String {
    format!("shared_drive:{drive_id}")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeRow {
    pub scope_key: String,
    pub account_id: String,
    pub scope_kind: String,
    pub drive_id: Option<String>,
    pub name: String,
    pub root_local_id: LocalItemId,
    pub hidden: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShortcutTargetRow {
    pub shortcut_local_id: LocalItemId,
    pub target_remote_id: String,
    pub target_mime_type: Option<String>,
    pub target_local_id: Option<LocalItemId>,
    pub broken: bool,
}

#[derive(Debug, Clone)]
pub enum ShortcutResolution {
    Resolved(Box<ItemRecord>),
    Broken { target_remote_id: String },
    CycleDetected { target_remote_id: String },
}

impl ReplicaDb {
    /// Registers the default `My Drive` scope pointing to `LocalItemId::ROOT`.
    pub fn ensure_my_drive_scope(&mut self, account_id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        self.conn_mut().execute(
            "INSERT INTO scopes (scope_key, account_id, scope_kind, drive_id, name, root_local_id, hidden, updated_at)
             VALUES (?1, ?2, 'my_drive', NULL, 'My Drive', 1, 0, ?3)
             ON CONFLICT(scope_key) DO UPDATE SET updated_at = excluded.updated_at",
            params![SCOPE_MY_DRIVE, account_id, now],
        )?;
        Ok(())
    }

    /// Materializes (or returns) the synthetic read-only `/Shared drives` container folder.
    pub fn ensure_shared_drives_container(&mut self, account_id: &str) -> Result<LocalItemId> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<i64> = tx
            .query_row(
                "SELECT local_id FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, SYNTHETIC_SHARED_DRIVES_REMOTE_ID],
                |r| r.get(0),
            )
            .optional()?;
        let container_id = if let Some(id) = existing {
            tx.execute(
                "UPDATE items SET trashed = 0, updated_at = ?2 WHERE local_id = ?1",
                params![id, now],
            )?;
            id
        } else {
            tx.execute(
                "INSERT INTO items (
                    account_id, remote_file_id, parent_remote_id, drive_id,
                    kind, mime_type, raw_name, size, trashed, created_local_only,
                    can_download, can_edit, can_rename, can_trash, can_add_children,
                    modified_time, updated_at
                 ) VALUES (
                    ?1, ?2, NULL, NULL,
                    'folder', 'application/vnd.google-apps.folder', 'Shared drives', NULL, 0, 0,
                    0, 0, 0, 0, 0,
                    ?3, ?3
                 )",
                params![account_id, SYNTHETIC_SHARED_DRIVES_REMOTE_ID, now],
            )?;
            tx.last_insert_rowid()
        };
        tx.execute(
            "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
             VALUES (1, 'Shared drives', ?1)",
            params![container_id],
        )?;
        tx.commit()?;
        Ok(LocalItemId(container_id))
    }

    /// Registers a Shared Drive scope under `/Shared drives/<drive.name>` with `remote_file_id = drive.id`.
    pub fn upsert_shared_drive_scope(
        &mut self,
        account_id: &str,
        drive: &SharedDrive,
    ) -> Result<ScopeRow> {
        let container_id = self.ensure_shared_drives_container(account_id)?;
        let scope_key = shared_drive_scope_key(&drive.id);
        let now = Utc::now();
        let now_str = now.to_rfc3339();

        let root_local_id = {
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT local_id FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                    params![account_id, drive.id],
                    |r| r.get(0),
                )
                .optional()?;
            let id = if let Some(id) = existing {
                tx.execute(
                    "UPDATE items SET
                        raw_name = ?2,
                        drive_id = ?3,
                        parent_remote_id = ?4,
                        trashed = ?5,
                        can_add_children = 1,
                        can_edit = 1,
                        can_rename = 0,
                        can_trash = 0,
                        updated_at = ?6
                     WHERE local_id = ?1",
                    params![
                        id,
                        drive.name,
                        drive.id,
                        SYNTHETIC_SHARED_DRIVES_REMOTE_ID,
                        i32::from(drive.hidden),
                        now_str
                    ],
                )?;
                id
            } else {
                tx.execute(
                    "INSERT INTO items (
                        account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time, updated_at
                     ) VALUES (
                        ?1, ?2, ?3, ?2,
                        'folder', 'application/vnd.google-apps.folder', ?4, NULL, ?5, 0,
                        0, 1, 0, 0, 1,
                        ?6, ?6
                     )",
                    params![
                        account_id,
                        drive.id,
                        SYNTHETIC_SHARED_DRIVES_REMOTE_ID,
                        drive.name,
                        i32::from(drive.hidden),
                        now_str
                    ],
                )?;
                tx.last_insert_rowid()
            };

            tx.execute(
                "INSERT INTO scopes (scope_key, account_id, scope_kind, drive_id, name, root_local_id, hidden, updated_at)
                 VALUES (?1, ?2, 'shared_drive', ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(scope_key) DO UPDATE SET
                   name = excluded.name,
                   root_local_id = excluded.root_local_id,
                   hidden = excluded.hidden,
                   updated_at = excluded.updated_at",
                params![
                    scope_key,
                    account_id,
                    drive.id,
                    drive.name,
                    id,
                    i32::from(drive.hidden),
                    now_str
                ],
            )?;

            if !drive.hidden {
                reconcile_single_dirent_tx(
                    &tx,
                    id,
                    container_id.0,
                    "folder",
                    "application/vnd.google-apps.folder",
                    &drive.name,
                    Some(&drive.id),
                )?;
            } else {
                tx.execute("DELETE FROM dirents WHERE child_local_id = ?1", params![id])?;
            }
            tx.commit()?;
            LocalItemId(id)
        };

        Ok(ScopeRow {
            scope_key,
            account_id: account_id.to_string(),
            scope_kind: "shared_drive".into(),
            drive_id: Some(drive.id.clone()),
            name: drive.name.clone(),
            root_local_id,
            hidden: drive.hidden,
            updated_at: now,
        })
    }

    /// Materializes (or returns) the synthetic read-only `/Shared with me` scope folder.
    pub fn ensure_shared_with_me_scope(&mut self, account_id: &str) -> Result<ScopeRow> {
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let root_local_id = {
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT local_id FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                    params![account_id, SYNTHETIC_SHARED_WITH_ME_REMOTE_ID],
                    |r| r.get(0),
                )
                .optional()?;
            let id = if let Some(id) = existing {
                tx.execute(
                    "UPDATE items SET trashed = 0, updated_at = ?2 WHERE local_id = ?1",
                    params![id, now_str],
                )?;
                id
            } else {
                tx.execute(
                    "INSERT INTO items (
                        account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time, updated_at
                     ) VALUES (
                        ?1, ?2, NULL, NULL,
                        'folder', 'application/vnd.google-apps.folder', 'Shared with me', NULL, 0, 0,
                        0, 0, 0, 0, 0,
                        ?3, ?3
                     )",
                    params![account_id, SYNTHETIC_SHARED_WITH_ME_REMOTE_ID, now_str],
                )?;
                tx.last_insert_rowid()
            };
            tx.execute(
                "INSERT INTO scopes (scope_key, account_id, scope_kind, drive_id, name, root_local_id, hidden, updated_at)
                 VALUES (?1, ?2, 'shared_with_me', NULL, 'Shared with me', ?3, 0, ?4)
                 ON CONFLICT(scope_key) DO UPDATE SET
                   root_local_id = excluded.root_local_id,
                   updated_at = excluded.updated_at",
                params![SCOPE_SHARED_WITH_ME, account_id, id, now_str],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO dirents (parent_local_id, display_name, child_local_id)
                 VALUES (1, 'Shared with me', ?1)",
                params![id],
            )?;
            tx.commit()?;
            LocalItemId(id)
        };

        Ok(ScopeRow {
            scope_key: SCOPE_SHARED_WITH_ME.into(),
            account_id: account_id.to_string(),
            scope_kind: "shared_with_me".into(),
            drive_id: None,
            name: "Shared with me".into(),
            root_local_id,
            hidden: false,
            updated_at: now,
        })
    }

    pub fn list_scopes(&self, account_id: &str) -> Result<Vec<ScopeRow>> {
        let mut stmt = self.conn().prepare(
            "SELECT scope_key, account_id, scope_kind, drive_id, name, root_local_id, hidden, updated_at
             FROM scopes WHERE account_id = ?1 ORDER BY scope_key ASC",
        )?;
        let rows = stmt.query_map(params![account_id], |r| {
            let ts: String = r.get(7)?;
            Ok(ScopeRow {
                scope_key: r.get(0)?,
                account_id: r.get(1)?,
                scope_kind: r.get(2)?,
                drive_id: r.get(3)?,
                name: r.get(4)?,
                root_local_id: LocalItemId(r.get(5)?),
                hidden: r.get::<_, i32>(6)? != 0,
                updated_at: parse_rfc3339(&ts),
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Returns the set of Shared Drive IDs currently registered as member scopes for `account_id`.
    pub fn known_shared_drive_ids(&self, account_id: &str) -> Result<HashSet<String>> {
        let mut stmt = self.conn().prepare(
            "SELECT drive_id FROM scopes
             WHERE account_id = ?1 AND scope_kind = 'shared_drive' AND drive_id IS NOT NULL",
        )?;
        let rows = stmt.query_map(params![account_id], |r| r.get::<_, String>(0))?;
        let mut out = HashSet::new();
        for r in rows {
            out.insert(r?);
        }
        Ok(out)
    }

    /// Records scope membership for a batch of items observed in `scope_key`.
    pub fn record_scope_membership(
        &mut self,
        scope_key: &str,
        local_ids: &[LocalItemId],
    ) -> Result<()> {
        if local_ids.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for id in local_ids {
            tx.execute(
                "INSERT OR IGNORE INTO scope_items (scope_key, local_id) VALUES (?1, ?2)",
                params![scope_key, id.0],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Reconciles a complete `Shared with me` snapshot against `scope_items('shared_with_me')`:
    /// withdraws visibility for items no longer shared, preserving any pending local edits as
    /// recoverable conflicts (DESIGN.md Section 5.3).
    pub fn replace_shared_with_me_membership(
        &mut self,
        account_id: &str,
        seen_local_ids: &HashSet<LocalItemId>,
    ) -> Result<Vec<LocalItemId>> {
        let existing: Vec<(i64, Option<String>)> = {
            let mut stmt = self.conn().prepare(
                "SELECT si.local_id, i.remote_file_id
                 FROM scope_items si
                 JOIN items i ON i.local_id = si.local_id
                 WHERE si.scope_key = ?1",
            )?;
            let rows = stmt.query_map(params![SCOPE_SHARED_WITH_ME], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            out
        };

        let mut withdrawn = Vec::new();
        for (lid, rid) in existing {
            let id = LocalItemId(lid);
            if !seen_local_ids.contains(&id)
                && let Some(remote_id) = rid
                && let Some((removed_id, _)) =
                    self.withdraw_scope_visibility(account_id, SCOPE_SHARED_WITH_ME, &remote_id)?
            {
                withdrawn.push(removed_id);
            }
        }
        Ok(withdrawn)
    }

    /// Withdraws an item's visibility from `scope_key` (DESIGN.md Section 5.3).
    ///
    /// - If the item still belongs to another scope, clean access remains through that scope.
    /// - If zero scopes remain AND pending local edits exist (`dirty_markers`, unacked
    ///   `generations`, or `upload_content`), preserves local bytes and records a recoverable
    ///   conflict instead of silently dropping data!
    pub fn withdraw_scope_visibility(
        &mut self,
        account_id: &str,
        scope_key: &str,
        remote_file_id: &str,
    ) -> Result<Option<(LocalItemId, bool)>> {
        let now = Utc::now().to_rfc3339();
        let existing: Option<(i64, String)> = self
            .conn()
            .query_row(
                "SELECT local_id, raw_name FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, remote_file_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((lid, raw_name)) = existing else {
            return Ok(None);
        };
        let local_id = LocalItemId(lid);
        let item_path = self
            .item_virtual_path(local_id)
            .unwrap_or_else(|_| format!("/{raw_name}"));

        let (remaining_scopes, has_pending_edit, blob_id) = {
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "DELETE FROM scope_items WHERE scope_key = ?1 AND local_id = ?2",
                params![scope_key, lid],
            )?;
            tx.execute(
                "DELETE FROM view_entries WHERE scope_key = ?1 AND child_local_id = ?2",
                params![scope_key, lid],
            )?;
            let rem: i64 = tx.query_row(
                "SELECT COUNT(*) FROM scope_items WHERE local_id = ?1",
                params![lid],
                |r| r.get(0),
            )?;
            let dirty: i64 = tx.query_row(
                "SELECT (SELECT COUNT(*) FROM dirty_markers WHERE local_id = ?1)
                      + (SELECT COUNT(*) FROM generations WHERE local_id = ?1 AND state IN ('local_dirty', 'uploading'))
                      + (SELECT COUNT(*) FROM operations WHERE local_id = ?1 AND op_type = 'upload_content')",
                params![lid],
                |r| r.get(0),
            )?;
            let latest_blob: Option<String> = tx
                .query_row(
                    "SELECT blob_id FROM generations
                     WHERE local_id = ?1 AND state IN ('local_dirty', 'uploading')
                     ORDER BY gen_num DESC LIMIT 1",
                    params![lid],
                    |r| r.get(0),
                )
                .optional()?;

            if rem == 0 {
                tx.execute(
                    "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                    params![lid, now],
                )?;
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![lid],
                )?;
                tx.execute(
                    "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
                     VALUES (?1, 'remote_removed', ?2, ?3)",
                    params![
                        lid,
                        serde_json::json!({
                            "remote_file_id": remote_file_id,
                            "scope_key": scope_key,
                            "had_pending_edit": dirty > 0,
                        })
                        .to_string(),
                        now
                    ],
                )?;
            }
            tx.commit()?;
            (rem, dirty > 0, latest_blob)
        };

        if remaining_scopes == 0 && has_pending_edit {
            self.record_conflict(
                local_id,
                &item_path,
                None,
                blob_id.as_deref(),
                &format!(
                    "access revoked or item removed from scope '{scope_key}' while local edits were pending"
                ),
            )?;
            return Ok(Some((local_id, true)));
        }

        Ok(Some((local_id, false)))
    }

    /// Places `Shared with me` items whose `parent_remote_id` does not resolve locally
    /// (direct non-member shares and inaccessible-parent items) under `/Shared with me/` via
    /// `view_entries` + `dirents`, while letting items with visible shared parents sit inside
    /// their parent folders normally.
    pub fn reconcile_shared_with_me_dirents(&mut self, account_id: &str) -> Result<()> {
        let scope_root: Option<i64> = self
            .conn()
            .query_row(
                "SELECT root_local_id FROM scopes WHERE scope_key = ?1 AND account_id = ?2",
                params![SCOPE_SHARED_WITH_ME, account_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(swm_root) = scope_root else {
            return Ok(());
        };

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM view_entries WHERE scope_key = ?1",
            params![SCOPE_SHARED_WITH_ME],
        )?;

        struct SwmCandidate {
            child_id: i64,
            resolved_parent: Option<i64>,
            kind: String,
            mime_type: String,
            raw_name: String,
            remote_id: Option<String>,
        }

        let candidates: Vec<SwmCandidate> = {
            let mut stmt = tx.prepare(
                "SELECT c.local_id, p.local_id, c.kind, c.mime_type, c.raw_name, c.remote_file_id
                 FROM scope_items si
                 JOIN items c ON c.local_id = si.local_id
                 LEFT JOIN items p
                   ON p.account_id = c.account_id
                  AND p.remote_file_id = c.parent_remote_id
                  AND p.trashed = 0
                 WHERE si.scope_key = ?1
                   AND c.account_id = ?2
                   AND c.trashed = 0
                 ORDER BY c.local_id ASC",
            )?;
            let rows = stmt.query_map(params![SCOPE_SHARED_WITH_ME, account_id], |r| {
                Ok(SwmCandidate {
                    child_id: r.get(0)?,
                    resolved_parent: r.get(1)?,
                    kind: r.get(2)?,
                    mime_type: r.get(3)?,
                    raw_name: r.get(4)?,
                    remote_id: r.get(5)?,
                })
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            out
        };

        for cand in candidates {
            let target_parent = cand.resolved_parent.unwrap_or(swm_root);
            reconcile_single_dirent_tx(
                &tx,
                cand.child_id,
                target_parent,
                &cand.kind,
                &cand.mime_type,
                &cand.raw_name,
                cand.remote_id.as_deref(),
            )?;
            if cand.resolved_parent.is_none() {
                // Anchor in `view_entries` so standard `reconcile_dirents` preserves this
                // inaccessible-parent / direct non-member share entry!
                let display_name: Option<String> = tx
                    .query_row(
                        "SELECT display_name FROM dirents WHERE child_local_id = ?1",
                        params![cand.child_id],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(dname) = display_name {
                    tx.execute(
                        "INSERT OR REPLACE INTO view_entries (scope_key, parent_local_id, display_name, child_local_id)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![SCOPE_SHARED_WITH_ME, swm_root, dname, cand.child_id],
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// After a complete full crawl of a Shared Drive (`corpora = "drive"`, `driveId = X`),
    /// marks items belonging to that Shared Drive that were not seen in the crawl as trashed.
    pub fn mark_unseen_drive_items_trashed(
        &mut self,
        account_id: &str,
        drive_id: &str,
        seen_remote_ids: &HashSet<String>,
    ) -> Result<Vec<LocalItemId>> {
        let scope_key = shared_drive_scope_key(drive_id);
        let existing: Vec<(i64, String)> = {
            let mut stmt = self.conn().prepare(
                "SELECT local_id, remote_file_id FROM items
                 WHERE account_id = ?1
                   AND drive_id = ?2
                   AND remote_file_id != ?2
                   AND created_local_only = 0
                   AND trashed = 0
                   AND remote_file_id IS NOT NULL",
            )?;
            let rows = stmt.query_map(params![account_id, drive_id], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            out
        };

        let mut removed = Vec::new();
        for (_, rid) in existing {
            if !seen_remote_ids.contains(&rid)
                && let Some((lid, _)) =
                    self.withdraw_scope_visibility(account_id, &scope_key, &rid)?
            {
                removed.push(lid);
            }
        }
        Ok(removed)
    }

    /// Re-resolves all `shortcut_targets` rows against active (`trashed = 0`) items in `account_id`,
    /// returning the count of broken shortcuts.
    pub fn reconcile_shortcuts(&mut self, account_id: &str) -> Result<usize> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<(i64, String)> = {
            let mut stmt = tx.prepare(
                "SELECT st.shortcut_local_id, st.target_remote_id
                 FROM shortcut_targets st
                 JOIN items i ON i.local_id = st.shortcut_local_id
                 WHERE i.account_id = ?1",
            )?;
            let mapped = stmt.query_map(params![account_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let mut out = Vec::new();
            for r in mapped {
                out.push(r?);
            }
            out
        };

        let mut broken_count = 0usize;
        for (sc_id, target_rid) in rows {
            let target_local: Option<i64> = tx
                .query_row(
                    "SELECT local_id FROM items
                     WHERE account_id = ?1 AND remote_file_id = ?2 AND trashed = 0",
                    params![account_id, target_rid],
                    |r| r.get(0),
                )
                .optional()?;
            let broken = target_local.is_none();
            if broken {
                broken_count += 1;
            }
            tx.execute(
                "UPDATE shortcut_targets
                 SET target_local_id = ?2, broken = ?3, updated_at = ?4
                 WHERE shortcut_local_id = ?1",
                params![sc_id, target_local, i32::from(broken), now],
            )?;
        }
        tx.commit()?;
        Ok(broken_count)
    }

    pub fn get_shortcut_target(
        &self,
        shortcut_local_id: LocalItemId,
    ) -> Result<Option<ShortcutTargetRow>> {
        let row = self
            .conn()
            .query_row(
                "SELECT shortcut_local_id, target_remote_id, target_mime_type, target_local_id, broken
                 FROM shortcut_targets WHERE shortcut_local_id = ?1",
                params![shortcut_local_id.0],
                |r| {
                    Ok(ShortcutTargetRow {
                        shortcut_local_id: LocalItemId(r.get(0)?),
                        target_remote_id: r.get(1)?,
                        target_mime_type: r.get(2)?,
                        target_local_id: r.get::<_, Option<i64>>(3)?.map(LocalItemId),
                        broken: r.get::<_, i32>(4)? != 0,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Follows a shortcut chain (up to 8 hops) with cycle detection, returning either the
    /// resolved live target `ItemRecord`, `Broken`, or `CycleDetected`.
    pub fn resolve_shortcut_target(
        &self,
        shortcut_local_id: LocalItemId,
    ) -> Result<ShortcutResolution> {
        let mut visited = HashSet::new();
        let mut cur = shortcut_local_id;
        visited.insert(cur);

        for _ in 0..8 {
            let Some(sc) = self.get_shortcut_target(cur)? else {
                return Ok(ShortcutResolution::Broken {
                    target_remote_id: String::new(),
                });
            };
            let Some(target_id) = sc.target_local_id else {
                return Ok(ShortcutResolution::Broken {
                    target_remote_id: sc.target_remote_id,
                });
            };
            if sc.broken {
                return Ok(ShortcutResolution::Broken {
                    target_remote_id: sc.target_remote_id,
                });
            }
            if !visited.insert(target_id) {
                return Ok(ShortcutResolution::CycleDetected {
                    target_remote_id: sc.target_remote_id,
                });
            }
            let Some(item) = self.get_item(target_id)? else {
                return Ok(ShortcutResolution::Broken {
                    target_remote_id: sc.target_remote_id,
                });
            };
            if item.trashed {
                return Ok(ShortcutResolution::Broken {
                    target_remote_id: sc.target_remote_id,
                });
            }
            if item.kind != ItemKind::Shortcut {
                return Ok(ShortcutResolution::Resolved(Box::new(item)));
            }
            cur = target_id;
        }
        Ok(ShortcutResolution::CycleDetected {
            target_remote_id: String::new(),
        })
    }

    /// Computes a relative POSIX symlink path from `shortcut_local_id`'s parent directory to its
    /// resolved target (or a clean dangling `.oxdrive-broken-shortcut-<id>` target if broken/cyclic).
    pub fn relative_shortcut_target_path(&self, shortcut_local_id: LocalItemId) -> Result<String> {
        match self.resolve_shortcut_target(shortcut_local_id)? {
            ShortcutResolution::Resolved(target) => {
                let target_path = self.item_virtual_path(target.local_id)?;
                let shortcut_path = self.item_virtual_path(shortcut_local_id)?;
                let from_dir = shortcut_path
                    .rsplit_once('/')
                    .map(|(dir, _)| if dir.is_empty() { "/" } else { dir })
                    .unwrap_or("/");
                Ok(compute_relative_virtual_path(from_dir, &target_path))
            }
            ShortcutResolution::Broken { target_remote_id } => {
                Ok(format!(".oxdrive-broken-shortcut-{target_remote_id}"))
            }
            ShortcutResolution::CycleDetected { target_remote_id } => {
                Ok(format!(".oxdrive-cyclic-shortcut-{target_remote_id}"))
            }
        }
    }

    /// Determines the canonical scope key of `local_id` for cross-scope `EXDEV` enforcement:
    /// - Shared Drive item -> `shared_drive:<drive_id>`
    /// - `Shared with me`-only item -> `shared_with_me`
    /// - Otherwise -> `my_drive`
    pub fn item_scope_key(&self, local_id: LocalItemId) -> Result<String> {
        let item = self.get_item(local_id)?;
        if let Some(ref it) = item {
            if let Some(ref did) = it.drive_id {
                return Ok(shared_drive_scope_key(did));
            }
            if it.remote_file_id.as_deref() == Some(SYNTHETIC_SHARED_WITH_ME_REMOTE_ID) {
                return Ok(SCOPE_SHARED_WITH_ME.into());
            }
        }
        let in_swm: i64 = self.conn().query_row(
            "SELECT COUNT(*) FROM scope_items WHERE local_id = ?1 AND scope_key = ?2",
            params![local_id.0, SCOPE_SHARED_WITH_ME],
            |r| r.get(0),
        )?;
        let in_my_drive: i64 = self.conn().query_row(
            "SELECT COUNT(*) FROM scope_items WHERE local_id = ?1 AND scope_key = ?2",
            params![local_id.0, SCOPE_MY_DRIVE],
            |r| r.get(0),
        )?;
        if in_swm > 0 && in_my_drive == 0 {
            return Ok(SCOPE_SHARED_WITH_ME.into());
        }
        Ok(SCOPE_MY_DRIVE.into())
    }

    /// Lists `(local_id, remote_file_id)` for all non-root items belonging to `scope_key`.
    pub fn list_scope_remote_ids(&self, scope_key: &str) -> Result<Vec<(LocalItemId, String)>> {
        let mut stmt = self.conn().prepare(
            "SELECT si.local_id, i.remote_file_id
             FROM scope_items si
             JOIN items i ON i.local_id = si.local_id
             WHERE si.scope_key = ?1
               AND i.remote_file_id IS NOT NULL
               AND i.trashed = 0",
        )?;
        let rows = stmt.query_map(params![scope_key], |r| {
            Ok((LocalItemId(r.get(0)?), r.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Cleans up a Shared Drive that the user has left (no longer present in `drives.list`):
    /// withdraws scope visibility for every item (preserving any pending local edits as
    /// recoverable conflicts!), removes the drive root dirent, scope row, and feed cursor.
    pub fn withdraw_shared_drive_membership(
        &mut self,
        account_id: &str,
        drive_id: &str,
    ) -> Result<Vec<LocalItemId>> {
        let scope_key = shared_drive_scope_key(drive_id);
        let items = self.list_scope_remote_ids(&scope_key)?;
        let mut invalidated = Vec::new();
        for (_, remote_id) in items {
            if remote_id == drive_id {
                continue;
            }
            if let Some((lid, _)) =
                self.withdraw_scope_visibility(account_id, &scope_key, &remote_id)?
            {
                invalidated.push(lid);
            }
        }

        let now = Utc::now().to_rfc3339();
        let feed_key = format!("{account_id}:drive:{drive_id}");
        let root_id: Option<i64> = self
            .conn()
            .query_row(
                "SELECT root_local_id FROM scopes WHERE scope_key = ?1 AND account_id = ?2",
                params![scope_key, account_id],
                |r| r.get(0),
            )
            .optional()?;

        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(rid) = root_id {
            tx.execute(
                "DELETE FROM dirents WHERE child_local_id = ?1 OR parent_local_id = ?1",
                params![rid],
            )?;
            tx.execute(
                "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                params![rid, now],
            )?;
            invalidated.push(LocalItemId(rid));
        }
        tx.execute(
            "DELETE FROM scope_items WHERE scope_key = ?1",
            params![scope_key],
        )?;
        tx.execute(
            "DELETE FROM view_entries WHERE scope_key = ?1",
            params![scope_key],
        )?;
        tx.execute(
            "DELETE FROM scopes WHERE scope_key = ?1 AND account_id = ?2",
            params![scope_key, account_id],
        )?;
        tx.execute("DELETE FROM cursors WHERE feed_key = ?1", params![feed_key])?;
        tx.commit()?;
        Ok(invalidated)
    }

    /// Returns up to `limit` distinct `target_remote_id`s for active shortcuts whose target
    /// item is not yet in the local replica (so `SyncEngine` can probe them via `files.get`).
    pub fn list_unresolved_shortcut_targets(
        &self,
        account_id: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        let mut stmt = self.conn().prepare(
            "SELECT DISTINCT st.target_remote_id
             FROM shortcut_targets st
             JOIN items i ON i.local_id = st.shortcut_local_id
             WHERE i.account_id = ?1
               AND i.trashed = 0
               AND st.target_local_id IS NULL
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![account_id, limit as i64], |r| r.get(0))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

fn compute_relative_virtual_path(from_dir: &str, to_path: &str) -> String {
    let from_parts: Vec<&str> = from_dir.split('/').filter(|s| !s.is_empty()).collect();
    let to_parts: Vec<&str> = to_path.split('/').filter(|s| !s.is_empty()).collect();
    let mut common = 0usize;
    while common < from_parts.len()
        && common < to_parts.len()
        && from_parts[common] == to_parts[common]
    {
        common += 1;
    }
    let mut rel = vec![".."; from_parts.len() - common];
    for part in &to_parts[common..] {
        rel.push(*part);
    }
    if rel.is_empty() {
        ".".into()
    } else {
        rel.join("/")
    }
}

fn parse_rfc3339(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}
