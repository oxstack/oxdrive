use std::path::Path;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde_json::json;

use crate::drive::DriveFile;
use crate::error::Result;
use crate::model::{
    Capabilities, ContentVersion, ItemKind, ItemRecord, LocalChangeEvent, LocalItemId, PinPolicy,
};

/// Phase 0 migration: `accounts` table. Never edited once shipped.
const MIGRATION_V1: &str = r#"
CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    display_name TEXT,
    root_remote_id TEXT,
    quota_limit INTEGER,
    quota_usage INTEGER,
    updated_at TEXT NOT NULL
);
"#;

/// Phase 1 migration: read-only `My Drive` replica (`cursors`, `items`, `dirents`, `blobs`, `local_changes`).
const MIGRATION_V2: &str = r#"
CREATE TABLE IF NOT EXISTS cursors (
    feed_key TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id) ON DELETE CASCADE,
    start_page_token TEXT,
    next_page_token TEXT,
    bootstrap_state TEXT NOT NULL DEFAULT 'pending',
    last_synced_at TEXT
);

CREATE TABLE IF NOT EXISTS items (
    local_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL REFERENCES accounts(account_id) ON DELETE CASCADE,
    remote_file_id TEXT,
    parent_remote_id TEXT,
    drive_id TEXT,
    kind TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    raw_name TEXT NOT NULL,
    size INTEGER,
    md5_checksum TEXT,
    sha256_checksum TEXT,
    head_revision_id TEXT,
    remote_version INTEGER,
    web_view_link TEXT,
    trashed INTEGER NOT NULL DEFAULT 0,
    created_local_only INTEGER NOT NULL DEFAULT 0,
    can_download INTEGER NOT NULL DEFAULT 1,
    can_edit INTEGER NOT NULL DEFAULT 0,
    can_rename INTEGER NOT NULL DEFAULT 0,
    can_trash INTEGER NOT NULL DEFAULT 0,
    can_add_children INTEGER NOT NULL DEFAULT 0,
    modified_time TEXT,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_items_account_remote
    ON items(account_id, remote_file_id)
    WHERE remote_file_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_items_parent_remote
    ON items(account_id, parent_remote_id);

CREATE TABLE IF NOT EXISTS dirents (
    parent_local_id INTEGER NOT NULL,
    display_name TEXT NOT NULL,
    child_local_id INTEGER NOT NULL UNIQUE REFERENCES items(local_id) ON DELETE CASCADE,
    PRIMARY KEY (parent_local_id, display_name)
);

CREATE INDEX IF NOT EXISTS idx_dirents_parent
    ON dirents(parent_local_id);

CREATE TABLE IF NOT EXISTS blobs (
    blob_id TEXT PRIMARY KEY,
    local_id INTEGER REFERENCES items(local_id) ON DELETE SET NULL,
    content_rev TEXT,
    content_checksum TEXT,
    rel_path TEXT NOT NULL,
    size INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    state TEXT NOT NULL,
    last_accessed TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_blobs_item_state
    ON blobs(local_id, state);

CREATE INDEX IF NOT EXISTS idx_blobs_lru
    ON blobs(state, last_accessed);

CREATE TABLE IF NOT EXISTS local_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    local_id INTEGER NOT NULL,
    change_kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"#;

/// Phase 2 migration: selective sync `pin_rules` table.
const MIGRATION_V3: &str = r#"
CREATE TABLE IF NOT EXISTS pin_rules (
    local_id INTEGER PRIMARY KEY REFERENCES items(local_id) ON DELETE CASCADE,
    policy TEXT NOT NULL,
    recursive INTEGER NOT NULL DEFAULT 1,
    follow_shortcuts INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
"#;

/// Phase 3 migration: writable local replica (`dirty_markers`, `generations`, `operations`, `conflicts`).
const MIGRATION_V4: &str = r#"
CREATE TABLE IF NOT EXISTS dirty_markers (
    local_id INTEGER PRIMARY KEY REFERENCES items(local_id) ON DELETE CASCADE,
    working_path TEXT NOT NULL,
    base_head_revision TEXT,
    base_checksum TEXT,
    fsynced_at TEXT NOT NULL,
    closed_at TEXT
);

CREATE TABLE IF NOT EXISTS generations (
    local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    gen_num INTEGER NOT NULL,
    blob_id TEXT NOT NULL REFERENCES blobs(blob_id),
    base_head_revision TEXT,
    base_checksum TEXT,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (local_id, gen_num)
);

CREATE TABLE IF NOT EXISTS operations (
    op_id TEXT PRIMARY KEY,
    op_type TEXT NOT NULL,
    local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    origin_parent_id INTEGER,
    origin_name TEXT,
    target_parent_id INTEGER,
    target_name TEXT,
    depends_on TEXT,
    generation INTEGER,
    not_before TEXT NOT NULL,
    pregenerated_remote_id TEXT,
    resumable_session_uri TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_operations_ready
    ON operations(not_before, next_retry_at);

CREATE TABLE IF NOT EXISTS conflicts (
    conflict_id TEXT PRIMARY KEY,
    local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    conflict_copy_remote_id TEXT,
    conflict_blob_id TEXT,
    reason TEXT NOT NULL,
    resolved INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
"#;

/// Phase 4 migration: shared namespace (`scopes`, `scope_items`, `view_entries`, `shortcut_targets`).
const MIGRATION_V5: &str = r#"
CREATE TABLE IF NOT EXISTS scopes (
    scope_key TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id) ON DELETE CASCADE,
    scope_kind TEXT NOT NULL,
    drive_id TEXT,
    name TEXT NOT NULL,
    root_local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    hidden INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scope_items (
    scope_key TEXT NOT NULL REFERENCES scopes(scope_key) ON DELETE CASCADE,
    local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    PRIMARY KEY (scope_key, local_id)
);

CREATE INDEX IF NOT EXISTS idx_scope_items_local
    ON scope_items(local_id);

CREATE TABLE IF NOT EXISTS view_entries (
    scope_key TEXT NOT NULL REFERENCES scopes(scope_key) ON DELETE CASCADE,
    parent_local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    display_name TEXT NOT NULL,
    child_local_id INTEGER NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    PRIMARY KEY (scope_key, parent_local_id, display_name)
);

CREATE TABLE IF NOT EXISTS shortcut_targets (
    shortcut_local_id INTEGER PRIMARY KEY REFERENCES items(local_id) ON DELETE CASCADE,
    target_remote_id TEXT NOT NULL,
    target_mime_type TEXT,
    target_local_id INTEGER REFERENCES items(local_id) ON DELETE SET NULL,
    broken INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
"#;

/// Phase 3/4 hardening migration: open-writer tracking in `dirty_markers` (prevents premature
/// `create_file` uploads on slow saves and torn mid-write snapshots) + pre-generated ID storage
/// for idempotent conflict-copy uploads.
const MIGRATION_V6: &str = r#"
ALTER TABLE dirty_markers ADD COLUMN open_writers INTEGER NOT NULL DEFAULT 0;
ALTER TABLE operations ADD COLUMN conflict_pregenerated_id TEXT;
"#;

/// Provenance flag: the item was created on this machine (not first observed from Drive).
/// Lets a late rename-over-target of an already-uploaded local temp file stay a content
/// update of the target (Invariant 3) with no dependence on the settle clock.
const MIGRATION_V7: &str = r#"
ALTER TABLE items ADD COLUMN born_local INTEGER NOT NULL DEFAULT 0;
"#;

/// Phase 5 hardening migration:
/// - `daemon_state`: durable KV store (persisted `paused` flag, periodic reconcile timestamps).
/// - `dirty_markers.dirty_since_fsync` + `snapshotted_fsynced_at`: allows long-lived open
///   established files to upload cleanly after an explicit `fsync()` without risking torn writes
///   or premature temp-file uploads (Invariant 9).
const MIGRATION_V8: &str = r#"
CREATE TABLE daemon_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
ALTER TABLE dirty_markers ADD COLUMN dirty_since_fsync INTEGER NOT NULL DEFAULT 0;
ALTER TABLE dirty_markers ADD COLUMN snapshotted_fsynced_at TEXT;
"#;

/// Steady-writer anti-starvation cap: records the first unsnapshotted `fsync()` timestamp so a
/// long-lived open file that calls `fsync()` continuously uploads within `MAX_OPEN_FSYNC_WAIT_SECS`
/// instead of starving indefinitely behind the settle window.
const MIGRATION_V9: &str = r#"
ALTER TABLE dirty_markers ADD COLUMN first_dirty_at TEXT;
"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRow {
    pub account_id: String,
    pub email: String,
    pub display_name: Option<String>,
    pub root_remote_id: Option<String>,
    pub quota_limit: Option<i64>,
    pub quota_usage: Option<i64>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct FeedCursor {
    pub feed_key: String,
    pub account_id: String,
    pub start_page_token: Option<String>,
    pub next_page_token: Option<String>,
    pub bootstrap_state: String,
    pub last_synced_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct DirentRecord {
    pub parent_local_id: LocalItemId,
    pub display_name: String,
    pub item: ItemRecord,
}

#[derive(Debug, Clone)]
pub struct BlobRow {
    pub blob_id: String,
    pub local_id: Option<LocalItemId>,
    pub content_rev: Option<String>,
    pub content_checksum: Option<String>,
    pub rel_path: String,
    pub size: u64,
    pub sha256: String,
    pub state: String,
    pub last_accessed: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct PinRuleRow {
    pub local_id: LocalItemId,
    pub path: String,
    pub policy: PinPolicy,
    pub recursive: bool,
    pub follow_shortcuts: bool,
    pub updated_at: DateTime<Utc>,
    pub progress: PinProgress,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PinProgress {
    pub total_files: u64,
    pub hydrated_files: u64,
    pub total_bytes: u64,
    pub hydrated_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct DirtyMarkerRow {
    pub local_id: LocalItemId,
    pub working_path: String,
    pub base_head_revision: Option<String>,
    pub base_checksum: Option<String>,
    pub fsynced_at: DateTime<Utc>,
    pub closed_at: Option<DateTime<Utc>>,
    pub open_writers: i64,
    pub dirty_since_fsync: bool,
    pub snapshotted_fsynced_at: Option<DateTime<Utc>>,
    pub first_dirty_at: Option<DateTime<Utc>>,
}

/// Summary row for a single folder child fetched in one batched SQL query (used by `ListChildren`
/// over the read-only WAL connection so UI folder browsing never stalls FUSE or sync writes).
#[derive(Debug, Clone)]
pub struct FolderChildSummary {
    pub local_id: LocalItemId,
    pub display_name: String,
    pub kind: ItemKind,
    pub size: u64,
    pub hydrated: bool,
    pub policy: PinPolicy,
    pub direct_pinned: bool,
    pub has_conflict: bool,
    pub modified_time: Option<DateTime<Utc>>,
    pub can_edit: bool,
}

#[derive(Debug, Clone)]
pub struct GenerationRow {
    pub local_id: LocalItemId,
    pub gen_num: i64,
    pub blob_id: String,
    pub base_head_revision: Option<String>,
    pub base_checksum: Option<String>,
    pub state: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct OperationRow {
    pub op_id: String,
    pub op_type: String,
    pub local_id: LocalItemId,
    pub origin_parent_id: Option<LocalItemId>,
    pub origin_name: Option<String>,
    pub target_parent_id: Option<LocalItemId>,
    pub target_name: Option<String>,
    pub depends_on: Option<String>,
    pub generation: Option<i64>,
    pub not_before: DateTime<Utc>,
    pub pregenerated_remote_id: Option<String>,
    pub conflict_pregenerated_id: Option<String>,
    pub resumable_session_uri: Option<String>,
    pub attempts: i64,
    pub next_retry_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ConflictRow {
    pub conflict_id: String,
    pub local_id: LocalItemId,
    pub path: String,
    pub conflict_copy_remote_id: Option<String>,
    pub conflict_blob_id: Option<String>,
    pub reason: String,
    pub resolved: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ReplicaStats {
    pub schema_version: i64,
    pub accounts: i64,
    pub items: i64,
    pub dirents: i64,
    pub blobs: i64,
    pub cached_bytes: u64,
    pub pinned_bytes: u64,
    pub pin_rules: i64,
    pub dirty_files: i64,
    pub pending_operations: i64,
    pub unresolved_conflicts: i64,
    pub scopes: i64,
    pub shortcuts: i64,
    pub broken_shortcuts: i64,
    pub latest_change_seq: i64,
}

/// Single-writer SQLite WAL database for the local replica.
pub struct ReplicaDb {
    conn: Connection,
}

impl ReplicaDb {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    /// Opens a concurrent read-only WAL connection (used by the FUSE3 VFS so metadata lookups
    /// never block behind the daemon's single SQLite writer).
    pub fn open_readonly(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.execute_batch(
            "PRAGMA query_only = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             PRAGMA synchronous = FULL;
             PRAGMA busy_timeout = 5000;",
        )?;

        let mut db = Self { conn };
        db.migrate()?;
        Ok(db)
    }

    fn migrate(&mut self) -> Result<()> {
        self.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at TEXT NOT NULL
            );",
        )?;

        let migrations: &[(i64, &str)] = &[
            (1, MIGRATION_V1),
            (2, MIGRATION_V2),
            (3, MIGRATION_V3),
            (4, MIGRATION_V4),
            (5, MIGRATION_V5),
            (6, MIGRATION_V6),
            (7, MIGRATION_V7),
            (8, MIGRATION_V8),
            (9, MIGRATION_V9),
        ];
        for &(version, sql) in migrations {
            let applied: Option<i64> = self
                .conn
                .query_row(
                    "SELECT version FROM schema_migrations WHERE version = ?1",
                    params![version],
                    |row| row.get(0),
                )
                .optional()?;

            if applied.is_none() {
                let tx = self
                    .conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute_batch(sql)?;
                tx.execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
                    params![version, Utc::now().to_rfc3339()],
                )?;
                tx.commit()?;
            }
        }
        Ok(())
    }

    pub fn upsert_account(
        &mut self,
        account_id: &str,
        email: &str,
        display_name: Option<&str>,
        root_remote_id: Option<&str>,
        quota_limit: Option<i64>,
        quota_usage: Option<i64>,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (account_id, email, display_name, root_remote_id, quota_limit, quota_usage, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(account_id) DO UPDATE SET
               email = excluded.email,
               display_name = excluded.display_name,
               root_remote_id = COALESCE(excluded.root_remote_id, accounts.root_remote_id),
               quota_limit = excluded.quota_limit,
               quota_usage = excluded.quota_usage,
               updated_at = excluded.updated_at",
            params![
                account_id,
                email,
                display_name,
                root_remote_id,
                quota_limit,
                quota_usage,
                Utc::now().to_rfc3339()
            ],
        )?;
        Ok(())
    }

    pub fn get_account(&self, account_id: &str) -> Result<Option<AccountRow>> {
        let row = self
            .conn
            .query_row(
                "SELECT account_id, email, display_name, root_remote_id, quota_limit, quota_usage, updated_at
                 FROM accounts WHERE account_id = ?1",
                params![account_id],
                |r| {
                    let updated_str: String = r.get(6)?;
                    Ok(AccountRow {
                        account_id: r.get(0)?,
                        email: r.get(1)?,
                        display_name: r.get(2)?,
                        root_remote_id: r.get(3)?,
                        quota_limit: r.get(4)?,
                        quota_usage: r.get(5)?,
                        updated_at: parse_ts(&updated_str),
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Ensures the synthetic root folder (`LocalItemId::ROOT == 1`) exists and is linked to
    /// the account's canonical Google Drive `root` folder ID.
    pub fn ensure_root_item(
        &mut self,
        account_id: &str,
        root_remote_id: &str,
    ) -> Result<LocalItemId> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO items (
                local_id, account_id, remote_file_id, parent_remote_id, drive_id,
                kind, mime_type, raw_name, trashed, created_local_only,
                can_download, can_edit, can_rename, can_trash, can_add_children,
                updated_at
             ) VALUES (
                1, ?1, ?2, NULL, NULL,
                'folder', 'application/vnd.google-apps.folder', 'My Drive', 0, 0,
                0, 1, 0, 0, 1,
                ?3
             )
             ON CONFLICT(local_id) DO UPDATE SET
                remote_file_id = excluded.remote_file_id,
                updated_at = excluded.updated_at",
            params![account_id, root_remote_id, now],
        )?;
        tx.commit()?;
        Ok(LocalItemId::ROOT)
    }

    pub fn save_cursor(&mut self, cursor: &FeedCursor) -> Result<()> {
        self.conn.execute(
            "INSERT INTO cursors (feed_key, account_id, start_page_token, next_page_token, bootstrap_state, last_synced_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(feed_key) DO UPDATE SET
               start_page_token = excluded.start_page_token,
               next_page_token = excluded.next_page_token,
               bootstrap_state = excluded.bootstrap_state,
               last_synced_at = excluded.last_synced_at",
            params![
                cursor.feed_key,
                cursor.account_id,
                cursor.start_page_token,
                cursor.next_page_token,
                cursor.bootstrap_state,
                cursor.last_synced_at.map(|t| t.to_rfc3339()),
            ],
        )?;
        Ok(())
    }

    pub fn load_cursor(&self, feed_key: &str) -> Result<Option<FeedCursor>> {
        let row = self
            .conn
            .query_row(
                "SELECT feed_key, account_id, start_page_token, next_page_token, bootstrap_state, last_synced_at
                 FROM cursors WHERE feed_key = ?1",
                params![feed_key],
                |r| {
                    let ts: Option<String> = r.get(5)?;
                    Ok(FeedCursor {
                        feed_key: r.get(0)?,
                        account_id: r.get(1)?,
                        start_page_token: r.get(2)?,
                        next_page_token: r.get(3)?,
                        bootstrap_state: r.get(4)?,
                        last_synced_at: ts.as_deref().map(parse_ts),
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Commits a batch of remote `DriveFile` observations in a single SQLite transaction.
    /// Set `emit_changes = false` during initial bootstrap to avoid flooding `local_changes`
    /// with tens of thousands of rows; record a single `bootstrap_complete` event instead.
    pub fn upsert_remote_batch(
        &mut self,
        account_id: &str,
        files: &[DriveFile],
        cursor_update: Option<&FeedCursor>,
        emit_changes: bool,
    ) -> Result<Vec<(LocalItemId, bool)>> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut results = Vec::with_capacity(files.len());
        for file in files {
            let (local_id, content_changed) =
                upsert_remote_file_tx(&tx, account_id, file, &now, emit_changes)?;
            results.push((local_id, content_changed));
        }

        if let Some(cursor) = cursor_update {
            tx.execute(
                "INSERT INTO cursors (feed_key, account_id, start_page_token, next_page_token, bootstrap_state, last_synced_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(feed_key) DO UPDATE SET
                   start_page_token = excluded.start_page_token,
                   next_page_token = excluded.next_page_token,
                   bootstrap_state = excluded.bootstrap_state,
                   last_synced_at = excluded.last_synced_at",
                params![
                    cursor.feed_key,
                    cursor.account_id,
                    cursor.start_page_token,
                    cursor.next_page_token,
                    cursor.bootstrap_state,
                    cursor.last_synced_at.map(|t| t.to_rfc3339()),
                ],
            )?;
        }

        tx.commit()?;
        Ok(results)
    }

    pub fn record_local_change(
        &mut self,
        local_id: LocalItemId,
        change_kind: &str,
        payload: serde_json::Value,
    ) -> Result<i64> {
        let now = Utc::now().to_rfc3339();
        self.conn.execute(
            "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![local_id.0, change_kind, payload.to_string(), now],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Applies an explicit remote removal (from a Changes `removed = true` event) atomically.
    pub fn mark_remote_removed(
        &mut self,
        account_id: &str,
        remote_file_id: &str,
    ) -> Result<Option<LocalItemId>> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let local_id: Option<i64> = tx
            .query_row(
                "SELECT local_id FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, remote_file_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = local_id {
            if id != LocalItemId::ROOT.0 {
                tx.execute(
                    "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                    params![id, now],
                )?;
                tx.execute("DELETE FROM dirents WHERE child_local_id = ?1", params![id])?;
                tx.execute(
                    "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
                     VALUES (?1, 'remote_removed', ?2, ?3)",
                    params![
                        id,
                        json!({ "remote_file_id": remote_file_id }).to_string(),
                        now
                    ],
                )?;
            }
            tx.commit()?;
            return Ok(Some(LocalItemId(id)));
        }
        tx.commit()?;
        Ok(None)
    }

    /// After a **100%-complete** full crawl from page 1 to EOF (never on a failed or partial crawl!),
    /// marks remote-origin items not seen in the complete crawl as trashed and removes their stale
    /// dirents. Required for convergence after an expired `410` Changes page token re-crawl.
    pub fn mark_unseen_remote_items_trashed(
        &mut self,
        account_id: &str,
        seen_remote_ids: &std::collections::HashSet<String>,
    ) -> Result<Vec<LocalItemId>> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Vec<(i64, String)> = {
            let mut stmt = tx.prepare(
                "SELECT local_id, remote_file_id FROM items
                 WHERE account_id = ?1
                   AND local_id != 1
                   AND created_local_only = 0
                   AND trashed = 0
                   AND drive_id IS NULL
                   AND remote_file_id IS NOT NULL
                   AND remote_file_id NOT LIKE '__oxdrive_%'
                   AND NOT EXISTS (
                       SELECT 1 FROM scope_items si
                       WHERE si.local_id = items.local_id
                         AND si.scope_key = 'shared_with_me'
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM scopes sc
                       WHERE sc.root_local_id = items.local_id
                   )",
            )?;
            let rows = stmt.query_map(params![account_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            out
        };

        let mut removed = Vec::new();
        for (local_id, remote_id) in existing {
            if !seen_remote_ids.contains(&remote_id) {
                tx.execute(
                    "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
                    params![local_id, now],
                )?;
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![local_id],
                )?;
                removed.push(LocalItemId(local_id));
            }
        }
        tx.commit()?;
        Ok(removed)
    }

    /// Reconciles `dirents` for all items of `account_id` in one transaction (used after bootstrap).
    /// Removes stale dirents for trashed items or items moved under unknown/inaccessible parents,
    /// while preserving previously assigned disambiguated names when `(parent, raw_name)` is unchanged.
    pub fn reconcile_dirents(&mut self, account_id: &str) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // Drop dirents for trashed items OR items whose parent no longer resolves locally,
        // NEVER clobbering local-only items, synthetic scope folders, `view_entries` anchors
        // (e.g. `Shared with me` inaccessible-parent items), or items with pending local ops.
        tx.execute(
            "DELETE FROM dirents
             WHERE child_local_id IN (
                 SELECT c.local_id
                 FROM items c
                 LEFT JOIN items p
                   ON p.account_id = c.account_id
                  AND p.remote_file_id = c.parent_remote_id
                  AND p.trashed = 0
                 WHERE c.account_id = ?1
                   AND c.local_id != 1
                   AND c.created_local_only = 0
                   AND COALESCE(c.remote_file_id, '') NOT LIKE '__oxdrive_%'
                   AND NOT EXISTS (
                       SELECT 1 FROM scopes sc WHERE sc.root_local_id = c.local_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM view_entries ve
                       WHERE ve.child_local_id = c.local_id AND c.trashed = 0
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM operations o
                       WHERE o.local_id = c.local_id
                         AND o.op_type IN ('rename', 'trash', 'create_file', 'create_folder')
                   )
                   AND (c.trashed = 1 OR p.local_id IS NULL)
             )",
            params![account_id],
        )?;

        // Fetch all active non-root remote items whose parent exists locally and that have
        // no pending local namespace mutation.
        let candidates: Vec<(i64, i64, String, String, String, Option<String>)> = {
            let mut stmt = tx.prepare(
                "SELECT c.local_id, p.local_id, c.kind, c.mime_type, c.raw_name, c.remote_file_id
                 FROM items c
                 JOIN items p
                   ON p.account_id = c.account_id
                  AND p.remote_file_id = c.parent_remote_id
                 WHERE c.account_id = ?1
                   AND c.local_id != 1
                   AND c.created_local_only = 0
                   AND c.trashed = 0
                   AND p.trashed = 0
                   AND NOT EXISTS (
                       SELECT 1 FROM operations o
                       WHERE o.local_id = c.local_id
                         AND o.op_type IN ('rename', 'trash')
                   )
                 ORDER BY c.local_id ASC",
            )?;
            let rows = stmt.query_map(params![account_id], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            out
        };

        for (child_id, parent_id, kind, mime_type, raw_name, remote_id) in candidates {
            reconcile_single_dirent_tx(
                &tx,
                child_id,
                parent_id,
                &kind,
                &mime_type,
                &raw_name,
                remote_id.as_deref(),
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Incrementally reconciles `dirents` ONLY for the given changed item IDs (and any direct
    /// children of changed folders), avoiding a full-table scan on every Changes poll.
    pub fn reconcile_dirents_for_items(
        &mut self,
        account_id: &str,
        changed_ids: &[LocalItemId],
    ) -> Result<()> {
        if changed_ids.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut to_reconcile: Vec<i64> = changed_ids.iter().map(|id| id.0).collect();
        for &cid in changed_ids {
            let remote_id: Option<String> = tx
                .query_row(
                    "SELECT remote_file_id FROM items WHERE local_id = ?1 AND kind = 'folder'",
                    params![cid.0],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if let Some(folder_rid) = remote_id {
                let mut stmt = tx.prepare(
                    "SELECT local_id FROM items WHERE account_id = ?1 AND parent_remote_id = ?2",
                )?;
                let rows =
                    stmt.query_map(params![account_id, folder_rid], |r| r.get::<_, i64>(0))?;
                for r in rows {
                    to_reconcile.push(r?);
                }
            }
        }
        to_reconcile.sort_unstable();
        to_reconcile.dedup();

        struct DirentCandidate {
            parent_id: Option<i64>,
            kind: String,
            mime_type: String,
            raw_name: String,
            remote_id: Option<String>,
            trashed: i32,
        }

        for child_id in to_reconcile {
            if child_id == LocalItemId::ROOT.0 {
                continue;
            }
            let has_local_ns_op: i64 = tx.query_row(
                "SELECT COUNT(*) FROM operations
                 WHERE local_id = ?1 AND op_type IN ('rename', 'trash', 'create_file', 'create_folder')",
                params![child_id],
                |r| r.get(0),
            )?;
            if has_local_ns_op > 0 {
                continue;
            }
            let row = tx
                .query_row(
                    "SELECT p.local_id, c.kind, c.mime_type, c.raw_name, c.remote_file_id, c.trashed
                     FROM items c
                     LEFT JOIN items p
                       ON p.account_id = c.account_id
                      AND p.remote_file_id = c.parent_remote_id
                      AND p.trashed = 0
                     WHERE c.local_id = ?1 AND c.account_id = ?2 AND c.created_local_only = 0",
                    params![child_id, account_id],
                    |r| {
                        Ok(DirentCandidate {
                            parent_id: r.get(0)?,
                            kind: r.get(1)?,
                            mime_type: r.get(2)?,
                            raw_name: r.get(3)?,
                            remote_id: r.get(4)?,
                            trashed: r.get(5)?,
                        })
                    },
                )
                .optional()?;

            let Some(cand) = row else {
                continue;
            };
            if cand.trashed != 0 {
                tx.execute(
                    "DELETE FROM dirents WHERE child_local_id = ?1",
                    params![child_id],
                )?;
                tx.execute(
                    "DELETE FROM view_entries WHERE child_local_id = ?1",
                    params![child_id],
                )?;
                continue;
            }
            if cand.parent_id.is_none() {
                let anchored_in_view: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM view_entries WHERE child_local_id = ?1",
                    params![child_id],
                    |r| r.get(0),
                )?;
                if anchored_in_view == 0 {
                    tx.execute(
                        "DELETE FROM dirents WHERE child_local_id = ?1",
                        params![child_id],
                    )?;
                }
                continue;
            }
            let parent_id = cand.parent_id.unwrap();
            reconcile_single_dirent_tx(
                &tx,
                child_id,
                parent_id,
                &cand.kind,
                &cand.mime_type,
                &cand.raw_name,
                cand.remote_id.as_deref(),
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn get_item(&self, local_id: LocalItemId) -> Result<Option<ItemRecord>> {
        let row = self
            .conn
            .query_row(
                "SELECT local_id, account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, md5_checksum, sha256_checksum,
                        head_revision_id, remote_version, web_view_link,
                        trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time
                 FROM items WHERE local_id = ?1",
                params![local_id.0],
                row_to_item,
            )
            .optional()?;
        Ok(row)
    }

    pub fn get_item_by_remote(
        &self,
        account_id: &str,
        remote_file_id: &str,
    ) -> Result<Option<ItemRecord>> {
        let row = self
            .conn
            .query_row(
                "SELECT local_id, account_id, remote_file_id, parent_remote_id, drive_id,
                        kind, mime_type, raw_name, size, md5_checksum, sha256_checksum,
                        head_revision_id, remote_version, web_view_link,
                        trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time
                 FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, remote_file_id],
                row_to_item,
            )
            .optional()?;
        Ok(row)
    }

    pub fn lookup_child(
        &self,
        parent_id: LocalItemId,
        display_name: &str,
    ) -> Result<Option<DirentRecord>> {
        let row = self
            .conn
            .query_row(
                "SELECT d.parent_local_id, d.display_name,
                        i.local_id, i.account_id, i.remote_file_id, i.parent_remote_id, i.drive_id,
                        i.kind, i.mime_type, i.raw_name, i.size, i.md5_checksum, i.sha256_checksum,
                        i.head_revision_id, i.remote_version, i.web_view_link,
                        i.trashed, i.created_local_only,
                        i.can_download, i.can_edit, i.can_rename, i.can_trash, i.can_add_children,
                        i.modified_time
                 FROM dirents d
                 JOIN items i ON i.local_id = d.child_local_id
                 WHERE d.parent_local_id = ?1 AND d.display_name = ?2 AND i.trashed = 0",
                params![parent_id.0, display_name],
                row_to_dirent,
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_dirents(&self, parent_id: LocalItemId) -> Result<Vec<DirentRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT d.parent_local_id, d.display_name,
                    i.local_id, i.account_id, i.remote_file_id, i.parent_remote_id, i.drive_id,
                    i.kind, i.mime_type, i.raw_name, i.size, i.md5_checksum, i.sha256_checksum,
                    i.head_revision_id, i.remote_version, i.web_view_link,
                    i.trashed, i.created_local_only,
                    i.can_download, i.can_edit, i.can_rename, i.can_trash, i.can_add_children,
                    i.modified_time
             FROM dirents d
             JOIN items i ON i.local_id = d.child_local_id
             WHERE d.parent_local_id = ?1 AND i.trashed = 0
             ORDER BY d.display_name ASC",
        )?;
        let rows = stmt.query_map(params![parent_id.0], row_to_dirent)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Resolves a slash-delimited virtual path (e.g. `/Docs/report.pdf` or `Docs/report.pdf`).
    pub fn resolve_path(&self, path: &str) -> Result<Option<ItemRecord>> {
        let trimmed = path.trim_matches('/');
        if trimmed.is_empty() {
            return self.get_item(LocalItemId::ROOT);
        }
        let mut current = LocalItemId::ROOT;
        for segment in trimmed.split('/').filter(|s| !s.is_empty()) {
            let Some(child) = self.lookup_child(current, segment)? else {
                return Ok(None);
            };
            current = child.item.local_id;
        }
        self.get_item(current)
    }

    pub fn find_cached_blob(
        &self,
        local_id: LocalItemId,
        version: &ContentVersion,
    ) -> Result<Option<BlobRow>> {
        let row = self
            .conn
            .query_row(
                "SELECT blob_id, local_id, content_rev, content_checksum, rel_path, size, sha256, state, last_accessed
                 FROM blobs
                 WHERE local_id = ?1
                   AND state IN ('cached', 'pinned')
                   AND (
                       (?2 IS NOT NULL AND content_rev = ?2)
                       OR (?2 IS NULL AND ?3 IS NOT NULL AND content_checksum = ?3)
                       OR (?2 IS NULL AND ?3 IS NULL)
                   )
                 ORDER BY created_at DESC
                 LIMIT 1",
                params![local_id.0, version.head_revision_id, version.checksum],
                row_to_blob,
            )
            .optional()?;
        Ok(row)
    }

    pub fn has_hydrated_blob(&self, local_id: LocalItemId) -> Result<bool> {
        let exists: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM blobs WHERE local_id = ?1 AND state IN ('cached', 'pinned') LIMIT 1",
                params![local_id.0],
                |r| r.get(0),
            )
            .optional()?;
        Ok(exists.is_some())
    }

    pub fn touch_blob(&mut self, blob_id: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE blobs SET last_accessed = ?2 WHERE blob_id = ?1",
            params![blob_id, Utc::now().to_rfc3339()],
        )?;
        Ok(())
    }

    pub fn insert_blob(&mut self, blob: &BlobRow) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        self.conn.execute(
            "INSERT INTO blobs (blob_id, local_id, content_rev, content_checksum, rel_path, size, sha256, state, last_accessed, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                blob.blob_id,
                blob.local_id.map(|id| id.0),
                blob.content_rev,
                blob.content_checksum,
                blob.rel_path,
                blob.size as i64,
                blob.sha256,
                blob.state,
                blob.last_accessed.to_rfc3339(),
                now,
            ],
        )?;
        Ok(())
    }

    pub fn list_evictable_blobs_lru(&self) -> Result<Vec<BlobRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT blob_id, local_id, content_rev, content_checksum, rel_path, size, sha256, state, last_accessed
             FROM blobs
             WHERE state = 'cached'
             ORDER BY last_accessed ASC",
        )?;
        let rows = stmt.query_map([], row_to_blob)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_blob_row(&mut self, blob_id: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM blobs WHERE blob_id = ?1", params![blob_id])?;
        Ok(())
    }

    /// Lists all `cached`/`pinned` blobs for `local_id` OTHER than `keep_blob_id`,
    /// so superseded versions (including superseded pinned blobs) can be removed from disk.
    pub fn list_superseded_blobs(
        &self,
        local_id: LocalItemId,
        keep_blob_id: &str,
    ) -> Result<Vec<BlobRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT blob_id, local_id, content_rev, content_checksum, rel_path, size, sha256, state, last_accessed
             FROM blobs
             WHERE local_id = ?1 AND blob_id != ?2 AND state IN ('cached', 'pinned')",
        )?;
        let rows = stmt.query_map(params![local_id.0, keep_blob_id], row_to_blob)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn total_cached_bytes(&self) -> Result<u64> {
        let total: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(size), 0) FROM blobs WHERE state = 'cached'",
            [],
            |r| r.get(0),
        )?;
        Ok(total.max(0) as u64)
    }

    pub fn total_pinned_bytes(&self) -> Result<u64> {
        let total: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(size), 0) FROM blobs WHERE state = 'pinned'",
            [],
            |r| r.get(0),
        )?;
        Ok(total.max(0) as u64)
    }

    /// Reconstructs the virtual path (e.g. `/Docs/report.pdf`) for a local item via `dirents`.
    pub fn item_virtual_path(&self, local_id: LocalItemId) -> Result<String> {
        if local_id == LocalItemId::ROOT {
            return Ok("/".to_string());
        }
        let mut segments = Vec::new();
        let mut cur = local_id.0;
        for _ in 0..128 {
            if cur == LocalItemId::ROOT.0 {
                break;
            }
            let row: Option<(i64, String)> = self
                .conn
                .query_row(
                    "SELECT parent_local_id, display_name FROM dirents WHERE child_local_id = ?1",
                    params![cur],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            match row {
                Some((parent_id, name)) => {
                    segments.push(name);
                    cur = parent_id;
                }
                None => break,
            }
        }
        segments.reverse();
        Ok(format!("/{}", segments.join("/")))
    }

    /// Computes effective `PinPolicy` for `local_id` by checking its explicit rule first,
    /// then walking ancestors in `dirents` for the nearest `recursive = 1` rule.
    pub fn effective_policy(&self, local_id: LocalItemId) -> Result<PinPolicy> {
        if let Some((policy, _)) = self.explicit_pin_rule(local_id)? {
            return Ok(policy);
        }
        let mut cur = local_id.0;
        for _ in 0..128 {
            if cur == LocalItemId::ROOT.0 {
                break;
            }
            let parent: Option<i64> = self
                .conn
                .query_row(
                    "SELECT parent_local_id FROM dirents WHERE child_local_id = ?1",
                    params![cur],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(parent_id) = parent else {
                break;
            };
            if let Some((policy, recursive)) = self.explicit_pin_rule(LocalItemId(parent_id))?
                && recursive
            {
                return Ok(policy);
            }
            cur = parent_id;
        }
        Ok(PinPolicy::OnlineOnly)
    }

    fn explicit_pin_rule(&self, local_id: LocalItemId) -> Result<Option<(PinPolicy, bool)>> {
        let row: Option<(String, i32)> = self
            .conn
            .query_row(
                "SELECT policy, recursive FROM pin_rules WHERE local_id = ?1",
                params![local_id.0],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        Ok(row.map(|(p, rec)| (parse_pin_policy(&p), rec != 0)))
    }

    /// Sets or updates an explicit `pin_rules` row, reconciles blob pin states across the
    /// affected subtree, and logs a durable `policy_changed` event in `local_changes`.
    pub fn set_pin_rule(
        &mut self,
        local_id: LocalItemId,
        policy: PinPolicy,
        recursive: bool,
        follow_shortcuts: bool,
    ) -> Result<i64> {
        let now = Utc::now().to_rfc3339();
        let seq = {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "INSERT INTO pin_rules (local_id, policy, recursive, follow_shortcuts, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(local_id) DO UPDATE SET
                   policy = excluded.policy,
                   recursive = excluded.recursive,
                   follow_shortcuts = excluded.follow_shortcuts,
                   updated_at = excluded.updated_at",
                params![
                    local_id.0,
                    policy.as_str(),
                    i32::from(recursive),
                    i32::from(follow_shortcuts),
                    now
                ],
            )?;
            tx.execute(
                "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
                 VALUES (?1, 'policy_changed', ?2, ?3)",
                params![
                    local_id.0,
                    json!({
                        "policy": policy.as_str(),
                        "recursive": recursive,
                    })
                    .to_string(),
                    now
                ],
            )?;
            let seq = tx.last_insert_rowid();
            tx.commit()?;
            seq
        };

        self.reconcile_subtree_blob_states(local_id)?;
        Ok(seq)
    }

    /// Removes an explicit `pin_rules` row (falling back to inherited parent rule or `OnlineOnly`),
    /// reconciles blob pin states respecting overlapping parent/child rules, and logs a durable
    /// `policy_changed` event.
    pub fn clear_pin_rule(&mut self, local_id: LocalItemId) -> Result<(PinPolicy, i64)> {
        {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "DELETE FROM pin_rules WHERE local_id = ?1",
                params![local_id.0],
            )?;
            tx.commit()?;
        }

        let effective = self.effective_policy(local_id)?;
        let seq = self.record_local_change(
            local_id,
            "policy_changed",
            json!({
                "policy": effective.as_str(),
                "cleared": true,
            }),
        )?;
        self.reconcile_subtree_blob_states(local_id)?;
        Ok((effective, seq))
    }

    /// Reconciles `blobs.state` (`pinned` <-> `cached`) for `root_id` and all its descendants
    /// according to their effective `PinPolicy`.
    pub fn reconcile_subtree_blob_states(&mut self, root_id: LocalItemId) -> Result<()> {
        let descendants = self.collect_subtree_ids(root_id, true)?;
        let mut updates = Vec::with_capacity(descendants.len());
        for id in descendants {
            let eff = self.effective_policy(id)?;
            updates.push((id, eff));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (id, eff) in updates {
            if eff == PinPolicy::Pinned {
                tx.execute(
                    "UPDATE blobs SET state = 'pinned' WHERE local_id = ?1 AND state = 'cached'",
                    params![id.0],
                )?;
            } else {
                tx.execute(
                    "UPDATE blobs SET state = 'cached' WHERE local_id = ?1 AND state = 'pinned'",
                    params![id.0],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Returns all active explicit pin rules along with their virtual path and hydration progress.
    pub fn list_pin_rules(&self) -> Result<Vec<PinRuleRow>> {
        let rows: Vec<(i64, String, i32, i32, String)> = {
            let mut stmt = self.conn.prepare(
                "SELECT local_id, policy, recursive, follow_shortcuts, updated_at
                 FROM pin_rules
                 ORDER BY updated_at ASC",
            )?;
            let mapped = stmt.query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?;
            let mut out = Vec::new();
            for r in mapped {
                out.push(r?);
            }
            out
        };

        let mut result = Vec::with_capacity(rows.len());
        for (id, policy_str, rec, follow, updated_str) in rows {
            let local_id = LocalItemId(id);
            let recursive = rec != 0;
            let progress = self.pin_progress(local_id, recursive)?;
            let path = self.item_virtual_path(local_id)?;
            result.push(PinRuleRow {
                local_id,
                path,
                policy: parse_pin_policy(&policy_str),
                recursive,
                follow_shortcuts: follow != 0,
                updated_at: parse_ts(&updated_str),
                progress,
            });
        }
        Ok(result)
    }

    /// Computes hydration progress across `root_id` (and descendants if `recursive`).
    pub fn pin_progress(&self, root_id: LocalItemId, recursive: bool) -> Result<PinProgress> {
        let ids = self.collect_subtree_ids(root_id, recursive)?;
        let mut progress = PinProgress::default();
        for id in ids {
            let Some(item) = self.get_item(id)? else {
                continue;
            };
            if item.trashed || item.kind != ItemKind::File || !item.capabilities.can_download {
                continue;
            }
            if self.effective_policy(id)? != PinPolicy::Pinned {
                continue;
            }
            let size = item.size.unwrap_or(0);
            progress.total_files += 1;
            progress.total_bytes += size;
            if self
                .find_cached_blob(id, &item.content_version())?
                .is_some()
            {
                progress.hydrated_files += 1;
                progress.hydrated_bytes += size;
            }
        }
        Ok(progress)
    }

    /// Lists downloadable `File` items whose effective policy is `Pinned` and whose current
    /// `ContentVersion` is not yet hydrated on disk, skipping any IDs currently in retry backoff.
    pub fn list_pinned_unhydrated_files_excluding(
        &self,
        limit: usize,
        skip_ids: &std::collections::HashSet<LocalItemId>,
    ) -> Result<Vec<ItemRecord>> {
        let pinned_roots: Vec<(i64, i32)> = {
            let mut stmt = self
                .conn
                .prepare("SELECT local_id, recursive FROM pin_rules WHERE policy = 'pinned'")?;
            let mapped = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let mut out = Vec::new();
            for r in mapped {
                out.push(r?);
            }
            out
        };

        let mut seen = std::collections::HashSet::new();
        let mut pending = Vec::new();
        for (root_id, rec) in pinned_roots {
            let ids = self.collect_subtree_ids(LocalItemId(root_id), rec != 0)?;
            for id in ids {
                if pending.len() >= limit {
                    return Ok(pending);
                }
                if skip_ids.contains(&id) || !seen.insert(id) {
                    continue;
                }
                let Some(item) = self.get_item(id)? else {
                    continue;
                };
                if item.trashed || item.kind != ItemKind::File || !item.capabilities.can_download {
                    continue;
                }
                if self.effective_policy(id)? != PinPolicy::Pinned {
                    continue;
                }
                if self
                    .find_cached_blob(id, &item.content_version())?
                    .is_none()
                {
                    pending.push(item);
                }
            }
        }
        Ok(pending)
    }

    pub fn list_pinned_unhydrated_files(&self, limit: usize) -> Result<Vec<ItemRecord>> {
        self.list_pinned_unhydrated_files_excluding(limit, &std::collections::HashSet::new())
    }

    fn collect_subtree_ids(
        &self,
        root_id: LocalItemId,
        recursive: bool,
    ) -> Result<Vec<LocalItemId>> {
        let mut out = Vec::new();
        let mut queue = std::collections::VecDeque::new();
        let mut visited = std::collections::HashSet::new();
        queue.push_back(root_id);
        visited.insert(root_id);

        while let Some(cur) = queue.pop_front() {
            out.push(cur);
            if !recursive && cur == root_id {
                continue;
            }
            let children: Vec<i64> = {
                let mut stmt = self
                    .conn
                    .prepare("SELECT child_local_id FROM dirents WHERE parent_local_id = ?1")?;
                let rows = stmt.query_map(params![cur.0], |r| r.get(0))?;
                let mut c = Vec::new();
                for r in rows {
                    c.push(r?);
                }
                c
            };
            for cid in children {
                let child_id = LocalItemId(cid);
                if visited.insert(child_id) {
                    queue.push_back(child_id);
                }
            }
        }
        Ok(out)
    }

    pub fn enumerate_local_changes(
        &self,
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<LocalChangeEvent>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, local_id, change_kind, payload, created_at
             FROM local_changes
             WHERE seq > ?1
             ORDER BY seq ASC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![after_seq, limit as i64], |r| {
            let payload_str: String = r.get(3)?;
            let created_str: String = r.get(4)?;
            Ok(LocalChangeEvent {
                seq: r.get(0)?,
                local_id: LocalItemId(r.get(1)?),
                change_kind: r.get(2)?,
                payload: serde_json::from_str(&payload_str).unwrap_or(serde_json::Value::Null),
                created_at: parse_ts(&created_str),
            })
        })?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        Ok(events)
    }

    /// Returns up to `limit` most recent durable `local_changes` rows ordered newest-first.
    pub fn latest_local_changes(&self, limit: usize) -> Result<Vec<LocalChangeEvent>> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, local_id, change_kind, payload, created_at
             FROM local_changes
             ORDER BY seq DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], |r| {
            let payload_str: String = r.get(3)?;
            let created_str: String = r.get(4)?;
            Ok(LocalChangeEvent {
                seq: r.get(0)?,
                local_id: LocalItemId(r.get(1)?),
                change_kind: r.get(2)?,
                payload: serde_json::from_str(&payload_str).unwrap_or(serde_json::Value::Null),
                created_at: parse_ts(&created_str),
            })
        })?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        Ok(events)
    }

    /// Returns whether `local_id` has an explicit `pin_rules` row with `policy = 'pinned'`.
    pub fn has_direct_pin_rule(&self, local_id: LocalItemId) -> Result<bool> {
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM pin_rules WHERE local_id = ?1 AND policy = 'pinned'",
            params![local_id.0],
            |r| r.get(0),
        )?;
        Ok(count > 0)
    }

    /// Reads a persisted daemon state value (e.g. `"paused"`, `"shared_with_me_reconciled_at"`).
    pub fn get_daemon_state(&self, key: &str) -> Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT value FROM daemon_state WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    /// Persists a daemon state key/value durably in SQLite.
    pub fn set_daemon_state(&mut self, key: &str, value: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        self.conn.execute(
            "INSERT INTO daemon_state (key, value, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET
               value = excluded.value,
               updated_at = excluded.updated_at",
            params![key, value, now],
        )?;
        Ok(())
    }

    /// Lists all non-trashed children of `parent_id` with hydration, direct/inherited pin state,
    /// and unresolved conflict status in a single batched SQL query (safe on the read-only WAL
    /// connection, zero N+1 queries).
    pub fn list_folder_children_summary(
        &self,
        parent_id: LocalItemId,
    ) -> Result<Vec<FolderChildSummary>> {
        let inherited_policy = self.effective_policy(parent_id)?;
        let mut stmt = self.conn.prepare(
            "SELECT
                i.local_id,
                d.display_name,
                i.kind,
                COALESCE(i.size, 0),
                i.modified_time,
                i.can_edit,
                EXISTS(
                    SELECT 1 FROM blobs b
                    WHERE b.local_id = i.local_id AND b.state IN ('cached', 'pinned', 'dirty')
                ) AS hydrated,
                (SELECT pr.policy FROM pin_rules pr WHERE pr.local_id = i.local_id) AS direct_policy,
                EXISTS(
                    SELECT 1 FROM conflicts c
                    WHERE c.local_id = i.local_id AND c.resolved = 0
                ) AS has_conflict
             FROM dirents d
             JOIN items i ON i.local_id = d.child_local_id
             WHERE d.parent_local_id = ?1
               AND i.trashed = 0",
        )?;
        let rows = stmt.query_map(params![parent_id.0], |r| {
            let local_id = LocalItemId(r.get(0)?);
            let display_name: String = r.get(1)?;
            let kind_str: String = r.get(2)?;
            let size = r.get::<_, i64>(3)?.max(0) as u64;
            let mod_str: Option<String> = r.get(4)?;
            let can_edit = r.get::<_, i32>(5)? != 0;
            let hydrated: bool = r.get(6)?;
            let direct_policy_str: Option<String> = r.get(7)?;
            let has_conflict: bool = r.get(8)?;

            let kind = match kind_str.as_str() {
                "folder" => ItemKind::Folder,
                "google_doc" => ItemKind::GoogleDoc,
                "shortcut" => ItemKind::Shortcut,
                _ => ItemKind::File,
            };
            let direct_policy = direct_policy_str.as_deref().map(|s| match s {
                "pinned" => PinPolicy::Pinned,
                "excluded" => PinPolicy::Excluded,
                _ => PinPolicy::OnlineOnly,
            });
            let direct_pinned = direct_policy == Some(PinPolicy::Pinned);
            let policy = match direct_policy {
                Some(p) => p,
                None => inherited_policy,
            };
            Ok(FolderChildSummary {
                local_id,
                display_name,
                kind,
                size,
                hydrated: matches!(kind, ItemKind::File) && hydrated,
                policy,
                direct_pinned,
                has_conflict,
                modified_time: mod_str.as_deref().map(parse_ts),
                can_edit,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Returns whether `local_id` currently has any unresolved conflict rows.
    pub fn has_unresolved_conflict(&self, local_id: LocalItemId) -> Result<bool> {
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM conflicts WHERE local_id = ?1 AND resolved = 0",
            params![local_id.0],
            |r| r.get(0),
        )?;
        Ok(count > 0)
    }

    pub fn stats(&self) -> Result<ReplicaStats> {
        let schema_version: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |r| r.get(0),
        )?;
        let accounts: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM accounts", [], |r| r.get(0))?;
        let items: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM items WHERE trashed = 0", [], |r| {
                    r.get(0)
                })?;
        let dirents: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM dirents", [], |r| r.get(0))?;
        let blobs: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))?;
        let cached_bytes = self.total_cached_bytes()?;
        let pinned_bytes = self.total_pinned_bytes()?;
        let pin_rules: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM pin_rules", [], |r| r.get(0))?;
        let dirty_files: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM dirty_markers", [], |r| r.get(0))?;
        let pending_operations: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM operations", [], |r| r.get(0))?;
        let unresolved_conflicts: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM conflicts WHERE resolved = 0",
            [],
            |r| r.get(0),
        )?;
        let scopes: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM scopes", [], |r| r.get(0))?;
        let shortcuts: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM shortcut_targets", [], |r| r.get(0))?;
        let broken_shortcuts: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM shortcut_targets WHERE broken = 1",
            [],
            |r| r.get(0),
        )?;
        let latest_change_seq: i64 =
            self.conn
                .query_row("SELECT COALESCE(MAX(seq), 0) FROM local_changes", [], |r| {
                    r.get(0)
                })?;
        Ok(ReplicaStats {
            schema_version,
            accounts,
            items,
            dirents,
            blobs,
            cached_bytes,
            pinned_bytes,
            pin_rules,
            dirty_files,
            pending_operations,
            unresolved_conflicts,
            scopes,
            shortcuts,
            broken_shortcuts,
            latest_change_seq,
        })
    }

    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
}

pub(crate) fn reconcile_single_dirent_tx(
    tx: &rusqlite::Transaction<'_>,
    child_id: i64,
    parent_id: i64,
    kind: &str,
    mime_type: &str,
    raw_name: &str,
    remote_id: Option<&str>,
) -> Result<()> {
    let desired_base = desired_display_name(kind, mime_type, raw_name);

    let existing: Option<(i64, String)> = tx
        .query_row(
            "SELECT parent_local_id, display_name FROM dirents WHERE child_local_id = ?1",
            params![child_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;

    if let Some((cur_parent, cur_name)) = existing {
        if cur_parent == parent_id
            && (cur_name == desired_base
                || cur_name == disambiguated_name(&desired_base, remote_id, child_id))
        {
            return Ok(());
        }
        tx.execute(
            "DELETE FROM dirents WHERE child_local_id = ?1",
            params![child_id],
        )?;
    }

    let chosen = choose_unique_dirent_name(tx, parent_id, &desired_base, remote_id, child_id)?;
    tx.execute(
        "INSERT INTO dirents (parent_local_id, display_name, child_local_id)
         VALUES (?1, ?2, ?3)",
        params![parent_id, chosen, child_id],
    )?;
    Ok(())
}

fn upsert_remote_file_tx(
    tx: &rusqlite::Transaction<'_>,
    account_id: &str,
    file: &DriveFile,
    now: &str,
    emit_changes: bool,
) -> Result<(LocalItemId, bool)> {
    struct ExistingMeta {
        local_id: i64,
        parent_remote_id: Option<String>,
        drive_id: Option<String>,
        raw_name: String,
        size: Option<i64>,
        head_revision_id: Option<String>,
        sha256_checksum: Option<String>,
        trashed: i32,
        modified_time: Option<String>,
        can_download: i32,
        can_edit: i32,
        can_rename: i32,
        can_trash: i32,
        can_add_children: i32,
    }

    let map_existing = |r: &rusqlite::Row<'_>| -> rusqlite::Result<ExistingMeta> {
        Ok(ExistingMeta {
            local_id: r.get(0)?,
            parent_remote_id: r.get(1)?,
            drive_id: r.get(2)?,
            raw_name: r.get(3)?,
            size: r.get(4)?,
            head_revision_id: r.get(5)?,
            sha256_checksum: r.get(6)?,
            trashed: r.get(7)?,
            modified_time: r.get(8)?,
            can_download: r.get(9)?,
            can_edit: r.get(10)?,
            can_rename: r.get(11)?,
            can_trash: r.get(12)?,
            can_add_children: r.get(13)?,
        })
    };

    let existing: Option<ExistingMeta> = tx
        .query_row(
            "SELECT local_id, parent_remote_id, drive_id, raw_name, size,
                    head_revision_id, sha256_checksum, trashed, modified_time,
                    can_download, can_edit, can_rename, can_trash, can_add_children
             FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
            params![account_id, file.id],
            map_existing,
        )
        .optional()?;

    // Reconcile lost-response create race: if `SyncEngine` observes a file whose ID matches a
    // pending outbound `operations.pregenerated_remote_id`, attach it to that existing local item
    // instead of inserting a duplicate row!
    let existing = match existing {
        Some(found) => Some(found),
        None => tx
            .query_row(
                "SELECT i.local_id, i.parent_remote_id, i.drive_id, i.raw_name, i.size,
                        i.head_revision_id, i.sha256_checksum, i.trashed, i.modified_time,
                        i.can_download, i.can_edit, i.can_rename, i.can_trash, i.can_add_children
                 FROM operations o
                 JOIN items i ON i.local_id = o.local_id
                 WHERE o.pregenerated_remote_id = ?1 AND i.account_id = ?2
                 LIMIT 1",
                params![file.id, account_id],
                map_existing,
            )
            .optional()?,
    };

    let parent_remote_id = file.parents.first().cloned();
    let kind = ItemKind::from_mime(&file.mime_type);
    let caps = file
        .capabilities
        .as_ref()
        .map(Capabilities::from)
        .unwrap_or_default();
    let parsed_size = file.parsed_size().map(|s| s as i64);
    let mod_rfc = file.modified_time.map(|t| t.to_rfc3339());

    let (local_id, content_changed, any_change) = if let Some(prev) = existing {
        let id = prev.local_id;
        let changed = prev.head_revision_id != file.head_revision_id
            || prev.sha256_checksum != file.sha256_checksum;
        let meta_changed = prev.parent_remote_id != parent_remote_id
            || prev.drive_id != file.drive_id
            || prev.raw_name != file.name
            || prev.size != parsed_size
            || prev.trashed != i32::from(file.trashed)
            || prev.modified_time != mod_rfc
            || prev.can_download != i32::from(caps.can_download)
            || prev.can_edit != i32::from(caps.can_edit)
            || prev.can_rename != i32::from(caps.can_rename)
            || prev.can_trash != i32::from(caps.can_trash)
            || prev.can_add_children != i32::from(caps.can_add_children);
        let has_pending_ns: i64 = tx.query_row(
            "SELECT COUNT(*) FROM operations
             WHERE local_id = ?1 AND op_type IN ('rename', 'trash', 'create_file', 'create_folder')",
            params![id],
            |r| r.get(0),
        )?;
        if has_pending_ns > 0 {
            // Preserve pending local namespace intent while still recording remote_file_id
            // (for pregenerated-ID reconciliation) and updated remote revision/checksum!
            tx.execute(
                "UPDATE items SET
                    remote_file_id = COALESCE(remote_file_id, ?18),
                    drive_id = ?2,
                    kind = ?3,
                    mime_type = ?4,
                    size = ?5,
                    md5_checksum = ?6,
                    sha256_checksum = ?7,
                    head_revision_id = ?8,
                    remote_version = ?9,
                    web_view_link = ?10,
                    can_download = ?11,
                    can_edit = ?12,
                    can_rename = ?13,
                    can_trash = ?14,
                    can_add_children = ?15,
                    modified_time = ?16,
                    updated_at = ?17
                 WHERE local_id = ?1",
                params![
                    id,
                    file.drive_id,
                    kind.as_str(),
                    file.mime_type,
                    parsed_size,
                    file.md5_checksum,
                    file.sha256_checksum,
                    file.head_revision_id,
                    file.parsed_version(),
                    file.web_view_link,
                    i32::from(caps.can_download),
                    i32::from(caps.can_edit),
                    i32::from(caps.can_rename),
                    i32::from(caps.can_trash),
                    i32::from(caps.can_add_children),
                    mod_rfc,
                    now,
                    file.id,
                ],
            )?;
        } else {
            tx.execute(
                "UPDATE items SET
                    parent_remote_id = ?2,
                    drive_id = ?3,
                    kind = ?4,
                    mime_type = ?5,
                    raw_name = ?6,
                    size = ?7,
                    md5_checksum = ?8,
                    sha256_checksum = ?9,
                    head_revision_id = ?10,
                    remote_version = ?11,
                    web_view_link = ?12,
                    trashed = ?13,
                    can_download = ?14,
                    can_edit = ?15,
                    can_rename = ?16,
                    can_trash = ?17,
                    can_add_children = ?18,
                    modified_time = ?19,
                    updated_at = ?20
                 WHERE local_id = ?1",
                params![
                    id,
                    parent_remote_id,
                    file.drive_id,
                    kind.as_str(),
                    file.mime_type,
                    file.name,
                    parsed_size,
                    file.md5_checksum,
                    file.sha256_checksum,
                    file.head_revision_id,
                    file.parsed_version(),
                    file.web_view_link,
                    i32::from(file.trashed),
                    i32::from(caps.can_download),
                    i32::from(caps.can_edit),
                    i32::from(caps.can_rename),
                    i32::from(caps.can_trash),
                    i32::from(caps.can_add_children),
                    mod_rfc,
                    now,
                ],
            )?;
        }
        (LocalItemId(id), changed, changed || meta_changed)
    } else {
        tx.execute(
            "INSERT INTO items (
                account_id, remote_file_id, parent_remote_id, drive_id,
                kind, mime_type, raw_name, size, md5_checksum, sha256_checksum,
                head_revision_id, remote_version, web_view_link,
                trashed, created_local_only,
                can_download, can_edit, can_rename, can_trash, can_add_children,
                modified_time, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4,
                ?5, ?6, ?7, ?8, ?9, ?10,
                ?11, ?12, ?13,
                ?14, 0,
                ?15, ?16, ?17, ?18, ?19,
                ?20, ?21
             )",
            params![
                account_id,
                file.id,
                parent_remote_id,
                file.drive_id,
                kind.as_str(),
                file.mime_type,
                file.name,
                parsed_size,
                file.md5_checksum,
                file.sha256_checksum,
                file.head_revision_id,
                file.parsed_version(),
                file.web_view_link,
                i32::from(file.trashed),
                i32::from(caps.can_download),
                i32::from(caps.can_edit),
                i32::from(caps.can_rename),
                i32::from(caps.can_trash),
                i32::from(caps.can_add_children),
                mod_rfc,
                now,
            ],
        )?;
        (LocalItemId(tx.last_insert_rowid()), true, true)
    };

    // Phase 4: persist shortcut target metadata whenever Drive reports shortcutDetails.
    if let Some(sc) = &file.shortcut_details {
        let target_local: Option<i64> = tx
            .query_row(
                "SELECT local_id FROM items
                 WHERE account_id = ?1 AND remote_file_id = ?2 AND trashed = 0",
                params![account_id, sc.target_id],
                |r| r.get(0),
            )
            .optional()?;
        let broken = i32::from(target_local.is_none());
        tx.execute(
            "INSERT INTO shortcut_targets (shortcut_local_id, target_remote_id, target_mime_type, target_local_id, broken, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(shortcut_local_id) DO UPDATE SET
               target_remote_id = excluded.target_remote_id,
               target_mime_type = excluded.target_mime_type,
               target_local_id = excluded.target_local_id,
               broken = excluded.broken,
               updated_at = excluded.updated_at",
            params![
                local_id.0,
                sc.target_id,
                sc.target_mime_type,
                target_local,
                broken,
                now
            ],
        )?;
    }

    if emit_changes && any_change {
        tx.execute(
            "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                local_id.0,
                if file.trashed {
                    "remote_trashed"
                } else {
                    "remote_upsert"
                },
                json!({
                    "remote_file_id": file.id,
                    "trashed": file.trashed,
                    "content_changed": content_changed,
                })
                .to_string(),
                now
            ],
        )?;
    }

    Ok((local_id, content_changed))
}

pub fn google_doc_extension(mime_type: &str) -> &'static str {
    match mime_type {
        "application/vnd.google-apps.document" => ".gdoc",
        "application/vnd.google-apps.spreadsheet" => ".gsheet",
        "application/vnd.google-apps.presentation" => ".gslides",
        "application/vnd.google-apps.drawing" => ".gdraw",
        "application/vnd.google-apps.form" => ".gform",
        _ => ".gdrive",
    }
}

fn sanitize_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|&c| c != '\0')
        .map(|c| if c == '/' { '_' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        "_unnamed".to_string()
    } else {
        cleaned
    }
}

fn desired_display_name(kind: &str, mime_type: &str, raw_name: &str) -> String {
    let base = sanitize_filename(raw_name);
    if kind == "google_doc" {
        let ext = google_doc_extension(mime_type);
        if base.ends_with(ext) {
            base
        } else {
            format!("{base}{ext}")
        }
    } else {
        base
    }
}

fn disambiguated_name(base: &str, remote_id: Option<&str>, local_id: i64) -> String {
    let tag: String = remote_id
        .map(|id| id.chars().take(6).collect())
        .filter(|s: &String| !s.is_empty())
        .unwrap_or_else(|| format!("id{local_id}"));
    if let Some((stem, ext)) = base.rsplit_once('.')
        && !stem.is_empty()
    {
        return format!("{stem} ({tag}).{ext}");
    }
    format!("{base} ({tag})")
}

fn choose_unique_dirent_name(
    tx: &rusqlite::Transaction<'_>,
    parent_id: i64,
    desired_base: &str,
    remote_id: Option<&str>,
    child_id: i64,
) -> Result<String> {
    let taken = |name: &str| -> Result<bool> {
        let exists: Option<i64> = tx
            .query_row(
                "SELECT child_local_id FROM dirents WHERE parent_local_id = ?1 AND display_name = ?2",
                params![parent_id, name],
                |r| r.get(0),
            )
            .optional()?;
        Ok(exists.is_some())
    };

    if !taken(desired_base)? {
        return Ok(desired_base.to_string());
    }
    let candidate = disambiguated_name(desired_base, remote_id, child_id);
    if !taken(&candidate)? {
        return Ok(candidate);
    }
    Ok(format!("{candidate}-{child_id}"))
}

fn parse_pin_policy(raw: &str) -> PinPolicy {
    match raw {
        "pinned" => PinPolicy::Pinned,
        "excluded" => PinPolicy::Excluded,
        _ => PinPolicy::OnlineOnly,
    }
}

fn parse_ts(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn row_to_item(r: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRecord> {
    let kind_str: String = r.get(5)?;
    let size: Option<i64> = r.get(8)?;
    let modified_str: Option<String> = r.get(21)?;
    Ok(ItemRecord {
        local_id: LocalItemId(r.get(0)?),
        account_id: r.get(1)?,
        remote_file_id: r.get(2)?,
        parent_remote_id: r.get(3)?,
        drive_id: r.get(4)?,
        kind: match kind_str.as_str() {
            "folder" => ItemKind::Folder,
            "google_doc" => ItemKind::GoogleDoc,
            "shortcut" => ItemKind::Shortcut,
            _ => ItemKind::File,
        },
        mime_type: r.get(6)?,
        raw_name: r.get(7)?,
        size: size.map(|s| s as u64),
        md5_checksum: r.get(9)?,
        sha256_checksum: r.get(10)?,
        head_revision_id: r.get(11)?,
        remote_version: r.get(12)?,
        web_view_link: r.get(13)?,
        trashed: r.get::<_, i32>(14)? != 0,
        created_local_only: r.get::<_, i32>(15)? != 0,
        capabilities: Capabilities {
            can_download: r.get::<_, i32>(16)? != 0,
            can_edit: r.get::<_, i32>(17)? != 0,
            can_rename: r.get::<_, i32>(18)? != 0,
            can_trash: r.get::<_, i32>(19)? != 0,
            can_add_children: r.get::<_, i32>(20)? != 0,
        },
        modified_time: modified_str.as_deref().map(parse_ts),
    })
}

fn row_to_dirent(r: &rusqlite::Row<'_>) -> rusqlite::Result<DirentRecord> {
    let kind_str: String = r.get(7)?;
    let size: Option<i64> = r.get(10)?;
    let modified_str: Option<String> = r.get(23)?;
    Ok(DirentRecord {
        parent_local_id: LocalItemId(r.get(0)?),
        display_name: r.get(1)?,
        item: ItemRecord {
            local_id: LocalItemId(r.get(2)?),
            account_id: r.get(3)?,
            remote_file_id: r.get(4)?,
            parent_remote_id: r.get(5)?,
            drive_id: r.get(6)?,
            kind: match kind_str.as_str() {
                "folder" => ItemKind::Folder,
                "google_doc" => ItemKind::GoogleDoc,
                "shortcut" => ItemKind::Shortcut,
                _ => ItemKind::File,
            },
            mime_type: r.get(8)?,
            raw_name: r.get(9)?,
            size: size.map(|s| s as u64),
            md5_checksum: r.get(11)?,
            sha256_checksum: r.get(12)?,
            head_revision_id: r.get(13)?,
            remote_version: r.get(14)?,
            web_view_link: r.get(15)?,
            trashed: r.get::<_, i32>(16)? != 0,
            created_local_only: r.get::<_, i32>(17)? != 0,
            capabilities: Capabilities {
                can_download: r.get::<_, i32>(18)? != 0,
                can_edit: r.get::<_, i32>(19)? != 0,
                can_rename: r.get::<_, i32>(20)? != 0,
                can_trash: r.get::<_, i32>(21)? != 0,
                can_add_children: r.get::<_, i32>(22)? != 0,
            },
            modified_time: modified_str.as_deref().map(parse_ts),
        },
    })
}

fn row_to_blob(r: &rusqlite::Row<'_>) -> rusqlite::Result<BlobRow> {
    let local_id: Option<i64> = r.get(1)?;
    let size: i64 = r.get(5)?;
    let last_accessed_str: String = r.get(8)?;
    Ok(BlobRow {
        blob_id: r.get(0)?,
        local_id: local_id.map(LocalItemId),
        content_rev: r.get(2)?,
        content_checksum: r.get(3)?,
        rel_path: r.get(4)?,
        size: size.max(0) as u64,
        sha256: r.get(6)?,
        state: r.get(7)?,
        last_accessed: parse_ts(&last_accessed_str),
    })
}
