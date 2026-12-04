use std::path::Path;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde_json::json;
use uuid::Uuid;

use crate::drive::DriveFile;
use crate::error::Result;
use crate::model::{Capabilities, ItemKind, ItemRecord, LocalChangeEvent, LocalItemId, ScopeKind};

const MIGRATION_V1: &str = r#"
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    display_name TEXT,
    root_remote_id TEXT,
    quota_limit INTEGER,
    quota_usage INTEGER,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scopes (
    scope_key TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    drive_id TEXT,
    display_name TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cursors (
    scope_key TEXT PRIMARY KEY REFERENCES scopes(scope_key) ON DELETE CASCADE,
    start_page_token TEXT,
    next_page_token TEXT,
    bootstrap_state TEXT NOT NULL DEFAULT 'pending',
    last_synced_at TEXT
);

CREATE TABLE IF NOT EXISTS items (
    local_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id) ON DELETE CASCADE,
    remote_file_id TEXT,
    drive_id TEXT,
    kind TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    raw_name TEXT NOT NULL,
    size INTEGER,
    md5_checksum TEXT,
    remote_version INTEGER,
    head_revision_id TEXT,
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

CREATE TABLE IF NOT EXISTS parent_edges (
    child_local_id TEXT NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    parent_remote_id TEXT NOT NULL,
    PRIMARY KEY (child_local_id, parent_remote_id)
);

CREATE INDEX IF NOT EXISTS idx_parent_edges_parent
    ON parent_edges(parent_remote_id);

CREATE TABLE IF NOT EXISTS view_entries (
    scope_key TEXT NOT NULL REFERENCES scopes(scope_key) ON DELETE CASCADE,
    virtual_parent TEXT NOT NULL,
    local_id TEXT NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    PRIMARY KEY (scope_key, virtual_parent, local_id)
);

CREATE TABLE IF NOT EXISTS scope_items (
    scope_key TEXT NOT NULL REFERENCES scopes(scope_key) ON DELETE CASCADE,
    local_id TEXT NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    observed_at TEXT NOT NULL,
    PRIMARY KEY (scope_key, local_id)
);

CREATE TABLE IF NOT EXISTS shortcut_targets (
    shortcut_local_id TEXT PRIMARY KEY REFERENCES items(local_id) ON DELETE CASCADE,
    target_remote_id TEXT NOT NULL,
    target_mime_type TEXT,
    target_resource_key TEXT
);

CREATE TABLE IF NOT EXISTS inodes (
    ino INTEGER PRIMARY KEY AUTOINCREMENT,
    local_id TEXT NOT NULL UNIQUE REFERENCES items(local_id) ON DELETE CASCADE,
    unlinked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS dirents (
    parent_ino INTEGER NOT NULL,
    display_name TEXT NOT NULL,
    child_ino INTEGER NOT NULL REFERENCES inodes(ino) ON DELETE CASCADE,
    PRIMARY KEY (parent_ino, display_name)
);

CREATE TABLE IF NOT EXISTS pin_rules (
    local_id TEXT PRIMARY KEY REFERENCES items(local_id) ON DELETE CASCADE,
    policy TEXT NOT NULL,
    recursive INTEGER NOT NULL DEFAULT 1,
    follow_shortcuts INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blobs (
    blob_id TEXT PRIMARY KEY,
    rel_path TEXT NOT NULL,
    size INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    state TEXT NOT NULL,
    last_accessed TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS generations (
    local_id TEXT NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    gen_num INTEGER NOT NULL,
    blob_id TEXT NOT NULL REFERENCES blobs(blob_id),
    base_remote_version INTEGER,
    base_head_revision TEXT,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (local_id, gen_num)
);

CREATE TABLE IF NOT EXISTS operations (
    op_id TEXT PRIMARY KEY,
    op_type TEXT NOT NULL,
    local_id TEXT NOT NULL REFERENCES items(local_id) ON DELETE CASCADE,
    depends_on TEXT,
    generation INTEGER,
    pregenerated_remote_id TEXT,
    resumable_session_uri TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS local_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    local_id TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"#;

#[derive(Debug, Clone)]
pub struct ReplicaStats {
    pub accounts: i64,
    pub scopes: i64,
    pub items: i64,
    pub blobs: i64,
    pub pending_operations: i64,
    pub latest_change_seq: i64,
}

#[derive(Debug, Clone)]
pub struct ScopeCursor {
    pub scope_key: String,
    pub start_page_token: Option<String>,
    pub next_page_token: Option<String>,
    pub bootstrap_state: String,
    pub last_synced_at: Option<DateTime<Utc>>,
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

        let applied: Option<i64> = self
            .conn
            .query_row(
                "SELECT version FROM schema_migrations WHERE version = 1",
                [],
                |row| row.get(0),
            )
            .optional()?;

        if applied.is_none() {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(MIGRATION_V1)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
                params![1i64, Utc::now().to_rfc3339()],
            )?;
            tx.commit()?;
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

    pub fn ensure_scope(
        &mut self,
        account_id: &str,
        scope_key: &str,
        kind: ScopeKind,
        drive_id: Option<&str>,
        display_name: Option<&str>,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO scopes (scope_key, account_id, kind, drive_id, display_name, active, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
             ON CONFLICT(scope_key) DO UPDATE SET
               display_name = COALESCE(excluded.display_name, scopes.display_name),
               active = 1,
               updated_at = excluded.updated_at",
            params![scope_key, account_id, kind.as_str(), drive_id, display_name, now],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO cursors (scope_key, bootstrap_state) VALUES (?1, 'pending')",
            params![scope_key],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn save_cursor(&mut self, cursor: &ScopeCursor) -> Result<()> {
        self.conn.execute(
            "INSERT INTO cursors (scope_key, start_page_token, next_page_token, bootstrap_state, last_synced_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(scope_key) DO UPDATE SET
               start_page_token = excluded.start_page_token,
               next_page_token = excluded.next_page_token,
               bootstrap_state = excluded.bootstrap_state,
               last_synced_at = excluded.last_synced_at",
            params![
                cursor.scope_key,
                cursor.start_page_token,
                cursor.next_page_token,
                cursor.bootstrap_state,
                cursor.last_synced_at.map(|t| t.to_rfc3339()),
            ],
        )?;
        Ok(())
    }

    pub fn load_cursor(&self, scope_key: &str) -> Result<Option<ScopeCursor>> {
        let row = self
            .conn
            .query_row(
                "SELECT scope_key, start_page_token, next_page_token, bootstrap_state, last_synced_at
                 FROM cursors WHERE scope_key = ?1",
                params![scope_key],
                |r| {
                    let ts: Option<String> = r.get(4)?;
                    let parsed_ts = ts
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|d| d.with_timezone(&Utc));
                    Ok(ScopeCursor {
                        scope_key: r.get(0)?,
                        start_page_token: r.get(1)?,
                        next_page_token: r.get(2)?,
                        bootstrap_state: r.get(3)?,
                        last_synced_at: parsed_ts,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Upserts a remote Drive file observation into `items`, `parent_edges`, `scope_items`,
    /// `shortcut_targets`, and appends a replayable event to `local_changes` in one transaction.
    pub fn upsert_remote_file(
        &mut self,
        account_id: &str,
        scope_key: &str,
        file: &DriveFile,
    ) -> Result<LocalItemId> {
        let now = Utc::now().to_rfc3339();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let existing_id: Option<String> = tx
            .query_row(
                "SELECT local_id FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, file.id],
                |r| r.get(0),
            )
            .optional()?;

        let local_id = match existing_id {
            Some(s) => LocalItemId(Uuid::parse_str(&s).unwrap_or_else(|_| Uuid::new_v4())),
            None => LocalItemId::new(),
        };
        let local_id_str = local_id.to_string();

        let kind = ItemKind::from_mime(&file.mime_type);
        let caps = file
            .capabilities
            .as_ref()
            .map(Capabilities::from)
            .unwrap_or_default();

        tx.execute(
            "INSERT INTO items (
                local_id, account_id, remote_file_id, drive_id, kind, mime_type, raw_name,
                size, md5_checksum, remote_version, head_revision_id, web_view_link,
                trashed, created_local_only,
                can_download, can_edit, can_rename, can_trash, can_add_children,
                modified_time, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7,
                ?8, ?9, ?10, ?11, ?12,
                ?13, 0,
                ?14, ?15, ?16, ?17, ?18,
                ?19, ?20
             )
             ON CONFLICT(local_id) DO UPDATE SET
                drive_id = excluded.drive_id,
                kind = excluded.kind,
                mime_type = excluded.mime_type,
                raw_name = excluded.raw_name,
                size = excluded.size,
                md5_checksum = excluded.md5_checksum,
                remote_version = excluded.remote_version,
                head_revision_id = excluded.head_revision_id,
                web_view_link = excluded.web_view_link,
                trashed = excluded.trashed,
                can_download = excluded.can_download,
                can_edit = excluded.can_edit,
                can_rename = excluded.can_rename,
                can_trash = excluded.can_trash,
                can_add_children = excluded.can_add_children,
                modified_time = excluded.modified_time,
                updated_at = excluded.updated_at",
            params![
                local_id_str,
                account_id,
                file.id,
                file.drive_id,
                kind.as_str(),
                file.mime_type,
                file.name,
                file.parsed_size().map(|s| s as i64),
                file.md5_checksum,
                file.parsed_version(),
                file.head_revision_id,
                file.web_view_link,
                i32::from(file.trashed),
                i32::from(caps.can_download),
                i32::from(caps.can_edit),
                i32::from(caps.can_rename),
                i32::from(caps.can_trash),
                i32::from(caps.can_add_children),
                file.modified_time.map(|t| t.to_rfc3339()),
                now,
            ],
        )?;

        tx.execute(
            "DELETE FROM parent_edges WHERE child_local_id = ?1",
            params![local_id_str],
        )?;
        for parent in &file.parents {
            tx.execute(
                "INSERT OR IGNORE INTO parent_edges (child_local_id, parent_remote_id) VALUES (?1, ?2)",
                params![local_id_str, parent],
            )?;
        }

        tx.execute(
            "INSERT INTO scope_items (scope_key, local_id, observed_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(scope_key, local_id) DO UPDATE SET observed_at = excluded.observed_at",
            params![scope_key, local_id_str, now],
        )?;

        if let Some(shortcut) = &file.shortcut_details {
            tx.execute(
                "INSERT INTO shortcut_targets (shortcut_local_id, target_remote_id, target_mime_type, target_resource_key)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(shortcut_local_id) DO UPDATE SET
                   target_remote_id = excluded.target_remote_id,
                   target_mime_type = excluded.target_mime_type,
                   target_resource_key = excluded.target_resource_key",
                params![
                    local_id_str,
                    shortcut.target_id,
                    shortcut.target_mime_type,
                    shortcut.target_resource_key,
                ],
            )?;
        }

        let payload = json!({
            "scope_key": scope_key,
            "remote_file_id": file.id,
            "trashed": file.trashed,
        });
        tx.execute(
            "INSERT INTO local_changes (local_id, change_kind, payload, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![local_id_str, "remote_upsert", payload.to_string(), now],
        )?;

        tx.commit()?;
        Ok(local_id)
    }

    pub fn get_item_by_remote(
        &self,
        account_id: &str,
        remote_file_id: &str,
    ) -> Result<Option<ItemRecord>> {
        let row = self
            .conn
            .query_row(
                "SELECT local_id, account_id, remote_file_id, drive_id, kind, mime_type, raw_name,
                        size, md5_checksum, remote_version, head_revision_id, web_view_link,
                        trashed, created_local_only,
                        can_download, can_edit, can_rename, can_trash, can_add_children,
                        modified_time
                 FROM items WHERE account_id = ?1 AND remote_file_id = ?2",
                params![account_id, remote_file_id],
                |r| {
                    let local_id_str: String = r.get(0)?;
                    let kind_str: String = r.get(4)?;
                    let size: Option<i64> = r.get(7)?;
                    let modified_str: Option<String> = r.get(19)?;
                    let modified_time = modified_str
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|d| d.with_timezone(&Utc));
                    Ok(ItemRecord {
                        local_id: LocalItemId(
                            Uuid::parse_str(&local_id_str).unwrap_or_else(|_| Uuid::nil()),
                        ),
                        account_id: r.get(1)?,
                        remote_file_id: r.get(2)?,
                        drive_id: r.get(3)?,
                        kind: match kind_str.as_str() {
                            "folder" => ItemKind::Folder,
                            "google_doc" => ItemKind::GoogleDoc,
                            "shortcut" => ItemKind::Shortcut,
                            _ => ItemKind::File,
                        },
                        mime_type: r.get(5)?,
                        raw_name: r.get(6)?,
                        size: size.map(|s| s as u64),
                        md5_checksum: r.get(8)?,
                        remote_version: r.get(9)?,
                        head_revision_id: r.get(10)?,
                        web_view_link: r.get(11)?,
                        trashed: r.get::<_, i32>(12)? != 0,
                        created_local_only: r.get::<_, i32>(13)? != 0,
                        capabilities: Capabilities {
                            can_download: r.get::<_, i32>(14)? != 0,
                            can_edit: r.get::<_, i32>(15)? != 0,
                            can_rename: r.get::<_, i32>(16)? != 0,
                            can_trash: r.get::<_, i32>(17)? != 0,
                            can_add_children: r.get::<_, i32>(18)? != 0,
                        },
                        modified_time,
                    })
                },
            )
            .optional()?;
        Ok(row)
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
            let local_id_str: String = r.get(1)?;
            let payload_str: String = r.get(3)?;
            let created_str: String = r.get(4)?;
            Ok(LocalChangeEvent {
                seq: r.get(0)?,
                local_id: LocalItemId(
                    Uuid::parse_str(&local_id_str).unwrap_or_else(|_| Uuid::nil()),
                ),
                change_kind: r.get(2)?,
                payload: serde_json::from_str(&payload_str).unwrap_or(serde_json::Value::Null),
                created_at: DateTime::parse_from_rfc3339(&created_str)
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now()),
            })
        })?;

        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        Ok(events)
    }

    pub fn stats(&self) -> Result<ReplicaStats> {
        let accounts: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM accounts", [], |r| r.get(0))?;
        let scopes: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM scopes", [], |r| r.get(0))?;
        let items: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))?;
        let blobs: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))?;
        let pending_operations: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM operations", [], |r| r.get(0))?;
        let latest_change_seq: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM local_changes",
            [],
            |r| r.get(0),
        )?;
        Ok(ReplicaStats {
            accounts,
            scopes,
            items,
            blobs,
            pending_operations,
            latest_change_seq,
        })
    }
}
