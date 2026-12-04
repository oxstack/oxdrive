use std::path::Path;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::error::Result;

/// Phase 0 migration: only the `accounts` table is created now.
/// Later phase tables (`cursors`, `items`, `dirents`, `blobs`, `local_changes`, etc.)
/// are added by subsequent migrations in the phase that first uses them (DESIGN.md Section 4).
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
pub struct ReplicaStats {
    pub schema_version: i64,
    pub accounts: i64,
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
                        updated_at: DateTime::parse_from_rfc3339(&updated_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                    })
                },
            )
            .optional()?;
        Ok(row)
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
        Ok(ReplicaStats {
            schema_version,
            accounts,
        })
    }
}
