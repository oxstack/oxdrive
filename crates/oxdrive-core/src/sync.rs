use std::sync::{Arc, Mutex};

use chrono::Utc;
use tracing::{debug, info, warn};

use crate::db::{FeedCursor, ReplicaDb};
use crate::drive::{DriveApi, ListFilesParams};
use crate::error::{CoreError, Result};
use crate::model::LocalItemId;

pub const MY_DRIVE_FEED_KEY: &str = "user";

#[derive(Debug, Clone, Default)]
pub struct SyncOutcome {
    pub crawled_items: usize,
    pub applied_changes: usize,
    pub invalidated_items: Vec<LocalItemId>,
    pub new_page_token: Option<String>,
}

/// Gap-free `My Drive` bootstrapper and incremental `changes.list` poller.
///
/// Guarantees Section 9 Invariants 5 & 6:
/// - Captures `startPageToken` BEFORE crawling so no delta is missed.
/// - Crawls `corpora = "user"` + `trashed = false` (matching the user change feed so
///   collaborator-owned items inside user folders are never missed).
/// - Keeps crawl pagination tokens strictly separate from Changes replay tokens
///   (`bootstrap_state`: `pending` -> `crawling` -> `replaying` -> `active`).
/// - Recovers cleanly from expired Changes page tokens (410 / invalid pageToken) via a
///   non-destructive re-crawl without deleting anything.
/// - Uses incremental dirent reconciliation on `changes.list` polls instead of full-table scans.
pub struct SyncEngine {
    drive: Arc<dyn DriveApi>,
    db: Arc<Mutex<ReplicaDb>>,
    account_id: String,
}

impl SyncEngine {
    pub fn new(
        drive: Arc<dyn DriveApi>,
        db: Arc<Mutex<ReplicaDb>>,
        account_id: impl Into<String>,
    ) -> Self {
        Self {
            drive,
            db,
            account_id: account_id.into(),
        }
    }

    fn feed_key(&self) -> String {
        format!("{}:{MY_DRIVE_FEED_KEY}", self.account_id)
    }

    /// Runs initial bootstrap if not yet active, or incremental `changes.list` poll otherwise.
    pub async fn sync_once(&self) -> Result<SyncOutcome> {
        let cursor = {
            let db = self.db.lock().unwrap();
            db.load_cursor(&self.feed_key())?
        };
        match cursor.as_ref().map(|c| c.bootstrap_state.as_str()) {
            Some("active") => self.poll_changes().await,
            Some("replaying") => {
                if let Some(tok) = cursor.and_then(|c| c.start_page_token) {
                    self.replay_changes_from(&tok).await
                } else {
                    self.bootstrap_my_drive().await
                }
            }
            _ => self.bootstrap_my_drive().await,
        }
    }

    /// Gap-free `My Drive` crawl (resumable per page):
    /// 1. Fetch `about` and canonical `root` folder ID.
    /// 2. If resuming a `crawling` cursor, reuse its pre-crawl `startPageToken` and
    ///    crawl `next_page_token`; otherwise capture `startPageToken` BEFORE crawling.
    /// 3. Flat paginated `files.list(corpora="user", q="trashed = false")` committing each page.
    /// 4. Reconcile `dirents`, record one `bootstrap_complete` event, and transition cursor to
    ///    `replaying` with `next_page_token = None` (so a crash during replay never corrupts crawl state).
    /// 5. Replay `changes.list` from the captured token and mark cursor `active`.
    pub async fn bootstrap_my_drive(&self) -> Result<SyncOutcome> {
        let about = self.drive.about().await?;
        let root = self.drive.get_file("root").await?;
        let quota_limit = about
            .storage_quota
            .as_ref()
            .and_then(|q| q.limit.as_deref())
            .and_then(|s| s.parse::<i64>().ok());
        let quota_usage = about
            .storage_quota
            .as_ref()
            .and_then(|q| q.usage.as_deref())
            .and_then(|s| s.parse::<i64>().ok());

        let feed_key = self.feed_key();
        let existing_crawling = {
            let db = self.db.lock().unwrap();
            db.load_cursor(&feed_key)?
                .filter(|c| c.bootstrap_state == "crawling" && c.start_page_token.is_some())
        };

        let (start_token, mut page_token, started_from_page_one) =
            if let Some(cur) = existing_crawling {
                let tok = cur.start_page_token.unwrap();
                info!(
                    account = %self.account_id,
                    start_token = %tok,
                    resuming_page = cur.next_page_token.as_deref().unwrap_or("start"),
                    "resuming interrupted My Drive crawl"
                );
                let from_start = cur.next_page_token.is_none();
                (tok, cur.next_page_token, from_start)
            } else {
                let tok = self.drive.get_start_page_token(None).await?;
                (tok, None, true)
            };

        {
            let mut db = self.db.lock().unwrap();
            db.upsert_account(
                &self.account_id,
                &about.user.email_address,
                about.user.display_name.as_deref(),
                Some(&root.file.id),
                quota_limit,
                quota_usage,
            )?;
            db.ensure_root_item(&self.account_id, &root.file.id)?;
            db.save_cursor(&FeedCursor {
                feed_key: feed_key.clone(),
                account_id: self.account_id.clone(),
                start_page_token: Some(start_token.clone()),
                next_page_token: page_token.clone(),
                bootstrap_state: "crawling".into(),
                last_synced_at: Some(Utc::now()),
            })?;
        }

        let mut crawled_items = 0usize;
        let mut page_num = 0usize;
        let mut seen_remote_ids = std::collections::HashSet::new();

        loop {
            // Crawl `corpora=user` + `trashed = false` (matches user change feed, including
            // collaborator-owned items sitting inside user folders).
            let page = self
                .drive
                .list_files(&ListFilesParams {
                    query: Some("trashed = false".into()),
                    corpora: Some("user".into()),
                    page_token: page_token.clone(),
                    page_size: Some(1000),
                    ..Default::default()
                })
                .await?;
            page_num += 1;
            crawled_items += page.files.len();
            if started_from_page_one {
                for f in &page.files {
                    seen_remote_ids.insert(f.id.clone());
                }
            }
            let next_tok = page.next_page_token.clone();

            {
                let mut db = self.db.lock().unwrap();
                let cursor_checkpoint = FeedCursor {
                    feed_key: feed_key.clone(),
                    account_id: self.account_id.clone(),
                    start_page_token: Some(start_token.clone()),
                    next_page_token: next_tok.clone(),
                    bootstrap_state: "crawling".into(),
                    last_synced_at: Some(Utc::now()),
                };
                db.upsert_remote_batch(
                    &self.account_id,
                    &page.files,
                    Some(&cursor_checkpoint),
                    false,
                )?;
            }

            info!(
                account = %self.account_id,
                page = page_num,
                page_items = page.files.len(),
                total_crawled = crawled_items,
                more_pages = next_tok.is_some(),
                "crawled My Drive page"
            );

            page_token = next_tok;
            if page_token.is_none() {
                break;
            }
        }

        // Transition cleanly out of `crawling` -> `replaying` BEFORE touching Changes tokens!
        {
            let mut db = self.db.lock().unwrap();
            if started_from_page_one {
                db.mark_unseen_remote_items_trashed(&self.account_id, &seen_remote_ids)?;
            }
            db.reconcile_dirents(&self.account_id)?;
            db.save_cursor(&FeedCursor {
                feed_key: feed_key.clone(),
                account_id: self.account_id.clone(),
                start_page_token: Some(start_token.clone()),
                next_page_token: None,
                bootstrap_state: "replaying".into(),
                last_synced_at: Some(Utc::now()),
            })?;
            db.record_local_change(
                LocalItemId::ROOT,
                "bootstrap_complete",
                serde_json::json!({
                    "account_id": self.account_id,
                    "crawled_items": crawled_items,
                }),
            )?;
        }

        let mut outcome = self.replay_changes_from(&start_token).await?;
        outcome.crawled_items = crawled_items;
        info!(
            account = %self.account_id,
            crawled = outcome.crawled_items,
            changes = outcome.applied_changes,
            "My Drive bootstrap complete"
        );
        Ok(outcome)
    }

    pub async fn poll_changes(&self) -> Result<SyncOutcome> {
        let token = {
            let db = self.db.lock().unwrap();
            db.load_cursor(&self.feed_key())?
                .and_then(|c| c.start_page_token)
        };
        let Some(tok) = token else {
            return self.bootstrap_my_drive().await;
        };

        match self.replay_changes_from(&tok).await {
            Ok(outcome) => Ok(outcome),
            Err(CoreError::DriveApi { status, message })
                if status == 410 || (status == 400 && message.contains("pageToken")) =>
            {
                warn!(
                    status,
                    "Drive changes pageToken expired/invalid; triggering non-destructive re-crawl"
                );
                {
                    let mut db = self.db.lock().unwrap();
                    db.save_cursor(&FeedCursor {
                        feed_key: self.feed_key(),
                        account_id: self.account_id.clone(),
                        start_page_token: None,
                        next_page_token: None,
                        bootstrap_state: "pending".into(),
                        last_synced_at: Some(Utc::now()),
                    })?;
                }
                self.bootstrap_my_drive().await
            }
            Err(e) => Err(e),
        }
    }

    async fn replay_changes_from(&self, initial_token: &str) -> Result<SyncOutcome> {
        let feed_key = self.feed_key();
        let mut current_token = initial_token.to_string();
        let mut applied_changes = 0usize;
        let mut invalidated_items = Vec::new();
        let final_token;

        loop {
            let resp = self.drive.list_changes(&current_token, None).await?;
            let is_last_page = resp.next_page_token.is_none();
            let next_cursor_token = resp
                .new_start_page_token
                .clone()
                .or_else(|| resp.next_page_token.clone())
                .unwrap_or_else(|| current_token.clone());

            // Never write a changes token into `crawling` state; only `replaying` or `active`.
            let state = if is_last_page { "active" } else { "replaying" };

            let mut upserts = Vec::new();
            let mut removals = Vec::new();
            for ch in &resp.changes {
                applied_changes += 1;
                if ch.removed {
                    if let Some(fid) = &ch.file_id {
                        removals.push(fid.clone());
                    }
                } else if let Some(file) = &ch.file {
                    upserts.push(file.clone());
                }
            }

            {
                let mut db = self.db.lock().unwrap();
                let cursor = FeedCursor {
                    feed_key: feed_key.clone(),
                    account_id: self.account_id.clone(),
                    start_page_token: Some(next_cursor_token.clone()),
                    next_page_token: None,
                    bootstrap_state: state.into(),
                    last_synced_at: Some(Utc::now()),
                };
                let upserted =
                    db.upsert_remote_batch(&self.account_id, &upserts, Some(&cursor), true)?;
                let mut changed_for_dirents = Vec::with_capacity(upserted.len());
                for (id, changed) in upserted {
                    changed_for_dirents.push(id);
                    if changed {
                        invalidated_items.push(id);
                    }
                }
                for fid in removals {
                    if let Some(id) = db.mark_remote_removed(&self.account_id, &fid)? {
                        invalidated_items.push(id);
                    }
                }
                if !changed_for_dirents.is_empty() {
                    // Incremental dirent reconciliation (no 78k full-table scan!).
                    db.reconcile_dirents_for_items(&self.account_id, &changed_for_dirents)?;
                }
            }

            debug!(
                feed = %feed_key,
                changes = resp.changes.len(),
                next_token = %next_cursor_token,
                "applied changes page"
            );

            if let Some(next_page) = resp.next_page_token {
                current_token = next_page;
            } else {
                final_token = Some(next_cursor_token);
                break;
            }
        }

        Ok(SyncOutcome {
            crawled_items: 0,
            applied_changes,
            invalidated_items,
            new_page_token: final_token,
        })
    }
}
