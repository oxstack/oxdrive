use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tracing::{debug, info, warn};

use crate::db::{FeedCursor, ReplicaDb};
use crate::drive::{DriveApi, ListFilesParams, SharedDrive};
use crate::error::{CoreError, Result};
use crate::model::LocalItemId;
use crate::scopes::{SCOPE_MY_DRIVE, SCOPE_SHARED_WITH_ME, shared_drive_scope_key};

pub const MY_DRIVE_FEED_KEY: &str = "user";

#[derive(Debug, Clone, Default)]
pub struct SyncOutcome {
    pub crawled_items: usize,
    pub applied_changes: usize,
    pub invalidated_items: Vec<LocalItemId>,
    pub new_page_token: Option<String>,
    pub shared_drives_synced: usize,
    pub shared_with_me_items: usize,
}

/// Default periodic interval between full `Shared with me` list reconciliations (15 min).
/// Direct changes & revocations still arrive immediately on the user `changes.list` feed.
pub const DEFAULT_SHARED_WITH_ME_INTERVAL: Duration = Duration::from_secs(15 * 60);

const SWM_RECONCILED_AT_KEY: &str = "shared_with_me_reconciled_at";

/// Multi-feed Google Drive synchronization engine (DESIGN.md Section 5):
/// - **User feed (`My Drive`)**: gap-free bootstrap (`startPageToken` captured before flat
///   `corpora="user"` crawl) + incremental `changes.list` polling with `410` auto-recovery.
/// - **Per-Shared-Drive feeds**: discovers memberships via `drives.list`, maintains an
///   independent `changes.list(driveId=...)` cursor per member Shared Drive, and never relies
///   on the user feed for member Shared Drive content.
/// - **`Shared with me` view**: query-backed reconciliation (`q="sharedWithMe and trashed = false"`)
///   anchoring direct non-member shares and inaccessible-parent items under `/Shared with me/`.
/// - **Shortcuts & revocations**: resolves `shortcut_targets` and preserves pending local edits
///   as recoverable conflicts when remote access is revoked (Section 5.3).
pub struct SyncEngine {
    drive: Arc<dyn DriveApi>,
    db: Arc<Mutex<ReplicaDb>>,
    account_id: String,
    shared_with_me_interval: Duration,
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
            shared_with_me_interval: DEFAULT_SHARED_WITH_ME_INTERVAL,
        }
    }

    pub fn with_shared_with_me_interval(mut self, interval: Duration) -> Self {
        self.shared_with_me_interval = interval;
        self
    }

    fn feed_key(&self) -> String {
        format!("{}:{MY_DRIVE_FEED_KEY}", self.account_id)
    }

    fn drive_feed_key(&self, drive_id: &str) -> String {
        format!("{}:drive:{drive_id}", self.account_id)
    }

    /// Runs one full synchronization cycle across `My Drive`, discovered `Shared drives/`,
    /// `Shared with me/`, and shortcut reconciliation.
    pub async fn sync_once(&self) -> Result<SyncOutcome> {
        let cursor = {
            let db = self.db.lock().unwrap();
            db.load_cursor(&self.feed_key())?
        };
        let mut outcome = match cursor.as_ref().map(|c| c.bootstrap_state.as_str()) {
            Some("active") => self.poll_changes().await?,
            Some("replaying") => {
                if let Some(tok) = cursor.and_then(|c| c.start_page_token) {
                    self.replay_changes_from(&tok).await?
                } else {
                    self.bootstrap_my_drive().await?
                }
            }
            _ => self.bootstrap_my_drive().await?,
        };

        // Sync member Shared Drives (each with its own independent Changes feed).
        match self.sync_shared_drives().await {
            Ok(sd) => {
                outcome.crawled_items += sd.crawled_items;
                outcome.applied_changes += sd.applied_changes;
                outcome.invalidated_items.extend(sd.invalidated_items);
                outcome.shared_drives_synced = sd.shared_drives_synced;
            }
            Err(e) => {
                warn!(error = %e, "shared drives sync failed; preserving existing state");
            }
        }

        // Sync `Shared with me` query-backed view on bootstrap and periodically (throttled so
        // 45 s idle polls don't re-list every shared file!).
        if self.should_reconcile_shared_with_me() {
            match self.sync_shared_with_me().await {
                Ok((count, invalidated)) => {
                    outcome.shared_with_me_items = count;
                    outcome.invalidated_items.extend(invalidated);
                }
                Err(e) => {
                    warn!(error = %e, "sharedWithMe sync failed; preserving existing state");
                }
            }
        }

        // Reconcile local shortcut targets, then probe external shortcut targets via `files.get`
        // so accessible targets outside `My Drive` / member drives don't falsely show as broken.
        let _ = self
            .db
            .lock()
            .unwrap()
            .reconcile_shortcuts(&self.account_id);
        let resolved_ext = self.resolve_external_shortcut_targets().await;
        outcome.invalidated_items.extend(resolved_ext);

        Ok(outcome)
    }

    fn should_reconcile_shared_with_me(&self) -> bool {
        if self.shared_with_me_interval.is_zero() {
            return true;
        }
        let last = self
            .db
            .lock()
            .unwrap()
            .get_daemon_state(SWM_RECONCILED_AT_KEY)
            .ok()
            .flatten()
            .and_then(|raw| DateTime::parse_from_rfc3339(&raw).ok())
            .map(|dt| dt.with_timezone(&Utc));
        match last {
            None => true,
            Some(ts) => {
                let elapsed = Utc::now().signed_duration_since(ts);
                elapsed.num_seconds() >= self.shared_with_me_interval.as_secs() as i64
            }
        }
    }

    /// Probes shortcuts whose `target_local_id IS NULL` via `files.get(target_remote_id)` so
    /// accessible items outside our normal scopes resolve instead of showing as broken.
    async fn resolve_external_shortcut_targets(&self) -> Vec<LocalItemId> {
        let targets = {
            let db = self.db.lock().unwrap();
            db.list_unresolved_shortcut_targets(&self.account_id, 32)
                .unwrap_or_default()
        };
        if targets.is_empty() {
            return Vec::new();
        }

        let mut fetched = Vec::new();
        for rid in targets {
            match self.drive.get_file(&rid).await {
                Ok(f) if !f.file.trashed => fetched.push(f.file),
                Ok(_) | Err(CoreError::NotFound(_)) | Err(CoreError::PermissionDenied(_)) => {}
                Err(CoreError::DriveApi {
                    status: 403 | 404, ..
                }) => {}
                Err(e) => {
                    debug!(target_id = %rid, error = %e, "external shortcut target lookup failed");
                }
            }
        }
        if fetched.is_empty() {
            return Vec::new();
        }

        let mut db = self.db.lock().unwrap();
        let _ = db.ensure_shared_with_me_scope(&self.account_id);
        let Ok(upserted) = db.upsert_remote_batch(&self.account_id, &fetched, None, false) else {
            return Vec::new();
        };
        let ids: Vec<LocalItemId> = upserted.into_iter().map(|(id, _)| id).collect();
        let _ = db.record_scope_membership(SCOPE_SHARED_WITH_ME, &ids);
        let _ = db.reconcile_shared_with_me_dirents(&self.account_id);
        let _ = db.reconcile_shortcuts(&self.account_id);
        ids
    }

    /// Gap-free `My Drive` crawl (resumable per page):
    /// 1. Fetch `about` and canonical `root` folder ID.
    /// 2. If resuming a `crawling` cursor, reuse its pre-crawl `startPageToken` and
    ///    crawl `next_page_token`; otherwise capture `startPageToken` BEFORE crawling.
    /// 3. Flat paginated `files.list(corpora="user", q="trashed = false")` committing each page.
    /// 4. Reconcile `dirents`, record one `bootstrap_complete` event, and transition cursor to
    ///    `replaying` with `next_page_token = None`.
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
            db.ensure_my_drive_scope(&self.account_id)?;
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
        let mut seen_remote_ids = HashSet::new();

        loop {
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
                let upserted = db.upsert_remote_batch(
                    &self.account_id,
                    &page.files,
                    Some(&cursor_checkpoint),
                    false,
                )?;
                let ids: Vec<LocalItemId> = upserted.into_iter().map(|(id, _)| id).collect();
                db.record_scope_membership(SCOPE_MY_DRIVE, &ids)?;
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

        let member_drives = self
            .db
            .lock()
            .unwrap()
            .known_shared_drive_ids(&self.account_id)?;

        loop {
            let resp = self.drive.list_changes(&current_token, None).await?;
            let is_last_page = resp.next_page_token.is_none();
            let next_cursor_token = resp
                .new_start_page_token
                .clone()
                .or_else(|| resp.next_page_token.clone())
                .unwrap_or_else(|| current_token.clone());

            let state = if is_last_page { "active" } else { "replaying" };

            let mut upserts = Vec::new();
            let mut removals = Vec::new();
            for ch in &resp.changes {
                // DESIGN.md Section 5.2: do not rely on the user change log for content belonging
                // to a Shared Drive the user is a member of (those have their own dedicated feeds).
                if let Some(did) = ch
                    .drive_id
                    .as_deref()
                    .or_else(|| ch.file.as_ref().and_then(|f| f.drive_id.as_deref()))
                    && member_drives.contains(did)
                {
                    continue;
                }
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
                let mut my_drive_ids = Vec::new();
                for ((id, changed), f) in upserted.into_iter().zip(upserts.iter()) {
                    changed_for_dirents.push(id);
                    if f.drive_id.is_none() {
                        my_drive_ids.push(id);
                    }
                    if changed {
                        invalidated_items.push(id);
                    }
                }
                if !my_drive_ids.is_empty() {
                    db.record_scope_membership(SCOPE_MY_DRIVE, &my_drive_ids)?;
                }
                for fid in removals {
                    // Withdraw from user-feed scopes (multi-scope visibility & revocation-during-edit!).
                    if let Some((id, _)) =
                        db.withdraw_scope_visibility(&self.account_id, SCOPE_MY_DRIVE, &fid)?
                    {
                        invalidated_items.push(id);
                    }
                    if let Some((id, _)) =
                        db.withdraw_scope_visibility(&self.account_id, SCOPE_SHARED_WITH_ME, &fid)?
                    {
                        invalidated_items.push(id);
                    }
                }
                if !changed_for_dirents.is_empty() {
                    db.reconcile_dirents_for_items(&self.account_id, &changed_for_dirents)?;
                }
            }

            debug!(
                feed = %feed_key,
                changes = resp.changes.len(),
                next_token = %next_cursor_token,
                "applied user changes page"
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
            ..Default::default()
        })
    }

    /// Discovers Shared Drive memberships via `drives.list` and syncs each member Shared Drive
    /// via its own dedicated `changes.list(driveId=...)` cursor.
    pub async fn sync_shared_drives(&self) -> Result<SyncOutcome> {
        let mut drives: Vec<SharedDrive> = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let page = self.drive.list_shared_drives(page_token.as_deref()).await?;
            drives.extend(page.drives);
            page_token = page.next_page_token;
            if page_token.is_none() {
                break;
            }
        }
        let mut total = SyncOutcome::default();

        // Clean up any Shared Drives the user has left (no longer returned by a complete
        // `drives.list` listing), preserving any pending local edits as recoverable conflicts.
        let active_drive_ids: HashSet<String> = drives.iter().map(|d| d.id.clone()).collect();
        let known_drive_ids = {
            let db = self.db.lock().unwrap();
            db.known_shared_drive_ids(&self.account_id)?
        };
        for left_id in known_drive_ids {
            if !active_drive_ids.contains(&left_id) {
                info!(drive_id = %left_id, "user left Shared Drive; withdrawing scope membership");
                let mut db = self.db.lock().unwrap();
                let withdrawn = db.withdraw_shared_drive_membership(&self.account_id, &left_id)?;
                total.invalidated_items.extend(withdrawn);
            }
        }

        if drives.is_empty() {
            return Ok(total);
        }

        for sd in &drives {
            {
                let mut db = self.db.lock().unwrap();
                db.upsert_shared_drive_scope(&self.account_id, sd)?;
            }
            if sd.hidden {
                continue;
            }
            // Isolate per-drive failures so one broken/revoked Shared Drive never blocks others!
            match self.sync_one_shared_drive(&sd.id).await {
                Ok(one) => {
                    total.crawled_items += one.crawled_items;
                    total.applied_changes += one.applied_changes;
                    total.invalidated_items.extend(one.invalidated_items);
                    total.shared_drives_synced += 1;
                }
                Err(e) => {
                    warn!(
                        drive_id = %sd.id,
                        drive_name = %sd.name,
                        error = %e,
                        "shared drive sync failed; continuing remaining shared drives"
                    );
                }
            }
        }
        Ok(total)
    }

    async fn sync_one_shared_drive(&self, drive_id: &str) -> Result<SyncOutcome> {
        let feed_key = self.drive_feed_key(drive_id);
        let cursor = {
            let db = self.db.lock().unwrap();
            db.load_cursor(&feed_key)?
        };
        match cursor.as_ref().map(|c| c.bootstrap_state.as_str()) {
            Some("active") => {
                let tok = cursor.and_then(|c| c.start_page_token);
                if let Some(tok) = tok {
                    match self.replay_drive_changes(drive_id, &tok).await {
                        Ok(out) => Ok(out),
                        Err(CoreError::DriveApi { status, message })
                            if status == 410
                                || (status == 400 && message.contains("pageToken")) =>
                        {
                            self.bootstrap_shared_drive(drive_id).await
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    self.bootstrap_shared_drive(drive_id).await
                }
            }
            Some("replaying") => {
                if let Some(tok) = cursor.and_then(|c| c.start_page_token) {
                    self.replay_drive_changes(drive_id, &tok).await
                } else {
                    self.bootstrap_shared_drive(drive_id).await
                }
            }
            _ => self.bootstrap_shared_drive(drive_id).await,
        }
    }

    async fn bootstrap_shared_drive(&self, drive_id: &str) -> Result<SyncOutcome> {
        let feed_key = self.drive_feed_key(drive_id);
        let scope_key = shared_drive_scope_key(drive_id);
        let start_token = self.drive.get_start_page_token(Some(drive_id)).await?;

        {
            let mut db = self.db.lock().unwrap();
            db.save_cursor(&FeedCursor {
                feed_key: feed_key.clone(),
                account_id: self.account_id.clone(),
                start_page_token: Some(start_token.clone()),
                next_page_token: None,
                bootstrap_state: "crawling".into(),
                last_synced_at: Some(Utc::now()),
            })?;
        }

        let mut page_token: Option<String> = None;
        let mut crawled_items = 0usize;
        let mut seen_remote_ids = HashSet::new();

        loop {
            let page = self
                .drive
                .list_files(&ListFilesParams {
                    query: Some("trashed = false".into()),
                    corpora: Some("drive".into()),
                    drive_id: Some(drive_id.to_string()),
                    page_token: page_token.clone(),
                    page_size: Some(1000),
                })
                .await?;
            crawled_items += page.files.len();
            for f in &page.files {
                seen_remote_ids.insert(f.id.clone());
            }
            let next_tok = page.next_page_token.clone();

            {
                let mut db = self.db.lock().unwrap();
                let checkpoint = FeedCursor {
                    feed_key: feed_key.clone(),
                    account_id: self.account_id.clone(),
                    start_page_token: Some(start_token.clone()),
                    next_page_token: next_tok.clone(),
                    bootstrap_state: "crawling".into(),
                    last_synced_at: Some(Utc::now()),
                };
                let upserted = db.upsert_remote_batch(
                    &self.account_id,
                    &page.files,
                    Some(&checkpoint),
                    false,
                )?;
                let ids: Vec<LocalItemId> = upserted.into_iter().map(|(id, _)| id).collect();
                db.record_scope_membership(&scope_key, &ids)?;
            }

            page_token = next_tok;
            if page_token.is_none() {
                break;
            }
        }

        // Invariant 5: never withdraw on absence from `files.list` alone — confirm each missing
        // candidate via `files.get` before withdrawing visibility!
        let missing_candidates: Vec<String> = {
            let db = self.db.lock().unwrap();
            db.list_scope_remote_ids(&scope_key)?
                .into_iter()
                .map(|(_, rid)| rid)
                .filter(|rid| rid != drive_id && !seen_remote_ids.contains(rid))
                .collect()
        };
        let mut confirmed_removed = Vec::new();
        for rid in missing_candidates {
            if self.confirm_removed_from_scope(&rid, Some(drive_id)).await {
                confirmed_removed.push(rid);
            }
        }

        {
            let mut db = self.db.lock().unwrap();
            for rid in &confirmed_removed {
                let _ = db.withdraw_scope_visibility(&self.account_id, &scope_key, rid)?;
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
        }

        let mut outcome = self.replay_drive_changes(drive_id, &start_token).await?;
        outcome.crawled_items = crawled_items;
        Ok(outcome)
    }

    async fn replay_drive_changes(
        &self,
        drive_id: &str,
        initial_token: &str,
    ) -> Result<SyncOutcome> {
        let feed_key = self.drive_feed_key(drive_id);
        let scope_key = shared_drive_scope_key(drive_id);
        let mut current_token = initial_token.to_string();
        let mut applied_changes = 0usize;
        let mut invalidated_items = Vec::new();
        let final_token;

        loop {
            let resp = self
                .drive
                .list_changes(&current_token, Some(drive_id))
                .await?;
            let is_last_page = resp.next_page_token.is_none();
            let next_cursor_token = resp
                .new_start_page_token
                .clone()
                .or_else(|| resp.next_page_token.clone())
                .unwrap_or_else(|| current_token.clone());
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
                db.record_scope_membership(&scope_key, &changed_for_dirents)?;
                for fid in removals {
                    if let Some((id, _)) =
                        db.withdraw_scope_visibility(&self.account_id, &scope_key, &fid)?
                    {
                        invalidated_items.push(id);
                    }
                }
                if !changed_for_dirents.is_empty() {
                    db.reconcile_dirents_for_items(&self.account_id, &changed_for_dirents)?;
                }
            }

            if let Some(next_page) = resp.next_page_token {
                current_token = next_page;
            } else {
                final_token = Some(next_cursor_token);
                break;
            }
        }

        Ok(SyncOutcome {
            applied_changes,
            invalidated_items,
            new_page_token: final_token,
            ..Default::default()
        })
    }

    /// Reconciles the query-backed `Shared with me` view (`q="sharedWithMe and trashed = false"`),
    /// handling direct non-member shares and inaccessible-parent items.
    pub async fn sync_shared_with_me(&self) -> Result<(usize, Vec<LocalItemId>)> {
        let mut files = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let page = self
                .drive
                .list_files(&ListFilesParams {
                    query: Some("sharedWithMe and trashed = false".into()),
                    page_token: page_token.clone(),
                    page_size: Some(1000),
                    ..Default::default()
                })
                .await?;
            files.extend(page.files);
            page_token = page.next_page_token;
            if page_token.is_none() {
                break;
            }
        }

        let has_existing_scope = {
            let db = self.db.lock().unwrap();
            db.list_scopes(&self.account_id)?
                .iter()
                .any(|s| s.scope_key == SCOPE_SHARED_WITH_ME)
        };
        if files.is_empty() && !has_existing_scope {
            return Ok((0, Vec::new()));
        }

        let (seen_remote_ids, mut invalidated) = {
            let mut db = self.db.lock().unwrap();
            db.ensure_shared_with_me_scope(&self.account_id)?;
            let upserted = db.upsert_remote_batch(&self.account_id, &files, None, true)?;
            let mut seen_rids = HashSet::with_capacity(files.len());
            for f in &files {
                seen_rids.insert(f.id.clone());
            }
            let mut invalidated = Vec::new();
            let mut ids_vec = Vec::with_capacity(upserted.len());
            for (id, changed) in upserted {
                ids_vec.push(id);
                if changed {
                    invalidated.push(id);
                }
            }
            db.record_scope_membership(SCOPE_SHARED_WITH_ME, &ids_vec)?;
            (seen_rids, invalidated)
        };

        // Invariant 5: never withdraw on absence from `files.list` alone — confirm each missing
        // candidate via `files.get` (404/403 or `trashed = true`) before withdrawing!
        let missing_candidates: Vec<String> = {
            let db = self.db.lock().unwrap();
            db.list_scope_remote_ids(SCOPE_SHARED_WITH_ME)?
                .into_iter()
                .map(|(_, rid)| rid)
                .filter(|rid| !seen_remote_ids.contains(rid))
                .collect()
        };
        let mut confirmed_removed = Vec::new();
        for rid in missing_candidates {
            if self.confirm_removed_from_scope(&rid, None).await {
                confirmed_removed.push(rid);
            }
        }

        {
            let mut db = self.db.lock().unwrap();
            for rid in &confirmed_removed {
                if let Some((lid, _)) =
                    db.withdraw_scope_visibility(&self.account_id, SCOPE_SHARED_WITH_ME, rid)?
                {
                    invalidated.push(lid);
                }
            }
            db.reconcile_shared_with_me_dirents(&self.account_id)?;
            let _ = db.set_daemon_state(SWM_RECONCILED_AT_KEY, &Utc::now().to_rfc3339());
        }
        Ok((files.len(), invalidated))
    }

    /// Confirms via `files.get(remote_id)` that an item omitted from a `files.list` page is
    /// genuinely removed/trashed/revoked (or moved out of `expected_drive_id`) rather than
    /// transiently absent from a partial listing (Invariant 5).
    async fn confirm_removed_from_scope(
        &self,
        remote_id: &str,
        expected_drive_id: Option<&str>,
    ) -> bool {
        match self.drive.get_file(remote_id).await {
            Ok(f) => {
                if f.file.trashed {
                    return true;
                }
                if let Some(did) = expected_drive_id {
                    return f.file.drive_id.as_deref() != Some(did);
                }
                false
            }
            Err(CoreError::NotFound(_))
            | Err(CoreError::PermissionDenied(_))
            | Err(CoreError::DriveApi {
                status: 403 | 404, ..
            }) => true,
            Err(_) => false,
        }
    }
}
