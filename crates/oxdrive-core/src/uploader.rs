//! Phase 3 crash-safe generation snapshotter, streaming resumable uploader, and
//! revision-based conflict recovery engine (DESIGN.md Section 3 & Section 5.4).

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::stream::{self, StreamExt};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, broadcast};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::cache::TransferProgressEvent;
use crate::coalesce::{DEFAULT_MAX_OPEN_FSYNC_WAIT_SECS, DEFAULT_SETTLE_SECS, WorkingFileLocks};
use crate::db::{OperationRow, ReplicaDb};
use crate::drive::{
    CreateFileMetadata, DriveApi, FileWithEtag, ResumableStatus, UpdateFileMetadata, UploadOutcome,
    UploadPayload,
};
use crate::error::{CoreError, Result};
use crate::model::{ContentVersion, LocalItemId, PinPolicy};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UploadPassStats {
    pub snapshotted: usize,
    pub uploaded: usize,
    pub conflicts: usize,
    pub deferred: usize,
    pub failed: usize,
}

/// Injectable crash failpoints for testing durability & crash recovery at every step
/// of the DESIGN.md Section 3 commit order and Section 5.4 upload protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashFailpoint {
    AfterStageWrite,
    AfterStageFsync,
    AfterBlobRename,
    AfterDirFsync,
    AfterPregenId,
    AfterUploadCommitBeforeDbAck,
    AfterConflictCopyUploadBeforeRecord,
}

pub const DEFAULT_MAX_CONCURRENT_UPLOADS: usize = 4;

/// Manages crash-safe generation snapshotting from dirty working files and executes the
/// durable outbound `operations` queue against `DriveApi` using streaming file uploads.
pub struct UploadWorker {
    drive: Arc<dyn DriveApi>,
    db: Arc<Mutex<ReplicaDb>>,
    blobs_dir: PathBuf,
    staging_dir: PathBuf,
    settle_secs: i64,
    max_concurrency: usize,
    paused: Arc<AtomicBool>,
    working_locks: Arc<WorkingFileLocks>,
    wake: Notify,
    progress_tx: broadcast::Sender<TransferProgressEvent>,
    failpoint: Mutex<Option<CrashFailpoint>>,
}

impl UploadWorker {
    pub fn new(
        drive: Arc<dyn DriveApi>,
        db: Arc<Mutex<ReplicaDb>>,
        blobs_dir: PathBuf,
        staging_dir: PathBuf,
        settle_secs: i64,
    ) -> Result<Self> {
        Self::with_working_locks(
            drive,
            db,
            blobs_dir,
            staging_dir,
            settle_secs,
            Arc::new(WorkingFileLocks::new()),
        )
    }

    pub fn with_working_locks(
        drive: Arc<dyn DriveApi>,
        db: Arc<Mutex<ReplicaDb>>,
        blobs_dir: PathBuf,
        staging_dir: PathBuf,
        settle_secs: i64,
        working_locks: Arc<WorkingFileLocks>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&blobs_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        let (progress_tx, _) = broadcast::channel(256);
        Ok(Self {
            drive,
            db,
            blobs_dir,
            staging_dir,
            settle_secs: settle_secs.max(0),
            max_concurrency: DEFAULT_MAX_CONCURRENT_UPLOADS,
            paused: Arc::new(AtomicBool::new(false)),
            working_locks,
            wake: Notify::new(),
            progress_tx,
            failpoint: Mutex::new(None),
        })
    }

    pub fn subscribe_progress(&self) -> broadcast::Receiver<TransferProgressEvent> {
        self.progress_tx.subscribe()
    }

    fn emit_progress(&self, item_id: LocalItemId, bytes: u64, total: Option<u64>) {
        let _ = self.progress_tx.send(TransferProgressEvent {
            item_id,
            bytes,
            total,
        });
    }

    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency.max(1);
        self
    }

    pub fn with_paused(mut self, paused: Arc<AtomicBool>) -> Self {
        self.paused = paused;
        self
    }

    pub fn working_locks(&self) -> Arc<WorkingFileLocks> {
        Arc::clone(&self.working_locks)
    }

    pub fn notify(&self) {
        self.wake.notify_one();
    }

    /// Arms a one-shot crash failpoint (fires once and clears itself).
    pub fn set_failpoint(&self, fp: Option<CrashFailpoint>) {
        *self.failpoint.lock().unwrap() = fp;
    }

    fn check_failpoint(&self, point: CrashFailpoint) -> Result<()> {
        let mut guard = self.failpoint.lock().unwrap();
        if *guard == Some(point) {
            *guard = None;
            return Err(CoreError::Io(std::io::Error::other(format!(
                "injected crash failpoint: {point:?}"
            ))));
        }
        Ok(())
    }

    /// Removes orphaned `gen-*` / `rev-*` staging files left behind by a prior crash.
    pub fn cleanup_orphaned_staging(&self) -> usize {
        let mut removed = 0usize;
        if let Ok(entries) = std::fs::read_dir(&self.staging_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if (name_str.starts_with("gen-") || name_str.starts_with("rev-"))
                    && std::fs::remove_file(entry.path()).is_ok()
                {
                    removed += 1;
                }
            }
        }
        removed
    }

    /// Startup crash recovery ONLY (must run before any FUSE writer handles are open):
    /// resets leftover `open_writers` counters from a prior daemon crash and snapshots every
    /// `fsync`ed dirty working file into an immutable generation.
    pub fn recover_crashed_dirty_files(&self) -> Result<usize> {
        {
            let mut db = self.db.lock().unwrap();
            db.recover_crashed_dirty_markers()?;
        }
        self.snapshot_ready_dirty_files_at(Utc::now(), true)
    }

    /// Snapshots ready dirty working files into immutable generations following the strict
    /// crash-safe commit order (DESIGN.md Section 3):
    /// 1. Acquire per-item `WorkingFileLocks` lock and re-verify `open_writers == 0` (preventing
    ///    torn mid-write snapshots even under concurrent reopen or `sync --wait`!).
    /// 2. Reflink (`FICLONE` where supported) or copy working file into staging & `fsync` snapshot.
    /// 3. Atomic same-filesystem `rename` into `blobs/<shard>/<blob_id>` + `fsync` parent dir.
    /// 4. Commit blob + generation + upload op + clear matching dirty marker in one SQLite WAL tx.
    pub fn snapshot_ready_dirty_files(&self, ignore_settle: bool) -> Result<usize> {
        self.snapshot_ready_dirty_files_at(Utc::now(), ignore_settle)
    }

    pub fn snapshot_ready_dirty_files_at(
        &self,
        now: DateTime<Utc>,
        ignore_settle: bool,
    ) -> Result<usize> {
        let ready = {
            let db = self.db.lock().unwrap();
            db.list_ready_dirty_markers_at(now, self.settle_secs, ignore_settle)?
        };
        let cutoff = now - ChronoDuration::seconds(self.settle_secs.max(0));
        let max_wait_cutoff =
            now - ChronoDuration::seconds(self.settle_secs.max(DEFAULT_MAX_OPEN_FSYNC_WAIT_SECS));
        let mut count = 0usize;
        for marker in ready {
            // Hold the per-item working-file lock across re-verification + copy so a concurrent
            // reopen-for-write can NEVER produce a torn snapshot!
            let item_lock = self.working_locks.lock_for(marker.local_id);
            let _work_guard = item_lock.lock().unwrap();

            let (fresh, is_established) = {
                let db = self.db.lock().unwrap();
                let dm = db.get_dirty_marker(marker.local_id)?;
                let est = db
                    .get_item(marker.local_id)?
                    .is_some_and(|i| i.remote_file_id.is_some());
                (dm, est)
            };
            let Some(fresh) = fresh else {
                continue;
            };
            let mut exceeded_max_wait = false;
            if fresh.open_writers > 0 {
                // Only established files that were explicitly `fsync()`'d and not subsequently
                // dirtied may snapshot while held open (Invariant 9); temp files & un-fsynced
                // writes stay blocked until close.
                if !is_established || fresh.dirty_since_fsync {
                    continue;
                }
                if fresh
                    .snapshotted_fsynced_at
                    .is_some_and(|s| s >= fresh.fsynced_at)
                {
                    continue;
                }
                exceeded_max_wait = fresh
                    .first_dirty_at
                    .is_some_and(|first| first <= max_wait_cutoff);
                if !ignore_settle && fresh.fsynced_at > cutoff && !exceeded_max_wait {
                    continue;
                }
            } else {
                let Some(closed_at) = fresh.closed_at else {
                    continue;
                };
                if !ignore_settle && closed_at > cutoff {
                    continue;
                }
            }

            let src_path = Path::new(&fresh.working_path);
            if !src_path.exists() {
                warn!(
                    local_id = fresh.local_id.0,
                    path = %src_path.display(),
                    "dirty working file missing on disk; skipping snapshot"
                );
                continue;
            }

            let (blob_id, rel_path, size, sha256) = self.snapshot_file_to_blob(src_path)?;
            let base_ver = ContentVersion {
                head_revision_id: fresh.base_head_revision.clone(),
                checksum: fresh.base_checksum.clone(),
            };

            let settle = if ignore_settle || exceeded_max_wait {
                0
            } else {
                self.settle_secs
            };
            let mut db = self.db.lock().unwrap();
            db.commit_generation_and_queue_upload_at(
                fresh.local_id,
                &blob_id,
                &rel_path,
                size,
                &sha256,
                &base_ver,
                settle,
                fresh.fsynced_at,
                now,
            )?;
            count += 1;
        }
        Ok(count)
    }

    fn snapshot_file_to_blob(&self, src_path: &Path) -> Result<(String, String, u64, String)> {
        let stage_path = self.staging_dir.join(format!("gen-{}", Uuid::new_v4()));
        let mut src = File::open(src_path)?;
        let mut dst = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&stage_path)?;

        let (total, sha256) = if try_ficlone(&src, &dst) {
            // Reflink succeeded on Btrfs/XFS; compute SHA-256 sequentially from the cloned file.
            hash_file_streaming(&mut dst)?
        } else {
            copy_and_hash_streaming(&mut src, &mut dst)?
        };
        self.check_failpoint(CrashFailpoint::AfterStageWrite)?;

        // Step 1: fsync snapshot.
        dst.sync_all()?;
        drop(dst);
        self.check_failpoint(CrashFailpoint::AfterStageFsync)?;

        let blob_id = Uuid::new_v4().to_string();
        let shard = &sha256[..2];
        let rel_path = format!("{shard}/{blob_id}");
        let target_dir = self.blobs_dir.join(shard);
        std::fs::create_dir_all(&target_dir)?;
        let final_path = target_dir.join(&blob_id);

        // Step 2: atomic rename into immutable blob store.
        std::fs::rename(&stage_path, &final_path)?;
        self.check_failpoint(CrashFailpoint::AfterBlobRename)?;

        // Step 3: fsync blob shard directory before SQLite commit.
        fsync_dir(&target_dir)?;
        self.check_failpoint(CrashFailpoint::AfterDirFsync)?;

        Ok((blob_id, rel_path, total, sha256))
    }

    /// Runs one full upload pass: snapshots ready dirty files, then executes all ready operations.
    /// Pass `ignore_settle = true` for `oxdrive sync --wait` to flush closed files immediately
    /// (still skipping any files currently open for write!).
    pub async fn drain_once(&self, ignore_settle: bool) -> Result<UploadPassStats> {
        self.drain_once_at(Utc::now(), ignore_settle).await
    }

    pub async fn drain_once_at(
        &self,
        now: DateTime<Utc>,
        ignore_settle: bool,
    ) -> Result<UploadPassStats> {
        let mut stats = UploadPassStats {
            snapshotted: self.snapshot_ready_dirty_files_at(now, ignore_settle)?,
            ..Default::default()
        };

        let ops = {
            let db = self.db.lock().unwrap();
            db.list_pending_operations_at(now, ignore_settle)?
        };

        // Partition ops so `create_folder` runs first (parent dependencies), and then execute
        // independent per-item ops concurrently in bounded waves (`self.max_concurrency`) while
        // strictly preserving per-item FIFO order!
        let mut folder_ops = Vec::new();
        let mut other_ops = Vec::new();
        for op in ops {
            if op.op_type == "create_folder" {
                folder_ops.push(op);
            } else {
                other_ops.push(op);
            }
        }

        for op in folder_ops {
            self.apply_op_result(&op, self.execute_operation(&op).await, now, &mut stats)?;
        }

        // Build waves where each wave contains at most one op per `local_id`.
        let mut waves: Vec<Vec<OperationRow>> = Vec::new();
        let mut remaining = other_ops;
        while !remaining.is_empty() {
            let mut seen_items = HashSet::new();
            let mut wave = Vec::new();
            let mut next_remaining = Vec::new();
            for op in remaining {
                if seen_items.insert(op.local_id) {
                    wave.push(op);
                } else {
                    next_remaining.push(op);
                }
            }
            waves.push(wave);
            remaining = next_remaining;
        }

        for wave in waves {
            let concurrency = self.max_concurrency.max(1);
            let results: Vec<(OperationRow, Result<OpOutcome>)> = stream::iter(wave)
                .map(|op| async move {
                    let res = self.execute_operation(&op).await;
                    (op, res)
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;
            for (op, res) in results {
                self.apply_op_result(&op, res, now, &mut stats)?;
            }
        }
        Ok(stats)
    }

    fn apply_op_result(
        &self,
        op: &OperationRow,
        res: Result<OpOutcome>,
        now: DateTime<Utc>,
        stats: &mut UploadPassStats,
    ) -> Result<()> {
        match res {
            Ok(OpOutcome::Completed) => {
                stats.uploaded += 1;
            }
            Ok(OpOutcome::ConflictRecorded) => {
                stats.conflicts += 1;
            }
            Ok(OpOutcome::Deferred) => {
                stats.deferred += 1;
            }
            Err(e) => {
                warn!(
                    op_id = %op.op_id,
                    op_type = %op.op_type,
                    error = %e,
                    "outbound operation failed; scheduling retry"
                );
                self.record_retry_at(op, &e.to_string(), now)?;
                stats.failed += 1;
            }
        }
        Ok(())
    }

    /// Drains until the outbound queue and closed dirty markers are empty or no further progress
    /// can be made (used by `oxdrive sync --wait` and simulator convergence checks).
    pub async fn drain_until_idle(&self, max_rounds: usize) -> Result<UploadPassStats> {
        self.drain_until_idle_at(Utc::now(), max_rounds).await
    }

    pub async fn drain_until_idle_at(
        &self,
        now: DateTime<Utc>,
        max_rounds: usize,
    ) -> Result<UploadPassStats> {
        let mut total = UploadPassStats::default();
        for _ in 0..max_rounds {
            let pass = self.drain_once_at(now, true).await?;
            total.snapshotted += pass.snapshotted;
            total.uploaded += pass.uploaded;
            total.conflicts += pass.conflicts;
            total.deferred += pass.deferred;
            total.failed += pass.failed;

            let remaining = {
                let db = self.db.lock().unwrap();
                let st = db.stats()?;
                st.dirty_files + st.pending_operations
            };
            if remaining == 0 {
                break;
            }
            if pass.snapshotted == 0 && pass.uploaded == 0 && pass.conflicts == 0 {
                break;
            }
        }
        Ok(total)
    }

    /// Spawns the long-running background uploader loop for `oxdrive-daemon`.
    pub fn spawn_loop(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let cleaned = self.cleanup_orphaned_staging();
            if cleaned > 0 {
                info!(cleaned, "cleaned orphaned generation staging files");
            }
            // Startup crash recovery ONLY: snapshot any dirty markers left behind by a prior crash!
            match self.recover_crashed_dirty_files() {
                Ok(recovered) if recovered > 0 => {
                    info!(
                        recovered,
                        "recovered locally fsynced dirty files on startup"
                    );
                }
                Ok(_) => {}
                Err(e) => warn!(error = %e, "startup dirty-file recovery error"),
            }

            let tick = Duration::from_secs(DEFAULT_SETTLE_SECS.max(1) as u64);
            loop {
                if self.paused.load(Ordering::Acquire) {
                    self.wake.notified().await;
                    continue;
                }
                match self.drain_once(false).await {
                    Ok(st) if st.uploaded > 0 || st.conflicts > 0 || st.snapshotted > 0 => {
                        debug!(
                            snapshotted = st.snapshotted,
                            uploaded = st.uploaded,
                            conflicts = st.conflicts,
                            deferred = st.deferred,
                            failed = st.failed,
                            "upload pass complete"
                        );
                    }
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "upload pass error"),
                }

                tokio::select! {
                    _ = self.wake.notified() => {}
                    _ = tokio::time::sleep(tick) => {}
                }
            }
        })
    }

    async fn execute_operation(&self, op: &OperationRow) -> Result<OpOutcome> {
        match op.op_type.as_str() {
            "create_folder" => self.exec_create_folder(op).await,
            "create_file" => self.exec_create_file(op).await,
            "upload_content" => self.exec_upload_content(op).await,
            "rename" => self.exec_rename(op).await,
            "trash" => self.exec_trash(op).await,
            other => {
                warn!(op_id = %op.op_id, op_type = other, "dropping unknown op_type");
                self.delete_op(&op.op_id)?;
                Ok(OpOutcome::Completed)
            }
        }
    }

    async fn ensure_pregenerated_id(&self, op: &OperationRow) -> Result<(String, bool)> {
        if let Some(id) = &op.pregenerated_remote_id {
            return Ok((id.clone(), true));
        }
        let generated = self.drive.generate_ids(1).await?;
        let id = generated
            .ids
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::DriveApi {
                status: 200,
                message: "files.generateIds returned empty list".into(),
            })?;
        self.db.lock().unwrap().conn_mut().execute(
            "UPDATE operations SET pregenerated_remote_id = ?2, updated_at = ?3 WHERE op_id = ?1",
            params![op.op_id, id, Utc::now().to_rfc3339()],
        )?;
        self.check_failpoint(CrashFailpoint::AfterPregenId)?;
        Ok((id, false))
    }

    /// Resolves a local parent ID to its remote ID. Returns `ParentState::PendingLocal` if the
    /// parent folder itself has not yet been created remotely (so child ops wait cleanly).
    fn resolve_parent_remote_id(
        &self,
        parent_local_id: Option<LocalItemId>,
    ) -> Result<ParentState> {
        let Some(pid) = parent_local_id else {
            return Ok(ParentState::None);
        };
        let db = self.db.lock().unwrap();
        let Some(parent) = db.get_item(pid)? else {
            return Ok(ParentState::None);
        };
        match parent.remote_file_id {
            Some(rid) => Ok(ParentState::Ready(rid)),
            None => Ok(ParentState::PendingLocal),
        }
    }

    async fn exec_create_folder(&self, op: &OperationRow) -> Result<OpOutcome> {
        let item = {
            let db = self.db.lock().unwrap();
            db.get_item(op.local_id)?
        };
        let Some(item) = item else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let parent_remote = match self.resolve_parent_remote_id(op.target_parent_id)? {
            ParentState::PendingLocal => return Ok(OpOutcome::Deferred),
            ParentState::Ready(rid) => Some(rid),
            ParentState::None => None,
        };

        let (pregen_id, already_had_id) = self.ensure_pregenerated_id(op).await?;
        if already_had_id {
            // Reconcile potential lost response from a prior create_folder attempt!
            match self.drive.get_file(&pregen_id).await {
                Ok(existing) => {
                    self.finalize_created_item(op, &existing, None, None)?;
                    return Ok(OpOutcome::Completed);
                }
                Err(CoreError::NotFound(_)) => {}
                Err(CoreError::DriveApi { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }

        let name = op.target_name.clone().unwrap_or(item.raw_name);
        let created = self
            .drive
            .create_folder(&CreateFileMetadata {
                id: Some(pregen_id),
                name,
                mime_type: Some("application/vnd.google-apps.folder".into()),
                parents: parent_remote.into_iter().collect(),
                modified_time: item.modified_time,
            })
            .await?;

        self.check_failpoint(CrashFailpoint::AfterUploadCommitBeforeDbAck)?;
        self.finalize_created_item(op, &created, None, None)?;
        Ok(OpOutcome::Completed)
    }

    async fn exec_create_file(&self, op: &OperationRow) -> Result<OpOutcome> {
        let (item, gen_info) = {
            let db = self.db.lock().unwrap();
            let item = db.get_item(op.local_id)?;
            let gen_info = if let Some(gen_num) = op.generation {
                load_generation_meta(&db, op.local_id, gen_num)?
            } else {
                None
            };
            (item, gen_info)
        };
        let Some(item) = item else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let parent_remote = match self.resolve_parent_remote_id(op.target_parent_id)? {
            ParentState::PendingLocal => return Ok(OpOutcome::Deferred),
            ParentState::Ready(rid) => Some(rid),
            ParentState::None => None,
        };

        let (pregen_id, already_had_id) = self.ensure_pregenerated_id(op).await?;
        let gen_sha = gen_info.as_ref().map(|g| g.sha256.clone());
        let blob_id = gen_info.as_ref().map(|g| g.blob_id.clone());

        if already_had_id {
            // Reconcile potential lost response from a prior create_file_resumable attempt!
            match self.drive.get_file(&pregen_id).await {
                Ok(existing) => {
                    let remote_matches = match (&existing.file.sha256_checksum, &gen_sha) {
                        (Some(r), Some(g)) => r.eq_ignore_ascii_case(g),
                        (Some(r), None) => {
                            let empty_sha = hex::encode(Sha256::digest(b""));
                            r.eq_ignore_ascii_case(&empty_sha)
                        }
                        _ => true,
                    };
                    if remote_matches {
                        self.finalize_created_item(op, &existing, blob_id.as_deref(), None)?;
                    } else {
                        // File was created with older bytes, and a newer local generation exists:
                        // bind `remote_file_id` and transition to `upload_content`!
                        self.finalize_created_item(op, &existing, None, op.generation)?;
                    }
                    return Ok(OpOutcome::Completed);
                }
                Err(CoreError::NotFound(_)) => {}
                Err(CoreError::DriveApi { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }

        let name = op.target_name.clone().unwrap_or(item.raw_name);
        let payload = match &gen_info {
            Some(g) => UploadPayload::File(self.blobs_dir.join(&g.rel_path)),
            None => UploadPayload::Bytes(Vec::new()),
        };

        let total_size = gen_info.as_ref().map(|g| g.size).unwrap_or(0);
        self.emit_progress(op.local_id, 0, Some(total_size.max(1)));
        let created = self
            .drive
            .create_file_resumable(
                &CreateFileMetadata {
                    id: Some(pregen_id),
                    name,
                    mime_type: Some(item.mime_type),
                    parents: parent_remote.into_iter().collect(),
                    modified_time: item.modified_time,
                },
                "application/octet-stream",
                payload,
            )
            .await?;
        self.emit_progress(op.local_id, total_size.max(1), Some(total_size.max(1)));

        self.check_failpoint(CrashFailpoint::AfterUploadCommitBeforeDbAck)?;
        self.finalize_created_item(op, &created, blob_id.as_deref(), None)?;
        Ok(OpOutcome::Completed)
    }

    /// Executes an immutable-generation content update using the empirically verified
    /// No-CAS conflict protocol (DESIGN.md Section 5.4):
    /// 1. Pre-upload `files.get`: compare `head_revision_id` + checksum (NEVER `version`).
    ///    - Lost-response reconciliation: if remote already equals our generation's SHA-256 on a
    ///      retry, check `revisions.list` for interleaved revisions and ack cleanly.
    ///    - If remote diverged (or was trashed remotely) -> upload conflict copy instead of
    ///      overwriting!
    /// 2. Stream-upload immutable generation `G` via `UploadPayload::File`.
    /// 3. Post-upload `revisions.list`: if an interleaved revision sits between base and ours,
    ///    stream-download that revision to disk and publish it as a conflict copy so the
    ///    concurrent remote edit is never silently lost!
    async fn exec_upload_content(&self, op: &OperationRow) -> Result<OpOutcome> {
        let Some(gen_num) = op.generation else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let (item, gen_meta, item_path) = {
            let db = self.db.lock().unwrap();
            let item = db.get_item(op.local_id)?;
            let gen_meta = load_generation_meta(&db, op.local_id, gen_num)?;
            let path = db
                .item_virtual_path(op.local_id)
                .unwrap_or_else(|_| format!("/item-{}", op.local_id.0));
            (item, gen_meta, path)
        };
        let Some(item) = item else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let Some(remote_id) = item.remote_file_id.clone() else {
            // Still waiting for `create_file` to assign a remote_file_id.
            return Ok(OpOutcome::Deferred);
        };
        let Some(gen_meta) = gen_meta else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let blob_path = self.blobs_dir.join(&gen_meta.rel_path);

        // Mark this generation `'uploading'` so concurrent newer edits don't overwrite its state.
        self.db.lock().unwrap().conn_mut().execute(
            "UPDATE generations SET state = 'uploading' WHERE local_id = ?1 AND gen_num = ?2",
            params![op.local_id.0, gen_num],
        )?;

        // Step (a): Pre-upload `files.get` (handling 403/404 revocation-during-edit!).
        let remote_now = match self.drive.get_file(&remote_id).await {
            Ok(f) => f,
            Err(CoreError::DriveApi {
                status: 403 | 404,
                message,
            }) => {
                return self
                    .rescue_revoked_upload(
                        op,
                        &item,
                        &item_path,
                        gen_num,
                        &gen_meta,
                        &blob_path,
                        &format!("remote access revoked before upload: {message}"),
                    )
                    .await;
            }
            Err(CoreError::NotFound(msg)) => {
                return self
                    .rescue_revoked_upload(
                        op,
                        &item,
                        &item_path,
                        gen_num,
                        &gen_meta,
                        &blob_path,
                        &format!("remote file removed before upload: {msg}"),
                    )
                    .await;
            }
            Err(e) => return Err(e),
        };
        let remote_ver = ContentVersion {
            head_revision_id: remote_now.file.head_revision_id.clone(),
            checksum: remote_now
                .file
                .sha256_checksum
                .clone()
                .or_else(|| remote_now.file.md5_checksum.clone()),
        };

        if remote_now
            .file
            .capabilities
            .as_ref()
            .is_some_and(|c| !c.can_edit)
        {
            return self
                .rescue_revoked_upload(
                    op,
                    &item,
                    &item_path,
                    gen_num,
                    &gen_meta,
                    &blob_path,
                    "write permission (canEdit) was revoked remotely before upload",
                )
                .await;
        }

        if remote_now.file.trashed {
            // Remote was trashed while we had a local fsynced save -> NEVER drop bytes (Invariant 1)!
            return self
                .upload_local_conflict_copy(
                    op,
                    &item,
                    &item_path,
                    gen_num,
                    &gen_meta,
                    &blob_path,
                    &remote_now,
                    "remote file was trashed while local changes were pending",
                )
                .await;
        }

        if content_version_diverged(&gen_meta.base_ver, &remote_ver) {
            // Lost-response check: did OUR previous upload attempt already commit this exact SHA-256?
            let matches_our_upload = op.attempts > 0
                && remote_now
                    .file
                    .sha256_checksum
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case(&gen_meta.sha256));
            if matches_our_upload {
                let had_interleaved = self
                    .recover_interleaved_revisions(
                        op.local_id,
                        &item,
                        &item_path,
                        &remote_id,
                        gen_meta.base_ver.head_revision_id.as_deref(),
                        remote_now.file.head_revision_id.as_deref(),
                    )
                    .await?;
                self.ack_uploaded_generation(
                    op,
                    gen_num,
                    &gen_meta.base_ver,
                    &gen_meta.blob_id,
                    &remote_now,
                )?;
                return Ok(if had_interleaved {
                    OpOutcome::ConflictRecorded
                } else {
                    OpOutcome::Completed
                });
            }

            // Genuine remote divergence: NEVER upload over remote revision we didn't base on!
            return self
                .upload_local_conflict_copy(
                    op,
                    &item,
                    &item_path,
                    gen_num,
                    &gen_meta,
                    &blob_path,
                    &remote_now,
                    &format!(
                        "remote head revision changed ({:?} -> {:?}) before upload",
                        gen_meta.base_ver.head_revision_id, remote_now.file.head_revision_id
                    ),
                )
                .await;
        }

        // Step (b): Resume an existing resumable session URI from its last confirmed byte offset
        // if present, or initiate a fresh resumable upload preserving `modified_time`.
        let mut resume_session: Option<(String, u64)> = None;
        let mut already_committed: Option<FileWithEtag> = None;

        if let Some(existing_uri) = op.resumable_session_uri.as_deref() {
            match self
                .drive
                .query_resumable_upload_status(existing_uri, gen_meta.size)
                .await
            {
                Ok(ResumableStatus::Completed(file)) => {
                    already_committed = Some(*file);
                }
                Ok(ResumableStatus::Incomplete { next_offset }) => {
                    resume_session = Some((existing_uri.to_string(), next_offset));
                }
                Ok(ResumableStatus::Expired) => {
                    self.db.lock().unwrap().conn_mut().execute(
                        "UPDATE operations SET resumable_session_uri = NULL WHERE op_id = ?1",
                        params![op.op_id],
                    )?;
                }
                Err(e) => {
                    debug!(error = %e, "resumable status query failed; starting fresh session");
                }
            }
        }

        let committed = if let Some(done) = already_committed {
            done
        } else {
            let (session_uri, start_offset) = match resume_session {
                Some(pair) => pair,
                None => {
                    let uri = match self
                        .drive
                        .initiate_update_resumable(
                            &remote_id,
                            &UpdateFileMetadata {
                                modified_time: item.modified_time,
                                ..Default::default()
                            },
                            "application/octet-stream",
                            gen_meta.size,
                            None,
                        )
                        .await
                    {
                        Ok(Ok(uri)) => uri,
                        Ok(Err(CoreError::Conflict { reason, .. })) => {
                            return self
                                .upload_local_conflict_copy(
                                    op,
                                    &item,
                                    &item_path,
                                    gen_num,
                                    &gen_meta,
                                    &blob_path,
                                    &remote_now,
                                    &reason,
                                )
                                .await;
                        }
                        Err(CoreError::DriveApi {
                            status: 403 | 404,
                            message,
                        }) => {
                            return self
                                .rescue_revoked_upload(
                                    op,
                                    &item,
                                    &item_path,
                                    gen_num,
                                    &gen_meta,
                                    &blob_path,
                                    &format!(
                                        "remote access revoked during upload initiation: {message}"
                                    ),
                                )
                                .await;
                        }
                        Ok(Err(e)) | Err(e) => return Err(e),
                    };
                    self.db.lock().unwrap().conn_mut().execute(
                        "UPDATE operations SET resumable_session_uri = ?2, updated_at = ?3 WHERE op_id = ?1",
                        params![op.op_id, uri, Utc::now().to_rfc3339()],
                    )?;
                    (uri, 0u64)
                }
            };

            self.emit_progress(op.local_id, start_offset, Some(gen_meta.size.max(1)));
            match self
                .drive
                .commit_resumable_upload_from_offset(
                    &session_uri,
                    "application/octet-stream",
                    UploadPayload::File(blob_path.clone()),
                    start_offset,
                    gen_meta.size,
                    None,
                )
                .await
            {
                Ok(UploadOutcome::Committed(f)) => {
                    self.emit_progress(
                        op.local_id,
                        gen_meta.size.max(1),
                        Some(gen_meta.size.max(1)),
                    );
                    *f
                }
                Ok(UploadOutcome::PreconditionFailed { body, .. }) => {
                    let latest = self.drive.get_file(&remote_id).await?;
                    return self
                        .upload_local_conflict_copy(
                            op,
                            &item,
                            &item_path,
                            gen_num,
                            &gen_meta,
                            &blob_path,
                            &latest,
                            &format!("upload precondition failed (412): {body}"),
                        )
                        .await;
                }
                Err(CoreError::DriveApi {
                    status: 403 | 404,
                    message,
                }) => {
                    return self
                        .rescue_revoked_upload(
                            op,
                            &item,
                            &item_path,
                            gen_num,
                            &gen_meta,
                            &blob_path,
                            &format!("remote access revoked during upload commit: {message}"),
                        )
                        .await;
                }
                Err(e) => return Err(e),
            }
        };

        self.check_failpoint(CrashFailpoint::AfterUploadCommitBeforeDbAck)?;

        // Step (c): Post-upload `revisions.list` check for interleaved concurrent remote writes!
        let had_interleaved = self
            .recover_interleaved_revisions(
                op.local_id,
                &item,
                &item_path,
                &remote_id,
                gen_meta.base_ver.head_revision_id.as_deref(),
                committed.file.head_revision_id.as_deref(),
            )
            .await?;

        // Step (d): Ack generation `G` (preserving any concurrent newer generation `G' > G`!).
        self.ack_uploaded_generation(
            op,
            gen_num,
            &gen_meta.base_ver,
            &gen_meta.blob_id,
            &committed,
        )?;

        Ok(if had_interleaved {
            OpOutcome::ConflictRecorded
        } else {
            OpOutcome::Completed
        })
    }

    async fn ensure_conflict_pregenerated_id(&self, op: &OperationRow) -> Result<(String, bool)> {
        if let Some(id) = &op.conflict_pregenerated_id {
            return Ok((id.clone(), true));
        }
        let generated = self.drive.generate_ids(1).await?;
        let id = generated
            .ids
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::DriveApi {
                status: 200,
                message: "files.generateIds returned empty list".into(),
            })?;
        self.db.lock().unwrap().conn_mut().execute(
            "UPDATE operations SET conflict_pregenerated_id = ?2, updated_at = ?3 WHERE op_id = ?1",
            params![op.op_id, id, Utc::now().to_rfc3339()],
        )?;
        Ok((id, false))
    }

    async fn create_conflict_copy_idempotent(
        &self,
        op: &OperationRow,
        copy_name: String,
        mime_type: String,
        parents: Vec<String>,
        modified_time: Option<DateTime<Utc>>,
        blob_path: &Path,
    ) -> Result<FileWithEtag> {
        let (conflict_id, already_had_id) = self.ensure_conflict_pregenerated_id(op).await?;
        if already_had_id {
            match self.drive.get_file(&conflict_id).await {
                Ok(existing) => return Ok(existing),
                Err(CoreError::NotFound(_)) => {}
                Err(CoreError::DriveApi { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }
        self.drive
            .create_file_resumable(
                &CreateFileMetadata {
                    id: Some(conflict_id),
                    name: copy_name,
                    mime_type: Some(mime_type),
                    parents,
                    modified_time,
                },
                "application/octet-stream",
                UploadPayload::File(blob_path.to_path_buf()),
            )
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_local_conflict_copy(
        &self,
        op: &OperationRow,
        item: &crate::model::ItemRecord,
        item_path: &str,
        gen_num: i64,
        gen_meta: &GenerationMeta,
        blob_path: &Path,
        remote_now: &FileWithEtag,
        reason: &str,
    ) -> Result<OpOutcome> {
        let copy_name = conflict_copy_name(&item.raw_name, "conflict");
        let parents: Vec<String> = remote_now
            .file
            .parents
            .first()
            .cloned()
            .or_else(|| item.parent_remote_id.clone())
            .into_iter()
            .collect();

        let copy = self
            .create_conflict_copy_idempotent(
                op,
                copy_name,
                item.mime_type.clone(),
                parents,
                item.modified_time,
                blob_path,
            )
            .await?;

        self.check_failpoint(CrashFailpoint::AfterConflictCopyUploadBeforeRecord)?;

        {
            let mut db = self.db.lock().unwrap();
            let now = Utc::now().to_rfc3339();
            let tx = db
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE generations SET state = 'conflict' WHERE local_id = ?1 AND gen_num = ?2",
                params![op.local_id.0, gen_num],
            )?;
            // Advance local item metadata to remote head (remote wins on original item,
            // our bytes are safely preserved in the conflict copy!).
            tx.execute(
                "UPDATE items SET
                    head_revision_id = ?2,
                    sha256_checksum = ?3,
                    md5_checksum = ?4,
                    remote_version = ?5,
                    size = ?6,
                    trashed = ?7,
                    updated_at = ?8
                 WHERE local_id = ?1",
                params![
                    op.local_id.0,
                    remote_now.file.head_revision_id,
                    remote_now.file.sha256_checksum,
                    remote_now.file.md5_checksum,
                    remote_now.file.parsed_version(),
                    remote_now.file.parsed_size().map(|s| s as i64),
                    i32::from(remote_now.file.trashed),
                    now
                ],
            )?;
            // Only delete op if no newer generation superseded `gen_num` while we ran.
            let latest_gen: Option<i64> = tx
                .query_row(
                    "SELECT generation FROM operations WHERE op_id = ?1",
                    params![op.op_id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if latest_gen == Some(gen_num) {
                tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
            }
            tx.commit()?;
            db.record_conflict(
                op.local_id,
                item_path,
                Some(&copy.file.id),
                Some(&gen_meta.blob_id),
                reason,
            )?;
        }
        Ok(OpOutcome::ConflictRecorded)
    }

    /// Rescues a pending local edit whose remote file was revoked (`403`), removed (`404`),
    /// or downgraded to read-only (`canEdit = false`) mid-edit by uploading a conflict copy
    /// directly into the user's own `My Drive` root so zero fsynced bytes are lost (Invariant 1).
    #[allow(clippy::too_many_arguments)]
    async fn rescue_revoked_upload(
        &self,
        op: &OperationRow,
        item: &crate::model::ItemRecord,
        item_path: &str,
        gen_num: i64,
        gen_meta: &GenerationMeta,
        blob_path: &Path,
        reason: &str,
    ) -> Result<OpOutcome> {
        let my_drive_root_remote = {
            let db = self.db.lock().unwrap();
            db.get_account(&item.account_id)?
                .and_then(|a| a.root_remote_id)
        };
        let copy_name = conflict_copy_name(&item.raw_name, "revoked conflict");
        let copy = self
            .create_conflict_copy_idempotent(
                op,
                copy_name,
                item.mime_type.clone(),
                my_drive_root_remote.into_iter().collect(),
                item.modified_time,
                blob_path,
            )
            .await?;

        {
            let mut db = self.db.lock().unwrap();
            let tx = db
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE generations SET state = 'conflict' WHERE local_id = ?1 AND gen_num = ?2",
                params![op.local_id.0, gen_num],
            )?;
            tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
            tx.commit()?;
            db.record_conflict(
                op.local_id,
                item_path,
                Some(&copy.file.id),
                Some(&gen_meta.blob_id),
                reason,
            )?;
        }
        Ok(OpOutcome::ConflictRecorded)
    }

    /// Inspects `revisions.list` after an upload commit; for any revision strictly between
    /// `base_rev` and `committed_rev`, streams it to disk and uploads it as a conflict copy
    /// so no concurrent remote write is ever silently destroyed (Invariant 2).
    async fn recover_interleaved_revisions(
        &self,
        local_id: LocalItemId,
        item: &crate::model::ItemRecord,
        item_path: &str,
        remote_id: &str,
        base_rev: Option<&str>,
        committed_rev: Option<&str>,
    ) -> Result<bool> {
        let (Some(base_r), Some(our_r)) = (base_rev, committed_rev) else {
            return Ok(false);
        };
        if base_r == our_r {
            return Ok(false);
        }
        let rev_list = self.drive.list_revisions(remote_id).await?;
        let base_idx = rev_list.revisions.iter().position(|r| r.id == base_r);
        let Some(oi) = rev_list.revisions.iter().position(|r| r.id == our_r) else {
            return Ok(false);
        };
        // If `base_r` is present, recover every revision strictly between `base_r` and `our_r`.
        // If `base_r` was pruned by Drive (not in list!) AND there is a prior revision before
        // `our_r`, conservatively recover `revisions[oi - 1]` so a concurrent write can never
        // slip through silently!
        let to_recover: &[crate::drive::DriveRevision] = match base_idx {
            Some(bi) if oi > bi + 1 => &rev_list.revisions[(bi + 1)..oi],
            Some(_) => return Ok(false),
            None if oi > 0 => &rev_list.revisions[(oi - 1)..oi],
            None => return Ok(false),
        };

        let mut recovered_any = false;
        for inter_rev in to_recover {
            let (blob_id, blob_path) = self
                .download_revision_to_blob(remote_id, &inter_rev.id)
                .await?;
            let copy_name = conflict_copy_name(&item.raw_name, "remote conflict");
            let parents: Vec<String> = item.parent_remote_id.clone().into_iter().collect();

            let copy = self
                .drive
                .create_file_resumable(
                    &CreateFileMetadata {
                        id: None,
                        name: copy_name,
                        mime_type: Some(item.mime_type.clone()),
                        parents,
                        modified_time: None,
                    },
                    "application/octet-stream",
                    UploadPayload::File(blob_path),
                )
                .await?;

            let mut db = self.db.lock().unwrap();
            db.record_conflict(
                local_id,
                item_path,
                Some(&copy.file.id),
                Some(&blob_id),
                &format!(
                    "interleaved remote revision {} detected between base {} and upload {}",
                    inter_rev.id, base_r, our_r
                ),
            )?;
            recovered_any = true;
        }
        Ok(recovered_any)
    }

    async fn download_revision_to_blob(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> Result<(String, PathBuf)> {
        let mut rx = self
            .drive
            .download_revision_stream(file_id, revision_id)
            .await?;
        let stage_path = self.staging_dir.join(format!("rev-{}", Uuid::new_v4()));
        let mut dst = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&stage_path)?;
        let mut hasher = Sha256::new();
        while let Some(chunk_res) = rx.recv().await {
            let chunk = chunk_res?;
            dst.write_all(&chunk)?;
            hasher.update(&chunk);
        }
        dst.sync_all()?;
        drop(dst);

        let sha256 = hex::encode(hasher.finalize());
        let blob_id = Uuid::new_v4().to_string();
        let shard = &sha256[..2];
        let target_dir = self.blobs_dir.join(shard);
        std::fs::create_dir_all(&target_dir)?;
        let final_path = target_dir.join(&blob_id);
        std::fs::rename(&stage_path, &final_path)?;
        fsync_dir(&target_dir)?;
        Ok((blob_id, final_path))
    }

    async fn exec_rename(&self, op: &OperationRow) -> Result<OpOutcome> {
        let item = {
            let db = self.db.lock().unwrap();
            db.get_item(op.local_id)?
        };
        let Some(item) = item else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let Some(remote_id) = item.remote_file_id.clone() else {
            return Ok(OpOutcome::Deferred);
        };

        let target_parent_remote = match self.resolve_parent_remote_id(op.target_parent_id)? {
            ParentState::PendingLocal => return Ok(OpOutcome::Deferred),
            ParentState::Ready(rid) => Some(rid),
            ParentState::None => None,
        };
        let origin_parent_remote = match self.resolve_parent_remote_id(op.origin_parent_id)? {
            ParentState::Ready(rid) => Some(rid),
            _ => None,
        };

        let (add_parents, remove_parents) = if target_parent_remote != origin_parent_remote {
            (
                target_parent_remote.as_deref(),
                origin_parent_remote.as_deref(),
            )
        } else {
            (None, None)
        };

        let new_name = op.target_name.clone().unwrap_or(item.raw_name.clone());
        let updated = match self
            .drive
            .update_metadata(
                &remote_id,
                &UpdateFileMetadata {
                    name: Some(new_name),
                    ..Default::default()
                },
                add_parents,
                remove_parents,
            )
            .await
        {
            Ok(f) => f,
            Err(CoreError::DriveApi {
                status: 403,
                message,
            }) => {
                // Revert local namespace back to authoritative remote state so local view never
                // stays permanently diverged from Drive!
                let remote_truth = self.drive.get_file(&remote_id).await.ok();
                let mut db = self.db.lock().unwrap();
                let path = db
                    .item_virtual_path(op.local_id)
                    .unwrap_or_else(|_| format!("/{}", item.raw_name));
                db.conn_mut()
                    .execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
                if let Some(truth) = remote_truth {
                    let _ = db.upsert_remote_batch(&item.account_id, &[truth.file], None, true);
                    let _ = db.reconcile_dirents_for_items(&item.account_id, &[op.local_id]);
                }
                db.record_conflict(
                    op.local_id,
                    &path,
                    None,
                    None,
                    &format!("rename denied by Drive (403); reverted to remote state: {message}"),
                )?;
                return Ok(OpOutcome::ConflictRecorded);
            }
            Err(e) => return Err(e),
        };

        let now = Utc::now().to_rfc3339();
        let mut db = self.db.lock().unwrap();
        let tx = db
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE items SET
                raw_name = ?2,
                parent_remote_id = COALESCE(?3, parent_remote_id),
                remote_version = ?4,
                updated_at = ?5
             WHERE local_id = ?1",
            params![
                op.local_id.0,
                updated.file.name,
                updated.file.parents.first().cloned(),
                updated.file.parsed_version(),
                now
            ],
        )?;
        tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
        tx.commit()?;
        Ok(OpOutcome::Completed)
    }

    async fn exec_trash(&self, op: &OperationRow) -> Result<OpOutcome> {
        let item = {
            let db = self.db.lock().unwrap();
            db.get_item(op.local_id)?
        };
        let Some(item) = item else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };
        let Some(remote_id) = item.remote_file_id else {
            self.delete_op(&op.op_id)?;
            return Ok(OpOutcome::Completed);
        };

        match self.drive.trash_file(&remote_id).await {
            Ok(_) | Err(CoreError::NotFound(_)) | Err(CoreError::DriveApi { status: 404, .. }) => {}
            Err(CoreError::DriveApi {
                status: 403,
                message,
            }) => {
                // Revert local trashed state back to authoritative remote state!
                let remote_truth = self.drive.get_file(&remote_id).await.ok();
                let mut db = self.db.lock().unwrap();
                let path = db
                    .item_virtual_path(op.local_id)
                    .unwrap_or_else(|_| format!("/{}", item.raw_name));
                db.conn_mut()
                    .execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
                if let Some(truth) = remote_truth {
                    let _ = db.upsert_remote_batch(&item.account_id, &[truth.file], None, true);
                    let _ = db.reconcile_dirents_for_items(&item.account_id, &[op.local_id]);
                }
                db.record_conflict(
                    op.local_id,
                    &path,
                    None,
                    None,
                    &format!("trash denied by Drive (403); reverted to remote state: {message}"),
                )?;
                return Ok(OpOutcome::ConflictRecorded);
            }
            Err(e) => return Err(e),
        }

        let mut db = self.db.lock().unwrap();
        let tx = db
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE items SET trashed = 1, updated_at = ?2 WHERE local_id = ?1",
            params![op.local_id.0, Utc::now().to_rfc3339()],
        )?;
        tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
        tx.commit()?;
        Ok(OpOutcome::Completed)
    }

    fn finalize_created_item(
        &self,
        op: &OperationRow,
        created: &FileWithEtag,
        acked_blob_id: Option<&str>,
        pending_follow_up_gen: Option<i64>,
    ) -> Result<()> {
        let mut db = self.db.lock().unwrap();
        let blob_state = match db.effective_policy(op.local_id)? {
            PinPolicy::Pinned => "pinned",
            _ => "cached",
        };
        let now = Utc::now().to_rfc3339();
        let tx = db
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Defense-in-depth: remove any duplicate shadow row if a remote poll inserted one
        // for `created.file.id` before this op finalized.
        tx.execute(
            "DELETE FROM items
             WHERE remote_file_id = ?1
               AND local_id != ?2
               AND account_id = (SELECT account_id FROM items WHERE local_id = ?2)",
            params![created.file.id, op.local_id.0],
        )?;
        tx.execute(
            "UPDATE items SET
                remote_file_id = ?2,
                parent_remote_id = COALESCE(?3, parent_remote_id),
                head_revision_id = ?4,
                sha256_checksum = ?5,
                md5_checksum = ?6,
                remote_version = ?7,
                web_view_link = ?8,
                created_local_only = 0,
                updated_at = ?9
             WHERE local_id = ?1",
            params![
                op.local_id.0,
                created.file.id,
                created.file.parents.first().cloned(),
                created.file.head_revision_id,
                created.file.sha256_checksum,
                created.file.md5_checksum,
                created.file.parsed_version(),
                created.file.web_view_link,
                now
            ],
        )?;

        if let Some(follow_gen) = pending_follow_up_gen {
            // Item was created earlier (lost response) with older bytes; rebase `follow_gen`
            // onto the newly discovered remote revision and queue `upload_content`!
            tx.execute(
                "UPDATE generations
                 SET base_head_revision = ?3, base_checksum = ?4
                 WHERE local_id = ?1 AND gen_num = ?2",
                params![
                    op.local_id.0,
                    follow_gen,
                    created.file.head_revision_id,
                    created
                        .file
                        .sha256_checksum
                        .clone()
                        .or_else(|| created.file.md5_checksum.clone()),
                ],
            )?;
            tx.execute(
                "UPDATE operations
                 SET op_type = 'upload_content', generation = ?2, pregenerated_remote_id = NULL,
                     resumable_session_uri = NULL, attempts = 0, next_retry_at = NULL, updated_at = ?3
                 WHERE op_id = ?1",
                params![op.op_id, follow_gen, now],
            )?;
        } else {
            if let Some(gen_num) = op.generation {
                tx.execute(
                    "UPDATE generations SET state = 'acked' WHERE local_id = ?1 AND gen_num = ?2",
                    params![op.local_id.0, gen_num],
                )?;
                // Rebase any newer generation cut while create_file was in flight!
                tx.execute(
                    "UPDATE generations
                     SET base_head_revision = ?3, base_checksum = ?4
                     WHERE local_id = ?1 AND gen_num > ?2 AND state = 'local_dirty'",
                    params![
                        op.local_id.0,
                        gen_num,
                        created.file.head_revision_id,
                        created
                            .file
                            .sha256_checksum
                            .clone()
                            .or_else(|| created.file.md5_checksum.clone()),
                    ],
                )?;
            }
            if let Some(bid) = acked_blob_id {
                tx.execute(
                    "UPDATE blobs SET state = ?2, content_rev = ?3, content_checksum = ?4 WHERE blob_id = ?1",
                    params![
                        bid,
                        blob_state,
                        created.file.head_revision_id,
                        created
                            .file
                            .sha256_checksum
                            .clone()
                            .or_else(|| created.file.md5_checksum.clone()),
                    ],
                )?;
            }
            // If a newer generation was cut during `create_file`, turn this op into `upload_content`!
            let newer_gen: Option<i64> = tx
                .query_row(
                    "SELECT MAX(gen_num) FROM generations WHERE local_id = ?1 AND state = 'local_dirty'",
                    params![op.local_id.0],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if let Some(ng) = newer_gen
                && op.generation.is_none_or(|g| ng > g)
            {
                tx.execute(
                    "UPDATE operations
                     SET op_type = 'upload_content', generation = ?2, pregenerated_remote_id = NULL,
                         resumable_session_uri = NULL, attempts = 0, next_retry_at = NULL, updated_at = ?3
                     WHERE op_id = ?1",
                    params![op.op_id, ng, now],
                )?;
            } else {
                tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn ack_uploaded_generation(
        &self,
        op: &OperationRow,
        gen_num: i64,
        old_base: &ContentVersion,
        blob_id: &str,
        committed: &FileWithEtag,
    ) -> Result<()> {
        let mut db = self.db.lock().unwrap();
        let blob_state = match db.effective_policy(op.local_id)? {
            PinPolicy::Pinned => "pinned",
            _ => "cached",
        };
        let new_rev = committed.file.head_revision_id.clone();
        let new_chk = committed
            .file
            .sha256_checksum
            .clone()
            .or_else(|| committed.file.md5_checksum.clone());
        let now = Utc::now().to_rfc3339();

        let superseded_paths: Vec<String> = {
            let tx = db
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE items SET
                    head_revision_id = ?2,
                    sha256_checksum = ?3,
                    md5_checksum = ?4,
                    remote_version = ?5,
                    size = COALESCE(?6, size),
                    updated_at = ?7
                 WHERE local_id = ?1",
                params![
                    op.local_id.0,
                    new_rev,
                    committed.file.sha256_checksum,
                    committed.file.md5_checksum,
                    committed.file.parsed_version(),
                    committed.file.parsed_size().map(|s| s as i64),
                    now
                ],
            )?;
            tx.execute(
                "UPDATE generations SET state = 'acked' WHERE local_id = ?1 AND gen_num = ?2",
                params![op.local_id.0, gen_num],
            )?;

            // Rebase any newer local generation or dirty marker derived from `gen_num` onto
            // our newly acknowledged remote revision so it doesn't self-conflict!
            tx.execute(
                "UPDATE generations
                 SET base_head_revision = ?3, base_checksum = ?4
                 WHERE local_id = ?1 AND gen_num > ?2 AND state = 'local_dirty'
                   AND (base_head_revision IS ?5 OR base_head_revision IS NULL)",
                params![
                    op.local_id.0,
                    gen_num,
                    new_rev,
                    new_chk,
                    old_base.head_revision_id
                ],
            )?;
            tx.execute(
                "UPDATE dirty_markers
                 SET base_head_revision = ?2, base_checksum = ?3
                 WHERE local_id = ?1 AND (base_head_revision IS ?4 OR base_head_revision IS NULL)",
                params![op.local_id.0, new_rev, new_chk, old_base.head_revision_id],
            )?;

            // Promote this generation's blob to cached/pinned and collect superseded blobs.
            tx.execute(
                "UPDATE blobs SET state = ?2, content_rev = ?3, content_checksum = ?4 WHERE blob_id = ?1",
                params![blob_id, blob_state, new_rev, new_chk],
            )?;
            let mut old_blobs = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT blob_id, rel_path FROM blobs
                     WHERE local_id = ?1 AND blob_id != ?2 AND state IN ('cached', 'pinned')",
                )?;
                let rows = stmt.query_map(params![op.local_id.0, blob_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?;
                for r in rows {
                    old_blobs.push(r?);
                }
            }
            let mut removed_paths = Vec::new();
            for (old_bid, rel) in old_blobs {
                // Keep blobs still referenced by `conflicts` or `generations`!
                let refs: i64 = tx.query_row(
                    "SELECT (SELECT COUNT(*) FROM generations WHERE blob_id = ?1)
                          + (SELECT COUNT(*) FROM conflicts WHERE conflict_blob_id = ?1)",
                    params![old_bid],
                    |r| r.get(0),
                )?;
                if refs == 0 {
                    tx.execute("DELETE FROM blobs WHERE blob_id = ?1", params![old_bid])?;
                    removed_paths.push(rel);
                }
            }

            // Only delete the `upload_content` op if it STILL targets `gen_num`!
            let current_op_gen: Option<i64> = tx
                .query_row(
                    "SELECT generation FROM operations WHERE op_id = ?1",
                    params![op.op_id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if current_op_gen == Some(gen_num) {
                tx.execute("DELETE FROM operations WHERE op_id = ?1", params![op.op_id])?;
            } else {
                tx.execute(
                    "UPDATE operations SET attempts = 0, next_retry_at = NULL, resumable_session_uri = NULL, updated_at = ?2 WHERE op_id = ?1",
                    params![op.op_id, now],
                )?;
            }

            tx.commit()?;
            removed_paths
        };

        for rel in superseded_paths {
            let _ = std::fs::remove_file(self.blobs_dir.join(rel));
        }
        Ok(())
    }

    fn delete_op(&self, op_id: &str) -> Result<()> {
        self.db
            .lock()
            .unwrap()
            .conn_mut()
            .execute("DELETE FROM operations WHERE op_id = ?1", params![op_id])?;
        Ok(())
    }

    fn record_retry_at(&self, op: &OperationRow, err_msg: &str, now: DateTime<Utc>) -> Result<()> {
        let attempts = op.attempts + 1;
        let backoff_secs = (5i64 * (1i64 << attempts.min(6))).min(300);
        let next_retry = (now + ChronoDuration::seconds(backoff_secs)).to_rfc3339();
        self.db.lock().unwrap().conn_mut().execute(
            "UPDATE operations SET attempts = ?2, next_retry_at = ?3, last_error = ?4, updated_at = ?5 WHERE op_id = ?1",
            params![op.op_id, attempts, next_retry, err_msg, now.to_rfc3339()],
        )?;
        Ok(())
    }
}

enum ParentState {
    Ready(String),
    PendingLocal,
    None,
}

enum OpOutcome {
    Completed,
    ConflictRecorded,
    Deferred,
}

struct GenerationMeta {
    base_ver: ContentVersion,
    blob_id: String,
    rel_path: String,
    size: u64,
    sha256: String,
}

fn load_generation_meta(
    db: &ReplicaDb,
    local_id: LocalItemId,
    gen_num: i64,
) -> Result<Option<GenerationMeta>> {
    let row = db
        .conn()
        .query_row(
            "SELECT g.base_head_revision, g.base_checksum, g.blob_id, b.rel_path, b.size, b.sha256
             FROM generations g
             JOIN blobs b ON b.blob_id = g.blob_id
             WHERE g.local_id = ?1 AND g.gen_num = ?2",
            params![local_id.0, gen_num],
            |r| {
                let size: i64 = r.get(4)?;
                Ok(GenerationMeta {
                    base_ver: ContentVersion {
                        head_revision_id: r.get(0)?,
                        checksum: r.get(1)?,
                    },
                    blob_id: r.get(2)?,
                    rel_path: r.get(3)?,
                    size: size.max(0) as u64,
                    sha256: r.get(5)?,
                })
            },
        )
        .optional()?;
    Ok(row)
}

fn content_version_diverged(base: &ContentVersion, remote: &ContentVersion) -> bool {
    if let (Some(b_rev), Some(r_rev)) = (&base.head_revision_id, &remote.head_revision_id) {
        return b_rev != r_rev;
    }
    if let (Some(b_chk), Some(r_chk)) = (&base.checksum, &remote.checksum) {
        return !b_chk.eq_ignore_ascii_case(r_chk);
    }
    false
}

fn conflict_copy_name(raw_name: &str, label: &str) -> String {
    let stamp = Utc::now().format("%Y-%m-%d %H%M%S");
    if let Some((stem, ext)) = raw_name.rsplit_once('.')
        && !stem.is_empty()
    {
        return format!("{stem} ({label} {stamp}).{ext}");
    }
    format!("{raw_name} ({label} {stamp})")
}

/// Attempts a zero-copy CoW reflink (`FICLONE`) on Linux filesystems (Btrfs/XFS).
#[cfg(target_os = "linux")]
fn try_ficlone(src: &File, dst: &File) -> bool {
    use std::os::fd::AsRawFd;
    const FICLONE: libc::c_ulong = 0x4004_9409;
    // SAFETY: `FICLONE` takes a single `int` source fd; both fds are valid open regular files.
    let rc = unsafe { libc::ioctl(dst.as_raw_fd(), FICLONE, src.as_raw_fd()) };
    rc == 0
}

#[cfg(not(target_os = "linux"))]
fn try_ficlone(_src: &File, _dst: &File) -> bool {
    false
}

fn hash_file_streaming(file: &mut File) -> Result<(u64, String)> {
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hex::encode(hasher.finalize())))
}

fn copy_and_hash_streaming(src: &mut File, dst: &mut File) -> Result<(u64, String)> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])?;
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hex::encode(hasher.finalize())))
}

fn fsync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}
