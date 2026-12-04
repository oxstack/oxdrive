use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, broadcast};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::db::{BlobRow, ReplicaDb};
use crate::drive::DriveApi;
use crate::error::{CoreError, Result};
use crate::model::{ContentVersion, ItemKind, ItemRecord, LocalItemId, PinPolicy};
use crate::protocol::ContentLease;

/// Ephemeral download progress update emitted by `HydrationCache` (never stored in SQLite).
#[derive(Debug, Clone)]
pub struct TransferProgressEvent {
    pub item_id: LocalItemId,
    pub bytes: u64,
    pub total: Option<u64>,
}

/// Tracks active `ContentLease` refcounts so LRU eviction never deletes an in-use blob.
#[derive(Debug, Default)]
pub struct LeaseRegistry {
    counts: Mutex<HashMap<String, usize>>,
}

struct LeaseGuard {
    registry: Arc<LeaseRegistry>,
    blob_id: String,
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        let mut counts = self.registry.counts.lock().unwrap();
        if let Some(c) = counts.get_mut(&self.blob_id) {
            if *c <= 1 {
                counts.remove(&self.blob_id);
            } else {
                *c -= 1;
            }
        }
    }
}

impl LeaseRegistry {
    pub fn acquire(self: &Arc<Self>, blob_id: String, path: PathBuf) -> ContentLease {
        {
            let mut counts = self.counts.lock().unwrap();
            *counts.entry(blob_id.clone()).or_insert(0) += 1;
        }
        let guard = Arc::new(LeaseGuard {
            registry: Arc::clone(self),
            blob_id: blob_id.clone(),
        });
        ContentLease::new(blob_id, path, Some(guard))
    }

    pub fn is_leased(&self, blob_id: &str) -> bool {
        self.counts
            .lock()
            .unwrap()
            .get(blob_id)
            .is_some_and(|&c| c > 0)
    }

    pub fn active_lease_count(&self) -> usize {
        self.counts.lock().unwrap().values().sum()
    }
}

struct FrontierState {
    written: u64,
    completed: bool,
    error: Option<String>,
    /// Holds a live `ContentLease` from the instant the blob is published until all
    /// `ProgressiveReadHandle`s attached to this download are dropped, preventing
    /// LRU eviction from racing with waiting readers.
    final_lease: Option<ContentLease>,
}

struct InFlightDownload {
    staging_path: PathBuf,
    state: Mutex<FrontierState>,
    notify: Notify,
    active_readers: AtomicUsize,
    cancelled: AtomicBool,
    cancel_notify: Notify,
    is_pinned: bool,
}

/// Handle returned to readers for progressive whole-file hydration.
/// Reads block only until the download frontier passes `offset + len`.
/// Dropping the last handle for an unpinned download cancels the background stream cleanly.
pub struct ProgressiveReadHandle {
    inner: ProgressiveInner,
}

impl Drop for ProgressiveReadHandle {
    fn drop(&mut self) {
        if let ProgressiveInner::Streaming { download, .. } = &self.inner {
            let prev = download.active_readers.fetch_sub(1, Ordering::AcqRel);
            if prev == 1 && !download.is_pinned {
                let completed = download.state.lock().unwrap().completed;
                if !completed {
                    download.cancelled.store(true, Ordering::Release);
                    download.cancel_notify.notify_waiters();
                }
            }
        }
    }
}

enum ProgressiveInner {
    Cached(Option<ContentLease>),
    Streaming {
        download: Arc<InFlightDownload>,
        leases: Arc<LeaseRegistry>,
        pinned_after_complete: Mutex<Option<ContentLease>>,
    },
}

impl ProgressiveReadHandle {
    /// Reads up to `len` bytes starting at `offset`.
    /// Never returns zeros or silently truncated data on download failure (Invariant 7).
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        match &self.inner {
            ProgressiveInner::Cached(lease) => {
                let lease = lease.as_ref().expect("cached lease present");
                read_file_slice(lease.path(), offset, len)
            }
            ProgressiveInner::Streaming {
                download,
                leases,
                pinned_after_complete,
            } => {
                let target_end = offset.saturating_add(len as u64);
                loop {
                    let notified = download.notify.notified();
                    let snapshot = {
                        let st = download.state.lock().unwrap();
                        if let Some(err) = &st.error {
                            return Err(CoreError::DriveApi {
                                status: 503,
                                message: err.clone(),
                            });
                        }
                        if st.completed {
                            let base = st.final_lease.as_ref().ok_or_else(|| {
                                CoreError::Io(std::io::Error::other(
                                    "completed download missing blob lease",
                                ))
                            })?;
                            let blob_id = base.blob_id().to_string();
                            let path = base.path().to_path_buf();
                            let mut guard = pinned_after_complete.lock().unwrap();
                            let lease = guard.get_or_insert_with(|| leases.acquire(blob_id, path));
                            return read_file_slice(lease.path(), offset, len);
                        }
                        if st.written >= target_end {
                            Some(st.written)
                        } else {
                            None
                        }
                    };

                    if let Some(avail) = snapshot {
                        // Read directly from the staging file up to the verified frontier.
                        let readable = (avail.saturating_sub(offset)).min(len as u64) as usize;
                        match read_file_slice(&download.staging_path, offset, readable) {
                            Ok(bytes) => return Ok(bytes),
                            Err(CoreError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                                // Staging file was just atomically renamed to final blob; loop once to pick up final_blob.
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                    }

                    notified.await;
                }
            }
        }
    }

    /// Awaits full completion of the download and returns a pinned `ContentLease`.
    pub async fn wait_for_lease(mut self) -> Result<ContentLease> {
        match &mut self.inner {
            ProgressiveInner::Cached(lease) => Ok(lease.take().expect("cached lease present")),
            ProgressiveInner::Streaming {
                download, leases, ..
            } => loop {
                let notified = download.notify.notified();
                {
                    let st = download.state.lock().unwrap();
                    if let Some(err) = &st.error {
                        return Err(CoreError::DriveApi {
                            status: 503,
                            message: err.clone(),
                        });
                    }
                    if st.completed {
                        let base = st.final_lease.as_ref().ok_or_else(|| {
                            CoreError::Io(std::io::Error::other(
                                "completed download missing blob lease",
                            ))
                        })?;
                        return Ok(
                            leases.acquire(base.blob_id().to_string(), base.path().to_path_buf())
                        );
                    }
                }
                notified.await;
            },
        }
    }
}

type InFlightKey = (LocalItemId, ContentVersion);

/// Progressive whole-file hydration cache with single-flight coalescing, `ContentLease`
/// pinning, SHA-256 verification, disk-pressure (`ENOSPC`) checks, optional bandwidth
/// throttling, and bounded LRU eviction.
pub struct HydrationCache {
    drive: Arc<dyn DriveApi>,
    db: Arc<Mutex<ReplicaDb>>,
    blobs_dir: PathBuf,
    staging_dir: PathBuf,
    cache_limit_bytes: u64,
    min_free_disk_bytes: u64,
    bandwidth_limit_bps: Option<u64>,
    progress_tx: broadcast::Sender<TransferProgressEvent>,
    active_downloads: Arc<AtomicU64>,
    leases: Arc<LeaseRegistry>,
    in_flight: Arc<Mutex<HashMap<InFlightKey, Arc<InFlightDownload>>>>,
}

impl HydrationCache {
    pub fn new(
        drive: Arc<dyn DriveApi>,
        db: Arc<Mutex<ReplicaDb>>,
        blobs_dir: PathBuf,
        staging_dir: PathBuf,
        cache_limit_bytes: u64,
    ) -> Result<Self> {
        Self::with_limits(
            drive,
            db,
            blobs_dir,
            staging_dir,
            cache_limit_bytes,
            0,
            None,
        )
    }

    pub fn with_limits(
        drive: Arc<dyn DriveApi>,
        db: Arc<Mutex<ReplicaDb>>,
        blobs_dir: PathBuf,
        staging_dir: PathBuf,
        cache_limit_bytes: u64,
        min_free_disk_bytes: u64,
        bandwidth_limit_bps: Option<u64>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&blobs_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        cleanup_orphaned_staging(&staging_dir);
        let (progress_tx, _) = broadcast::channel(256);
        Ok(Self {
            drive,
            db,
            blobs_dir,
            staging_dir,
            cache_limit_bytes,
            min_free_disk_bytes,
            bandwidth_limit_bps,
            progress_tx,
            active_downloads: Arc::new(AtomicU64::new(0)),
            leases: Arc::new(LeaseRegistry::default()),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn subscribe_progress(&self) -> broadcast::Receiver<TransferProgressEvent> {
        self.progress_tx.subscribe()
    }

    pub fn active_downloads(&self) -> u64 {
        self.active_downloads.load(Ordering::Relaxed)
    }

    pub fn check_disk_space(&self, needed_bytes: u64) -> Result<()> {
        if self.min_free_disk_bytes == 0 {
            return Ok(());
        }
        if let Some(avail) = available_disk_bytes(&self.staging_dir) {
            let required = self.min_free_disk_bytes.saturating_add(needed_bytes);
            if avail < required {
                return Err(CoreError::NoSpace(format!(
                    "available disk space ({avail} bytes) below reserve + file size ({required} bytes)"
                )));
            }
        }
        Ok(())
    }

    pub fn leases(&self) -> &Arc<LeaseRegistry> {
        &self.leases
    }

    /// Returns true if the exact current version of `item` is already hydrated on disk.
    pub fn is_hydrated(&self, item: &ItemRecord) -> Result<bool> {
        let version = item.content_version();
        let db = self.db.lock().unwrap();
        let Some(blob) = db.find_cached_blob(item.local_id, &version)? else {
            return Ok(false);
        };
        Ok(self.blobs_dir.join(&blob.rel_path).exists())
    }

    /// Serves a small byte range directly via HTTP Range request (for sniff-budget head reads
    /// and seek-to-end trailers on zip/mp4/PDF) without starting a full-file download.
    /// Hits the local cache immediately if already hydrated.
    pub async fn read_range(&self, item: &ItemRecord, offset: u64, len: usize) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if item.kind != ItemKind::File {
            return Err(CoreError::PermissionDenied(format!(
                "item {} is not a downloadable binary file",
                item.local_id
            )));
        }
        if !item.capabilities.can_download {
            return Err(CoreError::PermissionDenied(format!(
                "download disallowed for item {}",
                item.local_id
            )));
        }

        let version = item.content_version();
        {
            let mut db = self.db.lock().unwrap();
            if let Some(blob) = db.find_cached_blob(item.local_id, &version)? {
                let full_path = self.blobs_dir.join(&blob.rel_path);
                if full_path.exists() {
                    let _ = db.touch_blob(&blob.blob_id);
                    let _lease = self.leases.acquire(blob.blob_id, full_path.clone());
                    return read_file_slice(&full_path, offset, len);
                }
            }
        }

        let remote_id = item.remote_file_id.as_deref().ok_or_else(|| {
            CoreError::NotFound(format!("item {} has no remote id", item.local_id))
        })?;
        if let Some(total) = item.size
            && offset >= total
        {
            return Ok(Vec::new());
        }
        let end_inclusive = match item.size {
            Some(total) if total > 0 => offset
                .saturating_add(len as u64)
                .saturating_sub(1)
                .min(total - 1),
            _ => offset.saturating_add(len as u64).saturating_sub(1),
        };
        let bytes = self
            .drive
            .download_range(remote_id, offset, end_inclusive)
            .await?;
        Ok(bytes.to_vec())
    }

    /// Opens a progressive read handle for `item`.
    /// - If already cached, returns a leased `Cached` handle immediately.
    /// - Otherwise coalesces into one sequential streaming download per `(item_id, content_version)`.
    pub async fn open_progressive(&self, item: &ItemRecord) -> Result<ProgressiveReadHandle> {
        if item.kind != ItemKind::File {
            return Err(CoreError::PermissionDenied(format!(
                "item {} is not a downloadable binary file",
                item.local_id
            )));
        }
        if !item.capabilities.can_download {
            return Err(CoreError::PermissionDenied(format!(
                "download disallowed for item {}",
                item.local_id
            )));
        }

        let version = item.content_version();

        // 1. Check local cache first.
        {
            let mut db = self.db.lock().unwrap();
            if let Some(blob) = db.find_cached_blob(item.local_id, &version)? {
                let full_path = self.blobs_dir.join(&blob.rel_path);
                if full_path.exists() {
                    let _ = db.touch_blob(&blob.blob_id);
                    let lease = self.leases.acquire(blob.blob_id, full_path);
                    return Ok(ProgressiveReadHandle {
                        inner: ProgressiveInner::Cached(Some(lease)),
                    });
                }
            }
        }

        let remote_id = item.remote_file_id.clone().ok_or_else(|| {
            CoreError::NotFound(format!("item {} has no remote id", item.local_id))
        })?;

        // 1.5 Disk-pressure (ENOSPC) check before allocating staging bytes.
        let needed = item.size.unwrap_or(0);
        if self.check_disk_space(needed).is_err() {
            // Try reclaiming evictable LRU cache first before rejecting with NoSpace.
            let _ = self.evict_lru_if_needed();
            self.check_disk_space(needed)?;
        }

        let is_pinned = {
            let db = self.db.lock().unwrap();
            db.effective_policy(item.local_id)? == PinPolicy::Pinned
        };

        // 2. Coalesce with an existing in-flight download for the same (item, version).
        let key = (item.local_id, version.clone());
        let (download, is_initiator) = {
            let mut map = self.in_flight.lock().unwrap();
            if let Some(existing) = map.get(&key) {
                existing.active_readers.fetch_add(1, Ordering::AcqRel);
                (Arc::clone(existing), false)
            } else {
                let staging_path = self.staging_dir.join(format!(
                    "hydrate-{}-{}",
                    item.local_id.0,
                    Uuid::new_v4()
                ));
                let dl = Arc::new(InFlightDownload {
                    staging_path,
                    state: Mutex::new(FrontierState {
                        written: 0,
                        completed: false,
                        error: None,
                        final_lease: None,
                    }),
                    notify: Notify::new(),
                    active_readers: AtomicUsize::new(1),
                    cancelled: AtomicBool::new(false),
                    cancel_notify: Notify::new(),
                    is_pinned,
                });
                map.insert(key.clone(), Arc::clone(&dl));
                (dl, true)
            }
        };

        if is_initiator {
            let drive = Arc::clone(&self.drive);
            let db = Arc::clone(&self.db);
            let blobs_dir = self.blobs_dir.clone();
            let cache_limit_bytes = self.cache_limit_bytes;
            let bandwidth_limit_bps = self.bandwidth_limit_bps;
            let progress_tx = self.progress_tx.clone();
            let active_downloads = Arc::clone(&self.active_downloads);
            let leases = Arc::clone(&self.leases);
            let in_flight = Arc::clone(&self.in_flight);
            let dl_task = Arc::clone(&download);
            let expected_sha256 = item.sha256_checksum.clone();
            let expected_size = item.size;
            let local_id = item.local_id;

            active_downloads.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let outcome = run_streaming_download(
                    drive.as_ref(),
                    &db,
                    &blobs_dir,
                    &leases,
                    cache_limit_bytes,
                    bandwidth_limit_bps,
                    &progress_tx,
                    local_id,
                    &remote_id,
                    &version,
                    expected_sha256.as_deref(),
                    expected_size,
                    &dl_task,
                )
                .await;

                if let Err(err) = outcome {
                    warn!(local_id = local_id.0, error = %err, "hydration download failed");
                    let _ = std::fs::remove_file(&dl_task.staging_path);
                    let mut st = dl_task.state.lock().unwrap();
                    st.error = Some(err.to_string());
                }

                active_downloads.fetch_sub(1, Ordering::Relaxed);
                in_flight.lock().unwrap().remove(&key);
                dl_task.notify.notify_waiters();
            });
        }

        Ok(ProgressiveReadHandle {
            inner: ProgressiveInner::Streaming {
                download,
                leases: Arc::clone(&self.leases),
                pinned_after_complete: Mutex::new(None),
            },
        })
    }

    /// Downloads (or hits cache) and returns a pinned `ContentLease` once fully verified.
    pub async fn fetch_content_lease(&self, item: &ItemRecord) -> Result<ContentLease> {
        self.open_progressive(item).await?.wait_for_lease().await
    }

    /// Evicts oldest unleased `cached` blobs until cached bytes are within `cache_limit_bytes`.
    pub fn evict_lru_if_needed(&self) -> Result<usize> {
        evict_lru(
            &self.db,
            &self.blobs_dir,
            &self.leases,
            self.cache_limit_bytes,
        )
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_streaming_download(
    drive: &dyn DriveApi,
    db: &Arc<Mutex<ReplicaDb>>,
    blobs_dir: &Path,
    leases: &Arc<LeaseRegistry>,
    cache_limit_bytes: u64,
    bandwidth_limit_bps: Option<u64>,
    progress_tx: &broadcast::Sender<TransferProgressEvent>,
    local_id: LocalItemId,
    remote_id: &str,
    version: &ContentVersion,
    expected_sha256: Option<&str>,
    expected_size: Option<u64>,
    dl: &InFlightDownload,
) -> Result<()> {
    let mut rx = drive.download_stream(remote_id).await?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&dl.staging_path)?;

    let mut hasher = Sha256::new();
    let mut written: u64 = 0;
    let started_at = Instant::now();

    loop {
        let next = tokio::select! {
            biased;
            _ = dl.cancel_notify.notified() => {
                if dl.cancelled.load(Ordering::Acquire) {
                    return Err(CoreError::Io(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "unpinned download cancelled after last reader closed",
                    )));
                }
                continue;
            }
            item_chunk = rx.recv() => item_chunk,
        };
        let Some(chunk_res) = next else {
            break;
        };
        if dl.cancelled.load(Ordering::Acquire) {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "unpinned download cancelled after last reader closed",
            )));
        }
        let chunk = chunk_res?;
        file.write_all(&chunk)?;
        hasher.update(&chunk);
        written += chunk.len() as u64;
        {
            let mut st = dl.state.lock().unwrap();
            st.written = written;
        }
        dl.notify.notify_waiters();
        let _ = progress_tx.send(TransferProgressEvent {
            item_id: local_id,
            bytes: written,
            total: expected_size,
        });

        if let Some(bps) = bandwidth_limit_bps
            && bps > 0
        {
            let expected_elapsed = Duration::from_secs_f64(written as f64 / bps as f64);
            let actual_elapsed = started_at.elapsed();
            if expected_elapsed > actual_elapsed {
                tokio::time::sleep(expected_elapsed - actual_elapsed).await;
            }
        }
    }

    file.sync_all()?;
    drop(file);

    let actual_sha256 = hex::encode(hasher.finalize());
    if let Some(expected) = expected_sha256
        && !expected.eq_ignore_ascii_case(&actual_sha256)
    {
        return Err(CoreError::DriveApi {
            status: 502,
            message: format!(
                "sha256 mismatch for item {}: expected {expected}, got {actual_sha256}",
                local_id.0
            ),
        });
    }
    if let Some(exp_size) = expected_size
        && written != exp_size
    {
        return Err(CoreError::DriveApi {
            status: 502,
            message: format!(
                "size mismatch for item {}: expected {exp_size} bytes, got {written}",
                local_id.0
            ),
        });
    }

    // Crash-safe publish: atomic rename into blobs/<shard>/<blob_id> + dir fsync + SQLite insert.
    let blob_id = Uuid::new_v4().to_string();
    let shard = &actual_sha256[..2];
    let rel_path = format!("{shard}/{blob_id}");
    let target_dir = blobs_dir.join(shard);
    std::fs::create_dir_all(&target_dir)?;
    let final_path = target_dir.join(&blob_id);

    std::fs::rename(&dl.staging_path, &final_path)?;
    fsync_dir(&target_dir)?;

    let superseded_paths = {
        let mut guard = db.lock().unwrap();
        let blob_state = if guard.effective_policy(local_id)? == PinPolicy::Pinned {
            "pinned"
        } else {
            "cached"
        };
        guard.insert_blob(&BlobRow {
            blob_id: blob_id.clone(),
            local_id: Some(local_id),
            content_rev: version.head_revision_id.clone(),
            content_checksum: version.checksum.clone(),
            rel_path,
            size: written,
            sha256: actual_sha256,
            state: blob_state.into(),
            last_accessed: Utc::now(),
        })?;
        // Clean up superseded older versions for this item (cached OR pinned) if unleased.
        let old = guard.list_superseded_blobs(local_id, &blob_id)?;
        let mut to_remove = Vec::new();
        for b in old {
            if !leases.is_leased(&b.blob_id) {
                guard.delete_blob_row(&b.blob_id)?;
                to_remove.push(blobs_dir.join(&b.rel_path));
            }
        }
        to_remove
    };
    for old_path in superseded_paths {
        let _ = std::fs::remove_file(old_path);
    }

    // Acquire an anchor lease BEFORE running LRU eviction so the newly hydrated
    // blob can never be evicted out from under waiting readers.
    let anchor_lease = leases.acquire(blob_id.clone(), final_path);
    {
        let mut st = dl.state.lock().unwrap();
        st.written = written;
        st.final_lease = Some(anchor_lease);
        st.completed = true;
    }
    dl.notify.notify_waiters();

    let evicted = evict_lru(db, blobs_dir, leases, cache_limit_bytes)?;
    debug!(
        local_id = local_id.0,
        bytes = written,
        evicted,
        "hydrated blob committed"
    );
    Ok(())
}

fn evict_lru(
    db: &Arc<Mutex<ReplicaDb>>,
    blobs_dir: &Path,
    leases: &LeaseRegistry,
    limit_bytes: u64,
) -> Result<usize> {
    let mut guard = db.lock().unwrap();
    let mut total = guard.total_cached_bytes()?;
    if total <= limit_bytes {
        return Ok(0);
    }

    let candidates = guard.list_evictable_blobs_lru()?;
    let mut evicted = 0usize;
    for blob in candidates {
        if total <= limit_bytes {
            break;
        }
        if leases.is_leased(&blob.blob_id) {
            continue;
        }
        let path = blobs_dir.join(&blob.rel_path);
        let _ = std::fs::remove_file(&path);
        guard.delete_blob_row(&blob.blob_id)?;
        total = total.saturating_sub(blob.size);
        evicted += 1;
    }
    Ok(evicted)
}

fn read_file_slice(path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut f = File::open(path)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    let mut total = 0usize;
    while total < len {
        let n = f.read(&mut buf[total..])?;
        if n == 0 {
            break;
        }
        total += n;
    }
    buf.truncate(total);
    Ok(buf)
}

fn cleanup_orphaned_staging(staging_dir: &Path) {
    if let Ok(entries) = std::fs::read_dir(staging_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("hydrate-") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

fn fsync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}

/// Returns available bytes for unprivileged writes on the filesystem containing `path`.
#[cfg(unix)]
pub fn available_disk_bytes(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    #[allow(clippy::unnecessary_cast)]
    Some((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

#[cfg(not(unix))]
pub fn available_disk_bytes(_path: &Path) -> Option<u64> {
    None
}

/// Renders a read-only launcher payload for a native Google Docs/Sheets/Slides item.
/// Never triggers network I/O.
pub fn render_google_doc_launcher(item: &ItemRecord) -> Vec<u8> {
    let url = item.web_view_link.clone().unwrap_or_else(|| {
        let id = item.remote_file_id.as_deref().unwrap_or_default();
        format!("https://drive.google.com/open?id={id}")
    });
    let payload = serde_json::json!({
        "name": item.raw_name,
        "doc_id": item.remote_file_id,
        "mime_type": item.mime_type,
        "url": url,
    });
    let mut bytes = serde_json::to_vec_pretty(&payload).unwrap_or_default();
    bytes.push(b'\n');
    bytes
}
