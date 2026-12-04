use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::cache::HydrationCache;
use crate::db::ReplicaDb;
use crate::error::{CoreError, Result};
use crate::model::{ContentVersion, LocalItemId};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HydrationPassStats {
    pub hydrated: usize,
    pub failed: usize,
    pub no_space: usize,
}

/// Bounded-concurrency background worker that hydrates all files under pinned rules.
///
/// Tracks per-item retry backoff so a single undownloadable (e.g. 403/503) file never
/// throttles or starves the rest of the pinned queue.
pub struct HydrationWorker {
    db: Arc<Mutex<ReplicaDb>>,
    cache: Arc<HydrationCache>,
    max_concurrency: usize,
    paused: Arc<AtomicBool>,
    wake: Notify,
    /// Per-(item, version) retry backoff: `(attempts, retry_after)`.
    /// Keying by `ContentVersion` ensures a stale-metadata SHA-256 mismatch clears
    /// immediately as soon as `SyncEngine` fetches the new remote revision!
    retry_backoff: Mutex<HashMap<(LocalItemId, ContentVersion), (u32, Instant)>>,
}

impl HydrationWorker {
    pub fn new(
        db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        max_concurrency: usize,
    ) -> Self {
        Self {
            db,
            cache,
            max_concurrency: max_concurrency.max(1),
            paused: Arc::new(AtomicBool::new(false)),
            wake: Notify::new(),
            retry_backoff: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_paused(mut self, paused: Arc<AtomicBool>) -> Self {
        self.paused = paused;
        self
    }

    /// Wakes the background worker immediately (call after `pin` or after `SyncEngine` discovers new items).
    pub fn notify(&self) {
        self.wake.notify_one();
    }

    fn is_in_backoff(&self, id: LocalItemId, ver: &ContentVersion) -> bool {
        let now = Instant::now();
        self.retry_backoff
            .lock()
            .unwrap()
            .get(&(id, ver.clone()))
            .is_some_and(|&(_, until)| until > now)
    }

    fn next_retry_delay(&self) -> Option<Duration> {
        let now = Instant::now();
        self.retry_backoff
            .lock()
            .unwrap()
            .values()
            .map(|&(_, until)| until.saturating_duration_since(now))
            .min()
    }

    fn record_item_failure(&self, id: LocalItemId, ver: ContentVersion) {
        let mut map = self.retry_backoff.lock().unwrap();
        let entry = map.entry((id, ver)).or_insert((0, Instant::now()));
        entry.0 = entry.0.saturating_add(1);
        let secs = (5u64 * (1u64 << entry.0.min(6))).min(300);
        entry.1 = Instant::now() + Duration::from_secs(secs);
    }

    fn clear_item_failure(&self, id: LocalItemId) {
        self.retry_backoff
            .lock()
            .unwrap()
            .retain(|(item_id, _), _| *item_id != id);
    }

    /// Runs one hydration pass over currently eligible pending pinned files using bounded concurrency.
    pub async fn drain_once(&self) -> Result<HydrationPassStats> {
        let all_pending = {
            let db = self.db.lock().unwrap();
            db.list_pinned_unhydrated_files_excluding(512, &HashSet::new())?
        };
        let pending: Vec<_> = all_pending
            .into_iter()
            .filter(|item| !self.is_in_backoff(item.local_id, &item.content_version()))
            .take(256)
            .collect();
        if pending.is_empty() {
            return Ok(HydrationPassStats::default());
        }

        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let mut handles = Vec::with_capacity(pending.len());

        for item in pending {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let cache = Arc::clone(&self.cache);
            let cv = item.content_version();
            handles.push(tokio::spawn(async move {
                let _permit = permit;
                let res = cache.fetch_content_lease(&item).await;
                (item.local_id, cv, res)
            }));
        }

        let mut stats = HydrationPassStats::default();
        for handle in handles {
            match handle.await {
                Ok((id, _, Ok(_lease))) => {
                    self.clear_item_failure(id);
                    stats.hydrated += 1;
                }
                Ok((id, cv, Err(CoreError::NoSpace(msg)))) => {
                    warn!(local_id = id.0, reason = %msg, "paused pinned hydration due to disk pressure (ENOSPC)");
                    self.record_item_failure(id, cv);
                    stats.no_space += 1;
                }
                Ok((id, cv, Err(e))) => {
                    warn!(local_id = id.0, error = %e, "pinned file hydration failed; backing off (item, version) only");
                    self.record_item_failure(id, cv);
                    stats.failed += 1;
                }
                Err(e) => {
                    warn!(error = %e, "hydration task panicked");
                    stats.failed += 1;
                }
            }
        }

        debug!(
            hydrated = stats.hydrated,
            failed = stats.failed,
            no_space = stats.no_space,
            "hydration pass finished"
        );
        Ok(stats)
    }

    /// Spawns a long-running background loop that keeps draining eligible pinned files
    /// immediately even if individual items are in per-item retry backoff.
    pub fn spawn_loop(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                if self.paused.load(Ordering::Acquire) {
                    self.wake.notified().await;
                    continue;
                }
                match self.drain_once().await {
                    Ok(stats) if stats.no_space > 0 => {
                        // Disk full affects all downloads; wait for wake or backoff.
                        tokio::select! {
                            _ = self.wake.notified() => {}
                            _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                        }
                    }
                    Ok(stats) if stats.hydrated > 0 => {
                        info!(
                            hydrated = stats.hydrated,
                            failed = stats.failed,
                            "hydrated pinned files"
                        );
                        // Keep draining immediately while progress is being made!
                        continue;
                    }
                    Ok(_) => {
                        if let Some(wait) = self.next_retry_delay() {
                            tokio::select! {
                                _ = self.wake.notified() => {}
                                _ = tokio::time::sleep(wait.max(Duration::from_secs(1))) => {}
                            }
                        } else {
                            self.wake.notified().await;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "hydration worker query failed");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        })
    }
}
