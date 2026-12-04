use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::cache::HydrationCache;
use crate::db::ReplicaDb;
use crate::error::{CoreError, Result};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HydrationPassStats {
    pub hydrated: usize,
    pub failed: usize,
    pub no_space: usize,
}

/// Bounded-concurrency background worker that hydrates all files under pinned rules.
pub struct HydrationWorker {
    db: Arc<Mutex<ReplicaDb>>,
    cache: Arc<HydrationCache>,
    max_concurrency: usize,
    wake: Notify,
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
            wake: Notify::new(),
        }
    }

    /// Wakes the background worker immediately (call after `pin` or after `SyncEngine` discovers new items).
    pub fn notify(&self) {
        self.wake.notify_one();
    }

    /// Runs one hydration pass over all currently pending pinned files using bounded concurrency.
    pub async fn drain_once(&self) -> Result<HydrationPassStats> {
        let pending = {
            let db = self.db.lock().unwrap();
            db.list_pinned_unhydrated_files(256)?
        };
        if pending.is_empty() {
            return Ok(HydrationPassStats::default());
        }

        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let mut handles = Vec::with_capacity(pending.len());

        for item in pending {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let cache = Arc::clone(&self.cache);
            handles.push(tokio::spawn(async move {
                let _permit = permit;
                let res = cache.fetch_content_lease(&item).await;
                (item.local_id, res)
            }));
        }

        let mut stats = HydrationPassStats::default();
        for handle in handles {
            match handle.await {
                Ok((_, Ok(_lease))) => {
                    stats.hydrated += 1;
                }
                Ok((id, Err(CoreError::NoSpace(msg)))) => {
                    warn!(local_id = id.0, reason = %msg, "paused pinned hydration due to disk pressure (ENOSPC)");
                    stats.no_space += 1;
                }
                Ok((id, Err(e))) => {
                    warn!(local_id = id.0, error = %e, "pinned file hydration failed; will retry");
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

    /// Spawns a long-running background loop that hydrates pinned files whenever woken
    /// or on retry backoff after transient errors.
    pub fn spawn_loop(self: Arc<Self>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut backoff_secs = 5u64;
            loop {
                match self.drain_once().await {
                    Ok(stats) if stats.hydrated > 0 && stats.failed == 0 && stats.no_space == 0 => {
                        info!(hydrated = stats.hydrated, "hydrated pinned files");
                        backoff_secs = 5;
                        // Loop immediately in case more than 256 files remain.
                        continue;
                    }
                    Ok(stats) if stats.no_space > 0 || stats.failed > 0 => {
                        tokio::select! {
                            _ = self.wake.notified() => {}
                            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                        }
                        backoff_secs = (backoff_secs * 2).min(120);
                    }
                    Ok(_) => {
                        backoff_secs = 5;
                        self.wake.notified().await;
                    }
                    Err(e) => {
                        warn!(error = %e, "hydration worker query failed");
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(120);
                    }
                }
            }
        })
    }
}
