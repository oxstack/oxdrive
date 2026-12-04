use std::sync::{Arc, Mutex};

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::hydrator::HydrationWorker;
use oxdrive_core::model::PinPolicy;
use oxdrive_core::sync::SyncEngine;
use tempfile::tempdir;

#[tokio::test]
async fn recursive_pin_survives_restart_and_reads_offline() {
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");

    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();

    let projects = fake.seed_file(
        None,
        "Projects",
        "application/vnd.google-apps.folder",
        vec![root.clone()],
        "",
        false,
    );
    let app = fake.seed_file(
        None,
        "App",
        "application/vnd.google-apps.folder",
        vec![projects.id.clone()],
        "",
        false,
    );
    fake.seed_file(
        None,
        "main.rs",
        "text/plain",
        vec![app.id.clone()],
        "fn main() { println!(\"oxdrive\"); }\n",
        false,
    );
    fake.seed_file(
        None,
        "readme.md",
        "text/markdown",
        vec![projects.id.clone()],
        "# Projects\n",
        false,
    );
    fake.seed_file(
        None,
        "remote-only.bin",
        "application/octet-stream",
        vec![root.clone()],
        "stay in the cloud",
        false,
    );

    // Phase A: crawl, pin /Projects recursively, hydrate via HydrationWorker.
    {
        let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
        let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
        sync.sync_once().await.unwrap();

        let projects_item = db
            .lock()
            .unwrap()
            .resolve_path("/Projects")
            .unwrap()
            .unwrap();
        db.lock()
            .unwrap()
            .set_pin_rule(projects_item.local_id, PinPolicy::Pinned, true, false)
            .unwrap();

        let cache = Arc::new(
            HydrationCache::new(
                fake.clone(),
                db.clone(),
                blobs_dir.clone(),
                staging_dir.clone(),
                1024 * 1024,
            )
            .unwrap(),
        );
        let worker = HydrationWorker::new(db.clone(), cache.clone(), 2);
        let pass = worker.drain_once().await.unwrap();
        assert_eq!(pass.hydrated, 2);
        assert_eq!(pass.failed, 0);

        let prog = db
            .lock()
            .unwrap()
            .pin_progress(projects_item.local_id, true)
            .unwrap();
        assert_eq!(prog.total_files, 2);
        assert_eq!(prog.hydrated_files, 2);
        assert_eq!(prog.hydrated_bytes, prog.total_bytes);
    }

    // Phase B: simulate full daemon restart + network loss!
    fake.set_faults(FaultConfig {
        fail_next_downloads: 999,
        ..Default::default()
    });
    let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            db.clone(),
            blobs_dir,
            staging_dir,
            0, // Even with 0-byte LRU cap, pinned blobs MUST NOT be evicted!
        )
        .unwrap(),
    );
    assert_eq!(cache.evict_lru_if_needed().unwrap(), 0);

    let main_rs = db
        .lock()
        .unwrap()
        .resolve_path("/Projects/App/main.rs")
        .unwrap()
        .unwrap();
    let lease = cache.fetch_content_lease(&main_rs).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(lease.path()).unwrap(),
        "fn main() { println!(\"oxdrive\"); }\n"
    );

    // Unpinned file fails promptly when offline (never 0 bytes).
    let remote = db
        .lock()
        .unwrap()
        .resolve_path("/remote-only.bin")
        .unwrap()
        .unwrap();
    assert!(cache.fetch_content_lease(&remote).await.is_err());
}

#[tokio::test]
async fn overlapping_pin_rules_preserve_remaining_pins_and_reclaim_unpinned_space() {
    let tmp = tempdir().unwrap();
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();

    let docs = fake.seed_file(
        None,
        "Docs",
        "application/vnd.google-apps.folder",
        vec![root.clone()],
        "",
        false,
    );
    let sub = fake.seed_file(
        None,
        "Sub",
        "application/vnd.google-apps.folder",
        vec![docs.id.clone()],
        "",
        false,
    );
    fake.seed_file(
        None,
        "top.txt",
        "text/plain",
        vec![docs.id.clone()],
        "top level file",
        false,
    );
    fake.seed_file(
        None,
        "nested.txt",
        "text/plain",
        vec![sub.id.clone()],
        "nested file",
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    let docs_id = db
        .lock()
        .unwrap()
        .resolve_path("/Docs")
        .unwrap()
        .unwrap()
        .local_id;
    let sub_id = db
        .lock()
        .unwrap()
        .resolve_path("/Docs/Sub")
        .unwrap()
        .unwrap()
        .local_id;
    let top_item = db
        .lock()
        .unwrap()
        .resolve_path("/Docs/top.txt")
        .unwrap()
        .unwrap();
    let nested_item = db
        .lock()
        .unwrap()
        .resolve_path("/Docs/Sub/nested.txt")
        .unwrap()
        .unwrap();

    // Pin both /Docs and /Docs/Sub.
    {
        let mut g = db.lock().unwrap();
        g.set_pin_rule(docs_id, PinPolicy::Pinned, true, false)
            .unwrap();
        g.set_pin_rule(sub_id, PinPolicy::Pinned, true, false)
            .unwrap();
    }

    let cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            db.clone(),
            tmp.path().join("blobs"),
            tmp.path().join("staging"),
            0, // 0-byte LRU cap forces immediate eviction of any non-pinned cached blob.
        )
        .unwrap(),
    );
    let worker = HydrationWorker::new(db.clone(), cache.clone(), 2);
    assert_eq!(worker.drain_once().await.unwrap().hydrated, 2);

    // Unpin /Docs/Sub: still effectively pinned via /Docs!
    let (eff_sub, _) = db.lock().unwrap().clear_pin_rule(sub_id).unwrap();
    assert_eq!(eff_sub, PinPolicy::Pinned);
    assert_eq!(cache.evict_lru_if_needed().unwrap(), 0);
    assert!(cache.is_hydrated(&nested_item).unwrap());

    // Re-pin /Docs/Sub, then unpin /Docs:
    // top.txt becomes evictable (cached), while nested.txt stays pinned!
    {
        let mut g = db.lock().unwrap();
        g.set_pin_rule(sub_id, PinPolicy::Pinned, true, false)
            .unwrap();
        let (eff_docs, _) = g.clear_pin_rule(docs_id).unwrap();
        assert_eq!(eff_docs, PinPolicy::OnlineOnly);
        assert_eq!(
            g.effective_policy(top_item.local_id).unwrap(),
            PinPolicy::OnlineOnly
        );
        assert_eq!(
            g.effective_policy(nested_item.local_id).unwrap(),
            PinPolicy::Pinned
        );
    }

    let evicted = cache.evict_lru_if_needed().unwrap();
    assert_eq!(evicted, 1);
    assert!(!cache.is_hydrated(&top_item).unwrap());
    assert!(cache.is_hydrated(&nested_item).unwrap());
}

#[tokio::test]
async fn disk_pressure_enospc_guard_and_ephemeral_progress_events() {
    let tmp = tempdir().unwrap();
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();

    let payload: Vec<u8> = vec![42u8; 4096];
    fake.seed_file(
        None,
        "chunked.bin",
        "application/octet-stream",
        vec![root.clone()],
        payload,
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    let item = db
        .lock()
        .unwrap()
        .resolve_path("/chunked.bin")
        .unwrap()
        .unwrap();
    db.lock()
        .unwrap()
        .set_pin_rule(item.local_id, PinPolicy::Pinned, false, false)
        .unwrap();

    // 1. Impossible disk reserve triggers NoSpace cleanly without writing staging files.
    let tight_cache = Arc::new(
        HydrationCache::with_limits(
            fake.clone(),
            db.clone(),
            tmp.path().join("blobs-tight"),
            tmp.path().join("staging-tight"),
            1024 * 1024,
            u64::MAX / 2,
            None,
        )
        .unwrap(),
    );
    let tight_worker = HydrationWorker::new(db.clone(), tight_cache.clone(), 1);
    let tight_stats = tight_worker.drain_once().await.unwrap();
    assert_eq!(tight_stats.no_space, 1);
    assert_eq!(tight_stats.hydrated, 0);
    assert_eq!(
        std::fs::read_dir(tmp.path().join("staging-tight"))
            .unwrap()
            .count(),
        0
    );

    // 2. Normal cache emits ephemeral TransferProgress events without writing them to SQLite local_changes.
    fake.set_faults(FaultConfig {
        stream_chunk_size: 1024,
        ..Default::default()
    });
    let cache = Arc::new(
        HydrationCache::with_limits(
            fake.clone(),
            db.clone(),
            tmp.path().join("blobs-ok"),
            tmp.path().join("staging-ok"),
            1024 * 1024,
            0,
            None,
        )
        .unwrap(),
    );
    let mut rx = cache.subscribe_progress();
    let seq_before = db.lock().unwrap().stats().unwrap().latest_change_seq;

    let worker = HydrationWorker::new(db.clone(), cache.clone(), 1);
    let stats = worker.drain_once().await.unwrap();
    assert_eq!(stats.hydrated, 1);

    let mut progress_count = 0usize;
    while let Ok(ev) = rx.try_recv() {
        assert_eq!(ev.item_id, item.local_id);
        progress_count += 1;
    }
    assert!(progress_count >= 4, "expected chunked progress events");

    // Ephemeral progress events MUST NOT be written into SQLite `local_changes`.
    let seq_after = db.lock().unwrap().stats().unwrap().latest_change_seq;
    assert_eq!(seq_after, seq_before);
}
