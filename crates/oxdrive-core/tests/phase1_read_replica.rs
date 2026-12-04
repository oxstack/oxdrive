use std::sync::{Arc, Mutex};

use oxdrive_core::cache::{HydrationCache, render_google_doc_launcher};
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveApi;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::model::{ItemKind, LocalItemId};
use oxdrive_core::sync::SyncEngine;
use tempfile::tempdir;

#[tokio::test]
async fn bootstrap_crawl_convergence_duplicate_names_and_zero_metadata_downloads() {
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();

    // Inject download faults to prove listing/lookup NEVER triggers a download (Invariant 8).
    fake.set_faults(FaultConfig {
        fail_next_downloads: 999,
        ..Default::default()
    });

    let docs_folder = fake.seed_file(
        None,
        "Docs",
        "application/vnd.google-apps.folder",
        vec![root.clone()],
        "",
        false,
    );
    let f1 = fake.seed_file(
        Some("aaaaaa111".into()),
        "report.pdf",
        "application/pdf",
        vec![docs_folder.id.clone()],
        "first pdf",
        false,
    );
    let _f2 = fake.seed_file(
        Some("bbbbbb222".into()),
        "report.pdf",
        "application/pdf",
        vec![docs_folder.id.clone()],
        "second pdf",
        false,
    );
    let _gdoc = fake.seed_file(
        None,
        "Quarterly Plan",
        "application/vnd.google-apps.document",
        vec![root.clone()],
        "",
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");

    let boot = sync.sync_once().await.unwrap();
    assert_eq!(boot.crawled_items, 4);

    // Root should contain Docs and Quarterly Plan.gdoc
    let root_entries = db.lock().unwrap().list_dirents(LocalItemId::ROOT).unwrap();
    let root_names: Vec<String> = root_entries
        .iter()
        .map(|d| d.display_name.clone())
        .collect();
    assert_eq!(root_names, vec!["Docs", "Quarterly Plan.gdoc"]);

    // Verify native doc launcher renders offline with zero downloads.
    let gdoc_item = db
        .lock()
        .unwrap()
        .resolve_path("/Quarterly Plan.gdoc")
        .unwrap()
        .unwrap();
    assert_eq!(gdoc_item.kind, ItemKind::GoogleDoc);
    let launcher = render_google_doc_launcher(&gdoc_item);
    assert!(
        String::from_utf8(launcher)
            .unwrap()
            .contains("drive.google.com")
    );

    // Duplicate sibling names in Docs are disambiguated deterministically.
    let docs_item = db.lock().unwrap().resolve_path("/Docs").unwrap().unwrap();
    let docs_entries = db.lock().unwrap().list_dirents(docs_item.local_id).unwrap();
    assert_eq!(docs_entries.len(), 2);
    let second_name_before = docs_entries
        .iter()
        .find(|d| d.item.remote_file_id.as_deref() == Some("bbbbbb222"))
        .unwrap()
        .display_name
        .clone();
    let second_id_before = docs_entries
        .iter()
        .find(|d| d.item.remote_file_id.as_deref() == Some("bbbbbb222"))
        .unwrap()
        .item
        .local_id;

    // Trash the first duplicate remotely and poll incremental changes.
    fake.trash_file(&f1.id).await.unwrap();
    let poll = sync.sync_once().await.unwrap();
    assert_eq!(poll.applied_changes, 1);

    // Second sibling keeps its exact LocalItemId and stable display name!
    let docs_after = db.lock().unwrap().list_dirents(docs_item.local_id).unwrap();
    assert_eq!(docs_after.len(), 1);
    assert_eq!(docs_after[0].item.local_id, second_id_before);
    assert_eq!(docs_after[0].display_name, second_name_before);
}

#[tokio::test]
async fn failed_poll_never_causes_phantom_deletes_and_recovers_on_retry() {
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();
    let f = fake.seed_file(
        None,
        "keep.txt",
        "text/plain",
        vec![root.clone()],
        "precious bytes",
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    // Mutate remotely AND inject a transient 500 on changes.list.
    fake.remote_update_body(&f.id, "updated bytes").unwrap();
    fake.set_faults(FaultConfig {
        fail_next_changes: 1,
        ..Default::default()
    });

    assert!(sync.sync_once().await.is_err());

    // Invariant 5: item is still intact and non-trashed after failed poll.
    let intact = db
        .lock()
        .unwrap()
        .resolve_path("/keep.txt")
        .unwrap()
        .unwrap();
    assert!(!intact.trashed);

    // Next poll succeeds and converges to the updated revision (Invariant 6).
    let outcome = sync.sync_once().await.unwrap();
    assert_eq!(outcome.applied_changes, 1);
    assert!(outcome.invalidated_items.contains(&intact.local_id));
    let converged = db
        .lock()
        .unwrap()
        .resolve_path("/keep.txt")
        .unwrap()
        .unwrap();
    assert_eq!(converged.size, Some(13));
}

#[tokio::test]
async fn progressive_hydration_read_honesty_and_lease_protected_lru_eviction() {
    let tmp = tempdir().unwrap();
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();

    let payload_a: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
    let payload_b: Vec<u8> = (0..10_000).map(|i| ((i * 7) % 251) as u8).collect();

    let _a = fake.seed_file(
        None,
        "a.bin",
        "application/octet-stream",
        vec![root.clone()],
        payload_a.clone(),
        false,
    );
    let _b = fake.seed_file(
        None,
        "b.bin",
        "application/octet-stream",
        vec![root.clone()],
        payload_b.clone(),
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    // Cache cap is 12_000 bytes: fits ONE 10_000-byte file, not two!
    let cache = HydrationCache::new(
        fake.clone(),
        db.clone(),
        tmp.path().join("blobs"),
        tmp.path().join("staging"),
        12_000,
    )
    .unwrap();

    let item_a = db.lock().unwrap().resolve_path("/a.bin").unwrap().unwrap();
    let item_b = db.lock().unwrap().resolve_path("/b.bin").unwrap().unwrap();

    // Invariant 7: mid-stream failure returns Err, never truncated/zero data, and cleans staging.
    fake.set_faults(FaultConfig {
        fail_mid_stream: true,
        stream_chunk_size: 2048,
        ..Default::default()
    });
    let failing = cache.open_progressive(&item_a).await.unwrap();
    assert!(failing.wait_for_lease().await.is_err());
    assert!(!cache.is_hydrated(&item_a).unwrap());
    assert_eq!(
        std::fs::read_dir(tmp.path().join("staging"))
            .unwrap()
            .count(),
        0
    );

    // Now allow clean multi-chunk streaming and hold an active ContentLease on a.bin!
    fake.set_faults(FaultConfig {
        stream_chunk_size: 2048,
        ..Default::default()
    });
    let lease_a = cache.fetch_content_lease(&item_a).await.unwrap();
    assert_eq!(std::fs::read(lease_a.path()).unwrap(), payload_a);
    assert!(cache.is_hydrated(&item_a).unwrap());

    // Fetch b.bin while lease_a is STILL HELD: LRU eviction MUST NOT delete a.bin!
    let lease_b = cache.fetch_content_lease(&item_b).await.unwrap();
    assert_eq!(std::fs::read(lease_b.path()).unwrap(), payload_b);
    assert!(lease_a.path().exists(), "leased blob must not be evicted");
    assert!(cache.is_hydrated(&item_a).unwrap());
    assert!(cache.is_hydrated(&item_b).unwrap());

    // Drop lease_a and run eviction: now a.bin (older) is evicted while b.bin stays!
    drop(lease_a);
    let evicted = cache.evict_lru_if_needed().unwrap();
    assert_eq!(evicted, 1);
    assert!(!cache.is_hydrated(&item_a).unwrap());
    assert!(cache.is_hydrated(&item_b).unwrap());
    drop(lease_b);
}

#[tokio::test]
async fn interrupted_paginated_crawl_resumes_from_saved_next_page_token() {
    let fake = Arc::new(FakeDrive::new("oscar@oxstack.org"));
    let root = fake.root_id().to_string();
    for i in 0..5 {
        fake.seed_file(
            None,
            format!("file-{i}.txt"),
            "text/plain",
            vec![root.clone()],
            format!("body-{i}"),
            false,
        );
    }

    // Return 2 items per page, and fail right after page 1 succeeds!
    fake.set_faults(FaultConfig {
        max_list_page_size: 2,
        fail_list_after_pages: Some(1),
        ..Default::default()
    });

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");

    assert!(sync.sync_once().await.is_err());

    // Page 1's 2 items + checkpointed next_page_token ("2") must be persisted.
    let cursor = db
        .lock()
        .unwrap()
        .load_cursor("default:user")
        .unwrap()
        .unwrap();
    assert_eq!(cursor.bootstrap_state, "crawling");
    assert_eq!(cursor.next_page_token.as_deref(), Some("2"));

    // Retry resumes from page 2 (crawling only the remaining 3 items!) and emits 1 bootstrap event.
    let resumed = sync.sync_once().await.unwrap();
    assert_eq!(resumed.crawled_items, 3);

    let stats = db.lock().unwrap().stats().unwrap();
    assert_eq!(stats.dirents, 5);
    assert_eq!(stats.latest_change_seq, 1);
}
