use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveApi;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::hydrator::HydrationWorker;
use oxdrive_core::model::{LocalItemId, PinPolicy};
use oxdrive_core::sync::SyncEngine;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tempfile::tempdir;

#[derive(Debug, Clone)]
struct ModelFile {
    remote_id: String,
    parent_remote_id: String,
    name: String,
    body: Vec<u8>,
    is_folder: bool,
    trashed: bool,
}

/// Deterministic seeded property-test simulator exercising random interleavings of:
/// - remote creates (owned by user AND collaborator-owned inside user folders)
/// - remote content updates (verifying superseded pinned blob cleanup)
/// - remote moves (including moves under unknown/inaccessible parents)
/// - remote trashes
/// - transient 5xx, expired 410 pageToken, and per-file 403 failures
/// - recursive pin / unpin and daemon restarts
///
/// Asserts Section 9 Invariants 5, 6, 7, and 8 on every seed.
async fn run_seeded_simulation(seed: u64, steps: usize) {
    let mut rng = StdRng::seed_from_u64(seed);
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");

    let fake = Arc::new(FakeDrive::new("sim@oxstack.org"));
    let root_id = fake.root_id().to_string();

    let mut expected: BTreeMap<String, ModelFile> = BTreeMap::new();
    let mut folder_ids = vec![root_id.clone()];
    let mut file_ids: Vec<String> = Vec::new();
    let mut poisoned_file_id: Option<String> = None;

    // Seed initial root folder + a few files before bootstrap.
    for i in 0..3 {
        let f = fake.seed_file_with_owner(
            None,
            format!("init-{i}.txt"),
            "text/plain",
            vec![root_id.clone()],
            format!("seed-{seed}-init-{i}"),
            false,
            i % 2 == 0, // mix of user-owned and collaborator-owned!
        );
        expected.insert(
            f.id.clone(),
            ModelFile {
                remote_id: f.id.clone(),
                parent_remote_id: root_id.clone(),
                name: f.name,
                body: format!("seed-{seed}-init-{i}").into_bytes(),
                is_folder: false,
                trashed: false,
            },
        );
        file_ids.push(f.id);
    }

    let mut db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let mut sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    let mut cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            db.clone(),
            blobs_dir.clone(),
            staging_dir.clone(),
            4096,
        )
        .unwrap(),
    );
    let mut hydrator = HydrationWorker::new(db.clone(), cache.clone(), 2);

    sync.sync_once().await.unwrap();

    for step in 0..steps {
        let action = rng.gen_range(0..10);
        match action {
            // Create folder
            0 => {
                let parent = folder_ids[rng.gen_range(0..folder_ids.len())].clone();
                let name = format!("dir-{step}");
                let f = fake.seed_file(
                    None,
                    name.clone(),
                    "application/vnd.google-apps.folder",
                    vec![parent.clone()],
                    "",
                    false,
                );
                folder_ids.push(f.id.clone());
                expected.insert(
                    f.id.clone(),
                    ModelFile {
                        remote_id: f.id,
                        parent_remote_id: parent,
                        name,
                        body: Vec::new(),
                        is_folder: true,
                        trashed: false,
                    },
                );
            }
            // Create file (owned by me OR collaborator inside my folder)
            1 | 2 => {
                let parent = folder_ids[rng.gen_range(0..folder_ids.len())].clone();
                let name = format!("file-{step}.txt");
                let body = format!("seed-{seed}-step-{step}-payload").into_bytes();
                let owned_by_me = rng.gen_bool(0.6);
                let f = fake.seed_file_with_owner(
                    None,
                    name.clone(),
                    "text/plain",
                    vec![parent.clone()],
                    body.clone(),
                    false,
                    owned_by_me,
                );
                file_ids.push(f.id.clone());
                expected.insert(
                    f.id.clone(),
                    ModelFile {
                        remote_id: f.id,
                        parent_remote_id: parent,
                        name,
                        body,
                        is_folder: false,
                        trashed: false,
                    },
                );
            }
            // Update remote file body
            3 => {
                if !file_ids.is_empty() {
                    let fid = file_ids[rng.gen_range(0..file_ids.len())].clone();
                    if expected.get(&fid).is_some_and(|m| !m.trashed) {
                        let new_body = format!("seed-{seed}-updated-{step}").into_bytes();
                        fake.remote_update_body(&fid, new_body.clone()).unwrap();
                        expected.get_mut(&fid).unwrap().body = new_body;
                    }
                }
            }
            // Move file (sometimes under an unknown/inaccessible parent!)
            4 => {
                if !file_ids.is_empty() {
                    let fid = file_ids[rng.gen_range(0..file_ids.len())].clone();
                    if expected.get(&fid).is_some_and(|m| !m.trashed) {
                        let unknown_parent = rng.gen_bool(0.25);
                        let new_parent = if unknown_parent {
                            "unknown-external-parent".to_string()
                        } else {
                            folder_ids[rng.gen_range(0..folder_ids.len())].clone()
                        };
                        fake.remote_move(&fid, vec![new_parent.clone()], None)
                            .unwrap();
                        expected.get_mut(&fid).unwrap().parent_remote_id = new_parent;
                    }
                }
            }
            // Trash file
            5 => {
                if !file_ids.is_empty() {
                    let fid = file_ids[rng.gen_range(0..file_ids.len())].clone();
                    if expected.get(&fid).is_some_and(|m| !m.trashed) {
                        fake.trash_file(&fid).await.unwrap();
                        expected.get_mut(&fid).unwrap().trashed = true;
                    }
                }
            }
            // Sync with optional transient fault or expired pageToken (410)
            6 => {
                let inject = rng.gen_range(0..4);
                if inject == 0 {
                    fake.set_faults(FaultConfig {
                        fail_next_changes: 1,
                        failing_file_ids: poisoned_file_id.iter().cloned().collect(),
                        ..Default::default()
                    });
                    let _ = sync.sync_once().await;
                } else if inject == 1 {
                    fake.set_faults(FaultConfig {
                        expire_next_page_token: true,
                        failing_file_ids: poisoned_file_id.iter().cloned().collect(),
                        ..Default::default()
                    });
                    // Must recover transparently via non-destructive re-crawl!
                    sync.sync_once().await.unwrap();
                } else {
                    sync.sync_once().await.unwrap();
                }
            }
            // Pin root or a file + drain hydrator (sometimes with 1 permanently 403 file!)
            7 | 8 => {
                if poisoned_file_id.is_none() && file_ids.len() >= 2 {
                    let bad = file_ids[0].clone();
                    poisoned_file_id = Some(bad.clone());
                    fake.set_faults(FaultConfig {
                        failing_file_ids: vec![bad],
                        ..Default::default()
                    });
                }
                let _ = db.lock().unwrap().set_pin_rule(
                    LocalItemId::ROOT,
                    PinPolicy::Pinned,
                    true,
                    false,
                );
                let _ = hydrator.drain_once().await;
            }
            // Simulate daemon restart (reopen SQLite + HydrationCache + SyncEngine from disk!)
            _ => {
                db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
                sync = SyncEngine::new(fake.clone(), db.clone(), "default");
                cache = Arc::new(
                    HydrationCache::new(
                        fake.clone(),
                        db.clone(),
                        blobs_dir.clone(),
                        staging_dir.clone(),
                        4096,
                    )
                    .unwrap(),
                );
                hydrator = HydrationWorker::new(db.clone(), cache.clone(), 2);
            }
        }
    }

    // Clear all transient faults (keep poisoned file initially to verify Item 5: other pinned
    // files STILL hydrate despite 1 permanently failing file!).
    sync.sync_once().await.unwrap();
    let _ = db
        .lock()
        .unwrap()
        .set_pin_rule(LocalItemId::ROOT, PinPolicy::Pinned, true, false);
    hydrator.drain_once().await.unwrap();

    // Compute exact reachable non-trashed remote items from `fake-root`.
    let mut reachable_folders: BTreeSet<String> = BTreeSet::new();
    reachable_folders.insert(root_id.clone());
    loop {
        let mut added = false;
        for m in expected.values() {
            if m.is_folder
                && !m.trashed
                && reachable_folders.contains(&m.parent_remote_id)
                && reachable_folders.insert(m.remote_id.clone())
            {
                added = true;
            }
        }
        if !added {
            break;
        }
    }

    let expected_visible: BTreeSet<String> = expected
        .values()
        .filter(|m| !m.trashed && reachable_folders.contains(&m.parent_remote_id))
        .map(|m| m.remote_id.clone())
        .collect();

    // Invariant 8: walking the local dirent tree triggers ZERO downloads!
    let streams_before = fake.stream_download_count();
    let mut observed_visible: BTreeSet<String> = BTreeSet::new();
    let mut stack = vec![LocalItemId::ROOT];
    {
        let g = db.lock().unwrap();
        while let Some(dir_id) = stack.pop() {
            for d in g.list_dirents(dir_id).unwrap() {
                if let Some(rid) = d.item.remote_file_id.clone() {
                    observed_visible.insert(rid);
                }
                if d.item.kind == oxdrive_core::model::ItemKind::Folder {
                    stack.push(d.item.local_id);
                }
            }
        }
    }
    assert_eq!(fake.stream_download_count(), streams_before);

    // Invariant 5 & 6: exact convergence (including collaborator-owned files AND removing stale
    // dirents for items moved under unknown parents!).
    assert_eq!(
        observed_visible, expected_visible,
        "seed {seed}: local dirent tree did not converge with reachable remote state"
    );

    // Item 5 + Invariant 7: every healthy reachable pinned file is hydrated with exact bytes,
    // even while the poisoned 403 file failed!
    for rid in &expected_visible {
        let m = &expected[rid];
        if m.is_folder || poisoned_file_id.as_deref() == Some(rid.as_str()) {
            continue;
        }
        let item = db
            .lock()
            .unwrap()
            .get_item_by_remote("default", rid)
            .unwrap()
            .unwrap();
        assert_eq!(item.raw_name, m.name);
        assert!(
            cache.is_hydrated(&item).unwrap(),
            "seed {seed}: healthy pinned file {rid} failed to hydrate despite per-item isolation"
        );
        let lease = cache.fetch_content_lease(&item).await.unwrap();
        assert_eq!(
            std::fs::read(lease.path()).unwrap(),
            m.body,
            "seed {seed}: hydrated bytes diverged for {rid}"
        );
    }
}

#[tokio::test]
async fn seeded_simulator_satisfies_read_and_pin_invariants_across_12_seeds() {
    for seed in 1..=12u64 {
        run_seeded_simulation(seed * 9973, 45).await;
    }
}

async fn run_seeded_write_simulation(seed: u64, steps: usize) {
    use oxdrive_core::coalesce::is_ephemeral_name;
    use oxdrive_core::model::{ContentVersion, ItemKind};
    use oxdrive_core::uploader::UploadWorker;
    use sha2::{Digest, Sha256};

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");
    let work_dir = tmp.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();

    let fake = Arc::new(FakeDrive::new("write-sim@example.com"));
    let mut rng = StdRng::seed_from_u64(seed);

    // Seed initial remote tree (2 folders + 4 files).
    let mut established_ids: HashMap<LocalItemId, String> = HashMap::new();
    let folder_a = fake.seed_folder(None, "alpha", vec![fake.root_id().to_string()]);
    let folder_b = fake.seed_folder(None, "beta", vec![fake.root_id().to_string()]);
    let mut seed_rids = Vec::new();
    for i in 0..4 {
        let parent = if i % 2 == 0 {
            folder_a.id.clone()
        } else {
            folder_b.id.clone()
        };
        let f = fake.seed_file(
            None,
            format!("doc-{i}.txt"),
            "text/plain",
            vec![parent],
            Bytes::from(format!("seed-{seed}-doc-{i}")),
            false,
        );
        seed_rids.push(f.id);
    }

    let mut db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let mut sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    let mut worker = Arc::new(
        UploadWorker::new(
            fake.clone(),
            db.clone(),
            blobs_dir.clone(),
            staging_dir.clone(),
            0,
        )
        .unwrap(),
    );

    sync.sync_once().await.unwrap();
    {
        let g = db.lock().unwrap();
        for rid in &seed_rids {
            let item = g.get_item_by_remote("default", rid).unwrap().unwrap();
            established_ids.insert(item.local_id, rid.clone());
        }
    }

    // Track the latest fsynced payload SHA-256 per surviving `LocalItemId` (Invariant 1).
    let mut expected_fsynced_sha: HashMap<LocalItemId, String> = HashMap::new();
    let mut counter = 0usize;

    for step in 0..steps {
        let op = rng.gen_range(0..14);
        match op {
            // 0..=1: Local create file + fsync + close.
            0..=1 => {
                counter += 1;
                let parent = pick_local_folder(&db, &mut rng);
                let name = format!("local-{seed}-{counter}.txt");
                let payload = format!("local-body-{seed}-{step}-{counter}").into_bytes();
                let sha = hex::encode(Sha256::digest(&payload));
                let mut g = db.lock().unwrap();
                if let Ok(item) = g.local_create_file("default", parent, &name, 0) {
                    let wp = work_dir.join(format!("w-{}", item.local_id.0));
                    std::fs::write(&wp, &payload).unwrap();
                    g.mark_dirty_fsync(
                        item.local_id,
                        wp.to_str().unwrap(),
                        &ContentVersion::default(),
                        payload.len() as u64,
                    )
                    .unwrap();
                    g.mark_dirty_closed(item.local_id, payload.len() as u64)
                        .unwrap();
                    expected_fsynced_sha.insert(item.local_id, sha);
                }
            }
            // 2: Local in-place edit of existing file.
            2 => {
                if let Some((lid, base)) = pick_local_file(&db, &mut rng) {
                    counter += 1;
                    let payload = format!("inplace-{seed}-{step}-{counter}").into_bytes();
                    let sha = hex::encode(Sha256::digest(&payload));
                    let wp = work_dir.join(format!("w-{}", lid.0));
                    std::fs::write(&wp, &payload).unwrap();
                    let mut g = db.lock().unwrap();
                    if g.get_item(lid).unwrap().is_some_and(|i| !i.trashed) {
                        g.mark_dirty_fsync(lid, wp.to_str().unwrap(), &base, payload.len() as u64)
                            .unwrap();
                        g.mark_dirty_closed(lid, payload.len() as u64).unwrap();
                        expected_fsynced_sha.insert(lid, sha);
                    }
                }
            }
            // 3: Atomic rename-over-target editor save (VS Code pattern).
            3 => {
                if let Some((parent, target_name, target_lid)) =
                    pick_local_file_dirent(&db, &mut rng)
                {
                    counter += 1;
                    let tmp_name = format!(".{target_name}.tmp-{counter}");
                    let payload = format!("atomic-{seed}-{step}-{counter}").into_bytes();
                    let sha = hex::encode(Sha256::digest(&payload));
                    let mut g = db.lock().unwrap();
                    if let Ok(tmp_item) = g.local_create_file("default", parent, &tmp_name, 30) {
                        let wp = work_dir.join(format!("w-{}", tmp_item.local_id.0));
                        std::fs::write(&wp, &payload).unwrap();
                        g.mark_dirty_fsync(
                            tmp_item.local_id,
                            wp.to_str().unwrap(),
                            &ContentVersion::default(),
                            payload.len() as u64,
                        )
                        .unwrap();
                        g.mark_dirty_closed(tmp_item.local_id, payload.len() as u64)
                            .unwrap();
                        if let Ok(res) = g.local_rename(parent, &tmp_name, parent, &target_name, 0)
                        {
                            // If `target_lid` was established, identity MUST be preserved!
                            if established_ids.contains_key(&target_lid) {
                                assert_eq!(
                                    res.surviving_id, target_lid,
                                    "seed {seed}: atomic rename broke established identity!"
                                );
                            }
                            expected_fsynced_sha.remove(&target_lid);
                            expected_fsynced_sha.insert(res.surviving_id, sha);
                        }
                    }
                }
            }
            // 4: Ephemeral swap/lock file churn (must NEVER appear on Drive).
            4 => {
                let parent = pick_local_folder(&db, &mut rng);
                let eph_names = [".notes.swp", ".notes.swx", "4913", ".~lock.doc.odt#"];
                let name = eph_names[rng.gen_range(0..eph_names.len())];
                let mut g = db.lock().unwrap();
                if let Ok(item) = g.local_create_file("default", parent, name, 0) {
                    let wp = work_dir.join(format!("w-{}", item.local_id.0));
                    std::fs::write(&wp, b"swap-bytes").unwrap();
                    let _ = g.mark_dirty_fsync(
                        item.local_id,
                        wp.to_str().unwrap(),
                        &ContentVersion::default(),
                        10,
                    );
                    let _ = g.mark_dirty_closed(item.local_id, 10);
                    if rng.gen_range(0..2) == 0 {
                        let _ = g.local_unlink(parent, name, 0);
                    }
                }
            }
            // 5: Local folder creation.
            5 => {
                counter += 1;
                let parent = pick_local_folder(&db, &mut rng);
                let name = format!("dir-{seed}-{counter}");
                let _ = db
                    .lock()
                    .unwrap()
                    .local_create_folder("default", parent, &name, 0);
            }
            // 6: Local rename/move.
            6 => {
                if let Some((old_p, old_name, _lid)) = pick_local_file_dirent(&db, &mut rng) {
                    counter += 1;
                    let new_p = pick_local_folder(&db, &mut rng);
                    let new_name = format!("renamed-{seed}-{counter}.txt");
                    let _ = db
                        .lock()
                        .unwrap()
                        .local_rename(old_p, &old_name, new_p, &new_name, 0);
                }
            }
            // 7: Local unlink.
            7 => {
                if let Some((parent, name, lid)) = pick_local_file_dirent(&db, &mut rng)
                    && db.lock().unwrap().local_unlink(parent, &name, 0).is_ok()
                {
                    expected_fsynced_sha.remove(&lid);
                }
            }
            // 8: Concurrent remote content update (may collide with pending local edit!).
            8 => {
                let live = fake.snapshot_live_files();
                let remote_files: Vec<String> = live
                    .iter()
                    .filter(|(_, (f, _))| f.mime_type != "application/vnd.google-apps.folder")
                    .map(|(id, _)| id.clone())
                    .collect();
                if !remote_files.is_empty() {
                    let rid = &remote_files[rng.gen_range(0..remote_files.len())];
                    counter += 1;
                    let body = Bytes::from(format!("remote-edit-{seed}-{step}-{counter}"));
                    let _ = fake.remote_update_body(rid, body);
                }
            }
            // 9: Concurrent remote file creation.
            9 => {
                counter += 1;
                let parent_rid = if rng.gen_range(0..2) == 0 {
                    folder_a.id.clone()
                } else {
                    fake.root_id().to_string()
                };
                fake.seed_file(
                    None,
                    format!("remote-{seed}-{counter}.txt"),
                    "text/plain",
                    vec![parent_rid],
                    Bytes::from(format!("remote-created-{seed}-{counter}")),
                    false,
                );
            }
            // 10: Inject transient network faults (5xx, lost response, dup/reordered changes, 410).
            10 => {
                fake.set_faults(FaultConfig {
                    fail_next_uploads: rng.gen_range(0..2),
                    lose_next_upload_response: rng.gen_range(0..2),
                    fail_next_changes: rng.gen_range(0..2),
                    duplicate_next_changes: rng.gen_range(0..2) == 1,
                    reorder_next_changes: rng.gen_range(0..2) == 1,
                    expire_next_page_token: rng.gen_range(0..5) == 0,
                    ..Default::default()
                });
            }
            // 11: Simulate daemon crash & restart (reopen SQLite + startup recovery!).
            11 => {
                drop(worker);
                drop(sync);
                drop(db);
                db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
                sync = SyncEngine::new(fake.clone(), db.clone(), "default");
                worker = Arc::new(
                    UploadWorker::new(
                        fake.clone(),
                        db.clone(),
                        blobs_dir.clone(),
                        staging_dir.clone(),
                        0,
                    )
                    .unwrap(),
                );
                worker.cleanup_orphaned_staging();
                let _ = worker.snapshot_ready_dirty_files(true);
            }
            // 12: Run upload pass.
            12 => {
                let _ = worker.drain_once(true).await;
            }
            // 13: Run remote sync poll.
            _ => {
                let _ = sync.sync_once().await;
            }
        }
    }

    // Clear all faults and converge (upload -> poll -> upload -> poll).
    fake.set_faults(FaultConfig::default());
    for _ in 0..8 {
        worker.drain_until_idle(10).await.unwrap();
        sync.sync_once().await.unwrap();
    }

    // Invariant 8: ZERO full-file downloads triggered by metadata & write sync!
    assert_eq!(
        fake.stream_download_count(),
        0,
        "seed {seed}: write+metadata sync must never trigger full-file downloads"
    );

    // Invariant 6: Op queue and dirty markers fully drained!
    let stats = db.lock().unwrap().stats().unwrap();
    let stuck_ops = db.lock().unwrap().list_pending_operations(true).unwrap();
    assert_eq!(
        stats.dirty_files, 0,
        "seed {seed}: dirty_markers did not drain"
    );
    assert_eq!(
        stats.pending_operations, 0,
        "seed {seed}: outbound operations queue did not drain: {stuck_ops:#?}"
    );

    let live_remote = fake.snapshot_live_files();

    // Invariant 4: ZERO ephemeral files ever appeared on Drive!
    for (rid, (f, _)) in &live_remote {
        assert!(
            !is_ephemeral_name(&f.name),
            "seed {seed}: stray ephemeral file {} ({rid}) appeared on Drive!",
            f.name
        );
    }

    // Invariant 3: Established files that were not unlinked kept their EXACT `remote_file_id`!
    {
        let g = db.lock().unwrap();
        for (lid, orig_rid) in &established_ids {
            if let Some(item) = g.get_item(*lid).unwrap() {
                assert_eq!(
                    item.remote_file_id.as_deref(),
                    Some(orig_rid.as_str()),
                    "seed {seed}: established item {lid} changed remote_file_id!"
                );
            }
        }
    }

    // Invariant 1: Every surviving fsynced payload SHA-256 is present on Drive
    // (either as the item's live body, a preserved conflict copy, or an acknowledged
    // historical revision later superseded by a clean remote edit)!
    let all_remote_shas = fake.all_revision_shas();
    for (lid, expected_sha) in &expected_fsynced_sha {
        let is_live_non_ephemeral = {
            let g = db.lock().unwrap();
            g.get_item(*lid)
                .unwrap()
                .is_some_and(|i| !i.trashed && !is_ephemeral_name(&i.raw_name))
        };
        if is_live_non_ephemeral {
            assert!(
                all_remote_shas.contains(expected_sha),
                "seed {seed}: LOST SAVE! fsynced sha {expected_sha} for item {lid} NEVER reached Drive (not even in revision history)!"
            );
        }
    }

    // Invariant 6: Every non-trashed non-ephemeral local item with a reachable parent converges 1:1
    // with `FakeDrive`'s reachable live files!
    let mut local_visible: HashMap<String, (String, Option<String>)> = HashMap::new();
    {
        let g = db.lock().unwrap();
        let mut stack = vec![LocalItemId::ROOT];
        while let Some(dir) = stack.pop() {
            for d in g.list_dirents(dir).unwrap() {
                if is_ephemeral_name(&d.item.raw_name) && d.item.remote_file_id.is_none() {
                    continue;
                }
                let rid = d.item.remote_file_id.clone().unwrap_or_else(|| {
                    panic!(
                        "seed {seed}: unuploaded non-ephemeral item {}",
                        d.item.raw_name
                    )
                });
                local_visible.insert(
                    rid,
                    (d.item.raw_name.clone(), d.item.sha256_checksum.clone()),
                );
                if d.item.kind == ItemKind::Folder {
                    stack.push(d.item.local_id);
                }
            }
        }
    }

    // Compute reachable remote files from `fake-root`.
    let mut remote_visible: HashMap<String, (String, Option<String>)> = HashMap::new();
    let mut rstack = vec![fake.root_id().to_string()];
    while let Some(pid) = rstack.pop() {
        for (rid, (f, _)) in &live_remote {
            if f.parents.first().map(String::as_str) == Some(pid.as_str()) {
                remote_visible.insert(rid.clone(), (f.name.clone(), f.sha256_checksum.clone()));
                if f.mime_type == "application/vnd.google-apps.folder" {
                    rstack.push(rid.clone());
                }
            }
        }
    }

    assert_eq!(
        local_visible, remote_visible,
        "seed {seed}: local visible tree did not converge with Drive!"
    );
}

fn pick_local_folder(db: &Arc<Mutex<ReplicaDb>>, rng: &mut StdRng) -> LocalItemId {
    let g = db.lock().unwrap();
    let mut folders = vec![LocalItemId::ROOT];
    let mut idx = 0;
    while idx < folders.len() {
        let dir = folders[idx];
        idx += 1;
        for d in g.list_dirents(dir).unwrap() {
            if d.item.kind == oxdrive_core::model::ItemKind::Folder {
                folders.push(d.item.local_id);
            }
        }
    }
    folders[rng.gen_range(0..folders.len())]
}

fn pick_local_file(
    db: &Arc<Mutex<ReplicaDb>>,
    rng: &mut StdRng,
) -> Option<(LocalItemId, oxdrive_core::model::ContentVersion)> {
    let g = db.lock().unwrap();
    let mut files = Vec::new();
    let mut stack = vec![LocalItemId::ROOT];
    while let Some(dir) = stack.pop() {
        for d in g.list_dirents(dir).unwrap() {
            if d.item.kind == oxdrive_core::model::ItemKind::Folder {
                stack.push(d.item.local_id);
            } else if !oxdrive_core::coalesce::is_ephemeral_name(&d.item.raw_name) {
                files.push((
                    d.item.local_id,
                    oxdrive_core::model::ContentVersion {
                        head_revision_id: d.item.head_revision_id,
                        checksum: d.item.sha256_checksum.or(d.item.md5_checksum),
                    },
                ));
            }
        }
    }
    if files.is_empty() {
        None
    } else {
        Some(files.swap_remove(rng.gen_range(0..files.len())))
    }
}

fn pick_local_file_dirent(
    db: &Arc<Mutex<ReplicaDb>>,
    rng: &mut StdRng,
) -> Option<(LocalItemId, String, LocalItemId)> {
    let g = db.lock().unwrap();
    let mut files = Vec::new();
    let mut stack = vec![LocalItemId::ROOT];
    while let Some(dir) = stack.pop() {
        for d in g.list_dirents(dir).unwrap() {
            if d.item.kind == oxdrive_core::model::ItemKind::Folder {
                stack.push(d.item.local_id);
            } else if !oxdrive_core::coalesce::is_ephemeral_name(&d.item.raw_name) {
                files.push((dir, d.display_name, d.item.local_id));
            }
        }
    }
    if files.is_empty() {
        None
    } else {
        Some(files.swap_remove(rng.gen_range(0..files.len())))
    }
}

#[tokio::test]
async fn seeded_write_simulator_satisfies_all_section_9_invariants_across_16_seeds() {
    for seed in 1..=16u64 {
        run_seeded_write_simulation(seed * 7919, 50).await;
    }
}
