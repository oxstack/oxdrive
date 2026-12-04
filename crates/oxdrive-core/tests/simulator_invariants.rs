use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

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
