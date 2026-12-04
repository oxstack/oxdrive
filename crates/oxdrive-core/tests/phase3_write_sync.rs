use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use oxdrive_core::coalesce::is_ephemeral_name;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::model::{ContentVersion, LocalItemId};
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::{CrashFailpoint, UploadWorker};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tempfile::tempdir;

#[derive(Debug, Deserialize)]
struct TraceRecord {
    op: String,
    #[serde(default)]
    ino: Option<u64>,
    #[serde(default)]
    parent: Option<u64>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    new_parent: Option<u64>,
    #[serde(default)]
    new_name: Option<String>,
    #[serde(default)]
    size: Option<u64>,
}

async fn setup_env() -> (
    tempfile::TempDir,
    Arc<FakeDrive>,
    Arc<Mutex<ReplicaDb>>,
    Arc<UploadWorker>,
    SyncEngine,
    PathBuf,
) {
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");
    let work_dir = tmp.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();

    let drive = Arc::new(FakeDrive::new("phase3@example.com"));
    let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let sync = SyncEngine::new(drive.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    let worker =
        Arc::new(UploadWorker::new(drive.clone(), db.clone(), blobs_dir, staging_dir, 0).unwrap());
    (tmp, drive, db, worker, sync, work_dir)
}

/// Replays a recorded FUSE3 op-trace NDJSON file against `ReplicaDb` coalescer + `UploadWorker`,
/// asserting Section 9 Invariants 1, 3, and 4 (no lost save, identity preserved, no stray remote files).
async fn replay_trace_file(trace_path: &std::path::Path, final_payload: &[u8]) {
    let (_tmp, drive, db, worker, sync, work_dir) = setup_env().await;

    let seeded = drive.seed_file(
        None,
        "report.txt",
        "text/plain",
        vec![drive.root_id().to_string()],
        Bytes::from_static(b"initial report content\n"),
        false,
    );
    sync.sync_once().await.unwrap();

    let report_item = db
        .lock()
        .unwrap()
        .resolve_path("/report.txt")
        .unwrap()
        .expect("report.txt synced");
    let orig_remote_id = seeded.id.clone();

    // Map trace inode numbers to ReplicaDb LocalItemId.
    let mut ino_map: HashMap<u64, LocalItemId> = HashMap::new();
    ino_map.insert(1, LocalItemId::ROOT);
    ino_map.insert(2, report_item.local_id);

    // Track last created name so we can map `create` -> returned `LocalItemId`.
    let raw = std::fs::read_to_string(trace_path).expect("read trace file");
    let mut next_trace_ino: u64 = 3;

    // First pass: map any pre-existing lookup of report.txt and replay every mutation.
    let mut created_by_name: HashMap<String, LocalItemId> = HashMap::new();
    created_by_name.insert("report.txt".into(), report_item.local_id);

    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        let rec: TraceRecord = serde_json::from_str(line).expect("parse trace json");
        match rec.op.as_str() {
            "create" => {
                let parent = rec
                    .parent
                    .and_then(|p| ino_map.get(&p).copied())
                    .unwrap_or(LocalItemId::ROOT);
                let name = rec.name.as_deref().unwrap();
                let item = db
                    .lock()
                    .unwrap()
                    .local_create_file("default", parent, name, 30)
                    .unwrap();
                created_by_name.insert(name.to_string(), item.local_id);
                // In atomic-rename-save.ndjson, the newly created temp file got ino 2 because
                // trace ran in an empty scratch dir; bind both the next ino and lookup by name.
                if name != "report.txt" && trace_path.ends_with("atomic-rename-save.ndjson") {
                    ino_map.insert(2, item.local_id);
                } else {
                    ino_map.insert(next_trace_ino, item.local_id);
                    next_trace_ino += 1;
                }
            }
            "write" => {
                if let Some(ino) = rec.ino
                    && let Some(&lid) = ino_map.get(&ino)
                {
                    let wp = work_dir.join(format!("work-{}", lid.0));
                    std::fs::write(&wp, final_payload).unwrap();
                }
            }
            "fsync" => {
                if let Some(ino) = rec.ino
                    && let Some(&lid) = ino_map.get(&ino)
                {
                    let wp = work_dir.join(format!("work-{}", lid.0));
                    if !wp.exists() {
                        std::fs::write(&wp, final_payload).unwrap();
                    }
                    let mut db_g = db.lock().unwrap();
                    if let Some(item) = db_g.get_item(lid).unwrap() {
                        let base = ContentVersion {
                            head_revision_id: item.head_revision_id,
                            checksum: item.sha256_checksum.or(item.md5_checksum),
                        };
                        db_g.mark_dirty_fsync(
                            lid,
                            wp.to_str().unwrap(),
                            &base,
                            final_payload.len() as u64,
                        )
                        .unwrap();
                    }
                }
            }
            "release" => {
                if let Some(ino) = rec.ino
                    && let Some(&lid) = ino_map.get(&ino)
                {
                    let wp = work_dir.join(format!("work-{}", lid.0));
                    if wp.exists() {
                        let sz = std::fs::metadata(&wp).unwrap().len();
                        let _ = db.lock().unwrap().mark_dirty_closed(lid, sz);
                    }
                }
            }
            "rename" => {
                let old_p = rec
                    .parent
                    .and_then(|p| ino_map.get(&p).copied())
                    .unwrap_or(LocalItemId::ROOT);
                let new_p = rec
                    .new_parent
                    .and_then(|p| ino_map.get(&p).copied())
                    .unwrap_or(LocalItemId::ROOT);
                let old_name = rec.name.as_deref().unwrap();
                let new_name = rec.new_name.as_deref().unwrap();
                db.lock()
                    .unwrap()
                    .local_rename(old_p, old_name, new_p, new_name, 30)
                    .unwrap();
            }
            "unlink" => {
                let parent = rec
                    .parent
                    .and_then(|p| ino_map.get(&p).copied())
                    .unwrap_or(LocalItemId::ROOT);
                let name = rec.name.as_deref().unwrap();
                let _ = db.lock().unwrap().local_unlink(parent, name, 30);
            }
            "setattr" => {
                if let Some(0) = rec.size
                    && let Some(ino) = rec.ino
                    && let Some(&lid) = ino_map.get(&ino)
                {
                    let wp = work_dir.join(format!("work-{}", lid.0));
                    std::fs::write(&wp, b"").unwrap();
                }
            }
            _ => {}
        }
    }

    // Drain outbound queue (simulating settle window expiry / `oxdrive sync --wait`).
    worker.drain_until_idle(10).await.unwrap();
    sync.sync_once().await.unwrap();

    // Invariant 3 & 4: EXACTLY ONE live file on Drive (`report.txt`), with the ORIGINAL Drive ID!
    let live = drive.snapshot_live_files();
    assert_eq!(
        live.len(),
        1,
        "trace {} produced stray remote files: {:?}",
        trace_path.display(),
        live.values().map(|(f, _)| &f.name).collect::<Vec<_>>()
    );
    let (file, body) = live
        .get(&orig_remote_id)
        .expect("original Drive ID preserved");
    assert_eq!(file.name, "report.txt");
    assert_eq!(
        body.as_ref(),
        final_payload,
        "saved bytes lost for trace {}",
        trace_path.display()
    );
}

#[tokio::test]
async fn replays_every_committed_editor_trace_preserving_id_and_zero_strays() {
    let traces_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/traces");
    let mut trace_files: Vec<PathBuf> = std::fs::read_dir(&traces_dir)
        .expect("read tests/traces")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("ndjson"))
        .collect();
    trace_files.sort();
    assert!(
        trace_files.len() >= 4,
        "expected committed .ndjson traces in tests/traces/"
    );

    for path in trace_files {
        let payload = format!("saved-from-{}", path.file_name().unwrap().to_string_lossy());
        replay_trace_file(&path, payload.as_bytes()).await;
    }
}

#[tokio::test]
async fn vim_backup_rename_and_libreoffice_lock_preserve_drive_id_with_zero_strays() {
    let (_tmp, drive, db, worker, sync, work_dir) = setup_env().await;

    let seeded = drive.seed_file(
        None,
        "notes.odt",
        "application/vnd.oasis.opendocument.text",
        vec![drive.root_id().to_string()],
        Bytes::from_static(b"v1"),
        false,
    );
    sync.sync_once().await.unwrap();

    // 1. LibreOffice creates lock file `.~lock.notes.odt#` (ephemeral even past settle window!).
    {
        let mut g = db.lock().unwrap();
        let lock = g
            .local_create_file("default", LocalItemId::ROOT, ".~lock.notes.odt#", 0)
            .unwrap();
        let lock_wp = work_dir.join(format!("work-{}", lock.local_id.0));
        std::fs::write(&lock_wp, b"oscar,host,1234").unwrap();
        g.mark_dirty_fsync(
            lock.local_id,
            lock_wp.to_str().unwrap(),
            &ContentVersion::default(),
            15,
        )
        .unwrap();
        g.mark_dirty_closed(lock.local_id, 15).unwrap();
    }
    // Even draining right now while lock file exists must NEVER upload `.~lock.notes.odt#`!
    worker.drain_until_idle(5).await.unwrap();
    assert_eq!(drive.snapshot_live_files().len(), 1);

    // 2. Vim `backupcopy=no` save: probe `4913`, `rename(notes.odt -> notes.odt~)`,
    //    `create(notes.odt)`, write, fsync, close, `unlink(notes.odt~)`, `unlink(.~lock.notes.odt#)`.
    {
        let mut g = db.lock().unwrap();
        let _probe = g
            .local_create_file("default", LocalItemId::ROOT, "4913", 30)
            .unwrap();
        g.local_unlink(LocalItemId::ROOT, "4913", 30).unwrap();

        g.local_rename(
            LocalItemId::ROOT,
            "notes.odt",
            LocalItemId::ROOT,
            "notes.odt~",
            30,
        )
        .unwrap();
        let recreated = g
            .local_create_file("default", LocalItemId::ROOT, "notes.odt", 30)
            .unwrap();
        // MUST have preserved the established Drive ID!
        assert_eq!(
            recreated.remote_file_id.as_deref(),
            Some(seeded.id.as_str())
        );

        let wp = work_dir.join(format!("work-{}", recreated.local_id.0));
        std::fs::write(&wp, b"v2-from-vim-backup-rename").unwrap();
        let base = ContentVersion {
            head_revision_id: recreated.head_revision_id.clone(),
            checksum: recreated.sha256_checksum.clone(),
        };
        g.mark_dirty_fsync(recreated.local_id, wp.to_str().unwrap(), &base, 25)
            .unwrap();
        g.mark_dirty_closed(recreated.local_id, 25).unwrap();

        g.local_unlink(LocalItemId::ROOT, "notes.odt~", 30).unwrap();
        g.local_unlink(LocalItemId::ROOT, ".~lock.notes.odt#", 30)
            .unwrap();
    }

    worker.drain_until_idle(10).await.unwrap();
    sync.sync_once().await.unwrap();

    let live = drive.snapshot_live_files();
    assert_eq!(live.len(), 1, "no stray backup/lock/probe files on Drive");
    let (file, body) = live
        .get(&seeded.id)
        .expect("original remote_file_id intact");
    assert_eq!(file.name, "notes.odt");
    assert_eq!(body.as_ref(), b"v2-from-vim-backup-rename");
    assert!(live.values().all(|(f, _)| !is_ephemeral_name(&f.name)));
}

#[tokio::test]
async fn pre_upload_divergence_and_interleaved_no_cas_race_both_preserve_all_data() {
    let (_tmp, drive, db, worker, sync, work_dir) = setup_env().await;

    let f1 = drive.seed_file(
        None,
        "shared.txt",
        "text/plain",
        vec![drive.root_id().to_string()],
        Bytes::from_static(b"base-1"),
        false,
    );
    let f2 = drive.seed_file(
        None,
        "race.txt",
        "text/plain",
        vec![drive.root_id().to_string()],
        Bytes::from_static(b"base-2"),
        false,
    );
    sync.sync_once().await.unwrap();

    // Case 1: Pre-upload divergence — remote updates `f1` before our upload starts.
    let item1 = db
        .lock()
        .unwrap()
        .resolve_path("/shared.txt")
        .unwrap()
        .unwrap();
    {
        let wp = work_dir.join("work-1");
        std::fs::write(&wp, b"local-edit-1").unwrap();
        let base = ContentVersion {
            head_revision_id: item1.head_revision_id.clone(),
            checksum: item1.sha256_checksum.clone(),
        };
        let mut g = db.lock().unwrap();
        g.mark_dirty_fsync(item1.local_id, wp.to_str().unwrap(), &base, 12)
            .unwrap();
        g.mark_dirty_closed(item1.local_id, 12).unwrap();
    }
    drive
        .remote_update_body(&f1.id, Bytes::from_static(b"remote-edit-1"))
        .unwrap();

    // Case 2: No-CAS race window — remote updates `f2` AFTER pre-upload `files.get` and
    // BEFORE `commit_resumable_upload` commits!
    let item2 = db
        .lock()
        .unwrap()
        .resolve_path("/race.txt")
        .unwrap()
        .unwrap();
    {
        let wp = work_dir.join("work-2");
        std::fs::write(&wp, b"local-race-edit").unwrap();
        let base = ContentVersion {
            head_revision_id: item2.head_revision_id.clone(),
            checksum: item2.sha256_checksum.clone(),
        };
        let mut g = db.lock().unwrap();
        g.mark_dirty_fsync(item2.local_id, wp.to_str().unwrap(), &base, 15)
            .unwrap();
        g.mark_dirty_closed(item2.local_id, 15).unwrap();
    }
    drive.set_faults(FaultConfig {
        interleave_remote_write: Some((f2.id.clone(), Bytes::from_static(b"interleaved-remote-2"))),
        ..Default::default()
    });

    let stats = worker.drain_until_idle(10).await.unwrap();
    assert_eq!(stats.conflicts, 2, "both conflict modes must be detected");
    sync.sync_once().await.unwrap();

    // Verify Case 1: remote edit stays on original `f1`, local edit saved in conflict copy!
    assert_eq!(
        drive.get_body(&f1.id).unwrap().as_ref(),
        b"remote-edit-1",
        "must not overwrite concurrent remote edit"
    );
    // Verify Case 2: our upload landed on `f2`, AND interleaved remote revision recovered to conflict copy!
    assert_eq!(drive.get_body(&f2.id).unwrap().as_ref(), b"local-race-edit");

    let live = drive.snapshot_live_files();
    assert_eq!(live.len(), 4, "2 originals + 2 conflict copies");
    let all_bodies: Vec<&[u8]> = live.values().map(|(_, b)| b.as_ref()).collect();
    assert!(all_bodies.contains(&b"local-edit-1".as_slice()));
    assert!(all_bodies.contains(&b"remote-edit-1".as_slice()));
    assert!(all_bodies.contains(&b"local-race-edit".as_slice()));
    assert!(all_bodies.contains(&b"interleaved-remote-2".as_slice()));

    let conflicts = db.lock().unwrap().list_conflicts(false).unwrap();
    assert_eq!(conflicts.len(), 2);
}

#[tokio::test]
async fn lost_response_retries_and_parent_folder_dependencies_are_idempotent() {
    let (_tmp, drive, db, worker, sync, work_dir) = setup_env().await;

    // Create nested folder `proj/sub` and file `proj/sub/main.rs` locally.
    let (file_id, work_path) = {
        let mut g = db.lock().unwrap();
        let proj = g
            .local_create_folder("default", LocalItemId::ROOT, "proj", 0)
            .unwrap();
        let sub = g
            .local_create_folder("default", proj.local_id, "sub", 0)
            .unwrap();
        let file = g
            .local_create_file("default", sub.local_id, "main.rs", 0)
            .unwrap();
        let wp = work_dir.join("main.rs");
        std::fs::write(&wp, b"fn main() {}").unwrap();
        g.mark_dirty_fsync(
            file.local_id,
            wp.to_str().unwrap(),
            &ContentVersion::default(),
            12,
        )
        .unwrap();
        g.mark_dirty_closed(file.local_id, 12).unwrap();
        (file.local_id, wp)
    };

    // Inject lost responses on EVERY create call (3 creates: proj, sub, main.rs)!
    drive.set_faults(FaultConfig {
        lose_next_upload_response: 3,
        ..Default::default()
    });

    // First few passes fail with lost responses, then retries reconcile via pregenerated IDs!
    for _ in 0..8 {
        let _ = worker.drain_once(true).await;
    }

    // Now edit `main.rs` and lose the upload_content response too!
    {
        std::fs::write(&work_path, b"fn main() { println!(\"v2\"); }").unwrap();
        let mut g = db.lock().unwrap();
        let item = g.get_item(file_id).unwrap().unwrap();
        let base = ContentVersion {
            head_revision_id: item.head_revision_id,
            checksum: item.sha256_checksum,
        };
        g.mark_dirty_fsync(file_id, work_path.to_str().unwrap(), &base, 29)
            .unwrap();
        g.mark_dirty_closed(file_id, 29).unwrap();
    }
    drive.set_faults(FaultConfig {
        lose_next_upload_response: 1,
        ..Default::default()
    });
    for _ in 0..5 {
        let _ = worker.drain_once(true).await;
    }
    sync.sync_once().await.unwrap();

    // ZERO duplicates, ZERO spurious conflicts, exact nested hierarchy!
    assert_eq!(db.lock().unwrap().list_conflicts(false).unwrap().len(), 0);
    let live = drive.snapshot_live_files();
    assert_eq!(live.len(), 3, "exact 2 folders + 1 file, zero duplicates");
    let main_item = db
        .lock()
        .unwrap()
        .resolve_path("/proj/sub/main.rs")
        .unwrap()
        .expect("resolved /proj/sub/main.rs");
    let rid = main_item.remote_file_id.unwrap();
    assert_eq!(
        drive.get_body(&rid).unwrap().as_ref(),
        b"fn main() { println!(\"v2\"); }"
    );
}

#[tokio::test]
async fn kill_at_every_commit_and_upload_failpoint_recovers_every_fsynced_save() {
    let all_points = [
        CrashFailpoint::AfterStageWrite,
        CrashFailpoint::AfterStageFsync,
        CrashFailpoint::AfterBlobRename,
        CrashFailpoint::AfterDirFsync,
        CrashFailpoint::AfterPregenId,
        CrashFailpoint::AfterUploadCommitBeforeDbAck,
    ];

    for fp in all_points {
        let tmp = tempdir().unwrap();
        let db_path = tmp.path().join("replica.sqlite");
        let blobs_dir = tmp.path().join("blobs");
        let staging_dir = tmp.path().join("staging");
        let work_dir = tmp.path().join("work");
        std::fs::create_dir_all(&work_dir).unwrap();

        let drive = Arc::new(FakeDrive::new("crash@example.com"));
        let payload = format!("crash-safe-bytes-{fp:?}");

        // Boot 1: fsync a new file, arm failpoint, run one pass until crash.
        {
            let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
            let sync = SyncEngine::new(drive.clone(), db.clone(), "default");
            sync.sync_once().await.unwrap();

            let file = db
                .lock()
                .unwrap()
                .local_create_file("default", LocalItemId::ROOT, "important.txt", 0)
                .unwrap();
            let wp = work_dir.join("important.txt");
            std::fs::write(&wp, payload.as_bytes()).unwrap();
            // Intentionally do NOT call `mark_dirty_closed`: simulates daemon crash right
            // after editor `fsync` before `close`!
            db.lock()
                .unwrap()
                .mark_dirty_fsync(
                    file.local_id,
                    wp.to_str().unwrap(),
                    &ContentVersion::default(),
                    payload.len() as u64,
                )
                .unwrap();

            let worker = UploadWorker::new(
                drive.clone(),
                db.clone(),
                blobs_dir.clone(),
                staging_dir.clone(),
                0,
            )
            .unwrap();
            worker.set_failpoint(Some(fp));
            let _ = worker.drain_once(true).await;
            // Simulated hard kill: drop worker & DB handles!
        }

        // Boot 2: fresh DB + UploadWorker after crash; startup cleanup + forced recovery + drain!
        {
            let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
            let sync = SyncEngine::new(drive.clone(), db.clone(), "default");
            let worker =
                UploadWorker::new(drive.clone(), db.clone(), blobs_dir, staging_dir, 0).unwrap();
            worker.cleanup_orphaned_staging();
            worker.drain_until_idle(10).await.unwrap();
            sync.sync_once().await.unwrap();

            let live = drive.snapshot_live_files();
            assert_eq!(
                live.len(),
                1,
                "failpoint {fp:?} must recover with exactly 1 remote file (zero duplicates)"
            );
            let (f, body) = live.values().next().unwrap();
            assert_eq!(f.name, "important.txt");
            assert_eq!(
                body.as_ref(),
                payload.as_bytes(),
                "failpoint {fp:?} lost fsynced bytes!"
            );
            let st = db.lock().unwrap().stats().unwrap();
            assert_eq!(st.dirty_files, 0);
            assert_eq!(st.pending_operations, 0);
        }
    }
}

#[tokio::test]
async fn concurrent_newer_generation_rebases_cleanly_without_self_conflict() {
    let (_tmp, drive, db, worker, sync, work_dir) = setup_env().await;

    let seeded = drive.seed_file(
        None,
        "draft.md",
        "text/markdown",
        vec![drive.root_id().to_string()],
        Bytes::from_static(b"v0"),
        false,
    );
    sync.sync_once().await.unwrap();

    let item = db
        .lock()
        .unwrap()
        .resolve_path("/draft.md")
        .unwrap()
        .unwrap();
    let wp = work_dir.join("draft.md");
    let base = ContentVersion {
        head_revision_id: item.head_revision_id.clone(),
        checksum: item.sha256_checksum.clone(),
    };

    // Cut gen 1.
    std::fs::write(&wp, b"v1-draft").unwrap();
    {
        let mut g = db.lock().unwrap();
        g.mark_dirty_fsync(item.local_id, wp.to_str().unwrap(), &base, 8)
            .unwrap();
        g.mark_dirty_closed(item.local_id, 8).unwrap();
    }
    assert_eq!(worker.snapshot_ready_dirty_files(true).unwrap(), 1);

    // Immediately edit again to gen 2 BEFORE gen 1 even finishes uploading!
    std::fs::write(&wp, b"v2-final-draft").unwrap();
    {
        let mut g = db.lock().unwrap();
        g.mark_dirty_fsync(item.local_id, wp.to_str().unwrap(), &base, 14)
            .unwrap();
        g.mark_dirty_closed(item.local_id, 14).unwrap();
    }
    assert_eq!(worker.snapshot_ready_dirty_files(true).unwrap(), 1);

    // Drain skips superseded gen 1 and uploads gen 2 cleanly with zero conflicts!
    worker.drain_until_idle(10).await.unwrap();
    sync.sync_once().await.unwrap();

    assert_eq!(db.lock().unwrap().list_conflicts(false).unwrap().len(), 0);
    assert_eq!(
        drive.get_body(&seeded.id).unwrap().as_ref(),
        b"v2-final-draft"
    );
    let expected_sha = hex::encode(Sha256::digest(b"v2-final-draft"));
    let updated_item = db.lock().unwrap().get_item(item.local_id).unwrap().unwrap();
    assert_eq!(
        updated_item.sha256_checksum.as_deref(),
        Some(expected_sha.as_str())
    );
}
