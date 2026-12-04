use std::sync::{Arc, Mutex};

use bytes::Bytes;
use oxdrive_core::CoreError;
use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveCapabilitiesDto;
use oxdrive_core::fake_drive::FakeDrive;
use oxdrive_core::model::{LocalItemId, PinPolicy};
use oxdrive_core::scopes::ShortcutResolution;
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::UploadWorker;
use tempfile::tempdir;

fn full_caps() -> DriveCapabilitiesDto {
    DriveCapabilitiesDto {
        can_download: true,
        can_edit: true,
        can_rename: true,
        can_trash: true,
        can_add_children: true,
    }
}

fn readonly_caps() -> DriveCapabilitiesDto {
    DriveCapabilitiesDto {
        can_download: true,
        can_edit: false,
        can_rename: false,
        can_trash: false,
        can_add_children: false,
    }
}

#[tokio::test]
async fn shared_drives_per_drive_feeds_and_cross_scope_exdev() {
    let tmp = tempdir().unwrap();
    let db = Arc::new(Mutex::new(
        ReplicaDb::open(&tmp.path().join("replica.sqlite")).unwrap(),
    ));
    let fake = Arc::new(FakeDrive::new("phase4@example.com"));

    // Seed My Drive + two member Shared Drives.
    let my_file = fake.seed_file(
        None,
        "personal.txt",
        "text/plain",
        vec![fake.root_id().to_string()],
        Bytes::from_static(b"my-drive-content"),
        false,
    );
    fake.add_shared_drive("sd-eng", "Engineering");
    fake.add_shared_drive("sd-design", "Design");
    let eng_doc = fake.seed_shared_drive_file(
        "sd-eng",
        None,
        "rfc.md",
        "text/markdown",
        vec!["sd-eng".into()],
        Bytes::from_static(b"# RFC 1"),
        full_caps(),
    );
    let _design_doc = fake.seed_shared_drive_file(
        "sd-design",
        None,
        "brand.svg",
        "image/svg+xml",
        vec!["sd-design".into()],
        Bytes::from_static(b"<svg/>"),
        full_caps(),
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    let out = sync.sync_once().await.unwrap();
    assert_eq!(out.shared_drives_synced, 2);
    assert_eq!(fake.stream_download_count(), 0);

    // Verify mounted virtual paths under `/Shared drives/<Drive>/`.
    {
        let g = db.lock().unwrap();
        assert_eq!(
            g.resolve_path("/Shared drives/Engineering/rfc.md")
                .unwrap()
                .unwrap()
                .remote_file_id
                .as_deref(),
            Some(eng_doc.id.as_str())
        );
        assert!(
            g.resolve_path("/Shared drives/Design/brand.svg")
                .unwrap()
                .is_some()
        );
    }

    // Incremental change on `sd-eng` arrives via `sd-eng`'s dedicated feed!
    fake.seed_shared_drive_file(
        "sd-eng",
        None,
        "delta.txt",
        "text/plain",
        vec!["sd-eng".into()],
        Bytes::from_static(b"from-sd-feed"),
        full_caps(),
    );
    sync.sync_once().await.unwrap();
    assert!(
        db.lock()
            .unwrap()
            .resolve_path("/Shared drives/Engineering/delta.txt")
            .unwrap()
            .is_some()
    );

    // Cross-scope EXDEV checks:
    let (eng_root_id, design_root_id) = {
        let g = db.lock().unwrap();
        (
            g.resolve_path("/Shared drives/Engineering")
                .unwrap()
                .unwrap()
                .local_id,
            g.resolve_path("/Shared drives/Design")
                .unwrap()
                .unwrap()
                .local_id,
        )
    };
    {
        let mut g = db.lock().unwrap();
        // 1. My Drive -> Shared Drive
        let err1 = g
            .local_rename(
                LocalItemId::ROOT,
                "personal.txt",
                eng_root_id,
                "personal.txt",
                0,
            )
            .unwrap_err();
        assert!(matches!(err1, CoreError::CrossScopeUnsupported(_)));

        // 2. Shared Drive A -> Shared Drive B
        let err2 = g
            .local_rename(eng_root_id, "rfc.md", design_root_id, "rfc.md", 0)
            .unwrap_err();
        assert!(matches!(err2, CoreError::CrossScopeUnsupported(_)));

        // 3. Same-scope rename inside Engineering succeeds!
        g.local_rename(eng_root_id, "rfc.md", eng_root_id, "rfc-v2.md", 0)
            .unwrap();
        assert!(
            g.resolve_path("/Shared drives/Engineering/rfc-v2.md")
                .unwrap()
                .is_some()
        );
        assert!(
            g.get_item_by_remote("default", &my_file.id)
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn direct_non_member_share_and_inaccessible_parent_visible_under_shared_with_me() {
    let tmp = tempdir().unwrap();
    let db = Arc::new(Mutex::new(
        ReplicaDb::open(&tmp.path().join("replica.sqlite")).unwrap(),
    ));
    let cache = Arc::new(
        HydrationCache::new(
            Arc::new(FakeDrive::new("unused")),
            db.clone(),
            tmp.path().join("blobs"),
            tmp.path().join("staging"),
            16 * 1024 * 1024,
        )
        .unwrap(),
    );
    drop(cache);

    let fake = Arc::new(FakeDrive::new("share-user@example.com"));
    // 1. Direct non-member share: lives in foreign Shared Drive `sd-foreign` (NOT in list_shared_drives!).
    let non_member = fake.seed_direct_share(
        None,
        "nonmember.txt",
        "text/plain",
        Some("sd-foreign".into()),
        vec!["sd-foreign-folder".into()],
        Bytes::from_static(b"direct non-member share bytes"),
        readonly_caps(),
    );
    // 2. Inaccessible-parent share: parent `inaccessible-parent-42` is NOT visible to us!
    let orphan = fake.seed_direct_share(
        None,
        "orphan.pdf",
        "application/pdf",
        None,
        vec!["inaccessible-parent-42".into()],
        Bytes::from_static(b"%PDF-1.7-orphan"),
        readonly_caps(),
    );
    // 3. Shared folder with visible child file inside it.
    let shared_folder = fake.seed_direct_share(
        None,
        "ClientDocs",
        "application/vnd.google-apps.folder",
        None,
        vec!["another-inaccessible-parent".into()],
        Bytes::new(),
        full_caps(),
    );
    let _child_in_shared = fake.seed_direct_share(
        None,
        "contract.txt",
        "text/plain",
        None,
        vec![shared_folder.id.clone()],
        Bytes::from_static(b"signed contract"),
        readonly_caps(),
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    let out = sync.sync_once().await.unwrap();
    assert_eq!(out.shared_with_me_items, 4);
    assert_eq!(fake.stream_download_count(), 0);

    // Verify all 3 shapes resolve under `/Shared with me/`!
    let swm_root_id = {
        let g = db.lock().unwrap();
        let nm = g
            .resolve_path("/Shared with me/nonmember.txt")
            .unwrap()
            .expect("direct non-member share visible");
        assert_eq!(nm.remote_file_id.as_deref(), Some(non_member.id.as_str()));

        let orph = g
            .resolve_path("/Shared with me/orphan.pdf")
            .unwrap()
            .expect("inaccessible-parent item visible");
        assert_eq!(orph.remote_file_id.as_deref(), Some(orphan.id.as_str()));

        let child = g
            .resolve_path("/Shared with me/ClientDocs/contract.txt")
            .unwrap()
            .expect("child of shared folder nested under folder");
        assert_eq!(child.raw_name, "contract.txt");

        g.resolve_path("/Shared with me").unwrap().unwrap().local_id
    };

    // Moving a `Shared with me` item into `My Drive` MUST fail with CrossScopeUnsupported (EXDEV)!
    let err = db
        .lock()
        .unwrap()
        .local_rename(
            swm_root_id,
            "orphan.pdf",
            LocalItemId::ROOT,
            "orphan.pdf",
            0,
        )
        .unwrap_err();
    assert!(matches!(err, CoreError::CrossScopeUnsupported(_)));

    // Verify content hydration works cleanly on direct non-member shares.
    let cache = HydrationCache::new(
        fake.clone(),
        db.clone(),
        tmp.path().join("blobs"),
        tmp.path().join("staging"),
        16 * 1024 * 1024,
    )
    .unwrap();
    let nm_item = db
        .lock()
        .unwrap()
        .resolve_path("/Shared with me/nonmember.txt")
        .unwrap()
        .unwrap();
    let lease = cache.fetch_content_lease(&nm_item).await.unwrap();
    assert_eq!(
        std::fs::read(lease.path()).unwrap(),
        b"direct non-member share bytes"
    );
}

#[tokio::test]
async fn revocation_during_edit_preserves_fsynced_bytes_as_recoverable_conflict() {
    let tmp = tempdir().unwrap();
    let db = Arc::new(Mutex::new(
        ReplicaDb::open(&tmp.path().join("replica.sqlite")).unwrap(),
    ));
    let work_dir = tmp.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();

    let fake = Arc::new(FakeDrive::new("revoked@example.com"));
    // Two editable shared files to test BOTH revocation orderings:
    // A: revocation polled BEFORE UploadWorker runs.
    // B: revocation happens (403) while UploadWorker runs BEFORE next poll.
    let shared_a = fake.seed_direct_share(
        None,
        "collab-a.txt",
        "text/plain",
        None,
        vec![],
        Bytes::from_static(b"base-a"),
        full_caps(),
    );
    let shared_b = fake.seed_direct_share(
        None,
        "collab-b.txt",
        "text/plain",
        None,
        vec![],
        Bytes::from_static(b"base-b"),
        full_caps(),
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    let uploader = UploadWorker::new(
        fake.clone(),
        db.clone(),
        tmp.path().join("blobs"),
        tmp.path().join("staging"),
        0,
    )
    .unwrap();
    sync.sync_once().await.unwrap();

    // User edits & fsyncs BOTH files locally.
    for (path, payload) in [
        (
            "/Shared with me/collab-a.txt",
            b"precious-edit-a".as_slice(),
        ),
        (
            "/Shared with me/collab-b.txt",
            b"precious-edit-b".as_slice(),
        ),
    ] {
        let mut g = db.lock().unwrap();
        let item = g.resolve_path(path).unwrap().unwrap();
        let wp = work_dir.join(format!("w-{}", item.local_id.0));
        std::fs::write(&wp, payload).unwrap();
        let base = item.content_version();
        g.mark_dirty_fsync(
            item.local_id,
            wp.to_str().unwrap(),
            &base,
            payload.len() as u64,
        )
        .unwrap();
        g.mark_dirty_closed(item.local_id, payload.len() as u64)
            .unwrap();
    }

    // Revoke A and poll BEFORE uploading!
    fake.revoke_access(&shared_a.id);
    sync.sync_once().await.unwrap();

    // Revoke B WITHOUT polling first (UploadWorker hits live 403!).
    fake.revoke_access(&shared_b.id);

    // Drain uploader + sync!
    uploader.drain_until_idle(10).await.unwrap();
    sync.sync_once().await.unwrap();

    // Invariant 1: ZERO lost saves! BOTH precious local edits were rescued into My Drive conflict copies!
    let live = fake.snapshot_live_files();
    let rescued_bodies: Vec<&[u8]> = live.values().map(|(_, b)| b.as_ref()).collect();
    assert!(
        rescued_bodies.contains(&b"precious-edit-a".as_slice()),
        "revoked-before-upload edit A was lost!"
    );
    assert!(
        rescued_bodies.contains(&b"precious-edit-b".as_slice()),
        "revoked-during-upload edit B was lost!"
    );

    // Conflicts recorded and op queue completely drained!
    let g = db.lock().unwrap();
    let stats = g.stats().unwrap();
    assert_eq!(stats.dirty_files, 0);
    assert_eq!(stats.pending_operations, 0);
    assert!(
        g.list_conflicts(false).unwrap().len() >= 2,
        "revocation conflicts must be surfaced to user"
    );
}

#[tokio::test]
async fn healthy_broken_and_cyclic_shortcuts_resolve_safely() {
    let tmp = tempdir().unwrap();
    let db = Arc::new(Mutex::new(
        ReplicaDb::open(&tmp.path().join("replica.sqlite")).unwrap(),
    ));
    let fake = Arc::new(FakeDrive::new("shortcuts@example.com"));

    let docs = fake.seed_folder(None, "Docs", vec![fake.root_id().to_string()]);
    let target = fake.seed_file(
        None,
        "manual.pdf",
        "application/pdf",
        vec![docs.id.clone()],
        Bytes::from_static(b"%PDF-manual"),
        false,
    );
    let healthy_sc = fake.seed_shortcut(
        None,
        "manual-link",
        vec![fake.root_id().to_string()],
        None,
        target.id.clone(),
        Some("application/pdf".into()),
        false,
    );
    let broken_sc = fake.seed_shortcut(
        None,
        "dangling-link",
        vec![fake.root_id().to_string()],
        None,
        "non-existent-target-999",
        Some("text/plain".into()),
        false,
    );
    // Cyclic shortcut pair: cyc-a -> cyc-b -> cyc-a!
    let cyc_a = fake.seed_shortcut(
        Some("cyc-a".into()),
        "loop-a",
        vec![fake.root_id().to_string()],
        None,
        "cyc-b",
        Some("application/vnd.google-apps.shortcut".into()),
        false,
    );
    let _cyc_b = fake.seed_shortcut(
        Some("cyc-b".into()),
        "loop-b",
        vec![fake.root_id().to_string()],
        None,
        "cyc-a",
        Some("application/vnd.google-apps.shortcut".into()),
        false,
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    {
        let g = db.lock().unwrap();
        let h_item = g
            .get_item_by_remote("default", &healthy_sc.id)
            .unwrap()
            .unwrap();
        match g.resolve_shortcut_target(h_item.local_id).unwrap() {
            ShortcutResolution::Resolved(t) => {
                assert_eq!(t.remote_file_id.as_deref(), Some(target.id.as_str()))
            }
            other => panic!("expected Resolved, got {other:?}"),
        }
        assert_eq!(
            g.relative_shortcut_target_path(h_item.local_id).unwrap(),
            "Docs/manual.pdf"
        );

        let b_item = g
            .get_item_by_remote("default", &broken_sc.id)
            .unwrap()
            .unwrap();
        assert!(matches!(
            g.resolve_shortcut_target(b_item.local_id).unwrap(),
            ShortcutResolution::Broken { .. }
        ));
        assert!(
            g.relative_shortcut_target_path(b_item.local_id)
                .unwrap()
                .starts_with(".oxdrive-broken-shortcut-")
        );

        let c_item = g.get_item_by_remote("default", &cyc_a.id).unwrap().unwrap();
        assert!(matches!(
            g.resolve_shortcut_target(c_item.local_id).unwrap(),
            ShortcutResolution::CycleDetected { .. }
        ));
    }

    // Trashing the target flips the healthy shortcut to Broken on next sync!
    use oxdrive_core::drive::DriveApi;
    fake.trash_file(&target.id).await.unwrap();
    sync.sync_once().await.unwrap();
    {
        let g = db.lock().unwrap();
        let h_item = g
            .get_item_by_remote("default", &healthy_sc.id)
            .unwrap()
            .unwrap();
        assert!(matches!(
            g.resolve_shortcut_target(h_item.local_id).unwrap(),
            ShortcutResolution::Broken { .. }
        ));
        // Recursive pin with `follow_shortcuts = false` never errors or loops on cyclic shortcuts.
        let mut g_mut = g;
        g_mut
            .set_pin_rule(LocalItemId::ROOT, PinPolicy::Pinned, true, false)
            .unwrap();
        assert_eq!(g_mut.stats().unwrap().broken_shortcuts, 2);
    }
}

#[tokio::test]
async fn per_operation_drive_capabilities_enforced_locally() {
    let tmp = tempdir().unwrap();
    let db = Arc::new(Mutex::new(
        ReplicaDb::open(&tmp.path().join("replica.sqlite")).unwrap(),
    ));
    let fake = Arc::new(FakeDrive::new("caps@example.com"));
    fake.add_shared_drive("sd-ro", "ReadOnlyTeam");
    let ro_folder = fake.seed_shared_drive_file(
        "sd-ro",
        None,
        "Locked",
        "application/vnd.google-apps.folder",
        vec!["sd-ro".into()],
        Bytes::new(),
        readonly_caps(),
    );
    let _ro_file = fake.seed_shared_drive_file(
        "sd-ro",
        None,
        "policy.txt",
        "text/plain",
        vec![ro_folder.id.clone()],
        Bytes::from_static(b"read-only policy"),
        readonly_caps(),
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    let mut g = db.lock().unwrap();
    let locked_id = g
        .resolve_path("/Shared drives/ReadOnlyTeam/Locked")
        .unwrap()
        .unwrap()
        .local_id;
    let sd_container_id = g.resolve_path("/Shared drives").unwrap().unwrap().local_id;

    // 1. `can_add_children = false` blocks file & folder creation locally.
    assert!(matches!(
        g.local_create_file("default", locked_id, "new.txt", 0),
        Err(CoreError::PermissionDenied(_))
    ));
    assert!(matches!(
        g.local_create_folder("default", locked_id, "sub", 0),
        Err(CoreError::PermissionDenied(_))
    ));
    // Synthetic `/Shared drives` container also blocks creation!
    assert!(matches!(
        g.local_create_folder("default", sd_container_id, "FakeDrive", 0),
        Err(CoreError::PermissionDenied(_))
    ));

    // 2. `can_rename = false` blocks rename locally.
    assert!(matches!(
        g.local_rename(locked_id, "policy.txt", locked_id, "hacked.txt", 0),
        Err(CoreError::PermissionDenied(_))
    ));

    // 3. `can_trash = false` blocks unlink locally.
    assert!(matches!(
        g.local_unlink(locked_id, "policy.txt", 0),
        Err(CoreError::PermissionDenied(_))
    ));
}

/// Regression tests for Phase 4 & UI review findings:
/// 1. Idle polls emit 0 durable rows in `local_changes` (no activity-feed flooding).
/// 2. `Shared with me` is NOT re-listed in full on every idle poll (obeys reconcile interval).
/// 3. Leaving a Shared Drive cleans up its scope & dirents cleanly while preserving edits.
/// 4. One failing Shared Drive does NOT block syncing remaining Shared Drives.
/// 5. An item transiently omitted from `files.list` is NOT removed while `files.get` confirms it live.
/// 6. Shortcuts pointing to accessible items outside the replica resolve via `files.get`.
/// 7. `list_folder_children_summary` runs cleanly on a read-only WAL connection.
#[tokio::test]
async fn idle_polls_silent_shared_drive_fault_isolation_leave_cleanup_and_external_shortcuts() {
    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let fake = Arc::new(FakeDrive::new("hardening@example.com"));

    // Seed Shared Drive A (will fail later), Shared Drive B (stays healthy), Shared Drive C (will be left).
    fake.add_shared_drive("sd-a", "Alpha");
    fake.add_shared_drive("sd-b", "Beta");
    fake.add_shared_drive("sd-c", "Gamma");
    fake.seed_shared_drive_file(
        "sd-a",
        None,
        "a.txt",
        "text/plain",
        vec!["sd-a".into()],
        Bytes::from_static(b"alpha"),
        full_caps(),
    );
    fake.seed_shared_drive_file(
        "sd-b",
        None,
        "b.txt",
        "text/plain",
        vec!["sd-b".into()],
        Bytes::from_static(b"beta"),
        full_caps(),
    );
    fake.seed_shared_drive_file(
        "sd-c",
        None,
        "c.txt",
        "text/plain",
        vec!["sd-c".into()],
        Bytes::from_static(b"gamma"),
        full_caps(),
    );

    // Direct share + external-only file referenced by a shortcut.
    let swm_doc = fake.seed_direct_share(
        None,
        "shared-note.txt",
        "text/plain",
        None,
        vec!["hidden-parent".into()],
        Bytes::from_static(b"shared note"),
        readonly_caps(),
    );
    let external = fake.seed_external_file(
        "ext-target-77",
        "outside.txt",
        Bytes::from_static(b"link-shared target"),
    );
    let ext_sc = fake.seed_shortcut(
        None,
        "outside-link",
        vec![fake.root_id().to_string()],
        None,
        external.id.clone(),
        Some("text/plain".into()),
        false,
    );

    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    // Verify external shortcut resolved cleanly via `files.get` instead of showing as broken!
    {
        let g = db.lock().unwrap();
        let sc_item = g
            .get_item_by_remote("default", &ext_sc.id)
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                g.resolve_shortcut_target(sc_item.local_id).unwrap(),
                ShortcutResolution::Resolved(ref t) if t.remote_file_id.as_deref() == Some("ext-target-77")
            ),
            "shortcut to accessible external target must resolve, not show broken"
        );
    }

    // 1 & 2: Subsequent idle polls must NOT flood `local_changes` and must NOT re-list Shared with me!
    let seq_after_boot = db.lock().unwrap().stats().unwrap().latest_change_seq;
    let swm_calls_after_boot = fake.shared_with_me_list_call_count();
    sync.sync_once().await.unwrap();
    sync.sync_once().await.unwrap();
    assert_eq!(
        db.lock().unwrap().stats().unwrap().latest_change_seq,
        seq_after_boot,
        "idle polls must append 0 rows to local_changes"
    );
    assert_eq!(
        fake.shared_with_me_list_call_count(),
        swm_calls_after_boot,
        "Shared with me must not be re-listed on every idle poll"
    );

    // Even an explicit full `sync_shared_with_me()` with unchanged items appends 0 rows to `local_changes`!
    sync.sync_shared_with_me().await.unwrap();
    assert_eq!(
        db.lock().unwrap().stats().unwrap().latest_change_seq,
        seq_after_boot,
        "unchanged Shared with me items must not flood local_changes"
    );

    // 5: Removal-by-absence guard (Invariant 5): omit `swm_doc` from `files.list` while it is
    // still live via `files.get`; explicit `sync_shared_with_me()` MUST NOT withdraw it!
    fake.set_omit_from_list(&swm_doc.id, true);
    sync.sync_shared_with_me().await.unwrap();
    assert!(
        db.lock()
            .unwrap()
            .resolve_path("/Shared with me/shared-note.txt")
            .unwrap()
            .is_some(),
        "item transiently absent from files.list must NOT be withdrawn while files.get returns live"
    );
    fake.set_omit_from_list(&swm_doc.id, false);

    // 4: Failing Shared Drive A must NOT block syncing new changes in Shared Drive B!
    fake.set_fail_shared_drive("sd-a", true);
    fake.seed_shared_drive_file(
        "sd-b",
        None,
        "b-new.txt",
        "text/plain",
        vec!["sd-b".into()],
        Bytes::from_static(b"beta-2"),
        full_caps(),
    );
    sync.sync_once().await.unwrap();
    assert!(
        db.lock()
            .unwrap()
            .resolve_path("/Shared drives/Beta/b-new.txt")
            .unwrap()
            .is_some(),
        "failure in Shared Drive A must not block Shared Drive B"
    );
    fake.set_fail_shared_drive("sd-a", false);

    // 3: Leaving Shared Drive C cleans up `/Shared drives/Gamma` and its items!
    fake.remove_shared_drive("sd-c");
    sync.sync_once().await.unwrap();
    {
        let g = db.lock().unwrap();
        assert!(
            g.resolve_path("/Shared drives/Gamma").unwrap().is_none(),
            "left Shared Drive root must be cleaned up"
        );
        assert!(
            g.resolve_path("/Shared drives/Gamma/c.txt")
                .unwrap()
                .is_none(),
            "items from left Shared Drive must be withdrawn"
        );
    }

    // 7: Single batched `list_folder_children_summary` works cleanly on a read-only WAL connection!
    let read_db = ReplicaDb::open_readonly(&db_path).unwrap();
    let root_children = read_db
        .list_folder_children_summary(LocalItemId::ROOT)
        .unwrap();
    assert!(
        root_children
            .iter()
            .any(|c| c.display_name == "Shared drives"),
        "batched read-only summary must list root children"
    );
}
