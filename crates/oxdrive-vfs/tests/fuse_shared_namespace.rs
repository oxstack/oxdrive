#![cfg(target_os = "linux")]

use std::path::Path;
use std::sync::{Arc, Mutex};

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveCapabilitiesDto;
use oxdrive_core::fake_drive::FakeDrive;
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::UploadWorker;
use oxdrive_vfs::readonly::HydrationPolicy;
use oxdrive_vfs::writable::spawn_writable_mount;
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_linux_fuse3_shared_drives_shared_with_me_shortcuts_and_exdev() {
    if !Path::new("/dev/fuse").exists() {
        if std::env::var("OXDRIVE_REQUIRE_FUSE_TESTS").is_ok() {
            panic!("/dev/fuse unavailable while OXDRIVE_REQUIRE_FUSE_TESTS is set");
        }
        eprintln!("skipping Phase 4 FUSE3 e2e: /dev/fuse unavailable");
        return;
    }

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");
    let working_dir = tmp.path().join("working");
    let mount_dir = tmp.path().join("mnt");

    let fake = Arc::new(FakeDrive::new("phase4-fuse@example.com"));
    let full_caps = DriveCapabilitiesDto {
        can_download: true,
        can_edit: true,
        can_rename: true,
        can_trash: true,
        can_add_children: true,
    };
    let ro_caps = DriveCapabilitiesDto {
        can_download: true,
        can_edit: false,
        can_rename: false,
        can_trash: false,
        can_add_children: false,
    };

    // My Drive file + healthy shortcut + broken shortcut.
    let my_doc = fake.seed_file(
        None,
        "my-note.txt",
        "text/plain",
        vec![fake.root_id().to_string()],
        b"my-drive-note".to_vec(),
        false,
    );
    fake.seed_shortcut(
        None,
        "note-link",
        vec![fake.root_id().to_string()],
        None,
        my_doc.id.clone(),
        Some("text/plain".into()),
        false,
    );
    fake.seed_shortcut(
        None,
        "broken-link",
        vec![fake.root_id().to_string()],
        None,
        "missing-target-id",
        Some("text/plain".into()),
        false,
    );

    // Two Shared Drives.
    fake.add_shared_drive("sd-eng", "Engineering");
    fake.add_shared_drive("sd-ops", "Ops");
    fake.seed_shared_drive_file(
        "sd-eng",
        None,
        "arch.md",
        "text/markdown",
        vec!["sd-eng".into()],
        b"shared-drive-arch".to_vec(),
        full_caps,
    );
    fake.seed_shared_drive_file(
        "sd-ops",
        None,
        "locked.txt",
        "text/plain",
        vec!["sd-ops".into()],
        b"locked-ops".to_vec(),
        ro_caps.clone(),
    );

    // Direct non-member share & inaccessible-parent item under `/Shared with me/`.
    fake.seed_direct_share(
        None,
        "nonmember.txt",
        "text/plain",
        Some("sd-not-a-member".into()),
        vec!["hidden-parent".into()],
        b"direct-non-member-bytes".to_vec(),
        ro_caps,
    );

    let write_db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let sync = SyncEngine::new(fake.clone(), write_db.clone(), "default");
    sync.sync_once().await.unwrap();
    let read_db = Arc::new(Mutex::new(ReplicaDb::open_readonly(&db_path).unwrap()));

    let cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            write_db.clone(),
            blobs_dir.clone(),
            staging_dir.clone(),
            16 * 1024 * 1024,
        )
        .unwrap(),
    );
    let uploader = Arc::new(
        UploadWorker::new(
            fake.clone(),
            write_db.clone(),
            blobs_dir.clone(),
            staging_dir.clone(),
            0,
        )
        .unwrap(),
    );

    let mounted = spawn_writable_mount(
        &mount_dir,
        "default".into(),
        read_db,
        write_db,
        cache,
        uploader,
        blobs_dir,
        working_dir,
        0,
        tokio::runtime::Handle::current(),
        HydrationPolicy::default(),
    )
    .expect("mount Phase 4 writable FUSE3");

    // 1. Read Shared Drive file and `Shared with me` direct non-member share!
    assert_eq!(
        std::fs::read_to_string(mount_dir.join("Shared drives/Engineering/arch.md")).unwrap(),
        "shared-drive-arch"
    );
    assert_eq!(
        std::fs::read_to_string(mount_dir.join("Shared with me/nonmember.txt")).unwrap(),
        "direct-non-member-bytes"
    );

    // 2. Healthy shortcut resolves via real POSIX symlink and reads target bytes!
    let link_target = std::fs::read_link(mount_dir.join("note-link")).unwrap();
    assert_eq!(link_target, Path::new("my-note.txt"));
    assert_eq!(
        std::fs::read_to_string(mount_dir.join("note-link")).unwrap(),
        "my-drive-note"
    );

    // 3. Broken shortcut is visible via `lstat`/`readlink` and returns ENOENT on `open`!
    let broken_meta = std::fs::symlink_metadata(mount_dir.join("broken-link")).unwrap();
    assert!(broken_meta.file_type().is_symlink());
    let broken_open = std::fs::read_to_string(mount_dir.join("broken-link")).unwrap_err();
    assert_eq!(broken_open.kind(), std::io::ErrorKind::NotFound);

    // 4. Cross-scope rename returns genuine POSIX `EXDEV`!
    let exdev1 = std::fs::rename(
        mount_dir.join("my-note.txt"),
        mount_dir.join("Shared drives/Engineering/my-note.txt"),
    )
    .unwrap_err();
    assert_eq!(exdev1.raw_os_error(), Some(libc::EXDEV));

    let exdev2 = std::fs::rename(
        mount_dir.join("Shared drives/Engineering/arch.md"),
        mount_dir.join("Shared drives/Ops/arch.md"),
    )
    .unwrap_err();
    assert_eq!(exdev2.raw_os_error(), Some(libc::EXDEV));

    // 5. Read-only synthetic container `/Shared drives` rejects `mkdir` with EACCES!
    let ro_err = std::fs::create_dir(mount_dir.join("Shared drives/Unauthorized")).unwrap_err();
    assert_eq!(ro_err.raw_os_error(), Some(libc::EACCES));

    mounted.unmount();
}
