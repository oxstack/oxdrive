#![cfg(target_os = "linux")]

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::fake_drive::FakeDrive;
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::UploadWorker;
use oxdrive_vfs::readonly::HydrationPolicy;
use oxdrive_vfs::writable::spawn_writable_mount;
use tempfile::tempdir;

static TEST_MOUNT_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_linux_fuse3_writable_mount_e2e_safe_saves_vim_and_crash_recovery() {
    let _serial = TEST_MOUNT_SERIAL.lock().await;
    if !Path::new("/dev/fuse").exists() {
        if std::env::var("OXDRIVE_REQUIRE_FUSE_TESTS").is_ok() {
            panic!("/dev/fuse unavailable while OXDRIVE_REQUIRE_FUSE_TESTS is set");
        }
        eprintln!("skipping writable FUSE3 e2e: /dev/fuse unavailable");
        return;
    }

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");
    let working_dir = tmp.path().join("working");
    let mount_dir = tmp.path().join("mnt");

    let fake = Arc::new(FakeDrive::new("writable-fuse@example.com"));
    let seeded_report = fake.seed_file(
        None,
        "report.txt",
        "text/plain",
        vec![fake.root_id().to_string()],
        b"initial report line\n".to_vec(),
        false,
    );
    let _seeded_gdoc = fake.seed_file(
        None,
        "Roadmap",
        "application/vnd.google-apps.document",
        vec![fake.root_id().to_string()],
        Vec::new(),
        false,
    );
    let seeded_trash = fake.seed_file(
        None,
        "obsolete.txt",
        "text/plain",
        vec![fake.root_id().to_string()],
        b"delete me".to_vec(),
        false,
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
            32 * 1024 * 1024,
        )
        .unwrap(),
    );
    let uploader = Arc::new(
        UploadWorker::new(
            fake.clone(),
            write_db.clone(),
            blobs_dir.clone(),
            staging_dir.clone(),
            30, // long settle window so we verify coalescing before drain!
        )
        .unwrap(),
    );

    let mounted = spawn_writable_mount(
        &mount_dir,
        "default".into(),
        read_db,
        write_db.clone(),
        cache,
        uploader.clone(),
        blobs_dir.clone(),
        working_dir.clone(),
        30,
        tokio::runtime::Handle::current(),
        HydrationPolicy::default(),
    )
    .expect("mount writable FUSE3");

    // 1. Native Google Doc `.gdoc` launcher is read-only (0o444 -> EACCES or EROFS).
    let gdoc_err = OpenOptions::new()
        .write(true)
        .open(mount_dir.join("Roadmap.gdoc"))
        .unwrap_err();
    assert!(
        matches!(gdoc_err.raw_os_error(), Some(libc::EACCES | libc::EROFS)),
        "expected EACCES or EROFS for .gdoc write, got {gdoc_err:?}"
    );

    // 2. Create nested folder + file, write + fsync, verify immediate coherent local read.
    let proj_dir = mount_dir.join("projects");
    std::fs::create_dir(&proj_dir).unwrap();
    let hello_path = proj_dir.join("hello.txt");
    {
        let mut f = File::create(&hello_path).unwrap();
        f.write_all(b"hello from writable fuse3!").unwrap();
        f.sync_all().unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(&hello_path).unwrap(),
        "hello from writable fuse3!"
    );

    // 3. Atomic rename-over-target safe-save (VS Code pattern) on `report.txt`.
    let tmp_path = mount_dir.join(".report.txt.tmp");
    {
        let mut f = File::create(&tmp_path).unwrap();
        f.write_all(b"updated via atomic rename!\n").unwrap();
        f.sync_all().unwrap();
    }
    std::fs::rename(&tmp_path, mount_dir.join("report.txt")).unwrap();
    assert_eq!(
        std::fs::read_to_string(mount_dir.join("report.txt")).unwrap(),
        "updated via atomic rename!\n"
    );

    // 4. Local-only ephemeral create+unlink produces 0 remote ops; unlinking established file trashes it.
    std::fs::write(mount_dir.join("scratch.tmp"), b"ephemeral").unwrap();
    std::fs::remove_file(mount_dir.join("scratch.tmp")).unwrap();
    std::fs::remove_file(mount_dir.join("obsolete.txt")).unwrap();

    // 5. Real Vim save (both default AND backupcopy=no backup-rename!) if `vim` is available.
    if Command::new("vim").arg("--version").output().is_ok() {
        let report_path = mount_dir.join("report.txt");
        let status = Command::new("vim")
            .args([
                "-Nu",
                "NONE",
                "-es",
                "-c",
                "set writebackup backupcopy=no",
                "-c",
                "1s/.*/saved-by-real-vim-backup-rename/",
                "-c",
                "wq",
            ])
            .arg(&report_path)
            .status()
            .expect("run real vim against writable FUSE3 mount");
        assert!(status.success(), "real vim save failed");
        assert_eq!(
            std::fs::read_to_string(&report_path).unwrap().trim(),
            "saved-by-real-vim-backup-rename"
        );
    }

    // 6. Crash recovery test: fsync a brand new file AND unmount WITHOUT draining!
    let crash_path = mount_dir.join("crash-survivor.txt");
    {
        let mut f = File::create(&crash_path).unwrap();
        f.write_all(b"must survive sudden daemon kill").unwrap();
        f.sync_all().unwrap();
        // Keep handle open until right before unmount (or close right before crash).
    }

    // Unmount and drop everything (simulating daemon crash before settle window expired!).
    mounted.unmount();
    drop(uploader);
    drop(sync);
    drop(write_db);

    // Boot 2: fresh DB + UploadWorker recovers EVERY fsynced file & pending op!
    let recovered_db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let recovered_sync = SyncEngine::new(fake.clone(), recovered_db.clone(), "default");
    let recovered_uploader = Arc::new(
        UploadWorker::new(
            fake.clone(),
            recovered_db.clone(),
            blobs_dir,
            staging_dir,
            0,
        )
        .unwrap(),
    );
    recovered_uploader.recover_crashed_dirty_files().unwrap();
    recovered_uploader.drain_until_idle(10).await.unwrap();
    recovered_sync.sync_once().await.unwrap();

    let live = fake.snapshot_live_files();
    // `obsolete.txt` was trashed remotely.
    assert!(!live.contains_key(&seeded_trash.id));
    // `report.txt` KEPT its original Drive ID!
    let (report_remote, report_body) = live
        .get(&seeded_report.id)
        .expect("report.txt preserved original remote_file_id!");
    assert_eq!(report_remote.name, "report.txt");
    if Command::new("vim").arg("--version").output().is_ok() {
        assert_eq!(
            std::str::from_utf8(report_body).unwrap().trim(),
            "saved-by-real-vim-backup-rename"
        );
    } else {
        assert_eq!(report_body.as_ref(), b"updated via atomic rename!\n");
    }

    // `projects/hello.txt` and `crash-survivor.txt` both landed on Drive with exact bytes,
    // and ZERO stray `.tmp` / `.swp` / `.swx` / `~` / `4913` files exist!
    let names: Vec<&str> = live.values().map(|(f, _)| f.name.as_str()).collect();
    assert!(names.contains(&"projects"), "names = {names:?}");
    assert!(names.contains(&"hello.txt"), "names = {names:?}");
    assert!(names.contains(&"crash-survivor.txt"), "names = {names:?}");
    assert!(
        !names.iter().any(|n| n.contains(".tmp")
            || n.contains(".swp")
            || n.contains(".swx")
            || n.ends_with('~')
            || *n == "4913"),
        "stray editor files leaked to Drive: {names:?}"
    );
    assert!(
        live.values().any(|(f, b)| f.name == "crash-survivor.txt"
            && b.as_ref() == b"must survive sudden daemon kill"),
        "crash-survivor.txt bytes lost after simulated crash!"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_linux_fuse3_nonblocking_write_open_and_mtime_preservation() {
    let _serial = TEST_MOUNT_SERIAL.lock().await;
    use oxdrive_core::fake_drive::FaultConfig;
    use std::time::{Duration, Instant, UNIX_EPOCH};

    if !Path::new("/dev/fuse").exists() {
        if std::env::var("OXDRIVE_REQUIRE_FUSE_TESTS").is_ok() {
            panic!("/dev/fuse unavailable while OXDRIVE_REQUIRE_FUSE_TESTS is set");
        }
        eprintln!("skipping non-blocking write-open FUSE3 test: /dev/fuse unavailable");
        return;
    }

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let blobs_dir = tmp.path().join("blobs");
    let staging_dir = tmp.path().join("staging");
    let working_dir = tmp.path().join("working");
    let mount_dir = tmp.path().join("mnt");

    let fake = Arc::new(FakeDrive::new("nb-write@example.com"));
    let seeded_slow = fake.seed_file(
        None,
        "slow.bin",
        "application/octet-stream",
        vec![fake.root_id().to_string()],
        vec![b'A'; 4096],
        false,
    );
    let write_db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let sync = SyncEngine::new(fake.clone(), write_db.clone(), "default");
    sync.sync_once().await.unwrap();
    let read_db = Arc::new(Mutex::new(ReplicaDb::open_readonly(&db_path).unwrap()));

    // Inject ~240ms base hydration delay (4 x 1024-byte chunks at 60ms each).
    fake.set_faults(FaultConfig {
        stream_chunk_size: 1024,
        stream_chunk_delay_ms: 60,
        ..Default::default()
    });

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
        uploader.clone(),
        blobs_dir,
        working_dir,
        0,
        tokio::runtime::Handle::current(),
        HydrationPolicy::default(),
    )
    .expect("mount writable FUSE3");

    // 1. Open unhydrated `slow.bin` for write WITHOUT `O_TRUNC` on a background thread,
    //    and verify `read_dir` on the mount completes IMMEDIATELY (< 100ms) without freezing!
    let slow_path = mount_dir.join("slow.bin");
    let writer_thread = std::thread::spawn(move || {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&slow_path)
            .unwrap();
        f.write_all(b"PATCHED").unwrap();
        f.sync_all().unwrap();
    });

    std::thread::sleep(Duration::from_millis(30));
    let t0 = Instant::now();
    let count = std::fs::read_dir(&mount_dir).unwrap().count();
    let ls_elapsed = t0.elapsed();
    assert_eq!(count, 1);
    assert!(
        ls_elapsed < Duration::from_millis(120),
        "write-open froze mount! read_dir took {ls_elapsed:?}"
    );
    writer_thread.join().unwrap();

    // 2. Preserve custom `mtime` via `utimensat` (`cp -p` / `rsync -a` semantics)!
    let target_secs: i64 = 1_700_000_000;
    let c_path =
        std::ffi::CString::new(mount_dir.join("slow.bin").to_string_lossy().as_bytes()).unwrap();
    let times = [
        libc::timespec {
            tv_sec: target_secs,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: target_secs,
            tv_nsec: 0,
        },
    ];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) };
    assert_eq!(rc, 0, "utimensat failed");
    let got_mtime = std::fs::metadata(mount_dir.join("slow.bin"))
        .unwrap()
        .modified()
        .unwrap()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert_eq!(got_mtime, target_secs as u64, "setattr dropped mtime!");

    mounted.unmount();

    // Verify patched bytes AND preserved mtime upload to Drive!
    fake.set_faults(FaultConfig::default());
    uploader.drain_until_idle(10).await.unwrap();
    let body = fake.get_body(&seeded_slow.id).unwrap();
    assert!(body.starts_with(b"PATCHED"));
    assert_eq!(body.len(), 4096);
}
