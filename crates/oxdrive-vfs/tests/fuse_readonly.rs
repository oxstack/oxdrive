#![cfg(target_os = "linux")]

use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::sync::SyncEngine;
use oxdrive_vfs::readonly::{HydrationPolicy, spawn_readonly_mount};
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_linux_fuse3_readonly_mount_e2e_nonblocking_and_sniff_budget() {
    if !Path::new("/dev/fuse").exists() {
        if std::env::var("OXDRIVE_REQUIRE_FUSE_TESTS").is_ok() {
            panic!("/dev/fuse unavailable while OXDRIVE_REQUIRE_FUSE_TESTS is set");
        }
        eprintln!("skipping FUSE3 e2e test: /dev/fuse not available");
        return;
    }

    let tmp = tempdir().unwrap();
    let db_path = tmp.path().join("replica.sqlite");
    let mount_dir = tmp.path().join("mnt");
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
    let body: Vec<u8> = b"Hello from real Linux FUSE3 mount over FakeDrive!\n".to_vec();
    fake.seed_file(
        None,
        "hello.txt",
        "text/plain",
        vec![docs.id.clone()],
        body.clone(),
        false,
    );
    fake.seed_file(
        None,
        "Design",
        "application/vnd.google-apps.document",
        vec![root.clone()],
        "",
        false,
    );

    // Large 512 KiB file to verify sniff-budget HTTP Range reads (head + seek-to-end trailer)
    // AND non-blocking concurrent metadata during a slow stream!
    let big_body: Vec<u8> = (0..(512 * 1024)).map(|i| (i % 251) as u8).collect();
    fake.seed_file(
        None,
        "archive.zip",
        "application/zip",
        vec![root.clone()],
        big_body.clone(),
        false,
    );

    let db = Arc::new(Mutex::new(ReplicaDb::open(&db_path).unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    // Dedicated read-only WAL connection for FUSE3 (Mythos Item 4)!
    let vfs_read_db = Arc::new(Mutex::new(ReplicaDb::open_readonly(&db_path).unwrap()));

    let cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            db.clone(),
            tmp.path().join("blobs"),
            tmp.path().join("staging"),
            2 * 1024 * 1024,
        )
        .unwrap(),
    );

    // Block all downloads initially to prove `readdir` + `stat` download ZERO bytes (Invariant 8).
    fake.set_faults(FaultConfig {
        fail_next_downloads: 100,
        ..Default::default()
    });

    let mounted = match spawn_readonly_mount(
        &mount_dir,
        vfs_read_db,
        cache.clone(),
        tokio::runtime::Handle::current(),
        HydrationPolicy::default(),
    ) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("skipping FUSE3 e2e test (mount failed in this environment): {e}");
            return;
        }
    };

    // 1. Directory listing downloads 0 bodies.
    let mut root_names: Vec<String> = std::fs::read_dir(&mount_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    root_names.sort();
    assert_eq!(root_names, vec!["Design.gdoc", "Docs", "archive.zip"]);

    // 2. Unhydrated binary file reports exact size and st_blocks == 0.
    let hello_path = mount_dir.join("Docs").join("hello.txt");
    let meta = std::fs::metadata(&hello_path).unwrap();
    assert_eq!(meta.len(), body.len() as u64);
    assert_eq!(meta.blocks(), 0);

    // 3. Google Doc launcher reads cleanly offline with 0 downloads.
    let launcher = std::fs::read_to_string(mount_dir.join("Design.gdoc")).unwrap();
    assert!(launcher.contains("\"name\": \"Design\""));
    assert!(launcher.contains("drive.google.com"));

    // 4. Write attempts fail with EROFS / permission error.
    assert!(std::fs::write(mount_dir.join("new.txt"), b"nope").is_err());

    // 5. Failed download returns error (Invariant 7: never 0 bytes!).
    assert!(std::fs::read(&hello_path).is_err());

    // 6. Sniff budget + seek-to-end trailer on archive.zip uses Range requests ONLY (0 full streams!).
    fake.set_faults(FaultConfig {
        stream_chunk_size: 32 * 1024,
        ..Default::default()
    });
    {
        let mut f = std::fs::File::open(mount_dir.join("archive.zip")).unwrap();
        let mut head = [0u8; 4096];
        f.read_exact(&mut head).unwrap();
        assert_eq!(&head[..], &big_body[..4096]);

        f.seek(SeekFrom::End(-4096)).unwrap();
        let mut tail = [0u8; 4096];
        f.read_exact(&mut tail).unwrap();
        assert_eq!(&tail[..], &big_body[big_body.len() - 4096..]);
    }
    assert!(
        fake.range_request_count() >= 2,
        "expected Range reads for header sniff and trailer seek"
    );
    assert_eq!(
        fake.stream_download_count(),
        0,
        "header sniff + trailer seek must NOT trigger a full download!"
    );

    // 7. Non-blocking mount during a slow stream download (Mythos Item 1!):
    // Start a slow chunked full read of archive.zip in one OS thread, and concurrently run
    // `read_dir` + `metadata` on the mount in another thread — must NOT hang!
    fake.set_faults(FaultConfig {
        stream_chunk_size: 64 * 1024,
        stream_chunk_delay_ms: 40,
        ..Default::default()
    });
    let zip_path = mount_dir.join("archive.zip");
    let reader_thread = std::thread::spawn(move || std::fs::read(zip_path).unwrap());
    std::thread::sleep(std::time::Duration::from_millis(30));

    let t0 = Instant::now();
    let concurrent_entries = std::fs::read_dir(&mount_dir).unwrap().count();
    let elapsed = t0.elapsed();
    assert_eq!(concurrent_entries, 3);
    assert!(
        elapsed.as_millis() < 200,
        "readdir hung behind slow download! elapsed={elapsed:?}"
    );
    let full_zip = reader_thread.join().unwrap();
    assert_eq!(full_zip, big_body);

    // 8. Small file reads cleanly and updates st_blocks > 0 after kernel inode invalidation.
    fake.set_faults(FaultConfig::default());
    let read_bytes = std::fs::read(&hello_path).unwrap();
    assert_eq!(read_bytes, body);
    let hello_item = db
        .lock()
        .unwrap()
        .resolve_path("/Docs/hello.txt")
        .unwrap()
        .unwrap();
    let _lease = cache.fetch_content_lease(&hello_item).await.unwrap();
    mounted.invalidate_inode(hello_item.local_id);
    let meta_after = std::fs::metadata(&hello_path).unwrap();
    assert!(meta_after.blocks() > 0);

    mounted.unmount();
}
