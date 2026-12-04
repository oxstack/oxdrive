#![cfg(target_os = "linux")]

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::sync::SyncEngine;
use oxdrive_vfs::readonly::{HydrationPolicy, spawn_readonly_mount};
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_linux_fuse3_readonly_mount_e2e() {
    if !Path::new("/dev/fuse").exists() {
        eprintln!("skipping FUSE3 e2e test: /dev/fuse not available");
        return;
    }

    let tmp = tempdir().unwrap();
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

    let db = Arc::new(Mutex::new(ReplicaDb::open_in_memory().unwrap()));
    let sync = SyncEngine::new(fake.clone(), db.clone(), "default");
    sync.sync_once().await.unwrap();

    let cache = Arc::new(
        HydrationCache::new(
            fake.clone(),
            db.clone(),
            tmp.path().join("blobs"),
            tmp.path().join("staging"),
            1024 * 1024,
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
        db.clone(),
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
    assert_eq!(root_names, vec!["Design.gdoc", "Docs"]);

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

    // 6. Enable downloads and read progressively through real Linux FUSE3!
    fake.set_faults(FaultConfig {
        stream_chunk_size: 16,
        ..Default::default()
    });
    let read_bytes = std::fs::read(&hello_path).unwrap();
    assert_eq!(read_bytes, body);

    // 7. After hydration commits and kernel inode attrs are invalidated, st_blocks > 0.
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
