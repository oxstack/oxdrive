//! Phase 3 writable Linux FUSE3 adapter (`WritableDriveFs`).
//!
//! Combines all Phase 1/2 read-path hardening with full POSIX write-back semantics:
//! - Metadata lookups (`lookup`, `getattr`, `readdir`) read from a dedicated read-only SQLite WAL
//!   connection and never download file bodies (Invariant 8).
//! - Unhydrated reads spawn asynchronously on Tokio with the 128 KiB sniff budget (head + tail
//!   Range requests), progressive hydration, cancel-on-close, and `/proc/<pid>/cmdline` policy.
//! - Concurrent opens on the same item share one coherent working file (`working/work-<id>`).
//! - `O_TRUNC` skips base hydration while retaining the base `ContentVersion` for conflict checks.
//! - `fsync` makes the working file and a `dirty_markers` row durable without moving open handles.
//! - `release` marks writer close and notifies `UploadWorker` (settle-window generation cut).
//! - `create`, `mkdir`, `rename` (with atomic safe-save & `EXDEV`), `unlink`, `rmdir`, `setattr`
//!   all flow through `oxdrive-core`'s settle-window coalescer.
//! - Kernel writeback cache stays disabled in v1 (DESIGN.md Section 3).

#[cfg(target_os = "linux")]
pub use linux::{MountedWritableFs, WritableDriveFs, spawn_writable_mount};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::fs::{File, OpenOptions};
    use std::os::unix::fs::FileExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use fuser::{
        BackgroundSession, FileAttr, FileType, Filesystem, MountOption, Notifier, ReplyAttr,
        ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs,
        ReplyWrite, Request, TimeOrNow,
    };
    use oxdrive_core::CoreError;
    use oxdrive_core::cache::{HydrationCache, ProgressiveReadHandle, render_google_doc_launcher};
    use oxdrive_core::coalesce::WorkingFileLocks;
    use oxdrive_core::db::ReplicaDb;
    use oxdrive_core::model::{ContentVersion, ItemKind, ItemRecord, LocalItemId};
    use oxdrive_core::uploader::UploadWorker;
    use tokio::runtime::Handle;
    use tracing::{debug, info, warn};

    use crate::readonly::{HydrationPolicy, cleanup_stale_mount, should_use_range_read};

    const METADATA_TTL: Duration = Duration::from_secs(1);

    struct WorkingFileState {
        path: PathBuf,
        base_version: ContentVersion,
        file: Mutex<File>,
        open_writers: AtomicUsize,
        dirty: AtomicBool,
    }

    enum OpenHandle {
        Launcher(Vec<u8>),
        Working {
            state: Arc<WorkingFileState>,
            writable: bool,
        },
        LocalBlob(PathBuf),
        RemoteBinary {
            item: Box<ItemRecord>,
            range_reads: AtomicU32,
            reader: tokio::sync::Mutex<Option<Arc<ProgressiveReadHandle>>>,
        },
    }

    pub struct WritableDriveFs {
        account_id: String,
        read_db: Arc<Mutex<ReplicaDb>>,
        write_db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        uploader: Arc<UploadWorker>,
        blobs_dir: PathBuf,
        working_dir: PathBuf,
        working_locks: Arc<WorkingFileLocks>,
        settle_secs: i64,
        rt: Handle,
        policy: HydrationPolicy,
        uid: u32,
        gid: u32,
        next_fh: Arc<AtomicU64>,
        handles: Arc<Mutex<HashMap<u64, Arc<OpenHandle>>>>,
        working: Arc<Mutex<HashMap<LocalItemId, Arc<WorkingFileState>>>>,
        /// Maps absorbed staging inodes (from atomic `rename(.tmp -> target)`) to the surviving
        /// established `LocalItemId`, because the Linux FUSE kernel keeps the source inode number
        /// in its dcache entry for `target` until the next `lookup`!
        inode_aliases: Mutex<HashMap<LocalItemId, LocalItemId>>,
    }

    impl WritableDriveFs {
        #[allow(clippy::too_many_arguments)]
        pub fn new(
            account_id: String,
            read_db: Arc<Mutex<ReplicaDb>>,
            write_db: Arc<Mutex<ReplicaDb>>,
            cache: Arc<HydrationCache>,
            uploader: Arc<UploadWorker>,
            blobs_dir: PathBuf,
            working_dir: PathBuf,
            settle_secs: i64,
            rt: Handle,
            policy: HydrationPolicy,
        ) -> std::io::Result<Self> {
            std::fs::create_dir_all(&working_dir)?;
            let working_locks = uploader.working_locks();
            let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
            Ok(Self {
                account_id,
                read_db,
                write_db,
                cache,
                uploader,
                blobs_dir,
                working_dir,
                working_locks,
                settle_secs: settle_secs.max(0),
                rt,
                policy,
                uid,
                gid,
                next_fh: Arc::new(AtomicU64::new(1)),
                handles: Arc::new(Mutex::new(HashMap::new())),
                working: Arc::new(Mutex::new(HashMap::new())),
                inode_aliases: Mutex::new(HashMap::new()),
            })
        }

        /// Follows any atomic-rename alias chain to the canonical surviving `LocalItemId`.
        fn canonical_id(&self, ino: u64) -> LocalItemId {
            let aliases = self.inode_aliases.lock().unwrap();
            let mut cur = LocalItemId(ino as i64);
            for _ in 0..8 {
                if let Some(&next) = aliases.get(&cur) {
                    cur = next;
                } else {
                    break;
                }
            }
            cur
        }

        fn working_path(&self, local_id: LocalItemId) -> PathBuf {
            self.working_dir.join(format!("work-{}", local_id.0))
        }

        fn item_to_attr(&self, item: &ItemRecord) -> FileAttr {
            let mtime = item
                .modified_time
                .map(|t| {
                    let secs = t.timestamp().max(0) as u64;
                    let nanos = t.timestamp_subsec_nanos();
                    UNIX_EPOCH + Duration::new(secs, nanos)
                })
                .unwrap_or(UNIX_EPOCH);

            let (kind, perm, nlink, size, blocks) = match item.kind {
                ItemKind::Folder => {
                    let perm = if item.capabilities.can_add_children {
                        0o755
                    } else {
                        0o555
                    };
                    (FileType::Directory, perm, 2, 0, 0)
                }
                ItemKind::GoogleDoc => {
                    let len = render_google_doc_launcher(item).len() as u64;
                    (FileType::RegularFile, 0o444, 1, len, len.div_ceil(512))
                }
                ItemKind::Shortcut => {
                    let target_len = self
                        .read_db
                        .lock()
                        .unwrap()
                        .relative_shortcut_target_path(item.local_id)
                        .map(|s| s.len() as u64)
                        .unwrap_or(0);
                    (FileType::Symlink, 0o777, 1, target_len, 0)
                }
                ItemKind::File => {
                    let perm = if item.capabilities.can_edit {
                        0o644
                    } else {
                        0o444
                    };

                    // 1. Live active working file takes precedence for size & blocks.
                    let active_len = self
                        .working
                        .lock()
                        .unwrap()
                        .get(&item.local_id)
                        .and_then(|ws| ws.file.lock().unwrap().metadata().ok())
                        .map(|m| m.len());
                    if let Some(len) = active_len {
                        (FileType::RegularFile, perm, 1, len, len.div_ceil(512))
                    } else {
                        let db = self.read_db.lock().unwrap();
                        if let Ok(Some(marker)) = db.get_dirty_marker(item.local_id)
                            && let Ok(meta) = std::fs::metadata(&marker.working_path)
                        {
                            let len = meta.len();
                            (FileType::RegularFile, perm, 1, len, len.div_ceil(512))
                        } else if let Ok(Some((_, _, gen_size))) =
                            db.get_latest_unacked_generation(item.local_id)
                        {
                            (
                                FileType::RegularFile,
                                perm,
                                1,
                                gen_size,
                                gen_size.div_ceil(512),
                            )
                        } else {
                            let size = item.size.unwrap_or(0);
                            let hydrated = item.created_local_only
                                || db
                                    .find_cached_blob(item.local_id, &item.content_version())
                                    .ok()
                                    .flatten()
                                    .is_some();
                            let blocks = if hydrated { size.div_ceil(512) } else { 0 };
                            (FileType::RegularFile, perm, 1, size, blocks)
                        }
                    }
                }
            };

            FileAttr {
                ino: item.local_id.as_u64(),
                size,
                blocks,
                atime: mtime,
                mtime,
                ctime: mtime,
                crtime: mtime,
                kind,
                perm,
                nlink,
                uid: self.uid,
                gid: self.gid,
                rdev: 0,
                blksize: 4096,
                flags: 0,
            }
        }

        /// Ensures a coherent shared `WorkingFileState` exists for `item`, holding the per-item
        /// `WorkingFileLocks` lock and recording `dirty_markers.open_writers` when `add_writer` is
        /// true. Must be called only for local/fast paths (`truncate`, already active/local); slow
        /// remote base hydration is spawned asynchronously onto Tokio in `open()`.
        fn ensure_working_file_local(
            &self,
            item: &ItemRecord,
            truncate: bool,
            add_writer: bool,
        ) -> Result<Arc<WorkingFileState>, i32> {
            let item_lock = self.working_locks.lock_for(item.local_id);
            let _lock_guard = item_lock.lock().unwrap();
            let wp = self.working_path(item.local_id);
            let wp_str = wp.to_string_lossy().to_string();

            // Fast path: already active in `self.working`.
            {
                let map = self.working.lock().unwrap();
                if let Some(ws) = map.get(&item.local_id) {
                    if truncate {
                        let f = ws.file.lock().unwrap();
                        f.set_len(0).map_err(|_| libc::EIO)?;
                        ws.dirty.store(true, Ordering::Release);
                    }
                    if add_writer {
                        self.write_db
                            .lock()
                            .unwrap()
                            .mark_open_for_write(item.local_id, &wp_str, &ws.base_version)
                            .map_err(|_| libc::EIO)?;
                        ws.open_writers.fetch_add(1, Ordering::AcqRel);
                    }
                    return Ok(Arc::clone(ws));
                }
            }

            let mut base_version = item.content_version();
            let (existing_dirty, unacked_blob_path) = {
                let db = self.read_db.lock().unwrap();
                let dm = db.get_dirty_marker(item.local_id).ok().flatten();
                let ug = db
                    .get_latest_unacked_generation(item.local_id)
                    .ok()
                    .flatten()
                    .map(|(_, rel, _)| self.blobs_dir.join(rel));
                (dm, ug)
            };

            if let Some(dm) = &existing_dirty {
                if dm.base_head_revision.is_some() || dm.base_checksum.is_some() {
                    base_version = ContentVersion {
                        head_revision_id: dm.base_head_revision.clone(),
                        checksum: dm.base_checksum.clone(),
                    };
                }
                let dm_path = PathBuf::from(&dm.working_path);
                if dm_path != wp && dm_path.exists() && !truncate {
                    std::fs::copy(&dm_path, &wp).map_err(|_| libc::EIO)?;
                }
            }

            let file = if truncate {
                // O_TRUNC skips base hydration while keeping `base_version` for conflict detection!
                OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(true)
                    .open(&wp)
                    .map_err(|_| libc::EIO)?
            } else if wp.exists() && existing_dirty.is_some() {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&wp)
                    .map_err(|_| libc::EIO)?
            } else if let Some(blob_path) = unacked_blob_path
                && blob_path.exists()
            {
                std::fs::copy(&blob_path, &wp).map_err(|_| libc::EIO)?;
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&wp)
                    .map_err(|_| libc::EIO)?
            } else if item.created_local_only || item.remote_file_id.is_none() {
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&wp)
                    .map_err(|_| libc::EIO)?
            } else {
                // Needs remote base hydration — signal caller to handle asynchronously!
                return Err(libc::EAGAIN);
            };

            if add_writer {
                self.write_db
                    .lock()
                    .unwrap()
                    .mark_open_for_write(item.local_id, &wp_str, &base_version)
                    .map_err(|_| libc::EIO)?;
            }

            let ws = Arc::new(WorkingFileState {
                path: wp,
                base_version,
                file: Mutex::new(file),
                open_writers: AtomicUsize::new(usize::from(add_writer)),
                dirty: AtomicBool::new(truncate),
            });

            self.working
                .lock()
                .unwrap()
                .insert(item.local_id, Arc::clone(&ws));
            Ok(ws)
        }
    }

    impl Filesystem for WritableDriveFs {
        fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::ENOENT);
                return;
            };
            let entry = {
                let db = self.read_db.lock().unwrap();
                db.lookup_child(LocalItemId(parent as i64), name_str)
            };
            match entry {
                Ok(Some(dirent)) => {
                    let attr = self.item_to_attr(&dirent.item);
                    reply.entry(&METADATA_TTL, &attr, 0);
                }
                Ok(None) => reply.error(libc::ENOENT),
                Err(e) => {
                    warn!(parent, name = name_str, error = %e, "lookup db error");
                    reply.error(libc::EIO);
                }
            }
        }

        fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
            let local_id = self.canonical_id(ino);
            let item = {
                let db = self.read_db.lock().unwrap();
                db.get_item(local_id)
            };
            match item {
                Ok(Some(item)) if !item.trashed => {
                    let mut attr = self.item_to_attr(&item);
                    // Preserve the kernel's expected `ino` when serving an aliased dentry.
                    attr.ino = ino;
                    reply.attr(&METADATA_TTL, &attr);
                }
                Ok(_) => reply.error(libc::ENOENT),
                Err(e) => {
                    warn!(ino, error = %e, "getattr db error");
                    reply.error(libc::EIO);
                }
            }
        }

        fn setattr(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            _mode: Option<u32>,
            _uid: Option<u32>,
            _gid: Option<u32>,
            size: Option<u64>,
            _atime: Option<TimeOrNow>,
            mtime: Option<TimeOrNow>,
            _ctime: Option<SystemTime>,
            _fh: Option<u64>,
            _crtime: Option<SystemTime>,
            _chgtime: Option<SystemTime>,
            _bkuptime: Option<SystemTime>,
            _flags: Option<u32>,
            reply: ReplyAttr,
        ) {
            let local_id = self.canonical_id(ino);
            let item = {
                let db = self.read_db.lock().unwrap();
                db.get_item(local_id)
            };
            let Ok(Some(item)) = item else {
                reply.error(libc::ENOENT);
                return;
            };
            if item.trashed {
                reply.error(libc::ENOENT);
                return;
            }

            if let Some(new_size) = size {
                if item.kind == ItemKind::GoogleDoc || !item.capabilities.can_edit {
                    reply.error(libc::EROFS);
                    return;
                }
                if item.kind == ItemKind::Folder {
                    reply.error(libc::EISDIR);
                    return;
                }
                let ws_res = match self.ensure_working_file_local(&item, new_size == 0, false) {
                    Ok(ws) => Ok(ws),
                    Err(libc::EAGAIN) => {
                        // Non-zero truncate on unhydrated file: hydrate base bytes then set_len.
                        let wp = self.working_path(local_id);
                        let lease = self
                            .rt
                            .block_on(self.cache.fetch_content_lease(&item))
                            .map_err(|_| libc::EIO);
                        lease.and_then(|l| {
                            let item_lock = self.working_locks.lock_for(local_id);
                            let _g = item_lock.lock().unwrap();
                            std::fs::copy(l.path(), &wp).map_err(|_| libc::EIO)?;
                            let f = OpenOptions::new()
                                .read(true)
                                .write(true)
                                .open(&wp)
                                .map_err(|_| libc::EIO)?;
                            let ws = Arc::new(WorkingFileState {
                                path: wp,
                                base_version: item.content_version(),
                                file: Mutex::new(f),
                                open_writers: AtomicUsize::new(0),
                                dirty: AtomicBool::new(true),
                            });
                            self.working
                                .lock()
                                .unwrap()
                                .insert(local_id, Arc::clone(&ws));
                            Ok(ws)
                        })
                    }
                    Err(e) => Err(e),
                };
                match ws_res {
                    Ok(ws) => {
                        let item_lock = self.working_locks.lock_for(local_id);
                        let _g = item_lock.lock().unwrap();
                        {
                            let f = ws.file.lock().unwrap();
                            if f.set_len(new_size).is_err() || f.sync_all().is_err() {
                                reply.error(libc::EIO);
                                return;
                            }
                        }
                        ws.dirty.store(true, Ordering::Release);
                        let path_str = ws.path.to_string_lossy().to_string();
                        {
                            let mut wdb = self.write_db.lock().unwrap();
                            if wdb
                                .mark_dirty_fsync(local_id, &path_str, &ws.base_version, new_size)
                                .is_err()
                            {
                                reply.error(libc::EIO);
                                return;
                            }
                            if ws.open_writers.load(Ordering::Acquire) == 0
                                && wdb
                                    .mark_dirty_closed_with_settle(
                                        local_id,
                                        new_size,
                                        self.settle_secs,
                                    )
                                    .is_err()
                            {
                                reply.error(libc::EIO);
                                return;
                            }
                        }
                        if ws.open_writers.load(Ordering::Acquire) == 0 {
                            self.working.lock().unwrap().remove(&local_id);
                            self.uploader.notify();
                        }
                    }
                    Err(errno) => {
                        reply.error(errno);
                        return;
                    }
                }
            }

            if let Some(mt) = mtime {
                let dt: chrono::DateTime<chrono::Utc> = match mt {
                    TimeOrNow::SpecificTime(st) => st.into(),
                    TimeOrNow::Now => chrono::Utc::now(),
                };
                let _ = self.write_db.lock().unwrap().local_set_mtime(local_id, dt);
            }

            let refreshed = self
                .read_db
                .lock()
                .unwrap()
                .get_item(local_id)
                .ok()
                .flatten()
                .unwrap_or(item);
            let mut attr = self.item_to_attr(&refreshed);
            attr.ino = ino;
            reply.attr(&METADATA_TTL, &attr);
        }

        fn readdir(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            _fh: u64,
            offset: i64,
            mut reply: ReplyDirectory,
        ) {
            let entries = {
                let db = self.read_db.lock().unwrap();
                db.list_dirents(LocalItemId(ino as i64))
            };
            let Ok(dirents) = entries else {
                reply.error(libc::EIO);
                return;
            };

            let mut list: Vec<(u64, FileType, String)> = Vec::with_capacity(dirents.len() + 2);
            list.push((ino, FileType::Directory, ".".into()));
            list.push((ino, FileType::Directory, "..".into()));
            for d in dirents {
                let ft = match d.item.kind {
                    ItemKind::Folder => FileType::Directory,
                    ItemKind::Shortcut => FileType::Symlink,
                    ItemKind::File | ItemKind::GoogleDoc => FileType::RegularFile,
                };
                list.push((d.item.local_id.as_u64(), ft, d.display_name));
            }

            for (idx, (child_ino, ft, name)) in list.into_iter().enumerate().skip(offset as usize) {
                if reply.add(child_ino, (idx + 1) as i64, ft, name) {
                    break;
                }
            }
            reply.ok();
        }

        fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
            let local_id = self.canonical_id(ino);
            let target = self
                .read_db
                .lock()
                .unwrap()
                .relative_shortcut_target_path(local_id);
            match target {
                Ok(path) => reply.data(path.as_bytes()),
                Err(e) => {
                    debug!(ino, error = %e, "readlink failed");
                    reply.error(libc::ENOENT);
                }
            }
        }

        fn create(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            _flags: i32,
            reply: ReplyCreate,
        ) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::EINVAL);
                return;
            };
            let item = {
                let mut db = self.write_db.lock().unwrap();
                db.local_create_file(
                    &self.account_id,
                    LocalItemId(parent as i64),
                    name_str,
                    self.settle_secs,
                )
            };
            let item = match item {
                Ok(i) => i,
                Err(e) => {
                    warn!(parent, name = name_str, error = %e, "create failed");
                    reply.error(core_err_to_errno(&e));
                    return;
                }
            };

            match self.ensure_working_file_local(&item, true, true) {
                Ok(ws) => {
                    let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                    self.handles.lock().unwrap().insert(
                        fh,
                        Arc::new(OpenHandle::Working {
                            state: ws,
                            writable: true,
                        }),
                    );
                    let attr = self.item_to_attr(&item);
                    reply.created(&METADATA_TTL, &attr, 0, fh, 0);
                }
                Err(errno) => reply.error(errno),
            }
        }

        fn mkdir(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            reply: ReplyEntry,
        ) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::EINVAL);
                return;
            };
            let item = {
                let mut db = self.write_db.lock().unwrap();
                db.local_create_folder(
                    &self.account_id,
                    LocalItemId(parent as i64),
                    name_str,
                    self.settle_secs,
                )
            };
            match item {
                Ok(folder) => {
                    self.uploader.notify();
                    let attr = self.item_to_attr(&folder);
                    reply.entry(&METADATA_TTL, &attr, 0);
                }
                Err(e) => reply.error(core_err_to_errno(&e)),
            }
        }

        fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
            let local_id = self.canonical_id(ino);
            let acc_mode = flags & libc::O_ACCMODE;
            let wants_write = acc_mode == libc::O_WRONLY
                || acc_mode == libc::O_RDWR
                || (flags & (libc::O_TRUNC | libc::O_APPEND)) != 0;
            let wants_trunc = (flags & libc::O_TRUNC) != 0;

            let item = {
                let db = self.read_db.lock().unwrap();
                db.get_item(local_id)
            };
            let Ok(Some(item)) = item else {
                reply.error(libc::ENOENT);
                return;
            };
            if item.trashed {
                reply.error(libc::ENOENT);
                return;
            }
            if item.kind == ItemKind::Folder {
                reply.error(libc::EISDIR);
                return;
            }

            if item.kind == ItemKind::GoogleDoc {
                if wants_write {
                    reply.error(libc::EROFS);
                    return;
                }
                let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                self.handles.lock().unwrap().insert(
                    fh,
                    Arc::new(OpenHandle::Launcher(render_google_doc_launcher(&item))),
                );
                reply.opened(fh, 0);
                return;
            }

            if wants_write {
                if !item.capabilities.can_edit {
                    reply.error(libc::EROFS);
                    return;
                }
                match self.ensure_working_file_local(&item, wants_trunc, true) {
                    Ok(ws) => {
                        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                        self.handles.lock().unwrap().insert(
                            fh,
                            Arc::new(OpenHandle::Working {
                                state: ws,
                                writable: true,
                            }),
                        );
                        reply.opened(fh, 0);
                    }
                    Err(libc::EAGAIN) => {
                        // Non-blocking async write-open: hydrate base bytes + copy into working
                        // file on Tokio so the FUSE thread NEVER freezes `ls`/`stat`!
                        let cache = Arc::clone(&self.cache);
                        let write_db = Arc::clone(&self.write_db);
                        let working_locks = Arc::clone(&self.working_locks);
                        let working = Arc::clone(&self.working);
                        let handles = Arc::clone(&self.handles);
                        let next_fh = Arc::clone(&self.next_fh);
                        let wp = self.working_path(local_id);

                        self.rt.spawn(async move {
                            let lease = match cache.fetch_content_lease(&item).await {
                                Ok(l) => l,
                                Err(e) => {
                                    warn!(
                                        local_id = local_id.0,
                                        error = %e,
                                        "async base hydration failed on writable open"
                                    );
                                    reply.error(libc::EIO);
                                    return;
                                }
                            };
                            let base_ver = item.content_version();
                            let wp_str = wp.to_string_lossy().to_string();
                            let ws_res: Result<Arc<WorkingFileState>, i32> = (|| {
                                let item_lock = working_locks.lock_for(local_id);
                                let _guard = item_lock.lock().unwrap();
                                if let Some(existing) =
                                    working.lock().unwrap().get(&local_id).cloned()
                                {
                                    write_db
                                        .lock()
                                        .unwrap()
                                        .mark_open_for_write(
                                            local_id,
                                            &wp_str,
                                            &existing.base_version,
                                        )
                                        .map_err(|_| libc::EIO)?;
                                    existing.open_writers.fetch_add(1, Ordering::AcqRel);
                                    return Ok(existing);
                                }
                                std::fs::copy(lease.path(), &wp).map_err(|_| libc::EIO)?;
                                let file = OpenOptions::new()
                                    .read(true)
                                    .write(true)
                                    .open(&wp)
                                    .map_err(|_| libc::EIO)?;
                                write_db
                                    .lock()
                                    .unwrap()
                                    .mark_open_for_write(local_id, &wp_str, &base_ver)
                                    .map_err(|_| libc::EIO)?;
                                let ws = Arc::new(WorkingFileState {
                                    path: wp,
                                    base_version: base_ver,
                                    file: Mutex::new(file),
                                    open_writers: AtomicUsize::new(1),
                                    dirty: AtomicBool::new(false),
                                });
                                working.lock().unwrap().insert(local_id, Arc::clone(&ws));
                                Ok(ws)
                            })(
                            );

                            match ws_res {
                                Ok(ws) => {
                                    let fh = next_fh.fetch_add(1, Ordering::Relaxed);
                                    handles.lock().unwrap().insert(
                                        fh,
                                        Arc::new(OpenHandle::Working {
                                            state: ws,
                                            writable: true,
                                        }),
                                    );
                                    reply.opened(fh, 0);
                                }
                                Err(errno) => reply.error(errno),
                            }
                        });
                    }
                    Err(errno) => reply.error(errno),
                }
                return;
            }

            // Read-only open: serve coherent local edits first if active working file,
            // dirty marker, or unacked local generation exists!
            if let Some(ws) = self.working.lock().unwrap().get(&local_id).cloned() {
                let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                self.handles.lock().unwrap().insert(
                    fh,
                    Arc::new(OpenHandle::Working {
                        state: ws,
                        writable: false,
                    }),
                );
                reply.opened(fh, 0);
                return;
            }

            let local_override_path = {
                let db = self.read_db.lock().unwrap();
                if let Ok(Some(dm)) = db.get_dirty_marker(local_id)
                    && Path::new(&dm.working_path).exists()
                {
                    Some(PathBuf::from(dm.working_path))
                } else if let Ok(Some((_, rel, _))) = db.get_latest_unacked_generation(local_id) {
                    let p = self.blobs_dir.join(rel);
                    p.exists().then_some(p)
                } else {
                    None
                }
            };
            if let Some(path) = local_override_path {
                let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                self.handles
                    .lock()
                    .unwrap()
                    .insert(fh, Arc::new(OpenHandle::LocalBlob(path)));
                reply.opened(fh, 0);
                return;
            }

            if item.created_local_only && item.remote_file_id.is_none() {
                let wp = self.working_path(local_id);
                if !wp.exists() {
                    let _ = OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .write(true)
                        .open(&wp);
                }
                let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                self.handles
                    .lock()
                    .unwrap()
                    .insert(fh, Arc::new(OpenHandle::LocalBlob(wp)));
                reply.opened(fh, 0);
                return;
            }

            if !item.capabilities.can_download {
                reply.error(libc::EACCES);
                return;
            }

            let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
            self.handles.lock().unwrap().insert(
                fh,
                Arc::new(OpenHandle::RemoteBinary {
                    item: Box::new(item),
                    range_reads: AtomicU32::new(0),
                    reader: tokio::sync::Mutex::new(None),
                }),
            );
            reply.opened(fh, 0);
        }

        fn read(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            fh: u64,
            offset: i64,
            size: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyData,
        ) {
            if offset < 0 {
                reply.error(libc::EINVAL);
                return;
            }
            let handle = self.handles.lock().unwrap().get(&fh).cloned();
            let Some(handle) = handle else {
                reply.error(libc::EBADF);
                return;
            };

            match handle.as_ref() {
                OpenHandle::Launcher(bytes) => {
                    let start = (offset as usize).min(bytes.len());
                    let end = start.saturating_add(size as usize).min(bytes.len());
                    reply.data(&bytes[start..end]);
                    return;
                }
                OpenHandle::Working { state, .. } => {
                    let mut buf = vec![0u8; size as usize];
                    let f = state.file.lock().unwrap();
                    match f.read_at(&mut buf, offset as u64) {
                        Ok(n) => reply.data(&buf[..n]),
                        Err(_) => reply.error(libc::EIO),
                    }
                    return;
                }
                OpenHandle::LocalBlob(path) => {
                    let mut buf = vec![0u8; size as usize];
                    match File::open(path).and_then(|f| f.read_at(&mut buf, offset as u64)) {
                        Ok(n) => reply.data(&buf[..n]),
                        Err(_) => reply.error(libc::EIO),
                    }
                    return;
                }
                OpenHandle::RemoteBinary { .. } => {}
            }

            // Non-blocking async read onto Tokio (preserves Phase 1/2 hardening: slow downloads
            // never block `ls`/`stat`, 128 KiB head/tail sniff budget, caller policy).
            let pid = req.pid();
            let cache = Arc::clone(&self.cache);
            let policy = self.policy.clone();
            let off_u64 = offset as u64;
            let len_usize = size as usize;

            self.rt.spawn(async move {
                let OpenHandle::RemoteBinary {
                    item,
                    range_reads,
                    reader,
                } = handle.as_ref()
                else {
                    reply.error(libc::EIO);
                    return;
                };

                let already_hydrated = cache.is_hydrated(item).unwrap_or(false);
                if !already_hydrated && policy.is_pid_denied(pid) {
                    debug!(
                        ino,
                        pid, "denied unhydrated read for background indexer/thumbnailer"
                    );
                    reply.error(libc::EACCES);
                    return;
                }

                let has_active_stream = reader.lock().await.is_some();
                if !already_hydrated && !has_active_stream {
                    let prior = range_reads.load(Ordering::Relaxed);
                    if should_use_range_read(item.size, off_u64, len_usize, prior) {
                        range_reads.fetch_add(1, Ordering::Relaxed);
                        match cache.read_range(item, off_u64, len_usize).await {
                            Ok(bytes) => {
                                reply.data(&bytes);
                                return;
                            }
                            Err(e) => {
                                warn!(ino, off_u64, len_usize, error = %e, "range read failed");
                                reply.error(libc::EIO);
                                return;
                            }
                        }
                    }
                }

                let prog = {
                    let mut guard = reader.lock().await;
                    if let Some(existing) = guard.as_ref() {
                        Arc::clone(existing)
                    } else {
                        match cache.open_progressive(item).await {
                            Ok(r) => {
                                let arc = Arc::new(r);
                                *guard = Some(Arc::clone(&arc));
                                arc
                            }
                            Err(e) => {
                                warn!(ino, error = %e, "progressive hydration start failed");
                                reply.error(libc::EIO);
                                return;
                            }
                        }
                    }
                };

                match prog.read_at(off_u64, len_usize).await {
                    Ok(bytes) => reply.data(&bytes),
                    Err(e) => {
                        warn!(ino, off_u64, len_usize, error = %e, "progressive read failed");
                        reply.error(libc::EIO);
                    }
                }
            });
        }

        fn write(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            fh: u64,
            offset: i64,
            data: &[u8],
            _write_flags: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyWrite,
        ) {
            if offset < 0 {
                reply.error(libc::EINVAL);
                return;
            }
            let local_id = self.canonical_id(ino);
            let handle = self.handles.lock().unwrap().get(&fh).cloned();
            let Some(handle) = handle else {
                reply.error(libc::EBADF);
                return;
            };
            let OpenHandle::Working { state, writable } = handle.as_ref() else {
                reply.error(libc::EROFS);
                return;
            };
            if !*writable {
                reply.error(libc::EBADF);
                return;
            }

            let item_lock = self.working_locks.lock_for(local_id);
            let _guard = item_lock.lock().unwrap();
            let written = {
                let f = state.file.lock().unwrap();
                f.write_at(data, offset as u64)
            };
            match written {
                Ok(n) => {
                    if !state.dirty.swap(true, Ordering::AcqRel) {
                        let _ = self.write_db.lock().unwrap().mark_dirty_written(local_id);
                    }
                    reply.written(n as u32);
                }
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn fsync(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            fh: u64,
            _datasync: bool,
            reply: ReplyEmpty,
        ) {
            let local_id = self.canonical_id(ino);
            let ws = self
                .handles
                .lock()
                .unwrap()
                .get(&fh)
                .and_then(|h| match h.as_ref() {
                    OpenHandle::Working { state, .. } => Some(Arc::clone(state)),
                    _ => None,
                })
                .or_else(|| self.working.lock().unwrap().get(&local_id).cloned());

            if let Some(state) = ws {
                let item_lock = self.working_locks.lock_for(local_id);
                let _guard = item_lock.lock().unwrap();
                let size = {
                    let f = state.file.lock().unwrap();
                    if f.sync_all().is_err() {
                        reply.error(libc::EIO);
                        return;
                    }
                    f.metadata().map(|m| m.len()).unwrap_or(0)
                };
                let path_str = state.path.to_string_lossy().to_string();
                let res = self.write_db.lock().unwrap().mark_dirty_fsync(
                    local_id,
                    &path_str,
                    &state.base_version,
                    size,
                );
                if let Err(e) = res {
                    warn!(ino, error = %e, "fsync dirty marker commit failed");
                    reply.error(libc::EIO);
                    return;
                }
                state.dirty.store(false, Ordering::Release);
                self.uploader.notify();
            }
            reply.ok();
        }

        fn flush(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            fh: u64,
            _lock_owner: u64,
            reply: ReplyEmpty,
        ) {
            let local_id = self.canonical_id(ino);
            let handle = self.handles.lock().unwrap().get(&fh).cloned();
            if let Some(h) = handle
                && let OpenHandle::Working { state, writable } = h.as_ref()
                && *writable
                && state.dirty.load(Ordering::Acquire)
            {
                let item_lock = self.working_locks.lock_for(local_id);
                let _guard = item_lock.lock().unwrap();
                let size = {
                    let f = state.file.lock().unwrap();
                    if f.sync_all().is_err() {
                        reply.error(libc::EIO);
                        return;
                    }
                    match f.metadata() {
                        Ok(m) => m.len(),
                        Err(_) => {
                            reply.error(libc::EIO);
                            return;
                        }
                    }
                };
                let path_str = state.path.to_string_lossy().to_string();
                if let Err(e) = self.write_db.lock().unwrap().mark_dirty_fsync(
                    local_id,
                    &path_str,
                    &state.base_version,
                    size,
                ) {
                    warn!(ino, error = %e, "flush dirty marker commit failed; returning EIO");
                    reply.error(libc::EIO);
                    return;
                }
                state.dirty.store(false, Ordering::Release);
            }
            reply.ok();
        }

        fn release(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            fh: u64,
            _flags: i32,
            _lock_owner: Option<u64>,
            _flush: bool,
            reply: ReplyEmpty,
        ) {
            let local_id = self.canonical_id(ino);
            let removed = self.handles.lock().unwrap().remove(&fh);
            if let Some(handle) = removed
                && let OpenHandle::Working { state, writable } = handle.as_ref()
                && *writable
            {
                let item_lock = self.working_locks.lock_for(local_id);
                let _guard = item_lock.lock().unwrap();
                let prev = state.open_writers.fetch_sub(1, Ordering::AcqRel);
                let size = {
                    let f = state.file.lock().unwrap();
                    if state.dirty.load(Ordering::Acquire) {
                        let _ = f.sync_all();
                    }
                    f.metadata().map(|m| m.len()).unwrap_or(0)
                };
                if prev == 1 {
                    let path_str = state.path.to_string_lossy().to_string();
                    {
                        let mut wdb = self.write_db.lock().unwrap();
                        if state.dirty.load(Ordering::Acquire)
                            && let Err(e) =
                                wdb.mark_dirty_fsync(local_id, &path_str, &state.base_version, size)
                        {
                            warn!(ino, error = %e, "release dirty marker persist failed");
                        }
                        if let Err(e) =
                            wdb.mark_dirty_closed_with_settle(local_id, size, self.settle_secs)
                        {
                            warn!(ino, error = %e, "release mark_dirty_closed failed");
                        }
                    }
                    // Drop active handle entry while keeping `working/work-<id>` on disk for
                    // UploadWorker to snapshot into an immutable generation after settle window.
                    self.working.lock().unwrap().remove(&local_id);
                    self.uploader.notify();
                } else if let Err(e) = self.write_db.lock().unwrap().mark_dirty_closed_with_settle(
                    local_id,
                    size,
                    self.settle_secs,
                ) {
                    warn!(ino, error = %e, "release open_writers decrement failed");
                }
            }
            reply.ok();
        }

        fn rename(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            newparent: u64,
            newname: &OsStr,
            flags: u32,
            reply: ReplyEmpty,
        ) {
            let (Some(old_name), Some(new_name)) = (name.to_str(), newname.to_str()) else {
                reply.error(libc::EINVAL);
                return;
            };
            // Reject RENAME_EXCHANGE (2) / RENAME_WHITEOUT (4); honor RENAME_NOREPLACE (1).
            const RENAME_NOREPLACE: u32 = 1;
            if (flags & !RENAME_NOREPLACE) != 0 {
                reply.error(libc::EINVAL);
                return;
            }
            if (flags & RENAME_NOREPLACE) != 0
                && self
                    .read_db
                    .lock()
                    .unwrap()
                    .lookup_child(LocalItemId(newparent as i64), new_name)
                    .ok()
                    .flatten()
                    .is_some()
            {
                reply.error(libc::EEXIST);
                return;
            }

            let res = {
                let mut db = self.write_db.lock().unwrap();
                db.local_rename(
                    LocalItemId(parent as i64),
                    old_name,
                    LocalItemId(newparent as i64),
                    new_name,
                    self.settle_secs,
                )
            };
            match res {
                Ok(outcome) => {
                    if let Some(absorbed_src) = outcome.absorbed_src_id {
                        // Record inode alias so kernel dcache entries still pointing at
                        // `absorbed_src` seamlessly route to `outcome.surviving_id`!
                        self.inode_aliases
                            .lock()
                            .unwrap()
                            .insert(absorbed_src, outcome.surviving_id);
                        // Coherently adopt the absorbed staging working file onto `surviving_id`!
                        let src_wp = self.working_path(absorbed_src);
                        let dst_wp = self.working_path(outcome.surviving_id);
                        {
                            let mut map = self.working.lock().unwrap();
                            map.remove(&absorbed_src);
                            map.remove(&outcome.surviving_id);
                        }
                        let dst_lock = self.working_locks.lock_for(outcome.surviving_id);
                        let _dst_guard = dst_lock.lock().unwrap();
                        if src_wp.exists() && std::fs::rename(&src_wp, &dst_wp).is_ok() {
                            let dst_str = dst_wp.to_string_lossy().to_string();
                            let size = std::fs::metadata(&dst_wp).map(|m| m.len()).unwrap_or(0);
                            let mut wdb = self.write_db.lock().unwrap();
                            if let Ok(Some(dm)) = wdb.get_dirty_marker(outcome.surviving_id) {
                                let base = ContentVersion {
                                    head_revision_id: dm.base_head_revision,
                                    checksum: dm.base_checksum,
                                };
                                let _ = wdb.mark_dirty_fsync(
                                    outcome.surviving_id,
                                    &dst_str,
                                    &base,
                                    size,
                                );
                                if dm.closed_at.is_some() {
                                    let _ = wdb.mark_dirty_closed_with_settle(
                                        outcome.surviving_id,
                                        size,
                                        self.settle_secs,
                                    );
                                }
                            }
                        } else if dst_wp.exists() {
                            // `src` was absorbed via a generation blob (no working file); drop
                            // any stale working file previously belonging to `dst` if `dst` no
                            // longer has an active dirty marker.
                            let has_marker = self
                                .read_db
                                .lock()
                                .unwrap()
                                .get_dirty_marker(outcome.surviving_id)
                                .ok()
                                .flatten()
                                .is_some();
                            if !has_marker {
                                let _ = std::fs::remove_file(&dst_wp);
                            }
                        }
                    }
                    self.uploader.notify();
                    reply.ok();
                }
                Err(e) => {
                    debug!(old_name, new_name, error = %e, "rename failed");
                    reply.error(core_err_to_errno(&e));
                }
            }
        }

        fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::EINVAL);
                return;
            };
            let res = self.write_db.lock().unwrap().local_unlink(
                LocalItemId(parent as i64),
                name_str,
                self.settle_secs,
            );
            match res {
                Ok(removed_id) => {
                    self.working.lock().unwrap().remove(&removed_id);
                    let _ = std::fs::remove_file(self.working_path(removed_id));
                    self.uploader.notify();
                    reply.ok();
                }
                Err(e) => reply.error(core_err_to_errno(&e)),
            }
        }

        fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::EINVAL);
                return;
            };
            let res = self.write_db.lock().unwrap().local_rmdir(
                LocalItemId(parent as i64),
                name_str,
                self.settle_secs,
            );
            match res {
                Ok(_) => {
                    self.uploader.notify();
                    reply.ok();
                }
                Err(e) => reply.error(core_err_to_errno(&e)),
            }
        }

        fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
            let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
            let c_path = std::ffi::CString::new(self.working_dir.to_string_lossy().as_bytes())
                .unwrap_or_else(|_| std::ffi::CString::new("/").unwrap());
            let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut st) };
            if rc == 0 {
                reply.statfs(
                    st.f_blocks,
                    st.f_bfree,
                    st.f_bavail,
                    st.f_files,
                    st.f_ffree,
                    st.f_bsize as u32,
                    255,
                    st.f_frsize as u32,
                );
            } else {
                reply.statfs(
                    1024 * 1024,
                    512 * 1024,
                    512 * 1024,
                    1_000_000,
                    999_000,
                    4096,
                    255,
                    4096,
                );
            }
        }
    }

    fn core_err_to_errno(err: &CoreError) -> i32 {
        match err {
            CoreError::NotFound(_) => libc::ENOENT,
            CoreError::PermissionDenied(_) => libc::EACCES,
            CoreError::NoSpace { .. } => libc::ENOSPC,
            CoreError::CrossScopeUnsupported(_) => libc::EXDEV,
            CoreError::Io(io_err) => match io_err.kind() {
                std::io::ErrorKind::NotFound => libc::ENOENT,
                std::io::ErrorKind::AlreadyExists => libc::EEXIST,
                std::io::ErrorKind::PermissionDenied => libc::EACCES,
                std::io::ErrorKind::DirectoryNotEmpty => libc::ENOTEMPTY,
                std::io::ErrorKind::IsADirectory => libc::EISDIR,
                std::io::ErrorKind::NotADirectory => libc::ENOTDIR,
                _ => libc::EIO,
            },
            _ => libc::EIO,
        }
    }

    pub struct MountedWritableFs {
        session: BackgroundSession,
        notifier: Notifier,
    }

    impl MountedWritableFs {
        pub fn notifier(&self) -> Notifier {
            self.session.notifier()
        }

        pub fn invalidate_inode(&self, item_id: LocalItemId) {
            if let Err(e) = self.notifier.inval_inode(item_id.as_u64(), 0, 0) {
                debug!(item_id = item_id.0, error = %e, "inval_inode returned non-fatal error");
            }
        }

        pub fn invalidate_entry(&self, parent_id: LocalItemId, name: &str) {
            if let Err(e) = self
                .notifier
                .inval_entry(parent_id.as_u64(), OsStr::new(name))
            {
                debug!(
                    parent_id = parent_id.0,
                    name,
                    error = %e,
                    "inval_entry returned non-fatal error"
                );
            }
        }

        pub fn unmount(self) {
            self.session.join();
        }
    }

    /// Mounts `WritableDriveFs` in the background using FUSE3 with kernel writeback cache
    /// disabled (DESIGN.md Section 3). Cleans up any stale FUSE mount first.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_writable_mount(
        mountpoint: &Path,
        account_id: String,
        read_db: Arc<Mutex<ReplicaDb>>,
        write_db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        uploader: Arc<UploadWorker>,
        blobs_dir: PathBuf,
        working_dir: PathBuf,
        settle_secs: i64,
        rt: Handle,
        policy: HydrationPolicy,
    ) -> std::io::Result<MountedWritableFs> {
        cleanup_stale_mount(mountpoint);
        std::fs::create_dir_all(mountpoint)?;

        let fs = WritableDriveFs::new(
            account_id,
            read_db,
            write_db,
            cache,
            uploader,
            blobs_dir,
            working_dir,
            settle_secs,
            rt,
            policy,
        )?;
        let options = vec![
            MountOption::RW,
            MountOption::FSName("oxdrive".into()),
            MountOption::Subtype("oxdrive".into()),
            MountOption::DefaultPermissions,
        ];
        info!(mountpoint = %mountpoint.display(), "mounting writable FUSE3 Google Drive");
        let _mount_guard = crate::FUSE_MOUNT_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let session = fuser::spawn_mount2(fs, mountpoint, &options)?;
        let notifier = session.notifier();
        Ok(MountedWritableFs { session, notifier })
    }
}
