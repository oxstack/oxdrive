//! Phase 1 read-only Linux FUSE3 adapter (`ReadOnlyDriveFs`).
//!
//! Serves all metadata (`lookup`, `getattr`, `readdir`) strictly from SQLite with zero
//! body downloads, reports `st_blocks = 0` for unhydrated files, enforces caller-based
//! hydration policy against thumbnailers/indexers, synthesizes `.gdoc` launchers in memory,
//! and streams binary file reads progressively via `HydrationCache`.

use std::collections::HashSet;

/// Caller-based hydration policy (DESIGN.md Section 3).
/// Prevents file-manager thumbnailers and desktop indexers from downloading online-only files.
#[derive(Debug, Clone)]
pub struct HydrationPolicy {
    denied_comms: HashSet<String>,
}

impl Default for HydrationPolicy {
    fn default() -> Self {
        let defaults = [
            "tumblerd",
            "tracker-miner-fs",
            "tracker-miner-fs-3",
            "tracker-extract",
            "tracker-extract-3",
            "baloo_file",
            "baloo_file_extractor",
            "updatedb",
            "plocate",
            "glycin-thumbnailer",
            "gdk-pixbuf-thumbnailer",
            "ffmpegthumbnailer",
            "evince-thumbnailer",
            "gsf-office-thumbnailer",
        ];
        Self {
            denied_comms: defaults.into_iter().map(String::from).collect(),
        }
    }
}

impl HydrationPolicy {
    pub fn with_denied_comms(comms: impl IntoIterator<Item = String>) -> Self {
        Self {
            denied_comms: comms.into_iter().collect(),
        }
    }

    pub fn is_comm_denied(&self, comm: &str) -> bool {
        self.denied_comms.contains(comm.trim())
    }

    #[cfg(target_os = "linux")]
    pub fn is_pid_denied(&self, pid: u32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/comm"))
            .ok()
            .is_some_and(|comm| self.is_comm_denied(&comm))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn is_pid_denied(&self, _pid: u32) -> bool {
        false
    }
}

#[cfg(target_os = "linux")]
pub use linux::{MountedReadOnlyFs, cleanup_stale_mount, spawn_readonly_mount};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use fuser::{
        BackgroundSession, FileAttr, FileType, Filesystem, MountOption, Notifier, ReplyAttr,
        ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite,
        Request, TimeOrNow,
    };
    use oxdrive_core::cache::{HydrationCache, ProgressiveReadHandle, render_google_doc_launcher};
    use oxdrive_core::db::ReplicaDb;
    use oxdrive_core::model::{ItemKind, ItemRecord, LocalItemId};
    use tokio::runtime::Handle;
    use tracing::{debug, info, warn};

    use super::HydrationPolicy;

    const METADATA_TTL: Duration = Duration::from_secs(2);

    enum OpenFileHandle {
        Launcher(Vec<u8>),
        Binary {
            item: Box<ItemRecord>,
            reader: Mutex<Option<Arc<ProgressiveReadHandle>>>,
        },
    }

    pub struct ReadOnlyDriveFs {
        db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        rt: Handle,
        policy: HydrationPolicy,
        uid: u32,
        gid: u32,
        next_fh: AtomicU64,
        handles: Mutex<HashMap<u64, Arc<OpenFileHandle>>>,
    }

    impl ReadOnlyDriveFs {
        pub fn new(
            db: Arc<Mutex<ReplicaDb>>,
            cache: Arc<HydrationCache>,
            rt: Handle,
            policy: HydrationPolicy,
        ) -> Self {
            let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
            Self {
                db,
                cache,
                rt,
                policy,
                uid,
                gid,
                next_fh: AtomicU64::new(1),
                handles: Mutex::new(HashMap::new()),
            }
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
                ItemKind::Folder => (FileType::Directory, 0o555, 2, 0, 0),
                ItemKind::GoogleDoc => {
                    let len = render_google_doc_launcher(item).len() as u64;
                    (FileType::RegularFile, 0o444, 1, len, len.div_ceil(512))
                }
                ItemKind::File | ItemKind::Shortcut => {
                    let size = item.size.unwrap_or(0);
                    let hydrated = self.cache.is_hydrated(item).unwrap_or(false);
                    // Unhydrated files report st_blocks = 0 (DESIGN.md Section 3).
                    let blocks = if hydrated { size.div_ceil(512) } else { 0 };
                    (FileType::RegularFile, 0o444, 1, size, blocks)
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
    }

    impl Filesystem for ReadOnlyDriveFs {
        fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
            let Some(name_str) = name.to_str() else {
                reply.error(libc::ENOENT);
                return;
            };
            let entry = {
                let db = self.db.lock().unwrap();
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
            let item = {
                let db = self.db.lock().unwrap();
                db.get_item(LocalItemId(ino as i64))
            };
            match item {
                Ok(Some(item)) if !item.trashed => {
                    let attr = self.item_to_attr(&item);
                    reply.attr(&METADATA_TTL, &attr);
                }
                Ok(_) => reply.error(libc::ENOENT),
                Err(e) => {
                    warn!(ino, error = %e, "getattr db error");
                    reply.error(libc::EIO);
                }
            }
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
                let db = self.db.lock().unwrap();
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
                let ft = if d.item.kind == ItemKind::Folder {
                    FileType::Directory
                } else {
                    FileType::RegularFile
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

        fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
            let acc_mode = flags & libc::O_ACCMODE;
            if acc_mode == libc::O_WRONLY
                || acc_mode == libc::O_RDWR
                || (flags & (libc::O_TRUNC | libc::O_CREAT | libc::O_APPEND)) != 0
            {
                reply.error(libc::EROFS);
                return;
            }

            let item = {
                let db = self.db.lock().unwrap();
                db.get_item(LocalItemId(ino as i64))
            };
            let Ok(Some(item)) = item else {
                reply.error(libc::ENOENT);
                return;
            };
            if item.trashed {
                reply.error(libc::ENOENT);
                return;
            }

            let handle = match item.kind {
                ItemKind::Folder => {
                    reply.error(libc::EISDIR);
                    return;
                }
                ItemKind::GoogleDoc => OpenFileHandle::Launcher(render_google_doc_launcher(&item)),
                ItemKind::File | ItemKind::Shortcut => {
                    if !item.capabilities.can_download {
                        reply.error(libc::EACCES);
                        return;
                    }
                    OpenFileHandle::Binary {
                        item: Box::new(item),
                        reader: Mutex::new(None),
                    }
                }
            };

            let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
            self.handles.lock().unwrap().insert(fh, Arc::new(handle));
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
            let handle = {
                let map = self.handles.lock().unwrap();
                map.get(&fh).cloned()
            };
            let Some(handle) = handle else {
                reply.error(libc::EBADF);
                return;
            };

            match handle.as_ref() {
                OpenFileHandle::Launcher(bytes) => {
                    let start = (offset as usize).min(bytes.len());
                    let end = start.saturating_add(size as usize).min(bytes.len());
                    reply.data(&bytes[start..end]);
                }
                OpenFileHandle::Binary { item, reader } => {
                    // Enforce caller-based hydration policy on unhydrated files only.
                    let already_hydrated = self.cache.is_hydrated(item).unwrap_or(false);
                    if !already_hydrated && self.policy.is_pid_denied(req.pid()) {
                        debug!(
                            ino,
                            pid = req.pid(),
                            "denied unhydrated read for background indexer/thumbnailer"
                        );
                        reply.error(libc::EACCES);
                        return;
                    }

                    let existing_reader = reader.lock().unwrap().clone();
                    let active_reader = match existing_reader {
                        Some(r) => r,
                        None => match self.rt.block_on(self.cache.open_progressive(item)) {
                            Ok(new_reader) => {
                                let arc = Arc::new(new_reader);
                                *reader.lock().unwrap() = Some(Arc::clone(&arc));
                                arc
                            }
                            Err(e) => {
                                warn!(ino, error = %e, "failed to start progressive hydration");
                                reply.error(libc::EIO);
                                return;
                            }
                        },
                    };

                    match self
                        .rt
                        .block_on(active_reader.read_at(offset as u64, size as usize))
                    {
                        Ok(bytes) => reply.data(&bytes),
                        Err(e) => {
                            warn!(ino, offset, size, error = %e, "progressive read failed");
                            reply.error(libc::EIO);
                        }
                    }
                }
            }
        }

        fn release(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            _flags: i32,
            _lock_owner: Option<u64>,
            _flush: bool,
            reply: ReplyEmpty,
        ) {
            self.handles.lock().unwrap().remove(&fh);
            reply.ok();
        }

        fn write(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            _fh: u64,
            _offset: i64,
            _data: &[u8],
            _write_flags: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyWrite,
        ) {
            reply.error(libc::EROFS);
        }

        fn create(
            &mut self,
            _req: &Request<'_>,
            _parent: u64,
            _name: &OsStr,
            _mode: u32,
            _umask: u32,
            _flags: i32,
            reply: ReplyCreate,
        ) {
            reply.error(libc::EROFS);
        }

        fn mkdir(
            &mut self,
            _req: &Request<'_>,
            _parent: u64,
            _name: &OsStr,
            _mode: u32,
            _umask: u32,
            reply: ReplyEntry,
        ) {
            reply.error(libc::EROFS);
        }

        fn unlink(&mut self, _req: &Request<'_>, _parent: u64, _name: &OsStr, reply: ReplyEmpty) {
            reply.error(libc::EROFS);
        }

        fn rmdir(&mut self, _req: &Request<'_>, _parent: u64, _name: &OsStr, reply: ReplyEmpty) {
            reply.error(libc::EROFS);
        }

        fn rename(
            &mut self,
            _req: &Request<'_>,
            _parent: u64,
            _name: &OsStr,
            _newparent: u64,
            _newname: &OsStr,
            _flags: u32,
            reply: ReplyEmpty,
        ) {
            reply.error(libc::EROFS);
        }

        fn setattr(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            _mode: Option<u32>,
            _uid: Option<u32>,
            _gid: Option<u32>,
            _size: Option<u64>,
            _atime: Option<TimeOrNow>,
            _mtime: Option<TimeOrNow>,
            _ctime: Option<SystemTime>,
            _fh: Option<u64>,
            _crtime: Option<SystemTime>,
            _chgtime: Option<SystemTime>,
            _bkuptime: Option<SystemTime>,
            _flags: Option<u32>,
            reply: ReplyAttr,
        ) {
            reply.error(libc::EROFS);
        }
    }

    pub struct MountedReadOnlyFs {
        session: BackgroundSession,
    }

    impl MountedReadOnlyFs {
        pub fn notifier(&self) -> Notifier {
            self.session.notifier()
        }

        pub fn invalidate_inode(&self, item_id: LocalItemId) {
            let _ = self.session.notifier().inval_inode(item_id.as_u64(), 0, 0);
        }

        pub fn unmount(self) {
            drop(self.session);
        }
    }

    /// Best-effort cleanup of a stale FUSE mount left behind by a crashed daemon.
    pub fn cleanup_stale_mount(mount_dir: &Path) {
        let _ = Command::new("fusermount3")
            .arg("-u")
            .arg("-z")
            .arg(mount_dir)
            .output();
    }

    /// Spawns the Phase 1 read-only Linux FUSE3 mount in the background.
    pub fn spawn_readonly_mount(
        mount_dir: &Path,
        db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        rt: Handle,
        policy: HydrationPolicy,
    ) -> std::io::Result<MountedReadOnlyFs> {
        cleanup_stale_mount(mount_dir);
        std::fs::create_dir_all(mount_dir)?;

        let fs = ReadOnlyDriveFs::new(db, cache, rt, policy);
        let options = vec![
            MountOption::FSName("oxdrive".into()),
            MountOption::RO,
            MountOption::NoAtime,
            MountOption::DefaultPermissions,
        ];
        info!(mount = %mount_dir.display(), "mounting oxdrive read-only FUSE3 filesystem");
        let session = fuser::spawn_mount2(fs, mount_dir, &options)?;
        Ok(MountedReadOnlyFs { session })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_hydration_policy_denies_thumbnailers_and_indexers() {
        let policy = HydrationPolicy::default();
        assert!(policy.is_comm_denied("tracker-miner-fs-3\n"));
        assert!(policy.is_comm_denied("baloo_file"));
        assert!(policy.is_comm_denied("tumblerd"));
        assert!(!policy.is_comm_denied("vim"));
        assert!(!policy.is_comm_denied("code"));
        assert!(!policy.is_comm_denied("cat"));
    }
}
