//! Phase 1/2 read-only Linux FUSE3 adapter (`ReadOnlyDriveFs`).
//!
//! Hardened properties:
//! - Metadata (`lookup`, `getattr`, `readdir`) runs against a dedicated read-only SQLite WAL
//!   connection with zero body downloads (never blocks behind the daemon's writer lock).
//! - `read()` spawns onto the Tokio runtime and returns immediately so one slow download
//!   never freezes `ls`/`stat` on the rest of the mount.
//! - Unhydrated files report `st_blocks = 0`.
//! - Sniff budget (128 KiB head or tail): small header sniffs and seek-to-end trailer reads
//!   (zip/mp4/PDF) are served via direct HTTP Range requests without kicking off a full download.
//!   Only sustained reads escalate to progressive whole-file hydration, and closing the last
//!   unpinned reader cancels an in-flight download.
//! - Caller policy inspects full `/proc/<pid>/cmdline` basename (avoiding Linux's 15-char
//!   `/proc/<pid>/comm` truncation) with 15-char `comm` fallback.

use std::collections::HashSet;
use std::path::Path;

/// Threshold (128 KiB) for serving head sniffs or tail trailer seeks via direct HTTP Range
/// requests without starting a full-file download.
pub const SNIFF_BUDGET_BYTES: u64 = 128 * 1024;

/// Caller-based hydration policy (DESIGN.md Section 3).
/// Prevents file-manager thumbnailers and desktop indexers from downloading online-only files.
#[derive(Debug, Clone)]
pub struct HydrationPolicy {
    denied_names: HashSet<String>,
    denied_comm15: HashSet<String>,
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
        Self::with_denied_names(defaults.into_iter().map(String::from))
    }
}

impl HydrationPolicy {
    pub fn with_denied_names(names: impl IntoIterator<Item = String>) -> Self {
        let mut denied_names = HashSet::new();
        let mut denied_comm15 = HashSet::new();
        for name in names {
            let trimmed = name.trim().to_string();
            if !trimmed.is_empty() {
                let comm15: String = trimmed.chars().take(15).collect();
                denied_comm15.insert(comm15);
                denied_names.insert(trimmed);
            }
        }
        Self {
            denied_names,
            denied_comm15,
        }
    }

    /// Matches either the full executable basename (`/proc/<pid>/cmdline` argv[0]) OR
    /// Linux's 15-character truncated `/proc/<pid>/comm`.
    pub fn is_process_name_denied(&self, name: &str) -> bool {
        let trimmed = name.trim();
        self.denied_names.contains(trimmed) || self.denied_comm15.contains(trimmed)
    }

    #[cfg(target_os = "linux")]
    pub fn is_pid_denied(&self, pid: u32) -> bool {
        if let Some(argv0) = read_proc_argv0_basename(pid)
            && self.is_process_name_denied(&argv0)
        {
            return true;
        }
        std::fs::read_to_string(format!("/proc/{pid}/comm"))
            .ok()
            .is_some_and(|comm| self.is_process_name_denied(&comm))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn is_pid_denied(&self, _pid: u32) -> bool {
        false
    }
}

#[cfg(target_os = "linux")]
fn read_proc_argv0_basename(pid: u32) -> Option<String> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let first = raw.split(|&b| b == 0).next()?;
    let s = std::str::from_utf8(first).ok()?;
    let base = Path::new(s).file_name()?.to_str()?;
    Some(base.to_string())
}

/// Decides whether a read on an unhydrated file should be served via direct HTTP Range
/// without escalating to full-file hydration.
pub fn should_use_range_read(
    total_size: Option<u64>,
    offset: u64,
    len: usize,
    prior_range_reads: u32,
) -> bool {
    let Some(total) = total_size else {
        return false;
    };
    // Small files (< sniff budget) are cheaper to hydrate whole on first read.
    if total <= SNIFF_BUDGET_BYTES {
        return false;
    }
    let end = offset.saturating_add(len as u64);
    let is_head_sniff = prior_range_reads < 2 && end <= SNIFF_BUDGET_BYTES;
    let is_tail_seek =
        (len as u64) <= SNIFF_BUDGET_BYTES && offset >= total.saturating_sub(SNIFF_BUDGET_BYTES);
    is_head_sniff || is_tail_seek
}

#[cfg(target_os = "linux")]
pub use linux::{MountedReadOnlyFs, cleanup_stale_mount, spawn_readonly_mount};

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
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

    use super::{HydrationPolicy, should_use_range_read};

    const METADATA_TTL: Duration = Duration::from_secs(2);

    enum OpenFileHandle {
        Launcher(Vec<u8>),
        Binary {
            item: Box<ItemRecord>,
            range_reads: AtomicU32,
            reader: tokio::sync::Mutex<Option<Arc<ProgressiveReadHandle>>>,
        },
    }

    pub struct ReadOnlyDriveFs {
        read_db: Arc<Mutex<ReplicaDb>>,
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
            read_db: Arc<Mutex<ReplicaDb>>,
            cache: Arc<HydrationCache>,
            rt: Handle,
            policy: HydrationPolicy,
        ) -> Self {
            let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
            Self {
                read_db,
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
                    let size = item.size.unwrap_or(0);
                    let hydrated = self
                        .read_db
                        .lock()
                        .unwrap()
                        .find_cached_blob(item.local_id, &item.content_version())
                        .ok()
                        .flatten()
                        .is_some();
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
            let item = {
                let db = self.read_db.lock().unwrap();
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
            let target = self
                .read_db
                .lock()
                .unwrap()
                .relative_shortcut_target_path(LocalItemId(ino as i64));
            match target {
                Ok(path) => reply.data(path.as_bytes()),
                Err(_) => reply.error(libc::ENOENT),
            }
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
                let db = self.read_db.lock().unwrap();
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
                        range_reads: AtomicU32::new(0),
                        reader: tokio::sync::Mutex::new(None),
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

            // Fast synchronous path for offline `.gdoc` launchers.
            if let OpenFileHandle::Launcher(bytes) = handle.as_ref() {
                let start = (offset as usize).min(bytes.len());
                let end = start.saturating_add(size as usize).min(bytes.len());
                reply.data(&bytes[start..end]);
                return;
            }

            // Spawn binary reads onto Tokio so FUSE returns IMMEDIATELY and one slow download
            // NEVER freezes `ls` / `stat` on the rest of the mount!
            let pid = req.pid();
            let cache = Arc::clone(&self.cache);
            let policy = self.policy.clone();
            let off_u64 = offset as u64;
            let len_usize = size as usize;

            self.rt.spawn(async move {
                let OpenFileHandle::Binary {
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

                // If not already streaming and not hydrated, serve small head sniffs and
                // seek-to-end trailer reads (zip/mp4/PDF) via direct Range request!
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

                // Escalate to progressive whole-file hydration (or hit local cache immediately).
                let active_reader = {
                    let mut guard = reader.lock().await;
                    if let Some(r) = guard.as_ref() {
                        Arc::clone(r)
                    } else {
                        match cache.open_progressive(item).await {
                            Ok(new_r) => {
                                let arc = Arc::new(new_r);
                                *guard = Some(Arc::clone(&arc));
                                arc
                            }
                            Err(e) => {
                                warn!(ino, error = %e, "failed to start progressive hydration");
                                reply.error(libc::EIO);
                                return;
                            }
                        }
                    }
                };

                match active_reader.read_at(off_u64, len_usize).await {
                    Ok(bytes) => reply.data(&bytes),
                    Err(e) => {
                        warn!(ino, offset, size, error = %e, "progressive read failed");
                        reply.error(libc::EIO);
                    }
                }
            });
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

    /// Spawns the read-only Linux FUSE3 mount in the background.
    /// Pass a dedicated `ReplicaDb::open_readonly` connection so FUSE metadata reads never
    /// contend with the daemon's SQLite writer mutex.
    pub fn spawn_readonly_mount(
        mount_dir: &Path,
        read_db: Arc<Mutex<ReplicaDb>>,
        cache: Arc<HydrationCache>,
        rt: Handle,
        policy: HydrationPolicy,
    ) -> std::io::Result<MountedReadOnlyFs> {
        cleanup_stale_mount(mount_dir);
        std::fs::create_dir_all(mount_dir)?;

        let fs = ReadOnlyDriveFs::new(read_db, cache, rt, policy);
        let options = vec![
            MountOption::FSName("oxdrive".into()),
            MountOption::RO,
            MountOption::NoAtime,
            MountOption::DefaultPermissions,
        ];
        info!(mount = %mount_dir.display(), "mounting oxdrive read-only FUSE3 filesystem");
        let _mount_guard = crate::FUSE_MOUNT_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let session = fuser::spawn_mount2(fs, mount_dir, &options)?;
        Ok(MountedReadOnlyFs { session })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hydration_policy_matches_both_full_cmdline_and_15_char_truncated_comm() {
        let policy = HydrationPolicy::default();
        // Full names from /proc/<pid>/cmdline argv[0]
        assert!(policy.is_process_name_denied("tracker-miner-fs-3"));
        assert!(policy.is_process_name_denied("glycin-thumbnailer"));
        assert!(policy.is_process_name_denied("ffmpegthumbnailer"));
        assert!(policy.is_process_name_denied("baloo_file_extractor"));
        // 15-character truncated names from Linux /proc/<pid>/comm (TASK_COMM_LEN - 1)
        assert!(policy.is_process_name_denied("tracker-miner-f\n"));
        assert!(policy.is_process_name_denied("glycin-thumbnai"));
        assert!(policy.is_process_name_denied("ffmpegthumbnail"));
        assert!(policy.is_process_name_denied("baloo_file_extr"));
        // Normal interactive tools remain allowed
        assert!(!policy.is_process_name_denied("vim"));
        assert!(!policy.is_process_name_denied("code"));
        assert!(!policy.is_process_name_denied("cat"));
    }

    #[test]
    fn sniff_budget_uses_range_for_head_and_tail_of_large_files_only() {
        let large = Some(10 * 1024 * 1024u64); // 10 MiB
        // First two head sniffs use Range
        assert!(should_use_range_read(large, 0, 4096, 0));
        assert!(should_use_range_read(large, 4096, 4096, 1));
        // Third read escalates to full progressive hydration
        assert!(!should_use_range_read(large, 8192, 4096, 2));
        // Seek-to-end trailer (zip/mp4/PDF) uses Range without downloading 10 MiB!
        assert!(should_use_range_read(
            large,
            10 * 1024 * 1024 - 4096,
            4096,
            0
        ));
        // Middle read escalates to full hydration
        assert!(!should_use_range_read(large, 2 * 1024 * 1024, 4096, 0));
        // Small files (< 128 KiB) hydrate directly
        assert!(!should_use_range_read(Some(1024), 0, 1024, 0));
    }
}
