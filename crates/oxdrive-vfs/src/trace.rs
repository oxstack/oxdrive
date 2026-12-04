//! Phase 0 FUSE op-trace logger: mounts a scratch backing directory over FUSE3 and records
//! every filesystem callback (plus caller process name from `/proc/<pid>/comm`) as NDJSON.
//!
//! Recorded traces live in `tests/traces/` and drive the settle-window coalescing rules and
//! caller-based hydration deny-list (DESIGN.md Section 3 & Section 7).

use std::path::Path;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceEvent {
    pub ts_ms: i64,
    pub pid: u32,
    pub comm: Option<String>,
    pub op: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ino: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_parent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flags: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u32>,
}

#[cfg(target_os = "linux")]
pub fn run_passthrough_tracer(
    backing_dir: &Path,
    mount_dir: &Path,
    trace_out: &Path,
) -> std::io::Result<()> {
    linux::mount_tracer(backing_dir, mount_dir, trace_out)
}

#[cfg(not(target_os = "linux"))]
pub fn run_passthrough_tracer(
    _backing_dir: &Path,
    _mount_dir: &Path,
    _trace_out: &Path,
) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "FUSE3 op-trace spike is supported on Linux",
    ))
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::fs::{File, OpenOptions};
    use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use chrono::Utc;
    use fuser::{
        FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData,
        ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request, TimeOrNow,
    };
    use tracing::info;

    use super::TraceEvent;

    const TTL: Duration = Duration::from_secs(1);

    struct InodeMap {
        next_ino: u64,
        ino_to_path: HashMap<u64, PathBuf>,
        path_to_ino: HashMap<PathBuf, u64>,
    }

    impl InodeMap {
        fn new(root: PathBuf) -> Self {
            let mut ino_to_path = HashMap::new();
            let mut path_to_ino = HashMap::new();
            ino_to_path.insert(1, root.clone());
            path_to_ino.insert(root, 1);
            Self {
                next_ino: 2,
                ino_to_path,
                path_to_ino,
            }
        }

        fn get_or_insert(&mut self, path: PathBuf) -> u64 {
            if let Some(&ino) = self.path_to_ino.get(&path) {
                return ino;
            }
            let ino = self.next_ino;
            self.next_ino += 1;
            self.ino_to_path.insert(ino, path.clone());
            self.path_to_ino.insert(path, ino);
            ino
        }

        fn path(&self, ino: u64) -> Option<PathBuf> {
            self.ino_to_path.get(&ino).cloned()
        }

        fn update_path(&mut self, old: &Path, new: PathBuf) {
            if let Some(ino) = self.path_to_ino.remove(old) {
                self.ino_to_path.insert(ino, new.clone());
                self.path_to_ino.insert(new, ino);
            }
        }
    }

    struct OpTraceFs {
        inodes: Mutex<InodeMap>,
        writer: Mutex<BufWriter<File>>,
    }

    impl OpTraceFs {
        fn log(&self, event: TraceEvent) {
            if let Ok(mut w) = self.writer.lock()
                && let Ok(line) = serde_json::to_string(&event)
            {
                let _ = writeln!(w, "{line}");
                let _ = w.flush();
            }
        }

        fn base_event(req: &Request<'_>, op: &str) -> TraceEvent {
            let pid = req.pid();
            let comm = std::fs::read_to_string(format!("/proc/{pid}/comm"))
                .ok()
                .map(|s| s.trim().to_string());
            TraceEvent {
                ts_ms: Utc::now().timestamp_millis(),
                pid,
                comm,
                op: op.to_string(),
                ino: None,
                parent: None,
                name: None,
                new_parent: None,
                new_name: None,
                flags: None,
                offset: None,
                size: None,
            }
        }

        fn path_for(&self, ino: u64) -> Option<PathBuf> {
            self.inodes.lock().unwrap().path(ino)
        }
    }

    fn metadata_to_attr(ino: u64, meta: &std::fs::Metadata) -> FileAttr {
        let kind = if meta.is_dir() {
            FileType::Directory
        } else if meta.is_symlink() {
            FileType::Symlink
        } else {
            FileType::RegularFile
        };
        let to_sys =
            |sec: i64, nsec: i64| UNIX_EPOCH + Duration::new(sec.max(0) as u64, nsec.max(0) as u32);
        FileAttr {
            ino,
            size: meta.len(),
            blocks: meta.blocks(),
            atime: to_sys(meta.atime(), meta.atime_nsec()),
            mtime: to_sys(meta.mtime(), meta.mtime_nsec()),
            ctime: to_sys(meta.ctime(), meta.ctime_nsec()),
            crtime: UNIX_EPOCH,
            kind,
            perm: (meta.mode() & 0o7777) as u16,
            nlink: meta.nlink() as u32,
            uid: meta.uid(),
            gid: meta.gid(),
            rdev: meta.rdev() as u32,
            blksize: meta.blksize() as u32,
            flags: 0,
        }
    }

    impl Filesystem for OpTraceFs {
        fn lookup(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
            let mut ev = Self::base_event(req, "lookup");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            self.log(ev);

            let Some(parent_path) = self.path_for(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            let child = parent_path.join(name);
            match std::fs::symlink_metadata(&child) {
                Ok(meta) => {
                    let ino = self.inodes.lock().unwrap().get_or_insert(child);
                    reply.entry(&TTL, &metadata_to_attr(ino, &meta), 0);
                }
                Err(_) => reply.error(libc::ENOENT),
            }
        }

        fn getattr(&mut self, req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
            let mut ev = Self::base_event(req, "getattr");
            ev.ino = Some(ino);
            self.log(ev);

            let Some(path) = self.path_for(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::symlink_metadata(&path) {
                Ok(meta) => reply.attr(&TTL, &metadata_to_attr(ino, &meta)),
                Err(_) => reply.error(libc::ENOENT),
            }
        }

        fn setattr(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _mode: Option<u32>,
            _uid: Option<u32>,
            _gid: Option<u32>,
            size: Option<u64>,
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
            let mut ev = Self::base_event(req, "setattr");
            ev.ino = Some(ino);
            ev.size = size.map(|s| s as u32);
            self.log(ev);

            let Some(path) = self.path_for(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            if let Some(new_size) = size
                && let Ok(f) = OpenOptions::new().write(true).open(&path)
                && f.set_len(new_size).is_err()
            {
                reply.error(libc::EIO);
                return;
            }
            match std::fs::symlink_metadata(&path) {
                Ok(meta) => reply.attr(&TTL, &metadata_to_attr(ino, &meta)),
                Err(_) => reply.error(libc::ENOENT),
            }
        }

        fn readdir(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            offset: i64,
            mut reply: ReplyDirectory,
        ) {
            let mut ev = Self::base_event(req, "readdir");
            ev.ino = Some(ino);
            ev.offset = Some(offset);
            self.log(ev);

            let Some(path) = self.path_for(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            let Ok(entries) = std::fs::read_dir(&path) else {
                reply.error(libc::EIO);
                return;
            };

            let mut list: Vec<(u64, FileType, String)> = vec![
                (ino, FileType::Directory, ".".into()),
                (ino, FileType::Directory, "..".into()),
            ];
            for entry in entries.flatten() {
                let child_path = entry.path();
                let child_ino = self.inodes.lock().unwrap().get_or_insert(child_path);
                let ft = match entry.file_type() {
                    Ok(t) if t.is_dir() => FileType::Directory,
                    Ok(t) if t.is_symlink() => FileType::Symlink,
                    _ => FileType::RegularFile,
                };
                list.push((
                    child_ino,
                    ft,
                    entry.file_name().to_string_lossy().into_owned(),
                ));
            }
            for (i, (e_ino, ft, name)) in list.into_iter().enumerate().skip(offset as usize) {
                if reply.add(e_ino, (i + 1) as i64, ft, name) {
                    break;
                }
            }
            reply.ok();
        }

        fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
            let mut ev = Self::base_event(req, "open");
            ev.ino = Some(ino);
            ev.flags = Some(flags);
            self.log(ev);
            reply.opened(0, 0);
        }

        fn create(
            &mut self,
            req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            flags: i32,
            reply: ReplyCreate,
        ) {
            let mut ev = Self::base_event(req, "create");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            ev.flags = Some(flags);
            self.log(ev);

            let Some(parent_path) = self.path_for(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            let child = parent_path.join(name);
            match OpenOptions::new()
                .create(true)
                .truncate((flags & libc::O_TRUNC) != 0)
                .write(true)
                .read(true)
                .open(&child)
            {
                Ok(_) => match std::fs::symlink_metadata(&child) {
                    Ok(meta) => {
                        let ino = self.inodes.lock().unwrap().get_or_insert(child);
                        reply.created(&TTL, &metadata_to_attr(ino, &meta), 0, 0, 0);
                    }
                    Err(_) => reply.error(libc::EIO),
                },
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn read(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            offset: i64,
            size: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyData,
        ) {
            let mut ev = Self::base_event(req, "read");
            ev.ino = Some(ino);
            ev.offset = Some(offset);
            ev.size = Some(size);
            self.log(ev);

            let Some(path) = self.path_for(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            let Ok(mut f) = File::open(&path) else {
                reply.error(libc::EIO);
                return;
            };
            if f.seek(SeekFrom::Start(offset.max(0) as u64)).is_err() {
                reply.error(libc::EIO);
                return;
            }
            let mut buf = vec![0u8; size as usize];
            match f.read(&mut buf) {
                Ok(n) => reply.data(&buf[..n]),
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn write(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            offset: i64,
            data: &[u8],
            _write_flags: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyWrite,
        ) {
            let mut ev = Self::base_event(req, "write");
            ev.ino = Some(ino);
            ev.offset = Some(offset);
            ev.size = Some(data.len() as u32);
            self.log(ev);

            let Some(path) = self.path_for(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            let Ok(mut f) = OpenOptions::new().write(true).open(&path) else {
                reply.error(libc::EIO);
                return;
            };
            if f.seek(SeekFrom::Start(offset.max(0) as u64)).is_err() {
                reply.error(libc::EIO);
                return;
            }
            match f.write(data) {
                Ok(n) => reply.written(n as u32),
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn flush(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            _lock_owner: u64,
            reply: ReplyEmpty,
        ) {
            let mut ev = Self::base_event(req, "flush");
            ev.ino = Some(ino);
            self.log(ev);
            reply.ok();
        }

        fn fsync(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            _datasync: bool,
            reply: ReplyEmpty,
        ) {
            let mut ev = Self::base_event(req, "fsync");
            ev.ino = Some(ino);
            self.log(ev);
            if let Some(path) = self.path_for(ino)
                && let Ok(f) = File::open(&path)
            {
                let _ = f.sync_all();
            }
            reply.ok();
        }

        fn release(
            &mut self,
            req: &Request<'_>,
            ino: u64,
            _fh: u64,
            flags: i32,
            _lock_owner: Option<u64>,
            _flush: bool,
            reply: ReplyEmpty,
        ) {
            let mut ev = Self::base_event(req, "release");
            ev.ino = Some(ino);
            ev.flags = Some(flags);
            self.log(ev);
            reply.ok();
        }

        fn rename(
            &mut self,
            req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            newparent: u64,
            newname: &OsStr,
            flags: u32,
            reply: ReplyEmpty,
        ) {
            let mut ev = Self::base_event(req, "rename");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            ev.new_parent = Some(newparent);
            ev.new_name = Some(newname.to_string_lossy().into_owned());
            ev.flags = Some(flags as i32);
            self.log(ev);

            let (Some(old_dir), Some(new_dir)) = (self.path_for(parent), self.path_for(newparent))
            else {
                reply.error(libc::ENOENT);
                return;
            };
            let old_path = old_dir.join(name);
            let new_path = new_dir.join(newname);
            match std::fs::rename(&old_path, &new_path) {
                Ok(()) => {
                    self.inodes.lock().unwrap().update_path(&old_path, new_path);
                    reply.ok();
                }
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            let mut ev = Self::base_event(req, "unlink");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            self.log(ev);

            let Some(parent_path) = self.path_for(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::remove_file(parent_path.join(name)) {
                Ok(()) => reply.ok(),
                Err(_) => reply.error(libc::ENOENT),
            }
        }

        fn mkdir(
            &mut self,
            req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            reply: ReplyEntry,
        ) {
            let mut ev = Self::base_event(req, "mkdir");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            self.log(ev);

            let Some(parent_path) = self.path_for(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            let child = parent_path.join(name);
            match std::fs::create_dir(&child) {
                Ok(()) => match std::fs::symlink_metadata(&child) {
                    Ok(meta) => {
                        let ino = self.inodes.lock().unwrap().get_or_insert(child);
                        reply.entry(&TTL, &metadata_to_attr(ino, &meta), 0);
                    }
                    Err(_) => reply.error(libc::EIO),
                },
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            let mut ev = Self::base_event(req, "rmdir");
            ev.parent = Some(parent);
            ev.name = Some(name.to_string_lossy().into_owned());
            self.log(ev);

            let Some(parent_path) = self.path_for(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            match std::fs::remove_dir(parent_path.join(name)) {
                Ok(()) => reply.ok(),
                Err(_) => reply.error(libc::ENOTEMPTY),
            }
        }
    }

    pub fn mount_tracer(
        backing_dir: &Path,
        mount_dir: &Path,
        trace_out: &Path,
    ) -> std::io::Result<()> {
        std::fs::create_dir_all(backing_dir)?;
        std::fs::create_dir_all(mount_dir)?;
        if let Some(parent) = trace_out.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(trace_out)?;

        let fs = OpTraceFs {
            inodes: Mutex::new(InodeMap::new(backing_dir.canonicalize()?)),
            writer: Mutex::new(BufWriter::new(file)),
        };

        info!(
            backing = %backing_dir.display(),
            mount = %mount_dir.display(),
            out = %trace_out.display(),
            "mounting FUSE3 op-trace passthrough (Ctrl-C or fusermount3 -u to stop)"
        );

        let options = vec![
            MountOption::FSName("oxdrive-trace".into()),
            MountOption::DefaultPermissions,
        ];
        fuser::mount2(fs, mount_dir, &options)
    }
}
