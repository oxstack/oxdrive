//! Platform filesystem adapter (`oxdrive-vfs`).
//!
//! Phase 0 includes `trace` (a logging passthrough FUSE3 filesystem on Linux) for recording
//! real editor and file-manager op traces under `tests/traces/`.
//! Phase 1 adds the read-only `oxdrive-core` FUSE3 adapter.

pub mod readonly;
pub mod trace;
pub mod writable;

/// Serializes `fuser::spawn_mount2` calls within the same process because `fuser`'s Linux
/// `fusermount3` helper mutates the process-global working directory (`chdir`) while mounting.
#[cfg(target_os = "linux")]
pub(crate) static FUSE_MOUNT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

use thiserror::Error;

#[derive(Debug, Error)]
pub enum VfsError {
    #[error("vfs not yet implemented for this phase")]
    Unimplemented,
    #[error("vfs io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("core error: {0}")]
    Core(#[from] oxdrive_core::CoreError),
}

pub fn backend_name() -> &'static str {
    #[cfg(target_os = "linux")]
    {
        "linux-fuse3"
    }
    #[cfg(target_os = "macos")]
    {
        "macos-fuset-or-fileprovider"
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        "unsupported"
    }
}
