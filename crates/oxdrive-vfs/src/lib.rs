//! Platform filesystem adapter (`oxdrive-vfs`).
//!
//! Phase 1 implements the Linux FUSE3 adapter (`fuser`) over `oxdrive-core::protocol::ReplicaStore`.
//! On macOS, Phase 5 targets Apple's Replicated File Provider extension directly against `oxdrive-core`,
//! with optional FUSE-T compatibility through this crate.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum VfsError {
    #[error("vfs not yet implemented for this phase")]
    Unimplemented,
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
        "macos-fileprovider-or-fuset"
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        "unsupported"
    }
}
