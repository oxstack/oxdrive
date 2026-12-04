use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::Result;

#[derive(Debug, Clone)]
pub struct CommittedBlob {
    pub blob_id: String,
    pub path: PathBuf,
    pub size: u64,
    pub sha256: String,
}

/// Crash-safe local blob store enforcing the explicit commit ordering from DESIGN.md:
/// 1. Write & `fsync` staged file on the same filesystem.
/// 2. Atomically rename into the immutable blobs directory.
/// 3. `fsync` the target directory before committing SQLite metadata.
#[derive(Debug, Clone)]
pub struct BlobStore {
    blobs_dir: PathBuf,
    staging_dir: PathBuf,
}

impl BlobStore {
    pub fn new(blobs_dir: PathBuf, staging_dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&blobs_dir)?;
        std::fs::create_dir_all(&staging_dir)?;
        Ok(Self {
            blobs_dir,
            staging_dir,
        })
    }

    pub fn stage_and_commit(&self, bytes: &[u8]) -> Result<CommittedBlob> {
        let staging_name = format!("stage-{}", Uuid::new_v4());
        let staging_path = self.staging_dir.join(staging_name);

        let sha256 = hex::encode(Sha256::digest(bytes));
        {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&staging_path)?;
            f.write_all(bytes)?;
            f.sync_all()?;
        }

        let blob_id = Uuid::new_v4().to_string();
        let shard = &sha256[..2];
        let target_dir = self.blobs_dir.join(shard);
        std::fs::create_dir_all(&target_dir)?;
        let final_path = target_dir.join(&blob_id);

        std::fs::rename(&staging_path, &final_path)?;
        fsync_dir(&target_dir)?;

        Ok(CommittedBlob {
            blob_id,
            path: final_path,
            size: bytes.len() as u64,
            sha256,
        })
    }
}

fn fsync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn stage_and_commit_persists_immutable_blob() {
        let tmp = tempdir().unwrap();
        let store = BlobStore::new(tmp.path().join("blobs"), tmp.path().join("staging")).unwrap();
        let blob = store.stage_and_commit(b"hello oxdrive").unwrap();
        assert_eq!(blob.size, 13);
        assert_eq!(std::fs::read(&blob.path).unwrap(), b"hello oxdrive");
        assert_eq!(
            std::fs::read_dir(tmp.path().join("staging"))
                .unwrap()
                .count(),
            0
        );
    }
}
