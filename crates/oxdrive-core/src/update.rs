//! Self-update release checker and SHA-256 verified binary installer targeting GitHub Releases
//! (`oxstack/oxdrive`), modeled after `oxstack/ox`'s background update flow.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{CoreError, Result};

pub const GITHUB_RELEASES_API: &str =
    "https://api.github.com/repos/oxstack/oxdrive/releases/latest";
pub const GITHUB_DEV_RELEASE_API: &str =
    "https://api.github.com/repos/oxstack/oxdrive/releases/tags/dev";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateChannel {
    Stable,
    Dev,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseInfo {
    pub tag: String,
    pub version: String,
    pub html_url: String,
    pub asset_name: String,
    pub asset_url: Option<String>,
    pub checksums_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    assets: Vec<GithubAsset>,
}

#[derive(Debug, Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

/// Returns the expected release archive filename for the current OS & CPU architecture.
pub fn platform_asset_name() -> String {
    let os = std::env::consts::OS;
    let arch = std::env::consts::ARCH;
    format!("oxdrive-{os}-{arch}.tar.gz")
}

/// Compares dotted numeric versions (`"0.1.0"`, `"v0.2.0"`). Returns `true` strictly when
/// `candidate` is newer than `current`.
pub fn is_newer_version(current: &str, candidate: &str) -> bool {
    let parse = |s: &str| -> Vec<u64> {
        s.trim()
            .trim_start_matches(['v', 'V'])
            .split(['-', '+'])
            .next()
            .unwrap_or("")
            .split('.')
            .filter_map(|p| p.parse::<u64>().ok())
            .collect()
    };
    let mut a = parse(current);
    let mut b = parse(candidate);
    if a.is_empty() || b.is_empty() {
        return false;
    }
    let len = a.len().max(b.len());
    a.resize(len, 0);
    b.resize(len, 0);
    b > a
}

/// Parses a `SHA256SUMS` file (`<hex>  <filename>`) and verifies that `bytes` match `asset_name`.
pub fn verify_sha256_manifest(manifest: &str, asset_name: &str, bytes: &[u8]) -> Result<()> {
    let expected = manifest.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        let hash = parts.next()?;
        let name = parts.next()?.trim_start_matches('*');
        if name == asset_name {
            Some(hash.to_ascii_lowercase())
        } else {
            None
        }
    });
    let Some(expected) = expected else {
        return Err(CoreError::Update(format!(
            "SHA256SUMS does not contain an entry for {asset_name}"
        )));
    };
    let actual = hex::encode(Sha256::digest(bytes));
    if actual != expected {
        return Err(CoreError::Update(format!(
            "SHA-256 mismatch for {asset_name}: expected {expected}, got {actual}"
        )));
    }
    Ok(())
}

/// Checks GitHub Releases for a newer published version than `current_version` on the `stable`
/// channel (`v*` tags). Returns `Ok(None)` when already up to date or no release exists yet.
pub async fn check_latest_release(current_version: &str) -> Result<Option<ReleaseInfo>> {
    check_release_for_channel(UpdateChannel::Stable, current_version).await
}

/// Checks GitHub Releases for `Stable` (`releases/latest`, non-prerelease `v*` tags) or `Dev`
/// (`releases/tags/dev`, rolling `main` pre-release).
pub async fn check_release_for_channel(
    channel: UpdateChannel,
    current_version: &str,
) -> Result<Option<ReleaseInfo>> {
    match channel {
        UpdateChannel::Stable => {
            check_latest_release_from(GITHUB_RELEASES_API, current_version).await
        }
        UpdateChannel::Dev => check_dev_release_from(GITHUB_DEV_RELEASE_API, current_version).await,
    }
}

pub async fn check_dev_release_from(
    api_url: &str,
    current_version: &str,
) -> Result<Option<ReleaseInfo>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(format!("oxdrive/{current_version}"))
        .build()
        .map_err(|e| CoreError::Update(format!("http client init failed: {e}")))?;

    let resp = client
        .get(api_url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .map_err(|e| CoreError::Update(format!("dev update check request failed: {e}")))?;

    if resp.status().as_u16() == 404 {
        return Ok(None);
    }
    if !resp.status().is_success() {
        return Err(CoreError::Update(format!(
            "dev update check returned HTTP {}",
            resp.status()
        )));
    }

    let rel: GithubRelease = resp
        .json()
        .await
        .map_err(|e| CoreError::Update(format!("invalid release JSON: {e}")))?;
    if rel.draft {
        return Ok(None);
    }

    let asset_name = platform_asset_name();
    let asset_url = rel
        .assets
        .iter()
        .find(|a| a.name == asset_name)
        .map(|a| a.browser_download_url.clone());
    let checksums_url = rel
        .assets
        .iter()
        .find(|a| a.name == "SHA256SUMS")
        .map(|a| a.browser_download_url.clone());

    Ok(Some(ReleaseInfo {
        tag: rel.tag_name.clone(),
        version: rel.tag_name,
        html_url: rel.html_url,
        asset_name,
        asset_url,
        checksums_url,
    }))
}

pub async fn check_latest_release_from(
    api_url: &str,
    current_version: &str,
) -> Result<Option<ReleaseInfo>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(format!("oxdrive/{current_version}"))
        .build()
        .map_err(|e| CoreError::Update(format!("http client init failed: {e}")))?;

    let resp = client
        .get(api_url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .map_err(|e| CoreError::Update(format!("update check request failed: {e}")))?;

    if resp.status().as_u16() == 404 {
        return Ok(None);
    }
    if !resp.status().is_success() {
        return Err(CoreError::Update(format!(
            "update check returned HTTP {}",
            resp.status()
        )));
    }

    let rel: GithubRelease = resp
        .json()
        .await
        .map_err(|e| CoreError::Update(format!("invalid release JSON: {e}")))?;
    if rel.draft || rel.prerelease {
        return Ok(None);
    }
    let version = rel.tag_name.trim_start_matches(['v', 'V']).to_string();
    if !is_newer_version(current_version, &version) {
        return Ok(None);
    }

    let asset_name = platform_asset_name();
    let asset_url = rel
        .assets
        .iter()
        .find(|a| a.name == asset_name)
        .map(|a| a.browser_download_url.clone());
    let checksums_url = rel
        .assets
        .iter()
        .find(|a| a.name == "SHA256SUMS")
        .map(|a| a.browser_download_url.clone());

    Ok(Some(ReleaseInfo {
        tag: rel.tag_name,
        version,
        html_url: rel.html_url,
        asset_name,
        asset_url,
        checksums_url,
    }))
}

/// Downloads a verified release tarball, verifies its SHA-256 against `SHA256SUMS`, extracts the
/// binaries into a temp staging directory, and atomically replaces `oxdrive`, `oxdrive-daemon`,
/// and `oxdrive-ui` inside `install_dir`.
pub async fn download_and_install_release(
    release: &ReleaseInfo,
    install_dir: &Path,
) -> Result<Vec<PathBuf>> {
    let asset_url = release.asset_url.as_deref().ok_or_else(|| {
        CoreError::Update(format!(
            "release {} has no prebuilt archive for {}",
            release.tag, release.asset_name
        ))
    })?;
    let checksums_url = release.checksums_url.as_deref().ok_or_else(|| {
        CoreError::Update(format!(
            "release {} is missing SHA256SUMS verification manifest",
            release.tag
        ))
    })?;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .user_agent(format!("oxdrive/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| CoreError::Update(format!("http client init failed: {e}")))?;

    let manifest = client
        .get(checksums_url)
        .send()
        .await
        .map_err(|e| CoreError::Update(format!("downloading SHA256SUMS failed: {e}")))?
        .error_for_status()
        .map_err(|e| CoreError::Update(format!("SHA256SUMS HTTP error: {e}")))?
        .text()
        .await
        .map_err(|e| CoreError::Update(format!("reading SHA256SUMS failed: {e}")))?;

    let archive_bytes = client
        .get(asset_url)
        .send()
        .await
        .map_err(|e| CoreError::Update(format!("downloading {} failed: {e}", release.asset_name)))?
        .error_for_status()
        .map_err(|e| CoreError::Update(format!("archive HTTP error: {e}")))?
        .bytes()
        .await
        .map_err(|e| CoreError::Update(format!("reading archive failed: {e}")))?;

    verify_sha256_manifest(&manifest, &release.asset_name, &archive_bytes)?;

    let stage = tempfile::tempdir()?;
    let archive_path = stage.path().join(&release.asset_name);
    std::fs::write(&archive_path, &archive_bytes)?;

    let status = std::process::Command::new("tar")
        .args(["-xzf"])
        .arg(&archive_path)
        .arg("-C")
        .arg(stage.path())
        .status()
        .map_err(|e| CoreError::Update(format!("failed to execute tar: {e}")))?;
    if !status.success() {
        return Err(CoreError::Update(format!(
            "tar extraction failed with status {status}"
        )));
    }

    std::fs::create_dir_all(install_dir)?;
    let mut installed = Vec::new();
    for bin_name in ["oxdrive", "oxdrive-daemon", "oxdrive-ui"] {
        let extracted = stage.path().join(bin_name);
        if !extracted.is_file() {
            continue;
        }
        let target = install_dir.join(bin_name);
        let tmp_target = install_dir.join(format!(".{bin_name}.new"));
        std::fs::copy(&extracted, &tmp_target)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_target, std::fs::Permissions::from_mode(0o755))?;
        }
        std::fs::rename(&tmp_target, &target)?;
        installed.push(target);
    }
    if installed.is_empty() {
        return Err(CoreError::Update(
            "release archive contained no oxdrive binaries".into(),
        ));
    }
    Ok(installed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_semver_cleanly() {
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.9.9", "1.0.0"));
        assert!(!is_newer_version("0.2.0", "0.2.0"));
        assert!(!is_newer_version("0.2.0", "0.1.9"));
        assert!(!is_newer_version("0.1.0", "not-a-version"));
    }

    #[test]
    fn verifies_sha256_manifest_and_rejects_tampering() {
        let payload = b"oxdrive-release-archive-bytes";
        let digest = hex::encode(Sha256::digest(payload));
        let manifest = format!("{digest}  oxdrive-linux-x86_64.tar.gz\n");
        verify_sha256_manifest(&manifest, "oxdrive-linux-x86_64.tar.gz", payload).unwrap();
        assert!(
            verify_sha256_manifest(&manifest, "oxdrive-linux-x86_64.tar.gz", b"tampered").is_err()
        );
        assert!(verify_sha256_manifest(&manifest, "other.tar.gz", payload).is_err());
    }
}
