use std::path::{Path, PathBuf};

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};

use crate::error::{CoreError, Result};

/// Standard XDG / macOS application directories for oxdrive.
#[derive(Debug, Clone)]
pub struct AppPaths {
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub runtime_dir: PathBuf,
}

impl AppPaths {
    pub fn discover() -> Result<Self> {
        let proj = ProjectDirs::from("org", "oxstack", "oxdrive")
            .ok_or_else(|| CoreError::Config("unable to resolve home directory".into()))?;
        let runtime_dir = proj
            .runtime_dir()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| proj.cache_dir().join("run"));
        Ok(Self {
            config_dir: proj.config_dir().to_path_buf(),
            data_dir: proj.data_dir().to_path_buf(),
            cache_dir: proj.cache_dir().to_path_buf(),
            runtime_dir,
        })
    }

    pub fn from_root(root: impl AsRef<Path>) -> Self {
        let root = root.as_ref();
        Self {
            config_dir: root.join("config"),
            data_dir: root.join("data"),
            cache_dir: root.join("cache"),
            runtime_dir: root.join("run"),
        }
    }

    pub fn config_file(&self) -> PathBuf {
        self.config_dir.join("config.toml")
    }

    pub fn db_file(&self) -> PathBuf {
        self.data_dir.join("replica.sqlite")
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.data_dir.join("blobs")
    }

    pub fn staging_dir(&self) -> PathBuf {
        self.data_dir.join("staging")
    }

    pub fn working_dir(&self) -> PathBuf {
        self.data_dir.join("working")
    }

    pub fn ipc_socket(&self) -> PathBuf {
        self.runtime_dir.join("oxdrive.sock")
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            &self.config_dir,
            &self.data_dir,
            &self.cache_dir,
            &self.runtime_dir,
            &self.blobs_dir(),
            &self.staging_dir(),
            &self.working_dir(),
        ] {
            std::fs::create_dir_all(dir)?;
        }
        Ok(())
    }
}

/// User-supplied Google Cloud OAuth 2.0 Desktop application credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuthClientConfig {
    pub client_id: String,
    #[serde(default)]
    pub client_secret: Option<String>,
    #[serde(default = "default_scopes")]
    pub scopes: Vec<String>,
}

impl Default for OAuthClientConfig {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            client_secret: None,
            scopes: default_scopes(),
        }
    }
}

pub fn default_scopes() -> Vec<String> {
    // Email is retrieved from `about.get(fields=user)`; `userinfo.email` is unnecessary.
    vec!["https://www.googleapis.com/auth/drive".to_string()]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default = "default_mount_path")]
    pub mount_path: PathBuf,
    #[serde(default = "default_cache_limit_bytes")]
    pub cache_limit_bytes: u64,
    #[serde(default = "default_min_free_disk_bytes")]
    pub min_free_disk_bytes: u64,
    #[serde(default = "default_max_concurrent_downloads")]
    pub max_concurrent_downloads: usize,
    #[serde(default)]
    pub bandwidth_limit_bytes_per_sec: Option<u64>,
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default)]
    pub oauth: Option<OAuthClientConfig>,
}

fn default_mount_path() -> PathBuf {
    directories::UserDirs::new()
        .map(|u| u.home_dir().join("GoogleDrive"))
        .unwrap_or_else(|| PathBuf::from("GoogleDrive"))
}

fn default_cache_limit_bytes() -> u64 {
    10 * 1024 * 1024 * 1024 // 10 GiB default LRU cache cap
}

fn default_min_free_disk_bytes() -> u64 {
    512 * 1024 * 1024 // 512 MiB free-space reserve (ENOSPC guard)
}

fn default_max_concurrent_downloads() -> usize {
    4
}

fn default_poll_interval_secs() -> u64 {
    45
}

impl Default for Config {
    fn default() -> Self {
        Self {
            mount_path: default_mount_path(),
            cache_limit_bytes: default_cache_limit_bytes(),
            min_free_disk_bytes: default_min_free_disk_bytes(),
            max_concurrent_downloads: default_max_concurrent_downloads(),
            bandwidth_limit_bytes_per_sec: None,
            poll_interval_secs: default_poll_interval_secs(),
            oauth: None,
        }
    }
}

impl Config {
    pub fn load_or_default(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)?;
        toml::from_str(&raw).map_err(|e| CoreError::Config(format!("invalid config.toml: {e}")))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let serialized = toml::to_string_pretty(self)
            .map_err(|e| CoreError::Config(format!("failed to serialize config: {e}")))?;
        std::fs::write(path, serialized)?;
        Ok(())
    }

    /// Built-in OAuth Desktop client embedded at compile time (used in official release builds
    /// via `OXDRIVE_DEFAULT_CLIENT_ID` / `OXDRIVE_DEFAULT_CLIENT_SECRET` so users can sign in
    /// without configuring their own Google Cloud project).
    pub fn builtin_oauth() -> Option<OAuthClientConfig> {
        let client_id = option_env!("OXDRIVE_DEFAULT_CLIENT_ID")
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        let client_secret = option_env!("OXDRIVE_DEFAULT_CLIENT_SECRET")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Some(OAuthClientConfig {
            client_id: client_id.to_string(),
            client_secret,
            scopes: default_scopes(),
        })
    }

    /// Resolves OAuth client credentials from environment variables first, then `config.toml`,
    /// then compile-time embedded defaults (`OXDRIVE_DEFAULT_CLIENT_ID`).
    pub fn resolve_oauth(&self) -> Result<OAuthClientConfig> {
        if let Ok(client_id) = std::env::var("OXDRIVE_CLIENT_ID")
            && !client_id.trim().is_empty()
        {
            let client_secret = std::env::var("OXDRIVE_CLIENT_SECRET")
                .ok()
                .filter(|s| !s.trim().is_empty());
            return Ok(OAuthClientConfig {
                client_id,
                client_secret,
                scopes: self
                    .oauth
                    .as_ref()
                    .map(|o| o.scopes.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(default_scopes),
            });
        }
        if let Some(mut o) = self
            .oauth
            .clone()
            .filter(|o| !o.client_id.trim().is_empty())
        {
            if o.scopes.is_empty() {
                o.scopes = default_scopes();
            }
            return Ok(o);
        }
        if let Some(builtin) = Self::builtin_oauth() {
            return Ok(builtin);
        }
        Err(CoreError::Config(
            "missing Google OAuth client_id; set OXDRIVE_CLIENT_ID or run `oxdrive auth configure --client-id <ID>`"
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_oauth_config_includes_drive_scope() {
        let cfg = OAuthClientConfig::default();
        assert_eq!(cfg.scopes, vec!["https://www.googleapis.com/auth/drive"]);
    }

    #[test]
    fn resolve_oauth_heals_empty_scopes_from_config_file() {
        let cfg = Config {
            oauth: Some(OAuthClientConfig {
                client_id: "test-client.apps.googleusercontent.com".into(),
                client_secret: None,
                scopes: Vec::new(),
            }),
            ..Config::default()
        };
        let resolved = cfg.resolve_oauth().unwrap();
        assert_eq!(
            resolved.scopes,
            vec!["https://www.googleapis.com/auth/drive"]
        );
    }
}
