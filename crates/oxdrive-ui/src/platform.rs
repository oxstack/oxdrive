//! OS-specific helpers cleanly isolated behind cfg gates so Linux and macOS stay first-class.

use std::path::{Path, PathBuf};

/// Resolves the default `oxdrive-daemon` Unix socket path matching `oxdrive-core::AppPaths`.
pub fn default_socket_path() -> PathBuf {
    if let Some(proj) = directories::ProjectDirs::from("com", "oxstack", "oxdrive") {
        let runtime = proj
            .runtime_dir()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| proj.data_local_dir().to_path_buf());
        return runtime.join("oxdrive.sock");
    }
    PathBuf::from("/tmp/oxdrive.sock")
}

/// Resolves the default mount path (`~/GoogleDrive`) when the daemon is not yet connected.
pub fn default_mount_path() -> PathBuf {
    directories::UserDirs::new()
        .map(|u| u.home_dir().join("GoogleDrive"))
        .unwrap_or_else(|| PathBuf::from("/tmp/GoogleDrive"))
}

/// Resolves the default `oxdrive` config file path (`~/.config/oxdrive/config.toml`).
pub fn default_config_path() -> PathBuf {
    directories::ProjectDirs::from("com", "oxstack", "oxdrive")
        .map(|p| p.config_dir().join("config.toml"))
        .unwrap_or_else(|| PathBuf::from("/tmp/oxdrive-config.toml"))
}

/// Snapshot of local onboarding / service readiness (purely local disk checks, zero blocking).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetupStatus {
    pub config_path: PathBuf,
    pub has_config: bool,
    pub has_oauth_client_id: bool,
    pub autostart_installed: bool,
}

pub fn inspect_setup_status() -> SetupStatus {
    let config_path = default_config_path();
    let has_config = config_path.is_file();
    let has_oauth_client_id = std::fs::read_to_string(&config_path)
        .ok()
        .is_some_and(|s| s.contains("client_id") && !s.contains("client_id = \"\""))
        || std::env::var("OXDRIVE_CLIENT_ID")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
        || option_env!("OXDRIVE_DEFAULT_CLIENT_ID").is_some_and(|v| !v.trim().is_empty());

    #[cfg(target_os = "linux")]
    let autostart_installed = directories::BaseDirs::new()
        .map(|b| {
            b.config_dir()
                .join("systemd/user/oxdrive.service")
                .is_file()
        })
        .unwrap_or(false);

    #[cfg(not(target_os = "linux"))]
    let autostart_installed = false;

    SetupStatus {
        config_path,
        has_config,
        has_oauth_client_id,
        autostart_installed,
    }
}

/// Finds a sibling binary (`oxdrive`, `oxdrive-daemon`) next to the running `oxdrive-ui`
/// executable first (works seamlessly from `cargo run`), then falls back to `$PATH`.
pub fn find_binary(name: &str) -> PathBuf {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(name);
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from(name)
}

/// Starts `oxdrive-daemon` cleanly in the background (prefers `systemctl --user start oxdrive`
/// when installed on Linux, otherwise spawns `oxdrive-daemon` detached).
pub fn start_daemon() -> Result<String, String> {
    #[cfg(target_os = "linux")]
    if inspect_setup_status().autostart_installed {
        let status = std::process::Command::new("systemctl")
            .args(["--user", "start", "oxdrive.service"])
            .status();
        if status.is_ok_and(|s| s.success()) {
            return Ok("Started oxdrive.service via systemd --user".into());
        }
    }

    let bin = find_binary("oxdrive-daemon");
    std::process::Command::new(&bin)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| format!("Launched {}", bin.display()))
        .map_err(|e| format!("Could not start {}: {e}", bin.display()))
}

/// Installs & enables the background auto-start service (`oxdrive daemon install` on Linux).
pub fn install_autostart_service() -> Result<String, String> {
    let cli = find_binary("oxdrive");
    let out = std::process::Command::new(&cli)
        .args(["daemon", "install"])
        .output()
        .map_err(|e| format!("Could not run {}: {e}", cli.display()))?;
    if out.status.success() {
        Ok("Installed & enabled background auto-start service".into())
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        Err(if stderr.is_empty() {
            "daemon install exited with an error".into()
        } else {
            stderr
        })
    }
}

/// Launches the browser OAuth PKCE login flow (`oxdrive auth login`) in the background.
pub fn launch_google_login() -> Result<String, String> {
    let cli = find_binary("oxdrive");
    std::process::Command::new(&cli)
        .args(["auth", "login"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| "Opened Google sign-in in your browser".into())
        .map_err(|e| format!("Could not run {}: {e}", cli.display()))
}

/// Sends a quiet native desktop notification when user attention is genuinely needed
/// (e.g. a new sync conflict or daemon disconnect). Never blocks or panics.
pub fn send_desktop_notification(summary: &str, body: &str) {
    let summary = summary.to_string();
    let body = body.to_string();
    std::thread::spawn(move || {
        let _ = notify_rust::Notification::new()
            .appname("OXDrive")
            .summary(&summary)
            .body(&body)
            .show();
    });
}

/// Opens a local folder or file in the OS file manager / default application without blocking.
pub fn open_in_file_manager(path: &Path) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(path);
        c
    };

    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = std::process::Command::new("open");
        c.arg(path);
        c
    };

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(path);
        c
    };

    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|e| format!("failed to open {}: {e}", path.display()))
}

/// Resolves the local filesystem path inside the mount for a virtual Drive path like `"/Work/Notes.md"`.
pub fn mount_path_for_virtual(mount_root: &str, virtual_path: &str) -> PathBuf {
    let trimmed = virtual_path.trim_start_matches('/');
    if trimmed.is_empty() {
        PathBuf::from(mount_root)
    } else {
        PathBuf::from(mount_root).join(trimmed)
    }
}

/// Omarchy live theme discovery and watcher on Linux (`~/.local/state/omarchy/current/theme/colors.toml`
/// and `~/.config/omarchy/current/theme/colors.toml`).
#[cfg(target_os = "linux")]
pub mod omarchy {
    use notify::{EventKind, RecursiveMode, Watcher};
    use std::collections::HashSet;
    use std::env;
    use std::path::PathBuf;

    #[derive(Clone)]
    pub struct ThemeFiles {
        pub colors: [PathBuf; 2],
        pub reduced_motion: PathBuf,
        roots: [PathBuf; 2],
    }

    impl ThemeFiles {
        pub fn discover() -> Option<Self> {
            let home = PathBuf::from(env::var_os("HOME")?);
            let xdg = |key: &str, fallback: &str| {
                env::var_os(key)
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute())
                    .unwrap_or_else(|| home.join(fallback))
            };
            let roots = [
                xdg("XDG_STATE_HOME", ".local/state"),
                xdg("XDG_CONFIG_HOME", ".config"),
            ];
            Some(Self {
                colors: roots
                    .clone()
                    .map(|dir| dir.join("omarchy/current/theme/colors.toml")),
                reduced_motion: roots[0].join("omarchy/toggles/hypr/no-animations.lua"),
                roots,
            })
        }

        pub fn watch(
            &self,
            wake: impl Fn() + Send + 'static,
        ) -> notify::Result<notify::RecommendedWatcher> {
            let mut dirs = HashSet::new();
            let mut targets = HashSet::new();
            for (path, root) in [
                (&self.colors[0], &self.roots[0]),
                (&self.colors[1], &self.roots[1]),
                (&self.reduced_motion, &self.roots[0]),
            ] {
                targets.insert(path.clone());
                if let Some(parent) = root.ancestors().find(|p| p.is_dir()) {
                    dirs.insert(parent.to_owned());
                }
                for parent in path.ancestors().skip(1).take_while(|p| p.starts_with(root)) {
                    if let Ok(real) = parent.canonicalize() {
                        if let Ok(suffix) = path.strip_prefix(parent) {
                            targets.insert(real.join(suffix));
                        }
                        dirs.insert(real);
                    }
                }
                if let Ok(real) = path.canonicalize() {
                    if let Some(parent) = real.parent() {
                        dirs.insert(parent.into());
                    }
                    targets.insert(real);
                }
            }
            let mut watcher =
                notify::recommended_watcher(move |result: notify::Result<notify::Event>| {
                    if let Ok(event) = result
                        && !matches!(event.kind, EventKind::Access(_))
                        && (event.need_rescan()
                            || event.paths.iter().any(|changed| {
                                targets.iter().any(|target| target.starts_with(changed))
                            }))
                    {
                        wake();
                    }
                })?;
            for dir in dirs {
                let _ = watcher.watch(&dir, RecursiveMode::NonRecursive);
            }
            Ok(watcher)
        }
    }
}
