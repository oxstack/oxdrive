//! Background auto-update checker & installer for `oxdrive-ui`, modeled after `ox-desktop`:
//! starts 5 s after launch, polls every 30 min, skips during `--smoke` or when
//! `OXDRIVE_NO_BACKGROUND_UPDATE=1`, and delegates SHA-256 verification and binary replacement
//! cleanly to the sibling `oxdrive update` CLI.

use std::time::Duration;

use serde::Deserialize;

use crate::platform::find_binary;

const INITIAL_DELAY: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct UpdateInfo {
    pub tag: String,
    pub version: String,
    pub html_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateState {
    Idle,
    Checking,
    UpToDate,
    Available(UpdateInfo),
    Installing,
    Installed(String),
    Error(String),
}

#[derive(Debug, Deserialize)]
struct CheckOutput {
    update: Option<UpdateInfo>,
}

#[derive(Debug, Deserialize)]
struct InstallOutput {
    installed: bool,
    tag: Option<String>,
    message: Option<String>,
}

pub fn background_updates_disabled() -> bool {
    std::env::var("OXDRIVE_NO_BACKGROUND_UPDATE")
        .ok()
        .is_some_and(|v| !v.is_empty() && v != "0" && v != "false")
}

/// Runs `oxdrive update --check --json` synchronously (call off the UI thread).
pub fn run_check_blocking() -> Result<Option<UpdateInfo>, String> {
    let cli = find_binary("oxdrive");
    let out = std::process::Command::new(&cli)
        .args(["update", "--check", "--json"])
        .output()
        .map_err(|e| format!("could not run {} update: {e}", cli.display()))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            "update check failed".into()
        } else {
            stderr
        });
    }
    let parsed: CheckOutput = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("invalid update check response: {e}"))?;
    Ok(parsed.update)
}

/// Runs `oxdrive update --json` synchronously (call off the UI thread).
pub fn run_install_blocking() -> Result<String, String> {
    let cli = find_binary("oxdrive");
    let out = std::process::Command::new(&cli)
        .args(["update", "--json"])
        .output()
        .map_err(|e| format!("could not run {} update: {e}", cli.display()))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            "update installation failed".into()
        } else {
            stderr
        });
    }
    let parsed: InstallOutput = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("invalid update install response: {e}"))?;
    if parsed.installed {
        Ok(parsed.tag.unwrap_or_else(|| "latest".into()))
    } else {
        Err(parsed
            .message
            .unwrap_or_else(|| "already up to date".into()))
    }
}

/// Spawns a lightweight background thread that checks for updates on a 30-minute cadence and
/// sends updates over a `flume` channel consumed by the workbench entity.
pub fn spawn_background_checker() -> flume::Receiver<UpdateState> {
    let (tx, rx) = flume::bounded(8);
    if background_updates_disabled() {
        return rx;
    }
    std::thread::Builder::new()
        .name("oxdrive-updater".into())
        .spawn(move || {
            std::thread::sleep(INITIAL_DELAY);
            loop {
                if let Ok(Some(info)) = run_check_blocking()
                    && tx.send(UpdateState::Available(info)).is_err()
                {
                    break;
                }
                std::thread::sleep(POLL_INTERVAL);
            }
        })
        .ok();
    rx
}
