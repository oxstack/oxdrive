use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use oxdrive_core::auth::{DEFAULT_ACCOUNT_KEY, HybridTokenStore, OAuthClient, TokenStore};
use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::{DriveApi, DriveClient};
use oxdrive_core::hydrator::HydrationWorker;
use oxdrive_core::model::{ItemKind, PinPolicy};
use oxdrive_core::probe::{run_concurrency_probe, run_smoke_probe};
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::UploadWorker;
use oxdrive_core::{AppPaths, Config, OAuthClientConfig};
use oxdrive_ipc::{
    DurableEventKind, EphemeralEvent, IPC_PROTOCOL_VERSION, IpcRequest, IpcResponse, ServerFrame,
};

#[derive(Debug, Parser)]
#[command(
    name = "oxdrive",
    version,
    about = "Dropbox-style hybrid Google Drive client"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show resolved config, data, cache, and IPC paths.
    Paths,
    /// Show live daemon status (or local replica status if daemon is not running).
    Status {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
        /// Print compact Waybar / Omarchy bar JSON (`{"text","tooltip","class"}`).
        #[arg(long)]
        bar: bool,
    },
    /// List a Drive folder from the local SQLite replica (0 downloads).
    Ls {
        #[arg(default_value = "/")]
        path: String,
    },
    /// Pin a folder or file to keep it permanently hydrated offline.
    Pin {
        path: String,
        /// Pin only this item without recursively pinning descendants.
        #[arg(long)]
        no_recursive: bool,
        /// Wait until all pinned files in the target are hydrated locally.
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
    },
    /// Remove an explicit pin rule so clean blobs return to online-only LRU cache.
    Unpin {
        path: String,
        /// Immediately run LRU eviction to reclaim disk space if over cache cap.
        #[arg(long)]
        reclaim: bool,
    },
    /// List active selective-sync pin rules and their offline hydration progress.
    Pins,
    /// Evict unleased clean cached blobs to honor cache_limit_bytes.
    Evict,
    /// Stream live resumable daemon events and transfer progress over IPC.
    Watch {
        /// Replay missed durable events strictly after this sequence number.
        #[arg(long)]
        after_seq: Option<i64>,
        /// Output raw NDJSON frames instead of formatted lines.
        #[arg(long)]
        json: bool,
    },
    /// Trigger an immediate sync (and flush pending local uploads with `--wait`).
    Sync {
        /// Flush all dirty files and queued local uploads and wait for Drive confirmation.
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
    },
    /// Inspect or mark resolved synchronization conflicts.
    Conflicts {
        /// Include already resolved conflicts.
        #[arg(long)]
        all: bool,
        /// Mark a specific conflict ID as resolved.
        #[arg(long)]
        resolve: Option<String>,
    },
    /// Check for and install verified release updates from GitHub Releases.
    Update {
        /// Check for a newer version without installing.
        #[arg(long)]
        check: bool,
        /// Use the rolling `dev` pre-release channel built from `main`.
        #[arg(long)]
        dev: bool,
        /// Emit machine-readable JSON status.
        #[arg(long)]
        json: bool,
    },
    /// Manage the Linux `systemd --user` background daemon service.
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    /// Open a Google Doc/Sheet/Slide (or any Drive file) in your web browser.
    Open {
        path: String,
        /// Print the webViewLink URL instead of launching the browser.
        #[arg(long)]
        print_url: bool,
    },
    /// Manage Google OAuth2 credentials and login tokens.
    Auth {
        #[command(subcommand)]
        command: AuthCommand,
    },
    /// Phase 0 contract probes against Google Drive v3.
    Probe {
        #[command(subcommand)]
        command: ProbeCommand,
    },
    /// Inspect local SQLite replica state.
    Db {
        #[command(subcommand)]
        command: DbCommand,
    },
    /// Mount a Phase 0 FUSE3 logging passthrough to record editor/file-manager op traces.
    Trace {
        #[arg(long)]
        backing: PathBuf,
        #[arg(long)]
        mount: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum AuthCommand {
    /// Save Google Cloud OAuth2 Desktop client credentials in config.toml.
    Configure {
        #[arg(long)]
        client_id: String,
        #[arg(long)]
        client_secret: Option<String>,
    },
    /// Authenticate with Google Drive via local loopback PKCE flow.
    Login {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
        /// Print the authorization URL instead of launching the system browser.
        #[arg(long)]
        no_browser: bool,
    },
    /// Inspect current authentication state and token expiry.
    Status {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
    },
    /// Remove stored OAuth tokens for an account.
    Logout {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
    },
}

#[derive(Debug, Subcommand)]
enum ProbeCommand {
    /// Verify Drive v3 auth, Changes tokens, Shared Drives, Shared with me, and local SQLite indexing.
    Smoke {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
        #[arg(long)]
        json: bool,
    },
    /// Test pre-generated Drive IDs and If-Match concurrency behavior on resumable uploads.
    Concurrency {
        #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
        account: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum DbCommand {
    /// Show row counts and latest change sequence from the local replica DB.
    Stats,
}

#[derive(Debug, Subcommand)]
enum DaemonCommand {
    /// Install the `~/.config/systemd/user/oxdrive.service` unit (cleans stale FUSE mounts on start).
    Install {
        /// Path to the `oxdrive-daemon` binary (defaults to sibling of `oxdrive` or PATH lookup).
        #[arg(long)]
        binary: Option<PathBuf>,
        /// Mountpoint override (defaults to `mount_path` from config.toml).
        #[arg(long)]
        mount: Option<PathBuf>,
        /// Run `systemctl --user daemon-reload && systemctl --user enable --now oxdrive.service`.
        #[arg(long)]
        enable: bool,
    },
    /// Disable and remove `~/.config/systemd/user/oxdrive.service`.
    Uninstall,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "oxdrive=info,oxdrive_core=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let paths = AppPaths::discover()?;

    match cli.command {
        Command::Paths => {
            println!("ipc_proto: v{IPC_PROTOCOL_VERSION}");
            println!("config:    {}", paths.config_file().display());
            println!("db:        {}", paths.db_file().display());
            println!("blobs:     {}", paths.blobs_dir().display());
            println!("staging:   {}", paths.staging_dir().display());
            println!("working:   {}", paths.working_dir().display());
            println!("socket:    {}", paths.ipc_socket().display());
        }
        Command::Status { account, bar } => handle_status(&paths, &account, bar).await?,
        Command::Ls { path } => handle_ls(&paths, &path)?,
        Command::Pin {
            path,
            no_recursive,
            wait,
            account,
        } => handle_pin(&paths, &path, !no_recursive, wait, &account).await?,
        Command::Unpin { path, reclaim } => handle_unpin(&paths, &path, reclaim).await?,
        Command::Pins => handle_pins(&paths).await?,
        Command::Evict => handle_evict(&paths).await?,
        Command::Watch { after_seq, json } => handle_watch(&paths, after_seq, json).await?,
        Command::Sync { wait, account } => handle_sync(&paths, wait, &account).await?,
        Command::Conflicts { all, resolve } => handle_conflicts(&paths, all, resolve).await?,
        Command::Update { check, dev, json } => handle_update(check, dev, json).await?,
        Command::Daemon { command } => handle_daemon(command, &paths)?,
        Command::Open { path, print_url } => handle_open(&paths, &path, print_url)?,
        Command::Auth { command } => handle_auth(command, &paths).await?,
        Command::Probe { command } => handle_probe(command, &paths).await?,
        Command::Db { command } => handle_db(command, &paths)?,
        Command::Trace {
            backing,
            mount,
            out,
        } => {
            oxdrive_vfs::trace::run_passthrough_tracer(&backing, &mount, &out)?;
        }
    }
    Ok(())
}

async fn handle_status(paths: &AppPaths, account: &str, bar: bool) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists()
        && let Ok(IpcResponse::Status(st)) =
            oxdrive_ipc::send_request(&paths.ipc_socket(), IpcRequest::Status).await
    {
        if bar {
            let (text, class, detail) = if st.conflicts > 0 {
                (
                    format!("◈ !{}", st.conflicts),
                    "conflict",
                    format!("{} conflict(s) need review", st.conflicts),
                )
            } else if st.sync_state == oxdrive_ipc::SyncState::Paused {
                ("◈ ⏸".into(), "paused", "Sync paused".into())
            } else if st.sync_state == oxdrive_ipc::SyncState::Syncing
                || st.pending_uploads > 0
                || st.active_downloads > 0
            {
                let active = st.pending_uploads + st.active_downloads;
                (
                    if active > 0 {
                        format!("◈ ⇅{active}")
                    } else {
                        "◈ ⇅".into()
                    },
                    "syncing",
                    format!(
                        "Syncing ({} up, {} down)",
                        st.pending_uploads, st.active_downloads
                    ),
                )
            } else if st.sync_state == oxdrive_ipc::SyncState::Offline
                || st.sync_state == oxdrive_ipc::SyncState::Error
            {
                ("◈ ×".into(), "offline", format!("{:?}", st.sync_state))
            } else {
                ("◈".into(), "synced", "Everything up to date".into())
            };
            let acct = st.account_email.as_deref().unwrap_or("Google Drive");
            println!(
                "{}",
                serde_json::json!({
                    "text": text,
                    "tooltip": format!("OXDrive ({acct}) · {detail}"),
                    "class": class,
                })
            );
            return Ok(());
        }
        println!("daemon:        running (ipc v{})", st.protocol_version);
        println!(
            "account:       {}",
            st.account_email.as_deref().unwrap_or("(unknown)")
        );
        println!("mount:         {} (mounted={})", st.mount_path, st.mounted);
        println!("sync_state:    {:?}", st.sync_state);
        println!("active_dl:     {}", st.active_downloads);
        println!("pending_up:    {}", st.pending_uploads);
        println!("conflicts:     {}", st.conflicts);
        println!("change_seq:    {}", st.latest_event_seq);
        return Ok(());
    }

    if bar {
        println!(
            "{}",
            serde_json::json!({
                "text": "◈ ×",
                "tooltip": "OXDrive · Daemon stopped (click to open OXDrive)",
                "class": "stopped",
            })
        );
        return Ok(());
    }
    println!("daemon:        stopped");
    if paths.db_file().exists() {
        let db = ReplicaDb::open(&paths.db_file())?;
        let stats = db.stats()?;
        if let Some(acct) = db.get_account(account)? {
            println!("account:       {}", acct.email);
        }
        println!("items:         {} (dirents={})", stats.items, stats.dirents);
        println!("pin_rules:     {}", stats.pin_rules);
        println!(
            "pending_up:    {} (dirty={}, ops={})",
            stats.dirty_files + stats.pending_operations,
            stats.dirty_files,
            stats.pending_operations
        );
        println!("conflicts:     {}", stats.unresolved_conflicts);
        println!(
            "storage:       {} blob(s), cached={}B, pinned={}B",
            stats.blobs, stats.cached_bytes, stats.pinned_bytes
        );
        println!("change_seq:    {}", stats.latest_change_seq);
    } else {
        println!(
            "replica_db:    not initialized yet (run `oxdrive sync` or start `oxdrive-daemon`)"
        );
    }
    Ok(())
}

fn handle_ls(paths: &AppPaths, path: &str) -> Result<()> {
    let db = ReplicaDb::open(&paths.db_file())?;
    let Some(target) = db.resolve_path(path)? else {
        bail!("path not found in local replica: {path} (run `oxdrive sync` first)");
    };

    if target.kind != ItemKind::Folder {
        let state = item_display_state(&db, &target)?;
        println!(
            "{:<8} {:>10}  {}",
            state,
            target.size.unwrap_or(0),
            target.raw_name
        );
        return Ok(());
    }

    let entries = db.list_dirents(target.local_id)?;
    for entry in entries {
        let state = item_display_state(&db, &entry.item)?;
        println!(
            "{:<8} {:>10}  {}",
            state,
            entry.item.size.unwrap_or(0),
            entry.display_name
        );
    }
    Ok(())
}

fn item_display_state(
    db: &ReplicaDb,
    item: &oxdrive_core::model::ItemRecord,
) -> Result<&'static str> {
    let eff = db.effective_policy(item.local_id)?;
    Ok(match item.kind {
        ItemKind::Folder => {
            if eff == PinPolicy::Pinned {
                "dir[pin]"
            } else {
                "dir"
            }
        }
        ItemKind::GoogleDoc => "gdoc",
        ItemKind::Shortcut => {
            if matches!(
                db.resolve_shortcut_target(item.local_id)?,
                oxdrive_core::scopes::ShortcutResolution::Resolved(_)
            ) {
                "link"
            } else {
                "link!"
            }
        }
        ItemKind::File => {
            let hydrated = db.has_hydrated_blob(item.local_id)?;
            match (eff, hydrated) {
                (PinPolicy::Pinned, true) => "pinned",
                (PinPolicy::Pinned, false) => "pin*",
                (_, true) => "cached",
                (_, false) => "remote",
            }
        }
    })
}

async fn handle_pin(
    paths: &AppPaths,
    path: &str,
    recursive: bool,
    wait: bool,
    account: &str,
) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists() {
        match oxdrive_ipc::send_request(
            &paths.ipc_socket(),
            IpcRequest::Pin {
                path: path.to_string(),
                recursive,
                wait,
            },
        )
        .await
        {
            Ok(IpcResponse::Ack) => {
                println!(
                    "Pinned {path} (recursive={recursive}){}.",
                    if wait { " and hydrated" } else { "" }
                );
                return Ok(());
            }
            Ok(IpcResponse::Error { code, message }) => {
                bail!("daemon pin error ({code}): {message}");
            }
            _ => {}
        }
    }

    paths.ensure_dirs()?;
    let db = Arc::new(Mutex::new(ReplicaDb::open(&paths.db_file())?));
    let item_id = {
        let mut guard = db.lock().unwrap();
        let Some(item) = guard.resolve_path(path)? else {
            bail!("path not found in local replica: {path}");
        };
        guard.set_pin_rule(item.local_id, PinPolicy::Pinned, recursive, false)?;
        item.local_id
    };

    if wait {
        let cfg = Config::load_or_default(&paths.config_file())?;
        let drive: Arc<dyn DriveApi> = Arc::new(authenticated_drive_client(paths, account).await?);
        let cache = Arc::new(HydrationCache::with_limits(
            drive,
            Arc::clone(&db),
            paths.blobs_dir(),
            paths.staging_dir(),
            cfg.cache_limit_bytes,
            cfg.min_free_disk_bytes,
            cfg.bandwidth_limit_bytes_per_sec,
        )?);
        let worker = HydrationWorker::new(Arc::clone(&db), cache, cfg.max_concurrent_downloads);
        let stats = worker.drain_once().await?;
        println!(
            "Pinned {path} (id={item_id}): hydrated={} failed={} no_space={}",
            stats.hydrated, stats.failed, stats.no_space
        );
    } else {
        let prog = db.lock().unwrap().pin_progress(item_id, recursive)?;
        println!(
            "Pinned {path} (recursive={recursive}): {}/{} files hydrated ({}/{} bytes)",
            prog.hydrated_files, prog.total_files, prog.hydrated_bytes, prog.total_bytes
        );
    }
    Ok(())
}

async fn handle_unpin(paths: &AppPaths, path: &str, reclaim: bool) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists() {
        match oxdrive_ipc::send_request(
            &paths.ipc_socket(),
            IpcRequest::Unpin {
                path: path.to_string(),
                reclaim,
            },
        )
        .await
        {
            Ok(IpcResponse::Ack) => {
                println!("Unpinned {path}.");
                return Ok(());
            }
            Ok(IpcResponse::Error { code, message }) => {
                bail!("daemon unpin error ({code}): {message}");
            }
            _ => {}
        }
    }

    let mut db = ReplicaDb::open(&paths.db_file())?;
    let Some(item) = db.resolve_path(path)? else {
        bail!("path not found in local replica: {path}");
    };
    let (effective, _) = db.clear_pin_rule(item.local_id)?;
    println!(
        "Removed explicit pin on {path} (effective policy is now {}).",
        effective.as_str()
    );
    Ok(())
}

async fn handle_pins(paths: &AppPaths) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists()
        && let Ok(IpcResponse::Pins(pins)) =
            oxdrive_ipc::send_request(&paths.ipc_socket(), IpcRequest::ListPins).await
    {
        if pins.is_empty() {
            println!("No active pin rules.");
            return Ok(());
        }
        for p in pins {
            println!(
                "{:<11} {:>4}/{:<4} files  {:>10}/{:<10} B  {}{}",
                format!("{:?}", p.policy).to_lowercase(),
                p.hydrated_files,
                p.total_files,
                p.hydrated_bytes,
                p.total_bytes,
                p.path,
                if p.recursive { " (recursive)" } else { "" }
            );
        }
        return Ok(());
    }

    let db = ReplicaDb::open(&paths.db_file())?;
    let rules = db.list_pin_rules()?;
    if rules.is_empty() {
        println!("No active pin rules.");
        return Ok(());
    }
    for r in rules {
        println!(
            "{:<11} {:>4}/{:<4} files  {:>10}/{:<10} B  {}{}",
            r.policy.as_str(),
            r.progress.hydrated_files,
            r.progress.total_files,
            r.progress.hydrated_bytes,
            r.progress.total_bytes,
            r.path,
            if r.recursive { " (recursive)" } else { "" }
        );
    }
    Ok(())
}

async fn handle_evict(paths: &AppPaths) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists() {
        match oxdrive_ipc::send_request(&paths.ipc_socket(), IpcRequest::EvictCache).await {
            Ok(IpcResponse::Evicted { blobs_removed }) => {
                println!("Evicted {blobs_removed} cached blob(s).");
                return Ok(());
            }
            Ok(IpcResponse::Error { code, message }) => {
                bail!("daemon evict error ({code}): {message}");
            }
            _ => {}
        }
    }

    bail!("oxdrive-daemon is not running; start it or run `oxdrive status` first")
}

async fn handle_watch(paths: &AppPaths, after_seq: Option<i64>, json: bool) -> Result<()> {
    #[cfg(unix)]
    {
        let sock = paths.ipc_socket();
        if !sock.exists() {
            bail!(
                "oxdrive-daemon socket not found at {}; start `oxdrive-daemon` first",
                sock.display()
            );
        }
        oxdrive_ipc::subscribe_events(&sock, after_seq, |frame| {
            if json {
                if let Ok(s) = serde_json::to_string(&frame) {
                    println!("{s}");
                }
            } else {
                match frame {
                    ServerFrame::DurableEvent(ev) => match ev.kind {
                        DurableEventKind::PolicyChanged {
                            item_id,
                            path,
                            policy,
                        } => println!(
                            "[seq={}] policy {:?} item={} {}",
                            ev.seq,
                            policy,
                            item_id,
                            path.as_deref().unwrap_or("")
                        ),
                        DurableEventKind::ReplicaUpdated {
                            item_id,
                            name,
                            path,
                            change_kind,
                        } => {
                            let label = path.as_deref().or(name.as_deref()).unwrap_or("");
                            println!(
                                "[seq={}] {} item={} {}",
                                ev.seq, change_kind, item_id, label
                            );
                        }
                        DurableEventKind::SyncStateChanged { state } => {
                            println!("[seq={}] state={:?}", ev.seq, state)
                        }
                        DurableEventKind::ConflictDetected {
                            item_id,
                            path,
                            reason,
                        } => println!("[seq={}] conflict item={item_id} {path}: {reason}", ev.seq),
                    },
                    ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                        item_id,
                        name,
                        direction,
                        bytes,
                        total,
                    }) => {
                        let label = name.as_deref().unwrap_or("");
                        println!(
                            "[progress] {:?} item={} {} {}/{} bytes",
                            direction,
                            item_id,
                            label,
                            bytes,
                            total
                                .map(|t| t.to_string())
                                .unwrap_or_else(|| "?".to_string())
                        );
                    }
                    other => println!("{other:?}"),
                }
            }
            true
        })
        .await?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (paths, after_seq, json);
        bail!("IPC watch requires Unix domain sockets")
    }
}

async fn handle_sync(paths: &AppPaths, wait: bool, account: &str) -> Result<()> {
    #[cfg(unix)]
    if paths.ipc_socket().exists() {
        match oxdrive_ipc::send_request(&paths.ipc_socket(), IpcRequest::SyncNow { wait }).await {
            Ok(IpcResponse::Ack) => {
                if wait {
                    println!("Daemon sync & upload flush complete.");
                } else {
                    println!("Daemon sync triggered.");
                }
                return Ok(());
            }
            Ok(IpcResponse::Error { code, message }) => {
                bail!("daemon sync error ({code}): {message}");
            }
            _ => {}
        }
    }

    paths.ensure_dirs()?;
    let client: Arc<dyn DriveApi> = Arc::new(authenticated_drive_client(paths, account).await?);
    let db = Arc::new(Mutex::new(ReplicaDb::open(&paths.db_file())?));
    if wait {
        let uploader = UploadWorker::new(
            Arc::clone(&client),
            Arc::clone(&db),
            paths.blobs_dir(),
            paths.staging_dir(),
            0,
        )?;
        let up = uploader.drain_until_idle(20).await?;
        if up.snapshotted > 0 || up.uploaded > 0 || up.conflicts > 0 || up.failed > 0 {
            println!(
                "Uploads: snapshotted={} uploaded={} conflicts={} failed={}",
                up.snapshotted, up.uploaded, up.conflicts, up.failed
            );
        }
    }
    let sync = SyncEngine::new(client, db, account);
    let outcome = sync.sync_once().await?;
    println!(
        "Synced: crawled={} changes={} next_token={}",
        outcome.crawled_items,
        outcome.applied_changes,
        outcome.new_page_token.as_deref().unwrap_or("-")
    );
    Ok(())
}

async fn handle_conflicts(
    paths: &AppPaths,
    include_resolved: bool,
    resolve: Option<String>,
) -> Result<()> {
    if let Some(conflict_id) = resolve {
        #[cfg(unix)]
        if paths.ipc_socket().exists() {
            match oxdrive_ipc::send_request(
                &paths.ipc_socket(),
                IpcRequest::ResolveConflict {
                    conflict_id: conflict_id.clone(),
                    strategy: oxdrive_ipc::ConflictStrategy::KeepBoth,
                },
            )
            .await
            {
                Ok(IpcResponse::Ack) => {
                    println!("Resolved conflict {conflict_id}");
                    return Ok(());
                }
                Ok(IpcResponse::Error { code, message }) => {
                    bail!("daemon error ({code}): {message}");
                }
                _ => {}
            }
        }
        let mut db = ReplicaDb::open(&paths.db_file())?;
        if db.resolve_conflict(&conflict_id)? {
            println!("Resolved conflict {conflict_id}");
            return Ok(());
        }
        bail!("conflict not found: {conflict_id}");
    }

    #[cfg(unix)]
    if paths.ipc_socket().exists()
        && let Ok(IpcResponse::Conflicts(conflicts)) = oxdrive_ipc::send_request(
            &paths.ipc_socket(),
            IpcRequest::ListConflicts { include_resolved },
        )
        .await
    {
        if conflicts.is_empty() {
            println!("No conflicts.");
        } else {
            for c in conflicts {
                println!(
                    "{}  [{}]  {}  copy={}  reason={}",
                    c.conflict_id,
                    if c.resolved { "resolved" } else { "open" },
                    c.path,
                    c.conflict_copy_remote_id.as_deref().unwrap_or("-"),
                    c.reason
                );
            }
        }
        return Ok(());
    }

    let db = ReplicaDb::open(&paths.db_file())?;
    let conflicts = db.list_conflicts(include_resolved)?;
    if conflicts.is_empty() {
        println!("No conflicts.");
    } else {
        for c in conflicts {
            println!(
                "{}  [{}]  {}  copy={}  reason={}",
                c.conflict_id,
                if c.resolved { "resolved" } else { "open" },
                c.path,
                c.conflict_copy_remote_id.as_deref().unwrap_or("-"),
                c.reason
            );
        }
    }
    Ok(())
}

async fn handle_update(check_only: bool, dev: bool, json: bool) -> Result<()> {
    let current = env!("CARGO_PKG_VERSION");
    let use_dev = dev
        || std::env::var("OXDRIVE_CHANNEL")
            .ok()
            .is_some_and(|c| c.eq_ignore_ascii_case("dev"));
    let channel = if use_dev {
        oxdrive_core::update::UpdateChannel::Dev
    } else {
        oxdrive_core::update::UpdateChannel::Stable
    };
    let release = oxdrive_core::update::check_release_for_channel(channel, current).await?;

    if check_only {
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "current": current,
                    "update": release,
                })
            );
        } else if let Some(rel) = release {
            println!(
                "Update available: v{current} -> {} ({})",
                rel.tag, rel.html_url
            );
            println!("Run `oxdrive update` to download and install.");
        } else {
            println!("oxdrive v{current} is up to date.");
        }
        return Ok(());
    }

    let Some(rel) = release else {
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "current": current,
                    "installed": false,
                    "message": "already up to date",
                })
            );
        } else {
            println!("oxdrive v{current} is already up to date.");
        }
        return Ok(());
    };

    let install_dir = std::env::current_exe()?
        .parent()
        .map(std::path::Path::to_path_buf)
        .ok_or_else(|| anyhow::anyhow!("cannot determine installation directory"))?;

    if !json {
        println!(
            "Downloading {} ({}) with SHA-256 verification…",
            rel.tag, rel.asset_name
        );
    }
    let installed = oxdrive_core::update::download_and_install_release(&rel, &install_dir).await?;

    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "try-restart", "oxdrive.service"])
            .status();
    }

    if json {
        println!(
            "{}",
            serde_json::json!({
                "current": current,
                "installed": true,
                "tag": rel.tag,
                "version": rel.version,
                "binaries": installed,
            })
        );
    } else {
        println!(
            "Updated oxdrive to {} ({} binaries in {}).",
            rel.tag,
            installed.len(),
            install_dir.display()
        );
        println!("Restart `oxdrive-ui` if it is currently open.");
    }
    Ok(())
}

fn handle_daemon(command: DaemonCommand, paths: &AppPaths) -> Result<()> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (command, paths);
        bail!("`oxdrive daemon install` manages Linux systemd --user services");
    }

    #[cfg(target_os = "linux")]
    {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("HOME environment variable not set"))?;
        let unit_dir = home.join(".config/systemd/user");
        let unit_path = unit_dir.join("oxdrive.service");

        match command {
            DaemonCommand::Install {
                binary,
                mount,
                enable,
            } => {
                let cfg = Config::load_or_default(&paths.config_file())?;
                let mount_path = mount.unwrap_or(cfg.mount_path);
                let daemon_bin = match binary {
                    Some(b) => b,
                    None => {
                        let sibling = std::env::current_exe()
                            .ok()
                            .and_then(|p| p.parent().map(|d| d.join("oxdrive-daemon")));
                        match sibling {
                            Some(p) if p.exists() => p,
                            _ => PathBuf::from("/usr/bin/oxdrive-daemon"),
                        }
                    }
                };

                std::fs::create_dir_all(&unit_dir)?;
                let unit = render_systemd_user_unit(&daemon_bin, &mount_path);
                std::fs::write(&unit_path, unit)?;
                println!("Installed systemd user unit: {}", unit_path.display());

                if enable {
                    let reload = std::process::Command::new("systemctl")
                        .args(["--user", "daemon-reload"])
                        .status()?;
                    if !reload.success() {
                        bail!("systemctl --user daemon-reload failed");
                    }
                    let start = std::process::Command::new("systemctl")
                        .args(["--user", "enable", "--now", "oxdrive.service"])
                        .status()?;
                    if !start.success() {
                        bail!("systemctl --user enable --now oxdrive.service failed");
                    }
                    println!("Enabled and started oxdrive.service.");
                } else {
                    println!("Enable and start it with:");
                    println!("  systemctl --user daemon-reload");
                    println!("  systemctl --user enable --now oxdrive.service");
                }
            }
            DaemonCommand::Uninstall => {
                let _ = std::process::Command::new("systemctl")
                    .args(["--user", "disable", "--now", "oxdrive.service"])
                    .status();
                if unit_path.exists() {
                    std::fs::remove_file(&unit_path)?;
                    println!("Removed {}", unit_path.display());
                } else {
                    println!("Unit not installed: {}", unit_path.display());
                }
                let _ = std::process::Command::new("systemctl")
                    .args(["--user", "daemon-reload"])
                    .status();
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn render_systemd_user_unit(daemon_bin: &std::path::Path, mount_path: &std::path::Path) -> String {
    let bin = daemon_bin.display();
    let mnt = mount_path.display();
    format!(
        r#"[Unit]
Description=oxdrive hybrid Google Drive daemon
After=network-online.target graphical-session.target
Wants=network-online.target

[Service]
Type=simple
ExecStartPre=-/usr/bin/fusermount3 -u -z "{mnt}"
ExecStart="{bin}" --mount "{mnt}"
ExecStopPost=-/usr/bin/fusermount3 -u -z "{mnt}"
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
"#
    )
}

fn handle_open(paths: &AppPaths, path: &str, print_url: bool) -> Result<()> {
    let db = ReplicaDb::open(&paths.db_file())?;
    let Some(item) = db.resolve_path(path)? else {
        bail!("path not found in local replica: {path}");
    };
    let url = item.web_view_link.clone().unwrap_or_else(|| {
        let id = item.remote_file_id.as_deref().unwrap_or_default();
        format!("https://drive.google.com/open?id={id}")
    });
    if print_url {
        println!("{url}");
    } else {
        println!("Opening {url}");
        open_browser(&url)?;
    }
    Ok(())
}

async fn handle_auth(command: AuthCommand, paths: &AppPaths) -> Result<()> {
    let config_path = paths.config_file();
    let store = HybridTokenStore::new(paths.data_dir.clone());

    match command {
        AuthCommand::Configure {
            client_id,
            client_secret,
        } => {
            let mut cfg = Config::load_or_default(&config_path)?;
            cfg.oauth = Some(OAuthClientConfig {
                client_id,
                client_secret,
                ..OAuthClientConfig::default()
            });
            cfg.save(&config_path)?;
            println!(
                "Saved OAuth client configuration to {}",
                config_path.display()
            );
        }
        AuthCommand::Login {
            account,
            no_browser,
        } => {
            let cfg = Config::load_or_default(&config_path)?;
            let oauth_cfg = cfg.resolve_oauth()?;
            let oauth = OAuthClient::new(oauth_cfg);
            let is_ssh = std::env::var_os("SSH_CLIENT").is_some()
                || std::env::var_os("SSH_CONNECTION").is_some()
                || std::env::var_os("SSH_TTY").is_some();

            // Allow pasting the redirected `127.0.0.1:.../callback?...` URL over stdin for SSH
            // or remote-browser logins while simultaneously listening on loopback!
            let (manual_tx, manual_rx) = tokio::sync::mpsc::channel::<String>(4);
            std::thread::spawn(move || {
                let stdin = std::io::stdin();
                let mut line = String::new();
                while let Ok(n) = stdin.read_line(&mut line) {
                    if n == 0 {
                        break;
                    }
                    if manual_tx.blocking_send(std::mem::take(&mut line)).is_err() {
                        break;
                    }
                }
            });

            let tokens = oauth
                .login_loopback_or_manual(
                    |url| {
                        println!("Open this URL to authorize oxdrive:\n\n  {url}\n");
                        println!(
                            "Note: during Early Alpha, Google may show an unverified-app notice — click Advanced -> Go to OXDrive."
                        );
                        if no_browser || is_ssh {
                            println!(
                                "After approving in your browser, paste the redirected 127.0.0.1:.../callback?... URL here and press Enter:"
                            );
                        } else {
                            println!(
                                "Waiting for browser callback on localhost (or paste the redirected 127.0.0.1:.../callback?... URL here):"
                            );
                            let _ = open_browser(url.as_str());
                        }
                    },
                    Some(manual_rx),
                )
                .await?;
            store.save(&account, &tokens)?;
            println!(
                "Authenticated account '{account}'. Token expires at {}.",
                tokens.expires_at
            );
        }
        AuthCommand::Status { account } => {
            let cfg = Config::load_or_default(&config_path)?;
            let configured = cfg.resolve_oauth().is_ok();
            println!("oauth_configured: {configured}");
            match store.load(&account)? {
                Some(tokens) => {
                    println!("account:          {account}");
                    println!("logged_in:        true");
                    println!("has_refresh:      {}", tokens.refresh_token.is_some());
                    println!("expires_at:       {}", tokens.expires_at);
                    println!("needs_refresh:    {}", tokens.needs_refresh());
                }
                None => {
                    println!("account:          {account}");
                    println!("logged_in:        false");
                }
            }
        }
        AuthCommand::Logout { account } => {
            store.delete(&account)?;
            println!("Cleared stored credentials for account '{account}'.");
        }
    }
    Ok(())
}

async fn authenticated_drive_client(paths: &AppPaths, account: &str) -> Result<DriveClient> {
    let cfg = Config::load_or_default(&paths.config_file())?;
    let oauth_cfg = cfg.resolve_oauth()?;
    let oauth = OAuthClient::new(oauth_cfg);
    let store = HybridTokenStore::new(paths.data_dir.clone());
    let token = oauth.valid_token(&store, account).await?;
    Ok(DriveClient::new(token.access_token))
}

async fn handle_probe(command: ProbeCommand, paths: &AppPaths) -> Result<()> {
    paths.ensure_dirs()?;
    match command {
        ProbeCommand::Smoke { account, json } => {
            let client = authenticated_drive_client(paths, &account).await?;
            let mut db = ReplicaDb::open(&paths.db_file())?;
            let report = run_smoke_probe(&client, &mut db, &account).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("account:            {}", report.account_email);
                println!("start_page_token:   {}", report.user_start_page_token);
                println!("shared_drives:      {}", report.shared_drives_discovered);
                println!("my_drive_sample:    {}", report.my_drive_sample_count);
                println!("shared_with_me:     {}", report.shared_with_me_sample_count);
                println!(
                    "replica_db:         schema v{}, {} account(s)",
                    report.db_schema_version, report.db_accounts
                );
            }
        }
        ProbeCommand::Concurrency { account, json } => {
            let client = authenticated_drive_client(paths, &account).await?;
            let report = run_concurrency_probe(&client).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "pregenerated_id:    {} (honored={})",
                    report.pregenerated_id, report.pregenerated_id_honored
                );
                println!(
                    "initial_etag:       {:?} (v={:?}, rev={:?})",
                    report.initial_etag, report.initial_version, report.initial_head_revision
                );
                println!(
                    "concurrent_etag:    {:?} (v={:?}, rev={:?})",
                    report.concurrent_etag,
                    report.concurrent_version,
                    report.concurrent_head_revision
                );
                println!("stale_commit_412:   {}", report.stale_commit_rejected_412);
                println!(
                    "interleaved_rev:    {} (total_revs={})",
                    report.interleaved_revision_detected, report.revision_count_after_race
                );
                println!("server_enforced_cas:{}", report.server_enforced_cas);
                println!("cleaned_up:         {}", report.cleaned_up);
                println!("recommendation:     {}", report.recommendation);
            }
        }
    }
    Ok(())
}

fn handle_db(command: DbCommand, paths: &AppPaths) -> Result<()> {
    paths.ensure_dirs()?;
    match command {
        DbCommand::Stats => {
            let db = ReplicaDb::open(&paths.db_file())?;
            let stats = db.stats()?;
            println!("db_path:        {}", paths.db_file().display());
            println!("schema_version: {}", stats.schema_version);
            println!("accounts:       {}", stats.accounts);
            println!("items:          {}", stats.items);
            println!("dirents:        {}", stats.dirents);
            println!("blobs:          {}", stats.blobs);
            println!("cached_bytes:   {}", stats.cached_bytes);
            println!("pinned_bytes:   {}", stats.pinned_bytes);
            println!("pin_rules:      {}", stats.pin_rules);
            println!("dirty_files:    {}", stats.dirty_files);
            println!("pending_ops:    {}", stats.pending_operations);
            println!("conflicts:      {}", stats.unresolved_conflicts);
            println!("scopes:         {}", stats.scopes);
            println!(
                "shortcuts:      {} (broken={})",
                stats.shortcuts, stats.broken_shortcuts
            );
            println!("change_seq:     {}", stats.latest_change_seq);
        }
    }
    Ok(())
}

fn open_browser(url: &str) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(url);
        c
    };
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = std::process::Command::new("open");
        c.arg(url);
        c
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let mut cmd = {
        let _ = url;
        return Ok(());
    };
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn systemd_unit_cleans_stale_fuse_mount_on_start_and_stop() {
        let unit = render_systemd_user_unit(
            Path::new("/usr/local/bin/oxdrive-daemon"),
            Path::new("/home/oscar/GoogleDrive"),
        );
        assert!(
            unit.contains("ExecStartPre=-/usr/bin/fusermount3 -u -z \"/home/oscar/GoogleDrive\"")
        );
        assert!(unit.contains(
            "ExecStart=\"/usr/local/bin/oxdrive-daemon\" --mount \"/home/oscar/GoogleDrive\""
        ));
        assert!(
            unit.contains("ExecStopPost=-/usr/bin/fusermount3 -u -z \"/home/oscar/GoogleDrive\"")
        );
        assert!(unit.contains("Restart=on-failure"));
    }
}
