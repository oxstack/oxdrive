use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use clap::Parser;
use oxdrive_core::auth::{DEFAULT_ACCOUNT_KEY, HybridTokenStore, OAuthClient};
use oxdrive_core::cache::HydrationCache;
use oxdrive_core::coalesce::DEFAULT_SETTLE_SECS;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::{
    AboutResponse, ChangeListResponse, CreateFileMetadata, DriveApi, DriveClient,
    DriveListResponse, FileListResponse, FileWithEtag, GeneratedIdsResponse, ListFilesParams,
    ResumableStatus, RevisionListResponse, UpdateFileMetadata, UploadOutcome, UploadPayload,
};
use oxdrive_core::hydrator::HydrationWorker;
use oxdrive_core::model::{ItemKind, LocalChangeEvent, LocalItemId, PinPolicy};
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::uploader::UploadWorker;
use oxdrive_core::{AppPaths, Config};
use oxdrive_ipc::{
    ClientFrame, ConflictInfo, DaemonStatus, DurableEvent, DurableEventKind, EntryKind,
    EphemeralEvent, FolderEntry, IPC_PROTOCOL_VERSION, IpcRequest, IpcResponse, PinRuleInfo,
    PolicyState, ServerFrame, StorageStats, SyncState, TransferDirection, decode_ndjson,
    encode_ndjson,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{RwLock, broadcast};
use tracing::{error, info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "oxdrive-daemon",
    version,
    about = "Background daemon for oxdrive"
)]
struct Args {
    /// Print resolved paths and VFS backend then exit.
    #[arg(long)]
    check: bool,
    /// Account name in the token store.
    #[arg(long, default_value = DEFAULT_ACCOUNT_KEY)]
    account: String,
    /// Override mount path from config.toml.
    #[arg(long)]
    mount: Option<PathBuf>,
    /// Mount Google Drive in read-only mode instead of the Phase 3 writable FUSE3 adapter.
    #[arg(long)]
    readonly: bool,
}

/// Auto-refreshing `DriveApi` wrapper so the daemon stays authenticated across token expiry.
struct RefreshingDrive {
    oauth: OAuthClient,
    store: HybridTokenStore,
    account: String,
}

impl RefreshingDrive {
    async fn client(&self) -> oxdrive_core::Result<DriveClient> {
        let token = self.oauth.valid_token(&self.store, &self.account).await?;
        Ok(DriveClient::new(token.access_token))
    }
}

#[async_trait]
impl DriveApi for RefreshingDrive {
    async fn about(&self) -> oxdrive_core::Result<AboutResponse> {
        self.client().await?.about().await
    }
    async fn list_files(&self, params: &ListFilesParams) -> oxdrive_core::Result<FileListResponse> {
        self.client().await?.list_files(params).await
    }
    async fn get_file(&self, file_id: &str) -> oxdrive_core::Result<FileWithEtag> {
        self.client().await?.get_file(file_id).await
    }
    async fn download_file(&self, file_id: &str) -> oxdrive_core::Result<Bytes> {
        self.client().await?.download_file(file_id).await
    }
    async fn download_range(
        &self,
        file_id: &str,
        start: u64,
        end_inclusive: u64,
    ) -> oxdrive_core::Result<Bytes> {
        self.client()
            .await?
            .download_range(file_id, start, end_inclusive)
            .await
    }
    async fn download_stream(
        &self,
        file_id: &str,
    ) -> oxdrive_core::Result<tokio::sync::mpsc::Receiver<oxdrive_core::Result<Bytes>>> {
        self.client().await?.download_stream(file_id).await
    }
    async fn list_revisions(&self, file_id: &str) -> oxdrive_core::Result<RevisionListResponse> {
        self.client().await?.list_revisions(file_id).await
    }
    async fn download_revision_stream(
        &self,
        file_id: &str,
        revision_id: &str,
    ) -> oxdrive_core::Result<tokio::sync::mpsc::Receiver<oxdrive_core::Result<Bytes>>> {
        self.client()
            .await?
            .download_revision_stream(file_id, revision_id)
            .await
    }
    async fn generate_ids(&self, count: u32) -> oxdrive_core::Result<GeneratedIdsResponse> {
        self.client().await?.generate_ids(count).await
    }
    async fn list_shared_drives(
        &self,
        page_token: Option<&str>,
    ) -> oxdrive_core::Result<DriveListResponse> {
        self.client().await?.list_shared_drives(page_token).await
    }
    async fn get_start_page_token(&self, drive_id: Option<&str>) -> oxdrive_core::Result<String> {
        self.client().await?.get_start_page_token(drive_id).await
    }
    async fn list_changes(
        &self,
        page_token: &str,
        drive_id: Option<&str>,
    ) -> oxdrive_core::Result<ChangeListResponse> {
        self.client()
            .await?
            .list_changes(page_token, drive_id)
            .await
    }
    async fn create_folder(
        &self,
        metadata: &CreateFileMetadata,
    ) -> oxdrive_core::Result<FileWithEtag> {
        self.client().await?.create_folder(metadata).await
    }
    async fn update_metadata(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        add_parents: Option<&str>,
        remove_parents: Option<&str>,
    ) -> oxdrive_core::Result<FileWithEtag> {
        self.client()
            .await?
            .update_metadata(file_id, metadata, add_parents, remove_parents)
            .await
    }
    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: UploadPayload,
    ) -> oxdrive_core::Result<FileWithEtag> {
        self.client()
            .await?
            .create_file_resumable(metadata, content_type, payload)
            .await
    }
    async fn initiate_update_resumable(
        &self,
        file_id: &str,
        metadata: &UpdateFileMetadata,
        content_type: &str,
        content_len: u64,
        if_match: Option<&str>,
    ) -> oxdrive_core::Result<oxdrive_core::Result<String>> {
        self.client()
            .await?
            .initiate_update_resumable(file_id, metadata, content_type, content_len, if_match)
            .await
    }
    async fn commit_resumable_upload(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        if_match: Option<&str>,
    ) -> oxdrive_core::Result<UploadOutcome> {
        self.client()
            .await?
            .commit_resumable_upload(session_uri, content_type, payload, if_match)
            .await
    }
    async fn query_resumable_upload_status(
        &self,
        session_uri: &str,
        total_len: u64,
    ) -> oxdrive_core::Result<ResumableStatus> {
        self.client()
            .await?
            .query_resumable_upload_status(session_uri, total_len)
            .await
    }
    async fn commit_resumable_upload_from_offset(
        &self,
        session_uri: &str,
        content_type: &str,
        payload: UploadPayload,
        offset: u64,
        total_len: u64,
        if_match: Option<&str>,
    ) -> oxdrive_core::Result<UploadOutcome> {
        self.client()
            .await?
            .commit_resumable_upload_from_offset(
                session_uri,
                content_type,
                payload,
                offset,
                total_len,
                if_match,
            )
            .await
    }
    async fn trash_file(&self, file_id: &str) -> oxdrive_core::Result<FileWithEtag> {
        self.client().await?.trash_file(file_id).await
    }
    async fn delete_file_permanent(&self, file_id: &str) -> oxdrive_core::Result<()> {
        self.client().await?.delete_file_permanent(file_id).await
    }
}

struct DaemonContext {
    account: String,
    mount_path: PathBuf,
    cache_limit_bytes: u64,
    db: Arc<Mutex<ReplicaDb>>,
    read_db: Arc<Mutex<ReplicaDb>>,
    cache: Arc<HydrationCache>,
    hydrator: Arc<HydrationWorker>,
    uploader: Arc<UploadWorker>,
    sync: Arc<SyncEngine>,
    state: RwLock<SyncState>,
    mounted: RwLock<bool>,
    paused: Arc<AtomicBool>,
    durable_tx: broadcast::Sender<DurableEvent>,
}

impl DaemonContext {
    async fn status(&self) -> DaemonStatus {
        let (account_email, pending_uploads, conflicts, latest_event_seq) = {
            let db = self.read_db.lock().unwrap();
            let email = db
                .get_account(&self.account)
                .ok()
                .flatten()
                .map(|a| a.email);
            let stats = db.stats().ok();
            let pending = stats
                .as_ref()
                .map(|s| (s.dirty_files + s.pending_operations).max(0) as u64)
                .unwrap_or(0);
            let conf = stats
                .as_ref()
                .map(|s| s.unresolved_conflicts.max(0) as u64)
                .unwrap_or(0);
            let seq = stats.map(|s| s.latest_change_seq).unwrap_or(0);
            (email, pending, conf, seq)
        };
        DaemonStatus {
            protocol_version: IPC_PROTOCOL_VERSION,
            account_email,
            mount_path: self.mount_path.display().to_string(),
            mounted: *self.mounted.read().await,
            sync_state: *self.state.read().await,
            pending_uploads,
            active_downloads: self.cache.active_downloads(),
            conflicts,
            latest_event_seq,
        }
    }

    fn emit_durable(&self, event: DurableEvent) {
        let _ = self.durable_tx.send(event);
    }
}

fn to_ipc_policy(policy: PinPolicy) -> PolicyState {
    match policy {
        PinPolicy::Pinned => PolicyState::Pinned,
        PinPolicy::OnlineOnly => PolicyState::OnlineOnly,
        PinPolicy::Excluded => PolicyState::Excluded,
    }
}

fn change_row_to_durable_event(db: &ReplicaDb, ev: &LocalChangeEvent) -> DurableEvent {
    let kind = if ev.change_kind == "policy_changed" {
        let pol = match ev.payload.get("policy").and_then(|v| v.as_str()) {
            Some("pinned") => PolicyState::Pinned,
            Some("excluded") => PolicyState::Excluded,
            _ => PolicyState::OnlineOnly,
        };
        DurableEventKind::PolicyChanged {
            item_id: ev.local_id.as_i64(),
            path: ev
                .payload
                .get("path")
                .and_then(|v| v.as_str())
                .map(String::from)
                .or_else(|| db.item_virtual_path(ev.local_id).ok()),
            policy: pol,
        }
    } else if ev.change_kind == "sync_state_changed" {
        let st = match ev.payload.get("state").and_then(|v| v.as_str()) {
            Some("paused") => SyncState::Paused,
            Some("syncing") => SyncState::Syncing,
            Some("offline") => SyncState::Offline,
            Some("error") => SyncState::Error,
            _ => SyncState::Idle,
        };
        DurableEventKind::SyncStateChanged { state: st }
    } else if ev.change_kind == "conflict_detected" {
        DurableEventKind::ConflictDetected {
            item_id: ev.local_id.as_i64(),
            path: ev
                .payload
                .get("path")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            reason: ev
                .payload
                .get("reason")
                .and_then(|v| v.as_str())
                .unwrap_or("conflict detected")
                .to_string(),
        }
    } else {
        let item_name = db
            .get_item(ev.local_id)
            .ok()
            .flatten()
            .map(|it| it.raw_name);
        let item_path = db.item_virtual_path(ev.local_id).ok();
        DurableEventKind::ReplicaUpdated {
            item_id: ev.local_id.as_i64(),
            name: item_name,
            path: item_path,
            change_kind: ev.change_kind.clone(),
        }
    };
    DurableEvent {
        seq: ev.seq,
        timestamp: ev.created_at,
        kind,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                "oxdrive_daemon=info,oxdrive_core=info,oxdrive_vfs=info".into()
            }),
        )
        .init();

    let args = Args::parse();
    let paths = AppPaths::discover()?;
    paths.ensure_dirs()?;
    let cfg = Config::load_or_default(&paths.config_file())?;
    let mount_path = args.mount.unwrap_or_else(|| cfg.mount_path.clone());

    info!(
        backend = oxdrive_vfs::backend_name(),
        db = %paths.db_file().display(),
        mount = %mount_path.display(),
        socket = %paths.ipc_socket().display(),
        "oxdrive-daemon initialized"
    );

    if args.check {
        return Ok(());
    }

    let oauth_cfg = cfg.resolve_oauth()?;
    let drive: Arc<dyn DriveApi> = Arc::new(RefreshingDrive {
        oauth: OAuthClient::new(oauth_cfg),
        store: HybridTokenStore::new(paths.data_dir.clone()),
        account: args.account.clone(),
    });

    let db = Arc::new(Mutex::new(ReplicaDb::open(&paths.db_file())?));
    // Dedicated read-only WAL connections for FUSE3 and IPC read queries (e.g. `ListChildren`)
    // so browsing large folders in the UI or Nautilus never stalls sync or FUSE writes.
    let vfs_read_db = Arc::new(Mutex::new(ReplicaDb::open_readonly(&paths.db_file())?));
    let ipc_read_db = Arc::new(Mutex::new(ReplicaDb::open_readonly(&paths.db_file())?));
    let initial_paused = db
        .lock()
        .unwrap()
        .get_daemon_state("paused")
        .ok()
        .flatten()
        .is_some_and(|v| v == "true");
    let paused = Arc::new(AtomicBool::new(initial_paused));

    let cache = Arc::new(HydrationCache::with_limits(
        Arc::clone(&drive),
        Arc::clone(&db),
        paths.blobs_dir(),
        paths.staging_dir(),
        cfg.cache_limit_bytes,
        cfg.min_free_disk_bytes,
        cfg.bandwidth_limit_bytes_per_sec,
    )?);
    let hydrator = Arc::new(
        HydrationWorker::new(
            Arc::clone(&db),
            Arc::clone(&cache),
            cfg.max_concurrent_downloads,
        )
        .with_paused(Arc::clone(&paused)),
    );
    let uploader = Arc::new(
        UploadWorker::new(
            Arc::clone(&drive),
            Arc::clone(&db),
            paths.blobs_dir(),
            paths.staging_dir(),
            DEFAULT_SETTLE_SECS,
        )?
        .with_paused(Arc::clone(&paused)),
    );
    let sync = Arc::new(SyncEngine::new(
        Arc::clone(&drive),
        Arc::clone(&db),
        args.account.clone(),
    ));
    let (durable_tx, _) = broadcast::channel(256);

    let ctx = Arc::new(DaemonContext {
        account: args.account.clone(),
        mount_path: mount_path.clone(),
        cache_limit_bytes: cfg.cache_limit_bytes,
        db: Arc::clone(&db),
        read_db: Arc::clone(&ipc_read_db),
        cache: Arc::clone(&cache),
        hydrator: Arc::clone(&hydrator),
        uploader: Arc::clone(&uploader),
        sync: Arc::clone(&sync),
        state: RwLock::new(if initial_paused {
            SyncState::Paused
        } else {
            SyncState::Syncing
        }),
        mounted: RwLock::new(false),
        paused: Arc::clone(&paused),
        durable_tx,
    });

    // Mount FUSE3 and start IPC server BEFORE initial sync so `oxdrive status` is live
    // immediately even during a long first crawl!
    #[cfg(target_os = "linux")]
    enum ActiveMount {
        ReadOnly(oxdrive_vfs::readonly::MountedReadOnlyFs),
        Writable(oxdrive_vfs::writable::MountedWritableFs),
    }

    #[cfg(target_os = "linux")]
    let mounted_fs = {
        let active = if args.readonly {
            ActiveMount::ReadOnly(oxdrive_vfs::readonly::spawn_readonly_mount(
                &mount_path,
                Arc::clone(&vfs_read_db),
                Arc::clone(&cache),
                tokio::runtime::Handle::current(),
                oxdrive_vfs::readonly::HydrationPolicy::default(),
            )?)
        } else {
            ActiveMount::Writable(oxdrive_vfs::writable::spawn_writable_mount(
                &mount_path,
                args.account.clone(),
                Arc::clone(&vfs_read_db),
                Arc::clone(&db),
                Arc::clone(&cache),
                Arc::clone(&uploader),
                paths.blobs_dir(),
                paths.working_dir(),
                DEFAULT_SETTLE_SECS,
                tokio::runtime::Handle::current(),
                oxdrive_vfs::readonly::HydrationPolicy::default(),
            )?)
        };
        *ctx.mounted.write().await = true;
        Some(active)
    };

    #[cfg(not(target_os = "linux"))]
    let mounted_fs: Option<()> = {
        let _ = &vfs_read_db;
        warn!("FUSE3 mount is only active on Linux in Phase 1");
        None
    };

    // Bind user-private NDJSON Unix socket IPC server.
    let sock_path = paths.ipc_socket();
    if sock_path.exists() {
        let _ = std::fs::remove_file(&sock_path);
    }
    let listener = UnixListener::bind(&sock_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600));
    }
    info!(socket = %sock_path.display(), "IPC server listening");

    let ipc_ctx = Arc::clone(&ctx);
    let ipc_task = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let conn_ctx = Arc::clone(&ipc_ctx);
                    tokio::spawn(async move {
                        if let Err(e) = handle_ipc_connection(stream, conn_ctx).await {
                            warn!(error = %e, "ipc client session ended with error");
                        }
                    });
                }
                Err(e) => {
                    error!(error = %e, "ipc accept failed");
                    break;
                }
            }
        }
    });

    // Spawn bounded background hydration worker and streaming upload worker.
    let hydrator_task = Arc::clone(&hydrator).spawn_loop();
    let uploader_task = Arc::clone(&uploader).spawn_loop();

    // Background initial sync + incremental Changes poller.
    let poll_ctx = Arc::clone(&ctx);
    let poll_interval = Duration::from_secs(cfg.poll_interval_secs.max(5));
    #[cfg(target_os = "linux")]
    let poll_notifier = mounted_fs.as_ref().map(|m| match m {
        ActiveMount::ReadOnly(ro) => ro.notifier(),
        ActiveMount::Writable(rw) => rw.notifier(),
    });

    let poll_task = tokio::spawn(async move {
        // Run initial bootstrap or cursor resume immediately unless persisted paused.
        if !poll_ctx.paused.load(Ordering::Acquire) {
            match poll_ctx.sync.sync_once().await {
                Ok(outcome) => {
                    info!(
                        crawled = outcome.crawled_items,
                        changes = outcome.applied_changes,
                        "initial sync finished"
                    );
                    #[cfg(target_os = "linux")]
                    if let Some(ref notifier) = poll_notifier {
                        for id in &outcome.invalidated_items {
                            let _ = notifier.inval_inode(id.as_u64(), 0, 0);
                        }
                    }
                    poll_ctx.hydrator.notify();
                    if !poll_ctx.paused.load(Ordering::Acquire) {
                        *poll_ctx.state.write().await = SyncState::Idle;
                    }
                }
                Err(e) => {
                    warn!(error = %e, "initial sync failed; continuing with existing local replica");
                    if !poll_ctx.paused.load(Ordering::Acquire) {
                        *poll_ctx.state.write().await = SyncState::Offline;
                    }
                }
            }
        }

        let mut ticker = tokio::time::interval(poll_interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            if poll_ctx.paused.load(Ordering::Acquire) {
                *poll_ctx.state.write().await = SyncState::Paused;
                continue;
            }
            let seq_before = poll_ctx
                .db
                .lock()
                .unwrap()
                .stats()
                .map(|s| s.latest_change_seq)
                .unwrap_or(0);
            *poll_ctx.state.write().await = SyncState::Syncing;
            match poll_ctx.sync.sync_once().await {
                Ok(outcome) => {
                    #[cfg(target_os = "linux")]
                    if let Some(ref notifier) = poll_notifier {
                        for id in &outcome.invalidated_items {
                            let _ = notifier.inval_inode(id.as_u64(), 0, 0);
                        }
                    }
                    if outcome.applied_changes > 0 {
                        let events: Vec<DurableEvent> = {
                            let db = poll_ctx.read_db.lock().unwrap();
                            db.enumerate_local_changes(seq_before, 200)
                                .unwrap_or_default()
                                .iter()
                                .map(|ev| change_row_to_durable_event(&db, ev))
                                .collect()
                        };
                        for ev in events {
                            poll_ctx.emit_durable(ev);
                        }
                        // Newly discovered files inside pinned folders get hydrated automatically!
                        poll_ctx.hydrator.notify();
                    }
                    *poll_ctx.state.write().await = SyncState::Idle;
                }
                Err(e) => {
                    warn!(error = %e, "background changes poll failed");
                    *poll_ctx.state.write().await = SyncState::Offline;
                }
            }
        }
    });

    tokio::signal::ctrl_c().await?;
    info!("shutting down oxdrive-daemon");
    ipc_task.abort();
    poll_task.abort();
    hydrator_task.abort();
    uploader_task.abort();
    let _ = std::fs::remove_file(&sock_path);

    #[cfg(target_os = "linux")]
    if let Some(m) = mounted_fs {
        match m {
            ActiveMount::ReadOnly(ro) => ro.unmount(),
            ActiveMount::Writable(rw) => rw.unmount(),
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = mounted_fs;

    Ok(())
}

async fn handle_ipc_connection(stream: UnixStream, ctx: Arc<DaemonContext>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    // First frame MUST be Hello { protocol_version }.
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(());
    }
    match decode_ndjson::<ClientFrame>(&line)? {
        ClientFrame::Hello { protocol_version } => {
            if protocol_version != IPC_PROTOCOL_VERSION {
                let err = encode_ndjson(&ServerFrame::Response(IpcResponse::Error {
                    code: "incompatible_version".into(),
                    message: format!(
                        "client v{protocol_version} incompatible with daemon v{IPC_PROTOCOL_VERSION}"
                    ),
                }))?;
                write_half.write_all(err.as_bytes()).await?;
                return Ok(());
            }
            let welcome = encode_ndjson(&ServerFrame::Welcome {
                protocol_version: IPC_PROTOCOL_VERSION,
            })?;
            write_half.write_all(welcome.as_bytes()).await?;
            write_half.flush().await?;
        }
        _ => {
            let err = encode_ndjson(&ServerFrame::Response(IpcResponse::Error {
                code: "handshake_required".into(),
                message: "first frame must be hello".into(),
            }))?;
            write_half.write_all(err.as_bytes()).await?;
            return Ok(());
        }
    }

    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        match decode_ndjson::<ClientFrame>(&line)? {
            ClientFrame::Request(IpcRequest::SubscribeEvents { after_seq }) => {
                stream_events_to_client(&ctx, after_seq, &mut write_half).await?;
                break;
            }
            ClientFrame::Request(req) => {
                let resp = dispatch_request(&ctx, req).await;
                let out = encode_ndjson(&ServerFrame::Response(resp))?;
                write_half.write_all(out.as_bytes()).await?;
                write_half.flush().await?;
            }
            ClientFrame::Hello { .. } => {
                let out = encode_ndjson(&ServerFrame::Response(IpcResponse::Error {
                    code: "duplicate_hello".into(),
                    message: "hello already completed".into(),
                }))?;
                write_half.write_all(out.as_bytes()).await?;
                write_half.flush().await?;
            }
        }
    }
    Ok(())
}

async fn dispatch_request(ctx: &Arc<DaemonContext>, req: IpcRequest) -> IpcResponse {
    match req {
        IpcRequest::Ping => IpcResponse::Pong {
            protocol_version: IPC_PROTOCOL_VERSION,
        },
        IpcRequest::Status => IpcResponse::Status(ctx.status().await),
        IpcRequest::Pin {
            path,
            recursive,
            wait,
        } => {
            let resolved = {
                let mut db = ctx.db.lock().unwrap();
                match db.resolve_path(&path) {
                    Ok(Some(item)) => {
                        match db.set_pin_rule(item.local_id, PinPolicy::Pinned, recursive, false) {
                            Ok(seq) => Ok((item.local_id, seq)),
                            Err(e) => Err(e.to_string()),
                        }
                    }
                    Ok(None) => Err(format!("path not found: {path}")),
                    Err(e) => Err(e.to_string()),
                }
            };
            match resolved {
                Ok((local_id, seq)) => {
                    ctx.emit_durable(DurableEvent {
                        seq,
                        timestamp: Utc::now(),
                        kind: DurableEventKind::PolicyChanged {
                            item_id: local_id.as_i64(),
                            path: Some(path),
                            policy: PolicyState::Pinned,
                        },
                    });
                    ctx.hydrator.notify();
                    if wait && let Err(e) = ctx.hydrator.drain_once().await {
                        return IpcResponse::Error {
                            code: "hydration_failed".into(),
                            message: e.to_string(),
                        };
                    }
                    IpcResponse::Ack
                }
                Err(message) => IpcResponse::Error {
                    code: "pin_failed".into(),
                    message,
                },
            }
        }
        IpcRequest::Unpin { path, reclaim } => {
            let resolved = {
                let mut db = ctx.db.lock().unwrap();
                match db.resolve_path(&path) {
                    Ok(Some(item)) => match db.clear_pin_rule(item.local_id) {
                        Ok((eff, seq)) => Ok((item.local_id, eff, seq)),
                        Err(e) => Err(e.to_string()),
                    },
                    Ok(None) => Err(format!("path not found: {path}")),
                    Err(e) => Err(e.to_string()),
                }
            };
            match resolved {
                Ok((local_id, eff, seq)) => {
                    ctx.emit_durable(DurableEvent {
                        seq,
                        timestamp: Utc::now(),
                        kind: DurableEventKind::PolicyChanged {
                            item_id: local_id.as_i64(),
                            path: Some(path),
                            policy: to_ipc_policy(eff),
                        },
                    });
                    if reclaim {
                        let _ = ctx.cache.evict_lru_if_needed();
                    }
                    IpcResponse::Ack
                }
                Err(message) => IpcResponse::Error {
                    code: "unpin_failed".into(),
                    message,
                },
            }
        }
        IpcRequest::ListPins => {
            let db = ctx.read_db.lock().unwrap();
            match db.list_pin_rules() {
                Ok(rules) => IpcResponse::Pins(
                    rules
                        .into_iter()
                        .map(|r| PinRuleInfo {
                            local_id: r.local_id.as_i64(),
                            path: r.path,
                            policy: to_ipc_policy(r.policy),
                            recursive: r.recursive,
                            total_files: r.progress.total_files,
                            hydrated_files: r.progress.hydrated_files,
                            total_bytes: r.progress.total_bytes,
                            hydrated_bytes: r.progress.hydrated_bytes,
                        })
                        .collect(),
                ),
                Err(e) => IpcResponse::Error {
                    code: "list_pins_failed".into(),
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::EvictCache => match ctx.cache.evict_lru_if_needed() {
            Ok(blobs_removed) => IpcResponse::Evicted { blobs_removed },
            Err(e) => IpcResponse::Error {
                code: "evict_failed".into(),
                message: e.to_string(),
            },
        },
        IpcRequest::SyncNow { wait } => {
            if wait {
                *ctx.state.write().await = SyncState::Syncing;
                // Flush all dirty files and queued local mutations immediately before polling Drive!
                if let Err(e) = ctx.uploader.drain_until_idle(20).await {
                    *ctx.state.write().await = SyncState::Error;
                    return IpcResponse::Error {
                        code: "upload_failed".into(),
                        message: e.to_string(),
                    };
                }
                match ctx.sync.sync_once().await {
                    Ok(_) => {
                        *ctx.state.write().await = SyncState::Idle;
                        ctx.hydrator.notify();
                        IpcResponse::Ack
                    }
                    Err(e) => {
                        *ctx.state.write().await = SyncState::Error;
                        IpcResponse::Error {
                            code: "sync_failed".into(),
                            message: e.to_string(),
                        }
                    }
                }
            } else {
                ctx.uploader.notify();
                let sync = Arc::clone(&ctx.sync);
                let hydrator = Arc::clone(&ctx.hydrator);
                tokio::spawn(async move {
                    if sync.sync_once().await.is_ok() {
                        hydrator.notify();
                    }
                });
                IpcResponse::Ack
            }
        }
        IpcRequest::ListConflicts { include_resolved } => {
            let db = ctx.read_db.lock().unwrap();
            match db.list_conflicts(include_resolved) {
                Ok(rows) => IpcResponse::Conflicts(
                    rows.into_iter()
                        .map(|c| {
                            let local_size = db
                                .get_item(c.local_id)
                                .ok()
                                .flatten()
                                .and_then(|it| it.size);
                            ConflictInfo {
                                conflict_id: c.conflict_id,
                                local_id: c.local_id.as_i64(),
                                path: c.path,
                                conflict_copy_remote_id: c.conflict_copy_remote_id,
                                reason: c.reason,
                                resolved: c.resolved,
                                created_at: c.created_at,
                                local_size,
                            }
                        })
                        .collect(),
                ),
                Err(e) => IpcResponse::Error {
                    code: "list_conflicts_failed".into(),
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::ResolveConflict {
            conflict_id,
            strategy: _,
        } => {
            // Safe non-destructive resolution (`KeepBoth`): only marks the conflict resolved
            // in SQLite and never trashes or deletes any remote file or conflict copy.
            let mut db = ctx.db.lock().unwrap();
            match db.resolve_conflict(&conflict_id) {
                Ok(true) => IpcResponse::Ack,
                Ok(false) => IpcResponse::Error {
                    code: "not_found".into(),
                    message: format!("conflict not found: {conflict_id}"),
                },
                Err(e) => IpcResponse::Error {
                    code: "resolve_conflict_failed".into(),
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::ListChildren { path } => {
            // Serve folder browsing purely from the read-only WAL connection in ONE batched SQL
            // query so browsing large folders never stalls FUSE or sync writes.
            let db = ctx.read_db.lock().unwrap();
            let parent = match db.resolve_path(&path) {
                Ok(Some(item)) => item,
                Ok(None) => {
                    return IpcResponse::Error {
                        code: "not_found".into(),
                        message: format!("path not found: {path}"),
                    };
                }
                Err(e) => {
                    return IpcResponse::Error {
                        code: "list_children_failed".into(),
                        message: e.to_string(),
                    };
                }
            };
            let rows = match db.list_folder_children_summary(parent.local_id) {
                Ok(r) => r,
                Err(e) => {
                    return IpcResponse::Error {
                        code: "list_children_failed".into(),
                        message: e.to_string(),
                    };
                }
            };
            let normalized_parent = if path.is_empty() || path == "/" {
                String::new()
            } else {
                path.trim_end_matches('/').to_string()
            };
            let mut entries: Vec<FolderEntry> = rows
                .into_iter()
                .map(|r| {
                    let kind = match r.kind {
                        ItemKind::Folder => EntryKind::Folder,
                        ItemKind::File => EntryKind::File,
                        ItemKind::GoogleDoc => EntryKind::GoogleDoc,
                        ItemKind::Shortcut => EntryKind::Shortcut,
                    };
                    let child_path = format!("{normalized_parent}/{}", r.display_name);
                    FolderEntry {
                        local_id: r.local_id.as_i64(),
                        name: r.display_name,
                        path: child_path,
                        kind,
                        size: r.size,
                        hydrated: r.hydrated,
                        policy: to_ipc_policy(r.policy),
                        direct_pinned: r.direct_pinned,
                        has_conflict: r.has_conflict,
                        modified_time: r.modified_time,
                        can_edit: r.can_edit,
                    }
                })
                .collect();
            // Folders first, then files alphabetically (case-insensitive).
            entries.sort_by(|a, b| {
                let a_dir = matches!(a.kind, EntryKind::Folder);
                let b_dir = matches!(b.kind, EntryKind::Folder);
                b_dir
                    .cmp(&a_dir)
                    .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
            });
            IpcResponse::Children(entries)
        }
        IpcRequest::StorageStats => {
            let db = ctx.read_db.lock().unwrap();
            match db.stats() {
                Ok(s) => IpcResponse::Storage(StorageStats {
                    cache_bytes: s.cached_bytes,
                    cache_limit_bytes: ctx.cache_limit_bytes,
                    pinned_bytes: s.pinned_bytes,
                    total_items: s.items.max(0) as u64,
                    hydrated_files: s.blobs.max(0) as u64,
                    pending_uploads: (s.dirty_files + s.pending_operations).max(0) as u64,
                    unresolved_conflicts: s.unresolved_conflicts.max(0) as u64,
                    paused: ctx.paused.load(Ordering::Acquire),
                }),
                Err(e) => IpcResponse::Error {
                    code: "storage_stats_failed".into(),
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::SetPaused { paused } => {
            ctx.paused.store(paused, Ordering::Release);
            let next_state = if paused {
                SyncState::Paused
            } else {
                SyncState::Idle
            };
            *ctx.state.write().await = next_state;
            let state_str = if paused { "paused" } else { "idle" };
            let seq = {
                let mut db = ctx.db.lock().unwrap();
                if let Err(e) = db.set_daemon_state("paused", if paused { "true" } else { "false" })
                {
                    return IpcResponse::Error {
                        code: "pause_persist_failed".into(),
                        message: e.to_string(),
                    };
                }
                match db.record_local_change(
                    LocalItemId::ROOT,
                    "sync_state_changed",
                    serde_json::json!({ "state": state_str }),
                ) {
                    Ok(seq) => seq,
                    Err(e) => {
                        return IpcResponse::Error {
                            code: "pause_event_failed".into(),
                            message: e.to_string(),
                        };
                    }
                }
            };
            ctx.emit_durable(DurableEvent {
                seq,
                timestamp: Utc::now(),
                kind: DurableEventKind::SyncStateChanged { state: next_state },
            });
            if !paused {
                ctx.hydrator.notify();
                ctx.uploader.notify();
            }
            IpcResponse::Ack
        }
        IpcRequest::RecentActivity { limit } => {
            let db = ctx.read_db.lock().unwrap();
            let clamped = limit.clamp(1, 200);
            match db.latest_local_changes(clamped) {
                Ok(rows) => IpcResponse::Activity(
                    rows.iter()
                        .map(|ev| change_row_to_durable_event(&db, ev))
                        .collect(),
                ),
                Err(e) => IpcResponse::Error {
                    code: "recent_activity_failed".into(),
                    message: e.to_string(),
                },
            }
        }
        IpcRequest::SubscribeEvents { .. } => IpcResponse::Ack,
    }
}

async fn stream_events_to_client(
    ctx: &Arc<DaemonContext>,
    after_seq: Option<i64>,
    write_half: &mut tokio::net::unix::OwnedWriteHalf,
) -> Result<()> {
    // Subscribe BEFORE replaying SQLite so no live event is missed in the gap.
    let mut durable_rx = ctx.durable_tx.subscribe();
    let mut dl_progress_rx = ctx.cache.subscribe_progress();
    let mut ul_progress_rx = ctx.uploader.subscribe_progress();

    let mut last_seq = after_seq.unwrap_or(0);
    if after_seq.is_some() {
        let backlog: Vec<DurableEvent> = {
            let db = ctx.read_db.lock().unwrap();
            db.enumerate_local_changes(last_seq, 500)?
                .iter()
                .map(|ev| change_row_to_durable_event(&db, ev))
                .collect()
        };
        for ev in backlog {
            last_seq = last_seq.max(ev.seq);
            let frame = ServerFrame::DurableEvent(ev);
            let line = encode_ndjson(&frame)?;
            write_half.write_all(line.as_bytes()).await?;
        }
        write_half.flush().await?;
    }

    loop {
        tokio::select! {
            res = durable_rx.recv() => {
                match res {
                    Ok(ev) => {
                        if ev.seq <= last_seq {
                            continue;
                        }
                        last_seq = ev.seq;
                        let line = encode_ndjson(&ServerFrame::DurableEvent(ev))?;
                        if write_half.write_all(line.as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = write_half.flush().await;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Catch up durably from SQLite on lag.
                        let catchup: Vec<DurableEvent> = {
                            let db = ctx.read_db.lock().unwrap();
                            db.enumerate_local_changes(last_seq, 500)
                                .unwrap_or_default()
                                .iter()
                                .map(|ev| change_row_to_durable_event(&db, ev))
                                .collect()
                        };
                        for ev in catchup {
                            last_seq = last_seq.max(ev.seq);
                            let line = encode_ndjson(&ServerFrame::DurableEvent(ev))?;
                            if write_half.write_all(line.as_bytes()).await.is_err() {
                                return Ok(());
                            }
                        }
                        let _ = write_half.flush().await;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            res = dl_progress_rx.recv() => {
                match res {
                    Ok(prog) => {
                        let name = ctx
                            .read_db
                            .lock()
                            .unwrap()
                            .get_item(prog.item_id)
                            .ok()
                            .flatten()
                            .map(|it| it.raw_name);
                        let frame = ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                            item_id: prog.item_id.as_i64(),
                            name,
                            direction: TransferDirection::Download,
                            bytes: prog.bytes,
                            total: prog.total,
                        });
                        let line = encode_ndjson(&frame)?;
                        if write_half.write_all(line.as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = write_half.flush().await;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            res = ul_progress_rx.recv() => {
                match res {
                    Ok(prog) => {
                        let name = ctx
                            .read_db
                            .lock()
                            .unwrap()
                            .get_item(prog.item_id)
                            .ok()
                            .flatten()
                            .map(|it| it.raw_name);
                        let frame = ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                            item_id: prog.item_id.as_i64(),
                            name,
                            direction: TransferDirection::Upload,
                            bytes: prog.bytes,
                            total: prog.total,
                        });
                        let line = encode_ndjson(&frame)?;
                        if write_half.write_all(line.as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = write_half.flush().await;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
    Ok(())
}
