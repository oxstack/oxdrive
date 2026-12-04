use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use oxdrive_core::auth::{DEFAULT_ACCOUNT_KEY, HybridTokenStore, OAuthClient};
use oxdrive_core::cache::HydrationCache;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::{
    AboutResponse, ChangeListResponse, CreateFileMetadata, DriveApi, DriveClient,
    DriveListResponse, FileListResponse, FileWithEtag, GeneratedIdsResponse, ListFilesParams,
    RevisionListResponse, UpdateFileMetadata, UploadOutcome,
};
use oxdrive_core::sync::SyncEngine;
use oxdrive_core::{AppPaths, Config};
use oxdrive_ipc::{
    ClientFrame, DaemonStatus, IPC_PROTOCOL_VERSION, IpcRequest, IpcResponse, ServerFrame,
    SyncState, decode_ndjson, encode_ndjson,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::RwLock;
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
    async fn download_stream(
        &self,
        file_id: &str,
    ) -> oxdrive_core::Result<tokio::sync::mpsc::Receiver<oxdrive_core::Result<Bytes>>> {
        self.client().await?.download_stream(file_id).await
    }
    async fn list_revisions(&self, file_id: &str) -> oxdrive_core::Result<RevisionListResponse> {
        self.client().await?.list_revisions(file_id).await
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
    async fn create_file_resumable(
        &self,
        metadata: &CreateFileMetadata,
        content_type: &str,
        payload: Vec<u8>,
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
        content_len: usize,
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
        payload: Vec<u8>,
        if_match: Option<&str>,
    ) -> oxdrive_core::Result<UploadOutcome> {
        self.client()
            .await?
            .commit_resumable_upload(session_uri, content_type, payload, if_match)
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
    db: Arc<Mutex<ReplicaDb>>,
    sync: Arc<SyncEngine>,
    state: RwLock<SyncState>,
    mounted: RwLock<bool>,
}

impl DaemonContext {
    async fn status(&self) -> DaemonStatus {
        let (account_email, latest_event_seq) = {
            let db = self.db.lock().unwrap();
            let email = db
                .get_account(&self.account)
                .ok()
                .flatten()
                .map(|a| a.email);
            let seq = db.stats().map(|s| s.latest_change_seq).unwrap_or(0);
            (email, seq)
        };
        DaemonStatus {
            protocol_version: IPC_PROTOCOL_VERSION,
            account_email,
            mount_path: self.mount_path.display().to_string(),
            mounted: *self.mounted.read().await,
            sync_state: *self.state.read().await,
            pending_uploads: 0,
            active_downloads: 0,
            conflicts: 0,
            latest_event_seq,
        }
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
    let cache = Arc::new(HydrationCache::new(
        Arc::clone(&drive),
        Arc::clone(&db),
        paths.blobs_dir(),
        paths.staging_dir(),
        cfg.cache_limit_bytes,
    )?);
    let sync = Arc::new(SyncEngine::new(
        Arc::clone(&drive),
        Arc::clone(&db),
        args.account.clone(),
    ));

    let ctx = Arc::new(DaemonContext {
        account: args.account.clone(),
        mount_path: mount_path.clone(),
        db: Arc::clone(&db),
        sync: Arc::clone(&sync),
        state: RwLock::new(SyncState::Syncing),
        mounted: RwLock::new(false),
    });

    // Initial gap-free bootstrap or cursor resume before mounting.
    match sync.sync_once().await {
        Ok(outcome) => {
            info!(
                crawled = outcome.crawled_items,
                changes = outcome.applied_changes,
                "initial sync finished"
            );
            *ctx.state.write().await = SyncState::Idle;
        }
        Err(e) => {
            warn!(error = %e, "initial sync failed; continuing with existing local replica");
            *ctx.state.write().await = SyncState::Offline;
        }
    }

    #[cfg(target_os = "linux")]
    let mounted_fs = {
        let m = oxdrive_vfs::readonly::spawn_readonly_mount(
            &mount_path,
            Arc::clone(&db),
            Arc::clone(&cache),
            tokio::runtime::Handle::current(),
            oxdrive_vfs::readonly::HydrationPolicy::default(),
        )?;
        *ctx.mounted.write().await = true;
        Some(m)
    };

    #[cfg(not(target_os = "linux"))]
    let mounted_fs: Option<()> = {
        let _ = &cache;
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

    // Background incremental Changes poller.
    let poll_ctx = Arc::clone(&ctx);
    let poll_interval = Duration::from_secs(cfg.poll_interval_secs.max(5));
    #[cfg(target_os = "linux")]
    let poll_notifier = mounted_fs.as_ref().map(|m| m.notifier());

    let poll_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(poll_interval);
        ticker.tick().await; // skip immediate tick (we just synced)
        loop {
            ticker.tick().await;
            *poll_ctx.state.write().await = SyncState::Syncing;
            match poll_ctx.sync.sync_once().await {
                Ok(outcome) => {
                    #[cfg(target_os = "linux")]
                    if let Some(ref notifier) = poll_notifier {
                        for id in &outcome.invalidated_items {
                            let _ = notifier.inval_inode(id.as_u64(), 0, 0);
                        }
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

    // Wait for Ctrl-C / SIGTERM for clean shutdown.
    tokio::signal::ctrl_c().await?;
    info!("shutting down oxdrive-daemon");
    ipc_task.abort();
    poll_task.abort();
    let _ = std::fs::remove_file(&sock_path);

    #[cfg(target_os = "linux")]
    if let Some(m) = mounted_fs {
        m.unmount();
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
        let resp = match decode_ndjson::<ClientFrame>(&line)? {
            ClientFrame::Request(IpcRequest::Ping) => IpcResponse::Pong {
                protocol_version: IPC_PROTOCOL_VERSION,
            },
            ClientFrame::Request(IpcRequest::Status) => IpcResponse::Status(ctx.status().await),
            ClientFrame::Request(IpcRequest::SyncNow { wait }) => {
                if wait {
                    *ctx.state.write().await = SyncState::Syncing;
                    match ctx.sync.sync_once().await {
                        Ok(_) => {
                            *ctx.state.write().await = SyncState::Idle;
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
                    let sync = Arc::clone(&ctx.sync);
                    tokio::spawn(async move {
                        let _ = sync.sync_once().await;
                    });
                    IpcResponse::Ack
                }
            }
            ClientFrame::Request(IpcRequest::Pin { .. } | IpcRequest::Unpin { .. }) => {
                IpcResponse::Error {
                    code: "unimplemented".into(),
                    message: "pin/unpin arrives in Phase 2".into(),
                }
            }
            ClientFrame::Request(IpcRequest::SubscribeEvents { .. }) => IpcResponse::Error {
                code: "unimplemented".into(),
                message: "event streaming arrives in Phase 2".into(),
            },
            ClientFrame::Hello { .. } => IpcResponse::Error {
                code: "duplicate_hello".into(),
                message: "hello already completed".into(),
            },
        };

        let out = encode_ndjson(&ServerFrame::Response(resp))?;
        write_half.write_all(out.as_bytes()).await?;
        write_half.flush().await?;
    }
    Ok(())
}
