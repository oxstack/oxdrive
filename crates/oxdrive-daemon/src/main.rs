use anyhow::Result;
use clap::Parser;
use oxdrive_core::AppPaths;
use tracing::info;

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
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "oxdrive_daemon=info,oxdrive_core=info".into()),
        )
        .init();

    let args = Args::parse();
    let paths = AppPaths::discover()?;
    paths.ensure_dirs()?;

    info!(
        backend = oxdrive_vfs::backend_name(),
        db = %paths.db_file().display(),
        socket = %paths.ipc_socket().display(),
        "oxdrive-daemon initialized"
    );

    if args.check {
        return Ok(());
    }

    anyhow::bail!("Phase 0 daemon stub: FUSE mount and IPC server arrive in Phase 1")
}
