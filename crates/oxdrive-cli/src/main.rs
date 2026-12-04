use anyhow::Result;
use clap::{Parser, Subcommand};
use oxdrive_core::AppPaths;

#[derive(Debug, Parser)]
#[command(name = "oxdrive", version, about = "Dropbox-style hybrid Google Drive client")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show resolved config, data, cache, and IPC paths.
    Paths,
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
    match cli.command {
        Command::Paths => {
            let paths = AppPaths::discover()?;
            println!("config:  {}", paths.config_file().display());
            println!("db:      {}", paths.db_file().display());
            println!("blobs:   {}", paths.blobs_dir().display());
            println!("staging: {}", paths.staging_dir().display());
            println!("socket:  {}", paths.ipc_socket().display());
        }
    }
    Ok(())
}
