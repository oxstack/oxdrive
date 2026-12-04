use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use oxdrive_core::auth::{DEFAULT_ACCOUNT_KEY, HybridTokenStore, OAuthClient, TokenStore};
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveClient;
use oxdrive_core::probe::{run_concurrency_probe, run_smoke_probe};
use oxdrive_core::{AppPaths, Config, OAuthClientConfig};
use oxdrive_ipc::IPC_PROTOCOL_VERSION;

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
            println!("socket:    {}", paths.ipc_socket().display());
        }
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

            let tokens = oauth
                .login_loopback(|url| {
                    println!("Open this URL to authorize oxdrive:\n\n  {url}\n");
                    if !no_browser {
                        let _ = open_browser(url.as_str());
                    }
                })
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
