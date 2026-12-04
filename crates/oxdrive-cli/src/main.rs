use anyhow::Result;
use clap::{Parser, Subcommand};
use oxdrive_core::auth::{DEFAULT_ACCOUNT_KEY, HybridTokenStore, OAuthClient, TokenStore};
use oxdrive_core::{AppPaths, Config, OAuthClientConfig};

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
    /// Manage Google OAuth2 credentials and login tokens.
    Auth {
        #[command(subcommand)]
        command: AuthCommand,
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
            println!("config:  {}", paths.config_file().display());
            println!("db:      {}", paths.db_file().display());
            println!("blobs:   {}", paths.blobs_dir().display());
            println!("staging: {}", paths.staging_dir().display());
            println!("socket:  {}", paths.ipc_socket().display());
        }
        Command::Auth { command } => handle_auth(command, &paths).await?,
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
            println!("Saved OAuth client configuration to {}", config_path.display());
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
