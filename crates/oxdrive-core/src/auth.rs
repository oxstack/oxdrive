use std::collections::HashMap;
use std::sync::Mutex;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Duration, Utc};
use rand::RngCore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::debug;
use url::Url;

use crate::config::OAuthClientConfig;
use crate::error::{CoreError, Result};

pub const GOOGLE_AUTH_ENDPOINT: &str = "https://accounts.google.com/o/oauth2/v2/auth";
pub const GOOGLE_TOKEN_ENDPOINT: &str = "https://oauth2.googleapis.com/token";
pub const KEYRING_SERVICE: &str = "eu.oxstack.oxdrive";
pub const DEFAULT_ACCOUNT_KEY: &str = "default";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TokenSet {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub token_type: String,
    pub scope: Option<String>,
    pub expires_at: DateTime<Utc>,
}

impl TokenSet {
    /// Returns true if the access token is expired or expires within 90 seconds.
    pub fn needs_refresh(&self) -> bool {
        Utc::now() + Duration::seconds(90) >= self.expires_at
    }
}

pub trait TokenStore: Send + Sync {
    fn load(&self, account: &str) -> Result<Option<TokenSet>>;
    fn save(&self, account: &str, tokens: &TokenSet) -> Result<()>;
    fn delete(&self, account: &str) -> Result<()>;
}

/// OS keychain token store (Linux Secret Service / macOS Keychain).
#[derive(Debug, Default, Clone)]
pub struct KeyringTokenStore;

impl KeyringTokenStore {
    fn entry(account: &str) -> Result<keyring::Entry> {
        keyring::Entry::new(KEYRING_SERVICE, account)
            .map_err(|e| CoreError::Auth(format!("keyring init failed: {e}")))
    }
}

impl TokenStore for KeyringTokenStore {
    fn load(&self, account: &str) -> Result<Option<TokenSet>> {
        let entry = Self::entry(account)?;
        match entry.get_password() {
            Ok(raw) => {
                let parsed: TokenSet = serde_json::from_str(&raw)?;
                Ok(Some(parsed))
            }
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(CoreError::Auth(format!("keyring read failed: {e}"))),
        }
    }

    fn save(&self, account: &str, tokens: &TokenSet) -> Result<()> {
        let entry = Self::entry(account)?;
        let raw = serde_json::to_string(tokens)?;
        entry
            .set_password(&raw)
            .map_err(|e| CoreError::Auth(format!("keyring write failed: {e}")))
    }

    fn delete(&self, account: &str) -> Result<()> {
        let entry = Self::entry(account)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(CoreError::Auth(format!("keyring delete failed: {e}"))),
        }
    }
}

/// Strict OS keyring token store (no plaintext file fallback — tokens live exclusively in
/// Linux Secret Service / macOS Keychain).
#[derive(Debug, Default, Clone)]
pub struct HybridTokenStore;

impl HybridTokenStore {
    pub fn new(_unused_dir: std::path::PathBuf) -> Self {
        Self
    }
}

impl TokenStore for HybridTokenStore {
    fn load(&self, account: &str) -> Result<Option<TokenSet>> {
        KeyringTokenStore.load(account)
    }

    fn save(&self, account: &str, tokens: &TokenSet) -> Result<()> {
        KeyringTokenStore.save(account, tokens).map_err(|e| {
            CoreError::Auth(format!(
                "{e}. Ensure an OS keyring / Secret Service daemon is unlocked and available."
            ))
        })
    }

    fn delete(&self, account: &str) -> Result<()> {
        KeyringTokenStore.delete(account)
    }
}

/// In-memory token store for deterministic tests.
#[derive(Default)]
pub struct MemoryTokenStore {
    inner: Mutex<HashMap<String, TokenSet>>,
}

impl TokenStore for MemoryTokenStore {
    fn load(&self, account: &str) -> Result<Option<TokenSet>> {
        Ok(self.inner.lock().unwrap().get(account).cloned())
    }

    fn save(&self, account: &str, tokens: &TokenSet) -> Result<()> {
        self.inner
            .lock()
            .unwrap()
            .insert(account.to_string(), tokens.clone());
        Ok(())
    }

    fn delete(&self, account: &str) -> Result<()> {
        self.inner.lock().unwrap().remove(account);
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct PkceChallenge {
    pub verifier: String,
    pub challenge: String,
    pub state: String,
}

impl PkceChallenge {
    pub fn generate() -> Self {
        let mut verifier_bytes = [0u8; 32];
        let mut state_bytes = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut verifier_bytes);
        rand::thread_rng().fill_bytes(&mut state_bytes);

        let verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let state = URL_SAFE_NO_PAD.encode(state_bytes);
        Self {
            verifier,
            challenge,
            state,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OAuthClient {
    config: OAuthClientConfig,
    http: Client,
    auth_endpoint: String,
    token_endpoint: String,
}

#[derive(Debug, Deserialize)]
struct TokenEndpointResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default = "default_bearer")]
    token_type: String,
    #[serde(default)]
    scope: Option<String>,
    expires_in: i64,
}

fn default_bearer() -> String {
    "Bearer".to_string()
}

impl OAuthClient {
    pub fn new(config: OAuthClientConfig) -> Self {
        Self::with_endpoints(config, GOOGLE_AUTH_ENDPOINT, GOOGLE_TOKEN_ENDPOINT)
    }

    pub fn with_endpoints(
        config: OAuthClientConfig,
        auth_endpoint: impl Into<String>,
        token_endpoint: impl Into<String>,
    ) -> Self {
        Self {
            config,
            http: Client::new(),
            auth_endpoint: auth_endpoint.into(),
            token_endpoint: token_endpoint.into(),
        }
    }

    pub fn build_authorize_url(&self, redirect_uri: &str, pkce: &PkceChallenge) -> Result<Url> {
        let mut url = Url::parse(&self.auth_endpoint)?;
        let scopes = if self.config.scopes.is_empty() {
            crate::config::default_scopes()
        } else {
            self.config.scopes.clone()
        };
        let scope = scopes.join(" ");
        url.query_pairs_mut()
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("response_type", "code")
            .append_pair("scope", &scope)
            .append_pair("code_challenge", &pkce.challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", &pkce.state)
            .append_pair("access_type", "offline")
            .append_pair("prompt", "consent");
        Ok(url)
    }

    /// Runs the local loopback OAuth2 PKCE login flow.
    /// Calls `on_authorize_url` with the URL the user must visit in their browser.
    pub async fn login_loopback<F>(&self, on_authorize_url: F) -> Result<TokenSet>
    where
        F: FnOnce(&Url),
    {
        self.login_loopback_or_manual(on_authorize_url, None).await
    }

    /// Runs the local loopback OAuth2 PKCE login flow while optionally also accepting pasted
    /// redirect URLs over `manual_urls` (for headless/SSH/remote-browser logins).
    pub async fn login_loopback_or_manual<F>(
        &self,
        on_authorize_url: F,
        mut manual_urls: Option<tokio::sync::mpsc::Receiver<String>>,
    ) -> Result<TokenSet>
    where
        F: FnOnce(&Url),
    {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let port = listener.local_addr()?.port();
        let redirect_uri = format!("http://127.0.0.1:{port}/callback");
        let pkce = PkceChallenge::generate();
        let auth_url = self.build_authorize_url(&redirect_uri, &pkce)?;
        on_authorize_url(&auth_url);

        let code = match manual_urls.take() {
            None => await_loopback_code(listener, &pkce.state).await?,
            Some(mut rx) => {
                let expected = pkce.state.clone();
                let loopback = await_loopback_code(listener, &expected);
                tokio::pin!(loopback);

                loop {
                    tokio::select! {
                        res = &mut loopback => break res?,
                        maybe_line = rx.recv() => {
                            let Some(line) = maybe_line else {
                                // Stdin closed (e.g. non-interactive daemon/UI launch); keep waiting on loopback.
                                break loopback.await?;
                            };
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            match parse_callback_code(trimmed, &expected) {
                                Ok(code) => break code,
                                Err(err) => {
                                    eprintln!("Invalid callback URL ({err}). Paste the full 127.0.0.1:.../callback?... URL:");
                                }
                            }
                        }
                    }
                }
            }
        };

        self.exchange_code(&code, &redirect_uri, &pkce.verifier)
            .await
    }

    pub async fn exchange_code(
        &self,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
    ) -> Result<TokenSet> {
        let mut form: Vec<(&str, &str)> = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("client_id", &self.config.client_id),
            ("redirect_uri", redirect_uri),
            ("code_verifier", verifier),
        ];
        if let Some(secret) = self.config.client_secret.as_deref() {
            form.push(("client_secret", secret));
        }

        let resp = self
            .http
            .post(&self.token_endpoint)
            .form(&form)
            .send()
            .await?;
        parse_token_response(resp, None).await
    }

    pub async fn refresh_token(&self, refresh_token: &str) -> Result<TokenSet> {
        let mut form: Vec<(&str, &str)> = vec![
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", &self.config.client_id),
        ];
        if let Some(secret) = self.config.client_secret.as_deref() {
            form.push(("client_secret", secret));
        }

        debug!("refreshing Google OAuth access token");
        let resp = self
            .http
            .post(&self.token_endpoint)
            .form(&form)
            .send()
            .await?;
        parse_token_response(resp, Some(refresh_token.to_string())).await
    }

    /// Loads tokens from `store`, transparently refreshing and saving if expired.
    pub async fn valid_token(&self, store: &dyn TokenStore, account: &str) -> Result<TokenSet> {
        let current = store.load(account)?.ok_or_else(|| {
            CoreError::Auth(format!(
                "account '{account}' is not logged in; run `oxdrive auth login`"
            ))
        })?;

        if !current.needs_refresh() {
            return Ok(current);
        }

        let refresh_token = current.refresh_token.as_deref().ok_or_else(|| {
            CoreError::Auth(
                "access token expired and no refresh_token is stored; re-run `oxdrive auth login`"
                    .into(),
            )
        })?;

        let refreshed = self.refresh_token(refresh_token).await?;
        store.save(account, &refreshed)?;
        Ok(refreshed)
    }
}

async fn parse_token_response(
    resp: reqwest::Response,
    existing_refresh_token: Option<String>,
) -> Result<TokenSet> {
    let status = resp.status();
    let body = resp.text().await?;
    if !status.is_success() {
        if existing_refresh_token.is_some() && body.contains("invalid_grant") {
            return Err(CoreError::Auth(format!(
                "token refresh failed with invalid_grant ({status}). \
                 If your Google Cloud OAuth consent screen is in 'Testing' status, \
                 Google expires refresh tokens after 7 days. Switch the consent screen to \
                 Workspace 'Internal' or publish External to 'In production', then re-run \
                 `oxdrive auth login`. Raw response: {body}"
            )));
        }
        return Err(CoreError::Auth(format!(
            "token endpoint returned {status}: {body}"
        )));
    }
    let parsed: TokenEndpointResponse = serde_json::from_str(&body)?;
    Ok(TokenSet {
        access_token: parsed.access_token,
        refresh_token: parsed.refresh_token.or(existing_refresh_token),
        token_type: parsed.token_type,
        scope: parsed.scope,
        expires_at: Utc::now() + Duration::seconds(parsed.expires_in),
    })
}

/// Parses an OAuth callback URL (with or without `http://`, or a bare `/callback?...` or
/// `state=...&code=...` query string), validates `state`, and returns the authorization `code`.
pub fn parse_callback_code(raw: &str, expected_state: &str) -> Result<String> {
    let trimmed = raw.trim();
    let parsed = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Url::parse(trimmed)?
    } else if trimmed.starts_with('/') {
        Url::parse(&format!("http://127.0.0.1{trimmed}"))?
    } else if trimmed.starts_with('?') {
        Url::parse(&format!("http://127.0.0.1/callback{trimmed}"))?
    } else if trimmed.contains("code=") && !trimmed.contains('/') {
        Url::parse(&format!("http://127.0.0.1/callback?{trimmed}"))?
    } else {
        Url::parse(&format!("http://{trimmed}"))?
    };

    let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    if let Some(err) = params.get("error") {
        return Err(CoreError::Auth(format!("OAuth error from Google: {err}")));
    }
    let state = params
        .get("state")
        .ok_or_else(|| CoreError::Auth("missing OAuth state parameter".into()))?;
    if state != expected_state {
        return Err(CoreError::Auth("OAuth state mismatch".into()));
    }
    params
        .get("code")
        .cloned()
        .ok_or_else(|| CoreError::Auth("missing OAuth authorization code".into()))
}

async fn await_loopback_code(listener: TcpListener, expected_state: &str) -> Result<String> {
    let (mut stream, _) = listener.accept().await?;
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).await?;
    let req = String::from_utf8_lossy(&buf[..n]);
    let request_line = req.lines().next().unwrap_or_default();
    let path = request_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| CoreError::Auth("malformed OAuth loopback request".into()))?;

    match parse_callback_code(path, expected_state) {
        Ok(code) => {
            let _ = write_http_response(
                &mut stream,
                "200 OK",
                "<h1>oxdrive authenticated</h1><p>You can close this window and return to your terminal.</p>",
            )
            .await;
            Ok(code)
        }
        Err(err) => {
            let _ = write_http_response(
                &mut stream,
                "400 Bad Request",
                "<h1>oxdrive authentication failed</h1><p>Please check your terminal and retry login.</p>",
            )
            .await;
            Err(err)
        }
    }
}

async fn write_http_response(
    stream: &mut tokio::net::TcpStream,
    status: &str,
    html: &str,
) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{html}",
        html.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn parses_pasted_callback_urls_with_and_without_scheme() {
        let st = "state-123";
        assert_eq!(
            parse_callback_code(
                "http://127.0.0.1:41177/callback?state=state-123&code=abc",
                st
            )
            .unwrap(),
            "abc"
        );
        assert_eq!(
            parse_callback_code(
                "127.0.0.1:41177/callback?state=state-123&iss=https://accounts.google.com&code=xyz",
                st
            )
            .unwrap(),
            "xyz"
        );
        assert_eq!(
            parse_callback_code("/callback?state=state-123&code=rel", st).unwrap(),
            "rel"
        );
        assert!(parse_callback_code("127.0.0.1:41177/callback?state=wrong&code=abc", st).is_err());
        assert!(parse_callback_code("127.0.0.1:41177/callback?error=access_denied", st).is_err());
    }

    #[tokio::test]
    async fn manual_callback_completes_ssh_login_without_loopback_hit() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "ssh-access",
                "refresh_token": "ssh-refresh",
                "expires_in": 3600,
                "token_type": "Bearer"
            })))
            .mount(&server)
            .await;

        let oauth = OAuthClient::with_endpoints(
            OAuthClientConfig {
                client_id: "cid".into(),
                client_secret: Some("csec".into()),
                scopes: vec!["https://www.googleapis.com/auth/drive".into()],
            },
            "http://example.invalid/auth",
            format!("{}/token", server.uri()),
        );

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let tokens = oauth
            .login_loopback_or_manual(
                |url| {
                    let state = url
                        .query_pairs()
                        .find(|(k, _)| k == "state")
                        .map(|(_, v)| v.into_owned())
                        .unwrap();
                    let pasted = format!("127.0.0.1:41177/callback?state={state}&code=ssh-code");
                    tx.try_send(pasted).unwrap();
                },
                Some(rx),
            )
            .await
            .unwrap();
        assert_eq!(tokens.access_token, "ssh-access");
        assert_eq!(tokens.refresh_token.as_deref(), Some("ssh-refresh"));
    }

    #[test]
    fn pkce_generates_valid_s256_challenge() {
        let pkce = PkceChallenge::generate();
        assert!(pkce.verifier.len() >= 43);
        let recomputed = URL_SAFE_NO_PAD.encode(Sha256::digest(pkce.verifier.as_bytes()));
        assert_eq!(pkce.challenge, recomputed);
    }

    #[tokio::test]
    async fn refresh_preserves_existing_refresh_token_and_updates_store() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "new-access",
                "expires_in": 3600,
                "token_type": "Bearer"
            })))
            .mount(&server)
            .await;

        let oauth = OAuthClient::with_endpoints(
            OAuthClientConfig {
                client_id: "cid".into(),
                client_secret: Some("csec".into()),
                scopes: vec!["https://www.googleapis.com/auth/drive".into()],
            },
            "http://example.invalid/auth",
            format!("{}/token", server.uri()),
        );

        let store = MemoryTokenStore::default();
        store
            .save(
                "default",
                &TokenSet {
                    access_token: "old-access".into(),
                    refresh_token: Some("keep-me".into()),
                    token_type: "Bearer".into(),
                    scope: None,
                    expires_at: Utc::now() - Duration::seconds(10),
                },
            )
            .unwrap();

        let fresh = oauth.valid_token(&store, "default").await.unwrap();
        assert_eq!(fresh.access_token, "new-access");
        assert_eq!(fresh.refresh_token.as_deref(), Some("keep-me"));
        assert_eq!(
            store.load("default").unwrap().unwrap().access_token,
            "new-access"
        );
    }
}
