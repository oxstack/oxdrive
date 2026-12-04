use thiserror::Error;

pub type Result<T> = std::result::Result<T, CoreError>;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("item not found: {0}")]
    NotFound(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("conflict on item {item_id}: {reason}")]
    Conflict { item_id: String, reason: String },

    #[error("offline: {0}")]
    Offline(String),

    #[error("insufficient local disk space: {0}")]
    NoSpace(String),

    #[error("cross-scope operation unsupported: {0}")]
    CrossScopeUnsupported(String),

    #[error("authentication error: {0}")]
    Auth(String),

    #[error("configuration error: {0}")]
    Config(String),

    #[error("update error: {0}")]
    Update(String),

    #[error("drive api error (status {status}): {message}")]
    DriveApi { status: u16, message: String },

    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),

    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("url parse error: {0}")]
    Url(#[from] url::ParseError),
}
