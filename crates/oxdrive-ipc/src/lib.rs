use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const IPC_PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("incompatible ipc protocol version: client={client}, daemon={daemon}")]
    IncompatibleVersion { client: u32, daemon: u32 },
    #[error("unexpected ipc frame: {0}")]
    Protocol(String),
}

/// Every IPC connection opens with a `Hello` handshake before sending requests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "frame", content = "payload", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello { protocol_version: u32 },
    Request(IpcRequest),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "frame", content = "payload", rename_all = "snake_case")]
pub enum ServerFrame {
    Welcome { protocol_version: u32 },
    Response(IpcResponse),
    DurableEvent(DurableEvent),
    EphemeralEvent(EphemeralEvent),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcRequest {
    Ping,
    Status,
    SubscribeEvents { after_seq: Option<i64> },
    Pin { path: String, recursive: bool },
    Unpin { path: String, recursive: bool },
    SyncNow { wait: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcResponse {
    Pong { protocol_version: u32 },
    Status(DaemonStatus),
    Ack,
    Error { code: String, message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DaemonStatus {
    pub protocol_version: u32,
    pub account_email: Option<String>,
    pub mount_path: String,
    pub mounted: bool,
    pub sync_state: SyncState,
    pub pending_uploads: u64,
    pub active_downloads: u64,
    pub conflicts: u64,
    pub latest_event_seq: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    Idle,
    Syncing,
    Paused,
    Offline,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferDirection {
    Upload,
    Download,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyState {
    Pinned,
    OnlineOnly,
    Excluded,
}

/// Durable events backed by `local_changes.seq` and resumable via `after_seq`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DurableEvent {
    pub seq: i64,
    pub timestamp: DateTime<Utc>,
    pub kind: DurableEventKind,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DurableEventKind {
    SyncStateChanged {
        state: SyncState,
    },
    ConflictDetected {
        item_id: i64,
        path: String,
        reason: String,
    },
    PolicyChanged {
        item_id: i64,
        policy: PolicyState,
    },
}

/// Ephemeral events (no `seq`, never written to SQLite, dropped for disconnected clients).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EphemeralEvent {
    TransferProgress {
        item_id: i64,
        direction: TransferDirection,
        bytes: u64,
        total: Option<u64>,
    },
}

/// Encodes any IPC frame as a single newline-delimited JSON line.
pub fn encode_ndjson<T: Serialize>(frame: &T) -> Result<String, IpcError> {
    let mut line = serde_json::to_string(frame)?;
    line.push('\n');
    Ok(line)
}

/// Decodes a single newline-delimited JSON line.
pub fn decode_ndjson<'a, T: Deserialize<'a>>(line: &'a str) -> Result<T, IpcError> {
    Ok(serde_json::from_str(line.trim_end_matches(['\r', '\n']))?)
}

/// Sends a single request over the Unix domain socket after performing the `Hello` handshake.
#[cfg(unix)]
pub async fn send_request(
    socket_path: &std::path::Path,
    request: IpcRequest,
) -> Result<IpcResponse, IpcError> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let stream = UnixStream::connect(socket_path).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let hello = encode_ndjson(&ClientFrame::Hello {
        protocol_version: IPC_PROTOCOL_VERSION,
    })?;
    write_half.write_all(hello.as_bytes()).await?;
    write_half.flush().await?;

    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(IpcError::Protocol(
            "daemon closed connection during handshake".into(),
        ));
    }
    match decode_ndjson::<ServerFrame>(&line)? {
        ServerFrame::Welcome { protocol_version } => {
            if protocol_version != IPC_PROTOCOL_VERSION {
                return Err(IpcError::IncompatibleVersion {
                    client: IPC_PROTOCOL_VERSION,
                    daemon: protocol_version,
                });
            }
        }
        ServerFrame::Response(IpcResponse::Error { code, message }) => {
            return Err(IpcError::Protocol(format!("{code}: {message}")));
        }
        other => {
            return Err(IpcError::Protocol(format!(
                "expected Welcome, got {other:?}"
            )));
        }
    }

    let req_line = encode_ndjson(&ClientFrame::Request(request))?;
    write_half.write_all(req_line.as_bytes()).await?;
    write_half.flush().await?;

    line.clear();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(IpcError::Protocol(
            "daemon closed connection before response".into(),
        ));
    }
    match decode_ndjson::<ServerFrame>(&line)? {
        ServerFrame::Response(resp) => Ok(resp),
        other => Err(IpcError::Protocol(format!(
            "expected Response, got {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ndjson_round_trips_hello_and_events() {
        let hello = ClientFrame::Hello {
            protocol_version: IPC_PROTOCOL_VERSION,
        };
        let encoded = encode_ndjson(&hello).unwrap();
        assert!(encoded.ends_with('\n'));
        assert_eq!(encoded.lines().count(), 1);
        let decoded: ClientFrame = decode_ndjson(&encoded).unwrap();
        assert_eq!(decoded, hello);

        let req = ClientFrame::Request(IpcRequest::Pin {
            path: "/Docs".into(),
            recursive: true,
        });
        let r_dec: ClientFrame = decode_ndjson(&encode_ndjson(&req).unwrap()).unwrap();
        assert_eq!(r_dec, req);

        let durable = ServerFrame::DurableEvent(DurableEvent {
            seq: 7,
            timestamp: Utc::now(),
            kind: DurableEventKind::PolicyChanged {
                item_id: 42,
                policy: PolicyState::Pinned,
            },
        });
        let d_dec: ServerFrame = decode_ndjson(&encode_ndjson(&durable).unwrap()).unwrap();
        assert_eq!(d_dec, durable);

        let progress = ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
            item_id: 42,
            direction: TransferDirection::Download,
            bytes: 1024,
            total: Some(4096),
        });
        let p_line = encode_ndjson(&progress).unwrap();
        let p_dec: ServerFrame = decode_ndjson(&p_line).unwrap();
        assert_eq!(p_dec, progress);
    }
}
