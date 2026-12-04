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
    SubscribeEvents {
        after_seq: Option<i64>,
    },
    Pin {
        path: String,
        recursive: bool,
        #[serde(default)]
        wait: bool,
    },
    Unpin {
        path: String,
        #[serde(default)]
        reclaim: bool,
    },
    ListPins,
    EvictCache,
    SyncNow {
        wait: bool,
    },
    ListConflicts {
        #[serde(default)]
        include_resolved: bool,
    },
    ResolveConflict {
        conflict_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConflictInfo {
    pub conflict_id: String,
    pub local_id: i64,
    pub path: String,
    pub conflict_copy_remote_id: Option<String>,
    pub reason: String,
    pub resolved: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PinRuleInfo {
    pub local_id: i64,
    pub path: String,
    pub policy: PolicyState,
    pub recursive: bool,
    pub total_files: u64,
    pub hydrated_files: u64,
    pub total_bytes: u64,
    pub hydrated_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IpcResponse {
    Pong { protocol_version: u32 },
    Status(DaemonStatus),
    Pins(Vec<PinRuleInfo>),
    Conflicts(Vec<ConflictInfo>),
    Evicted { blobs_removed: usize },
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
        #[serde(default)]
        path: Option<String>,
        policy: PolicyState,
    },
    ReplicaUpdated {
        item_id: i64,
        change_kind: String,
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

    handshake(&mut reader, &mut write_half).await?;

    let req_line = encode_ndjson(&ClientFrame::Request(request))?;
    write_half.write_all(req_line.as_bytes()).await?;
    write_half.flush().await?;

    let mut line = String::new();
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

/// Subscribes to the daemon's resumable NDJSON event stream (`DurableEvent` + `EphemeralEvent`).
/// Invokes `on_frame` for each received frame; return `false` from `on_frame` to stop cleanly.
#[cfg(unix)]
pub async fn subscribe_events<F>(
    socket_path: &std::path::Path,
    after_seq: Option<i64>,
    mut on_frame: F,
) -> Result<(), IpcError>
where
    F: FnMut(ServerFrame) -> bool,
{
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let stream = UnixStream::connect(socket_path).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    handshake(&mut reader, &mut write_half).await?;

    let req_line = encode_ndjson(&ClientFrame::Request(IpcRequest::SubscribeEvents {
        after_seq,
    }))?;
    write_half.write_all(req_line.as_bytes()).await?;
    write_half.flush().await?;

    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        let frame: ServerFrame = decode_ndjson(&line)?;
        if !on_frame(frame) {
            break;
        }
    }
    Ok(())
}

#[cfg(unix)]
async fn handshake(
    reader: &mut tokio::io::BufReader<tokio::net::unix::OwnedReadHalf>,
    write_half: &mut tokio::net::unix::OwnedWriteHalf,
) -> Result<(), IpcError> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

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
            Ok(())
        }
        ServerFrame::Response(IpcResponse::Error { code, message }) => {
            Err(IpcError::Protocol(format!("{code}: {message}")))
        }
        other => Err(IpcError::Protocol(format!(
            "expected Welcome, got {other:?}"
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
            wait: false,
        });
        let r_dec: ClientFrame = decode_ndjson(&encode_ndjson(&req).unwrap()).unwrap();
        assert_eq!(r_dec, req);

        let durable = ServerFrame::DurableEvent(DurableEvent {
            seq: 7,
            timestamp: Utc::now(),
            kind: DurableEventKind::PolicyChanged {
                item_id: 42,
                path: Some("/Docs".into()),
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

        let conflicts_req = ClientFrame::Request(IpcRequest::ListConflicts {
            include_resolved: false,
        });
        let c_dec: ClientFrame = decode_ndjson(&encode_ndjson(&conflicts_req).unwrap()).unwrap();
        assert_eq!(c_dec, conflicts_req);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_socket_resumable_event_stream_handshakes_and_delivers_frames() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::UnixListener;

        let tmp = tempfile::tempdir().unwrap();
        let sock = tmp.path().join("test.sock");
        let listener = UnixListener::bind(&sock).unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, mut w) = stream.into_split();
            let mut reader = BufReader::new(r);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let hello: ClientFrame = decode_ndjson(&line).unwrap();
            assert_eq!(
                hello,
                ClientFrame::Hello {
                    protocol_version: IPC_PROTOCOL_VERSION
                }
            );
            w.write_all(
                encode_ndjson(&ServerFrame::Welcome {
                    protocol_version: IPC_PROTOCOL_VERSION,
                })
                .unwrap()
                .as_bytes(),
            )
            .await
            .unwrap();

            line.clear();
            reader.read_line(&mut line).await.unwrap();
            let sub: ClientFrame = decode_ndjson(&line).unwrap();
            assert_eq!(
                sub,
                ClientFrame::Request(IpcRequest::SubscribeEvents { after_seq: Some(5) })
            );

            let durable = ServerFrame::DurableEvent(DurableEvent {
                seq: 6,
                timestamp: Utc::now(),
                kind: DurableEventKind::PolicyChanged {
                    item_id: 9,
                    path: Some("/Docs".into()),
                    policy: PolicyState::Pinned,
                },
            });
            let ephemeral = ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                item_id: 9,
                direction: TransferDirection::Download,
                bytes: 512,
                total: Some(1024),
            });
            w.write_all(encode_ndjson(&durable).unwrap().as_bytes())
                .await
                .unwrap();
            w.write_all(encode_ndjson(&ephemeral).unwrap().as_bytes())
                .await
                .unwrap();
            w.flush().await.unwrap();
        });

        let mut received = Vec::new();
        subscribe_events(&sock, Some(5), |frame| {
            received.push(frame);
            received.len() < 2
        })
        .await
        .unwrap();
        server.await.unwrap();

        assert_eq!(received.len(), 2);
        assert!(matches!(received[0], ServerFrame::DurableEvent(ref e) if e.seq == 6));
        assert!(matches!(received[1], ServerFrame::EphemeralEvent(_)));
    }
}
