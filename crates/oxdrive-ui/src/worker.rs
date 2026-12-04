//! Background IPC worker thread bridging Tokio (`oxdrive-ipc`) and GPUI (`flume` channels).
//! Never blocks the GPUI render thread, automatically reconnects when the daemon restarts, and
//! resumes the durable event stream from `after_seq`.

use std::path::PathBuf;
use std::time::Duration;

use oxdrive_ipc::{FolderEntry, IpcRequest, IpcResponse, ServerFrame};
use oxdrive_ui_core::client::{DaemonClient, UnixDaemonClient};
use oxdrive_ui_core::{DaemonSnapshot, NoticeTone, UiAction};
use tracing::debug;

#[derive(Debug)]
pub enum WorkerEvent {
    Snapshot(Box<DaemonSnapshot>),
    Children {
        path: String,
        entries: Vec<FolderEntry>,
    },
    LiveFrame(ServerFrame),
    Notice {
        tone: NoticeTone,
        message: String,
    },
    Disconnected {
        reason: String,
    },
}

#[derive(Clone)]
pub struct WorkerHandle {
    action_tx: flume::Sender<UiAction>,
}

impl WorkerHandle {
    pub fn send(&self, action: UiAction) {
        let _ = self.action_tx.send(action);
    }
}

pub fn spawn_ipc_worker(socket_path: PathBuf) -> (WorkerHandle, flume::Receiver<WorkerEvent>) {
    let (action_tx, action_rx) = flume::unbounded::<UiAction>();
    let (event_tx, event_rx) = flume::unbounded::<WorkerEvent>();

    std::thread::Builder::new()
        .name("oxdrive-ui-ipc".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime for oxdrive-ui ipc");
            rt.block_on(run_worker(socket_path, action_rx, event_tx));
        })
        .expect("spawn oxdrive-ui-ipc thread");

    (WorkerHandle { action_tx }, event_rx)
}

async fn run_worker(
    socket_path: PathBuf,
    action_rx: flume::Receiver<UiAction>,
    event_tx: flume::Sender<WorkerEvent>,
) {
    let client = UnixDaemonClient::new(socket_path.clone());

    // Action handler task: processes user button clicks concurrently with the live stream.
    let action_client = client.clone();
    let action_events = event_tx.clone();
    tokio::spawn(async move {
        while let Ok(action) = action_rx.recv_async().await {
            handle_action(&action_client, action, &action_events).await;
        }
    });

    // Connection + live event subscription loop with bounded backoff reconnect.
    let mut backoff_ms: u64 = 500;

    loop {
        let start_seq = match client.fetch_snapshot().await {
            Ok(snapshot) => {
                backoff_ms = 500;
                let seq = Some(snapshot.status.latest_event_seq);
                if event_tx
                    .send(WorkerEvent::Snapshot(Box::new(snapshot)))
                    .is_err()
                {
                    break;
                }
                seq
            }
            Err(e) => {
                debug!(error = %e, "daemon snapshot fetch failed");
                if event_tx
                    .send(WorkerEvent::Disconnected {
                        reason: e.to_string(),
                    })
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(5_000);
                continue;
            }
        };

        // Stream live DurableEvent + EphemeralEvent frames until daemon disconnects.
        let stream_tx = event_tx.clone();
        let sub_res = oxdrive_ipc::subscribe_events(&socket_path, start_seq, |frame| {
            stream_tx.send(WorkerEvent::LiveFrame(frame)).is_ok()
        })
        .await;

        if let Err(e) = sub_res {
            debug!(error = %e, "daemon event stream ended");
            if event_tx
                .send(WorkerEvent::Disconnected {
                    reason: e.to_string(),
                })
                .is_err()
            {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        backoff_ms = (backoff_ms * 2).min(5_000);
    }
}

async fn handle_action(
    client: &UnixDaemonClient,
    action: UiAction,
    event_tx: &flume::Sender<WorkerEvent>,
) {
    match action {
        UiAction::RefreshAll => match client.fetch_snapshot().await {
            Ok(snap) => {
                let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
            }
            Err(e) => {
                let _ = event_tx.send(WorkerEvent::Disconnected {
                    reason: e.to_string(),
                });
            }
        },
        UiAction::ListChildren { path } => match client.list_children(&path).await {
            Ok(entries) => {
                let _ = event_tx.send(WorkerEvent::Children { path, entries });
            }
            Err(e) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message: format!("Could not open {path}: {e}"),
                });
            }
        },
        UiAction::Pin { path, recursive } => {
            match client
                .send(IpcRequest::Pin {
                    path: path.clone(),
                    recursive,
                    wait: false,
                })
                .await
            {
                Ok(IpcResponse::Ack) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Success,
                        message: format!("Pinned {path} for offline use"),
                    });
                    if let Ok(snap) = client.fetch_snapshot().await {
                        let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                    }
                    if let Some(parent) = parent_virtual_path(&path)
                        && let Ok(entries) = client.list_children(&parent).await
                    {
                        let _ = event_tx.send(WorkerEvent::Children {
                            path: parent,
                            entries,
                        });
                    }
                }
                Ok(IpcResponse::Error { message, .. }) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message,
                    });
                }
                Err(e) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message: format!("Pin failed: {e}"),
                    });
                }
                _ => {}
            }
        }
        UiAction::Unpin { path, reclaim } => {
            match client
                .send(IpcRequest::Unpin {
                    path: path.clone(),
                    reclaim,
                })
                .await
            {
                Ok(IpcResponse::Ack) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Info,
                        message: format!("Set {path} back to online-only"),
                    });
                    if let Ok(snap) = client.fetch_snapshot().await {
                        let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                    }
                    if let Some(parent) = parent_virtual_path(&path)
                        && let Ok(entries) = client.list_children(&parent).await
                    {
                        let _ = event_tx.send(WorkerEvent::Children {
                            path: parent,
                            entries,
                        });
                    }
                }
                Ok(IpcResponse::Error { message, .. }) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message,
                    });
                }
                Err(e) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message: format!("Unpin failed: {e}"),
                    });
                }
                _ => {}
            }
        }
        UiAction::SyncNow => match client.send(IpcRequest::SyncNow { wait: false }).await {
            Ok(IpcResponse::Ack) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Info,
                    message: "Sync requested".into(),
                });
                if let Ok(snap) = client.fetch_snapshot().await {
                    let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                }
            }
            Ok(IpcResponse::Error { message, .. }) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message,
                });
            }
            Err(e) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message: format!("Sync failed: {e}"),
                });
            }
            _ => {}
        },
        UiAction::SetPaused { paused } => match client.send(IpcRequest::SetPaused { paused }).await
        {
            Ok(IpcResponse::Ack) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: if paused {
                        NoticeTone::Warning
                    } else {
                        NoticeTone::Success
                    },
                    message: if paused {
                        "Sync paused".into()
                    } else {
                        "Sync resumed".into()
                    },
                });
                if let Ok(snap) = client.fetch_snapshot().await {
                    let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                }
            }
            Ok(IpcResponse::Error { message, .. }) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message,
                });
            }
            Err(e) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message: format!("Pause toggle failed: {e}"),
                });
            }
            _ => {}
        },
        UiAction::EvictCache => match client.send(IpcRequest::EvictCache).await {
            Ok(IpcResponse::Evicted { blobs_removed }) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Success,
                    message: format!("Cleaned cache ({blobs_removed} files reclaimed)"),
                });
                if let Ok(snap) = client.fetch_snapshot().await {
                    let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                }
            }
            Ok(IpcResponse::Error { message, .. }) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message,
                });
            }
            Err(e) => {
                let _ = event_tx.send(WorkerEvent::Notice {
                    tone: NoticeTone::Error,
                    message: format!("Cache cleanup failed: {e}"),
                });
            }
            _ => {}
        },
        UiAction::ResolveConflict {
            conflict_id,
            strategy,
        } => {
            match client
                .send(IpcRequest::ResolveConflict {
                    conflict_id,
                    strategy,
                })
                .await
            {
                Ok(IpcResponse::Ack) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Success,
                        message: "Conflict resolved — both copies kept safely".into(),
                    });
                    if let Ok(snap) = client.fetch_snapshot().await {
                        let _ = event_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
                    }
                }
                Ok(IpcResponse::Error { message, .. }) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message,
                    });
                }
                Err(e) => {
                    let _ = event_tx.send(WorkerEvent::Notice {
                        tone: NoticeTone::Error,
                        message: format!("Could not resolve conflict: {e}"),
                    });
                }
                _ => {}
            }
        }
    }
}

fn parent_virtual_path(path: &str) -> Option<String> {
    let trimmed = path.trim_end_matches('/');
    let idx = trimmed.rfind('/')?;
    if idx == 0 {
        Some("/".to_string())
    } else {
        Some(trimmed[..idx].to_string())
    }
}
