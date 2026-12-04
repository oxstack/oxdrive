#![cfg(unix)]

use chrono::Utc;
use oxdrive_ipc::{
    ClientFrame, ConflictInfo, DaemonStatus, DurableEvent, DurableEventKind, EntryKind,
    FolderEntry, IPC_PROTOCOL_VERSION, IpcRequest, IpcResponse, PinRuleInfo, PolicyState,
    ServerFrame, StorageStats, SyncState, decode_ndjson, encode_ndjson,
};
use oxdrive_ui_core::client::{DaemonClient, UnixDaemonClient};
use oxdrive_ui_core::{SyncBadge, UiModel};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

#[tokio::test]
async fn unix_daemon_client_fetches_full_snapshot_and_populates_ui_model() {
    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("ui-core-test.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let server = tokio::spawn(async move {
        // Handle 6 sequential requests from `fetch_snapshot()` + 1 `list_children("/Work")`.
        for _ in 0..7 {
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
            let ClientFrame::Request(req) = decode_ndjson::<ClientFrame>(&line).unwrap() else {
                panic!("expected Request");
            };
            let now = Utc::now();
            let resp = match req {
                IpcRequest::Status => IpcResponse::Status(DaemonStatus {
                    protocol_version: IPC_PROTOCOL_VERSION,
                    account_email: Some("oscar@oxstack.eu".into()),
                    mount_path: "/home/oscar/GoogleDrive".into(),
                    mounted: true,
                    sync_state: SyncState::Idle,
                    pending_uploads: 0,
                    active_downloads: 0,
                    conflicts: 1,
                    latest_event_seq: 12,
                }),
                IpcRequest::StorageStats => IpcResponse::Storage(StorageStats {
                    cache_bytes: 1_500_000_000,
                    cache_limit_bytes: 10_000_000_000,
                    pinned_bytes: 400_000_000,
                    total_items: 250,
                    hydrated_files: 18,
                    pending_uploads: 0,
                    unresolved_conflicts: 1,
                    paused: false,
                }),
                IpcRequest::ListPins => IpcResponse::Pins(vec![PinRuleInfo {
                    local_id: 2,
                    path: "/Work".into(),
                    policy: PolicyState::Pinned,
                    recursive: true,
                    total_files: 10,
                    hydrated_files: 10,
                    total_bytes: 400_000_000,
                    hydrated_bytes: 400_000_000,
                }]),
                IpcRequest::ListConflicts { .. } => IpcResponse::Conflicts(vec![ConflictInfo {
                    conflict_id: "conf-1".into(),
                    local_id: 5,
                    path: "/Work/Notes.md".into(),
                    conflict_copy_remote_id: Some("remote-copy-1".into()),
                    reason: "remote head changed before upload".into(),
                    resolved: false,
                    created_at: now,
                    local_size: Some(14_200),
                }]),
                IpcRequest::ListChildren { ref path } if path == "/" => {
                    IpcResponse::Children(vec![FolderEntry {
                        local_id: 2,
                        name: "Work".into(),
                        path: "/Work".into(),
                        kind: EntryKind::Folder,
                        size: 0,
                        hydrated: false,
                        policy: PolicyState::Pinned,
                        direct_pinned: true,
                        has_conflict: false,
                        modified_time: Some(now),
                        can_edit: true,
                    }])
                }
                IpcRequest::ListChildren { ref path } if path == "/Work" => {
                    IpcResponse::Children(vec![FolderEntry {
                        local_id: 5,
                        name: "Notes.md".into(),
                        path: "/Work/Notes.md".into(),
                        kind: EntryKind::File,
                        size: 14_200,
                        hydrated: true,
                        policy: PolicyState::Pinned,
                        direct_pinned: false,
                        has_conflict: true,
                        modified_time: Some(now),
                        can_edit: true,
                    }])
                }
                IpcRequest::RecentActivity { .. } => IpcResponse::Activity(vec![DurableEvent {
                    seq: 12,
                    timestamp: now,
                    kind: DurableEventKind::PolicyChanged {
                        item_id: 2,
                        path: Some("/Work".into()),
                        policy: PolicyState::Pinned,
                    },
                }]),
                other => panic!("unexpected request: {other:?}"),
            };
            w.write_all(
                encode_ndjson(&ServerFrame::Response(resp))
                    .unwrap()
                    .as_bytes(),
            )
            .await
            .unwrap();
            w.flush().await.unwrap();
        }
    });

    let client = UnixDaemonClient::new(sock);
    let snap = client.fetch_snapshot().await.unwrap();
    let work_children = client.list_children("/Work").await.unwrap();
    server.await.unwrap();

    let now = Utc::now();
    let mut model = UiModel::default();
    model.apply_status(snap.status, now);
    model.apply_storage(snap.storage);
    model.apply_pins(snap.pins);
    model.apply_conflicts(snap.conflicts);
    model.apply_children("/", snap.root_children);
    model.apply_recent_activity(snap.activity);

    assert_eq!(model.sync_headline(now).0, SyncBadge::Attention);
    assert_eq!(model.unresolved_conflict_count(), 1);
    assert!(model.toggle_expand("/Work"));
    model.apply_children("/Work", work_children);

    let rows = model.visible_tree_rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].entry.path, "/Work");
    assert_eq!(rows[1].entry.path, "/Work/Notes.md");
    assert!(rows[1].entry.has_conflict);
    assert_eq!(rows[1].depth, 1);
}
