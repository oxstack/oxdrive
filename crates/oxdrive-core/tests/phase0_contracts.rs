use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::DriveClient;
use oxdrive_core::model::ItemKind;
use oxdrive_core::probe::{run_concurrency_probe, run_smoke_probe};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn smoke_probe_populates_all_scopes_and_tracks_changes() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/about"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "user": {
                "displayName": "Oscar",
                "emailAddress": "oscar@example.com",
                "permissionId": "perm-1"
            },
            "storageQuota": {
                "limit": "107374182400",
                "usage": "5368709120"
            }
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/changes/startPageToken"))
        .and(query_param("driveId", "sd-eng"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "startPageToken": "sd-token-77"
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/changes/startPageToken"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "startPageToken": "user-token-42"
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/drives"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "drives": [
                { "id": "sd-eng", "name": "Engineering", "hidden": false }
            ]
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/files"))
        .and(query_param("q", "trashed = false and 'me' in owners"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "files": [
                {
                    "id": "file-docx-1",
                    "name": "Architecture.docx",
                    "mimeType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    "parents": ["root-folder"],
                    "size": "4096",
                    "md5Checksum": "abc123",
                    "version": "12",
                    "headRevisionId": "rev-9",
                    "trashed": false,
                    "capabilities": {
                        "canDownload": true,
                        "canEdit": true,
                        "canRename": true,
                        "canTrash": true,
                        "canAddChildren": false
                    }
                },
                {
                    "id": "gdoc-1",
                    "name": "Roadmap",
                    "mimeType": "application/vnd.google-apps.document",
                    "parents": ["root-folder"],
                    "webViewLink": "https://docs.google.com/document/d/gdoc-1/edit",
                    "version": "3",
                    "trashed": false
                },
                {
                    "id": "shortcut-1",
                    "name": "Eng Folder Link",
                    "mimeType": "application/vnd.google-apps.shortcut",
                    "parents": ["root-folder"],
                    "shortcutDetails": {
                        "targetId": "sd-folder-99",
                        "targetMimeType": "application/vnd.google-apps.folder",
                        "targetResourceKey": "rk-xyz"
                    }
                }
            ]
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/files"))
        .and(query_param("q", "sharedWithMe and trashed = false"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "files": [
                {
                    "id": "shared-ro-1",
                    "name": "Partner Spec.pdf",
                    "mimeType": "application/pdf",
                    "size": "8192",
                    "version": "5",
                    "trashed": false,
                    "capabilities": {
                        "canDownload": true,
                        "canEdit": false,
                        "canRename": false,
                        "canTrash": false,
                        "canAddChildren": false
                    }
                }
            ]
        })))
        .mount(&server)
        .await;

    let client = DriveClient::with_bases(
        "test-token",
        format!("{}/drive/v3", server.uri()),
        format!("{}/upload/drive/v3", server.uri()),
    );
    let mut db = ReplicaDb::open_in_memory().unwrap();

    let report = run_smoke_probe(&client, &mut db, "default").await.unwrap();
    assert_eq!(report.account_email, "oscar@example.com");
    assert_eq!(report.user_start_page_token, "user-token-42");
    assert_eq!(report.shared_drives_discovered, 1);
    assert_eq!(report.my_drive_sample_count, 3);
    assert_eq!(report.shared_with_me_sample_count, 1);
    assert_eq!(report.db_scopes, 3); // my_drive + shared_drive:sd-eng + shared_with_me
    assert_eq!(report.db_items, 4);
    assert_eq!(report.db_latest_change_seq, 4);

    // Verify per-item kinds and capabilities persisted accurately.
    let docx = db
        .get_item_by_remote("default", "file-docx-1")
        .unwrap()
        .unwrap();
    assert_eq!(docx.kind, ItemKind::File);
    assert!(docx.capabilities.can_edit);
    assert_eq!(docx.head_revision_id.as_deref(), Some("rev-9"));

    let gdoc = db.get_item_by_remote("default", "gdoc-1").unwrap().unwrap();
    assert_eq!(gdoc.kind, ItemKind::GoogleDoc);
    assert_eq!(
        gdoc.web_view_link.as_deref(),
        Some("https://docs.google.com/document/d/gdoc-1/edit")
    );

    let shortcut = db
        .get_item_by_remote("default", "shortcut-1")
        .unwrap()
        .unwrap();
    assert_eq!(shortcut.kind, ItemKind::Shortcut);

    let shared = db
        .get_item_by_remote("default", "shared-ro-1")
        .unwrap()
        .unwrap();
    assert!(shared.capabilities.can_download);
    assert!(!shared.capabilities.can_edit);
    assert!(!shared.capabilities.can_trash);

    // Verify resumable local_changes anchor replay.
    let first_two = db.enumerate_local_changes(0, 2).unwrap();
    assert_eq!(first_two.len(), 2);
    let remaining = db.enumerate_local_changes(first_two[1].seq, 10).unwrap();
    assert_eq!(remaining.len(), 2);

    // Verify Shared Drive cursor was saved independently from user cursor.
    let sd_cursor = db
        .load_cursor("default:shared_drive:sd-eng")
        .unwrap()
        .unwrap();
    assert_eq!(sd_cursor.start_page_token.as_deref(), Some("sd-token-77"));
}

#[tokio::test]
async fn concurrency_probe_detects_412_server_enforced_cas() {
    let server = MockServer::start().await;
    let create_session = format!("{}/upload/session/create-1", server.uri());
    let session_a = format!("{}/upload/session/update-a", server.uri());
    let session_b = format!("{}/upload/session/update-b", server.uri());

    Mock::given(method("GET"))
        .and(path("/drive/v3/files/generateIds"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ids": ["pregen-id-1"],
            "space": "drive"
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/upload/drive/v3/files"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", create_session.as_str()))
        .mount(&server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/upload/session/create-1"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"etag-v1\"")
                .set_body_json(json!({
                    "id": "pregen-id-1",
                    "name": "probe.txt",
                    "mimeType": "text/plain",
                    "version": "1",
                    "headRevisionId": "rev-1"
                })),
        )
        .mount(&server)
        .await;

    // Session A init carries If-Match: "etag-v1"
    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-1"))
        .and(header("If-Match", "\"etag-v1\""))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_a.as_str()))
        .mount(&server)
        .await;

    // Session B init has no If-Match
    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-1"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_b.as_str()))
        .mount(&server)
        .await;

    // Session B commits v2
    Mock::given(method("PUT"))
        .and(path("/upload/session/update-b"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"etag-v2\"")
                .set_body_json(json!({
                    "id": "pregen-id-1",
                    "name": "probe.txt",
                    "mimeType": "text/plain",
                    "version": "2",
                    "headRevisionId": "rev-2"
                })),
        )
        .mount(&server)
        .await;

    // Session A commit rejected with 412 Precondition Failed
    Mock::given(method("PUT"))
        .and(path("/upload/session/update-a"))
        .and(header("If-Match", "\"etag-v1\""))
        .respond_with(ResponseTemplate::new(412).set_body_string("Precondition Failed"))
        .mount(&server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/drive/v3/files/pregen-id-1"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let client = DriveClient::with_bases(
        "test-token",
        format!("{}/drive/v3", server.uri()),
        format!("{}/upload/drive/v3", server.uri()),
    );

    let report = run_concurrency_probe(&client).await.unwrap();
    assert!(report.pregenerated_id_honored);
    assert!(report.stale_commit_rejected_412);
    assert!(report.server_enforced_cas);
    assert_eq!(report.concurrent_version, Some(2));
    assert_eq!(report.final_version, Some(2));
    assert!(report.cleaned_up);
}

#[tokio::test]
async fn concurrency_probe_detects_missing_server_cas_and_recommends_conflict_copy() {
    let server = MockServer::start().await;
    let create_session = format!("{}/upload/session/create-2", server.uri());
    let session_a = format!("{}/upload/session/update-a2", server.uri());
    let session_b = format!("{}/upload/session/update-b2", server.uri());

    Mock::given(method("GET"))
        .and(path("/drive/v3/files/generateIds"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ids": ["pregen-id-2"]
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/upload/drive/v3/files"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", create_session.as_str()))
        .mount(&server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/upload/session/create-2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"etag-v1\"")
                .set_body_json(json!({
                    "id": "pregen-id-2",
                    "name": "probe.txt",
                    "mimeType": "text/plain",
                    "version": "1"
                })),
        )
        .mount(&server)
        .await;

    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-2"))
        .and(header("If-Match", "\"etag-v1\""))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_a.as_str()))
        .mount(&server)
        .await;

    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-2"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_b.as_str()))
        .mount(&server)
        .await;

    Mock::given(method("PUT"))
        .and(path("/upload/session/update-b2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"etag-v2\"")
                .set_body_json(json!({
                    "id": "pregen-id-2",
                    "name": "probe.txt",
                    "mimeType": "text/plain",
                    "version": "2"
                })),
        )
        .mount(&server)
        .await;

    // Simulate Drive overwriting despite stale If-Match
    Mock::given(method("PUT"))
        .and(path("/upload/session/update-a2"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"etag-v3\"")
                .set_body_json(json!({
                    "id": "pregen-id-2",
                    "name": "probe.txt",
                    "mimeType": "text/plain",
                    "version": "3"
                })),
        )
        .mount(&server)
        .await;

    Mock::given(method("DELETE"))
        .and(path("/drive/v3/files/pregen-id-2"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let client = DriveClient::with_bases(
        "test-token",
        format!("{}/drive/v3", server.uri()),
        format!("{}/upload/drive/v3", server.uri()),
    );

    let report = run_concurrency_probe(&client).await.unwrap();
    assert!(!report.stale_commit_rejected_412);
    assert!(!report.server_enforced_cas);
    assert_eq!(report.final_version, Some(3));
    assert!(report.recommendation.contains("conflict-copy"));
    assert!(report.cleaned_up);
}
