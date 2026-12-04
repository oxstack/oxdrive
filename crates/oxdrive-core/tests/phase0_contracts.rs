use chrono::{Duration, Utc};
use oxdrive_core::auth::{MemoryTokenStore, OAuthClient, TokenSet, TokenStore};
use oxdrive_core::config::OAuthClientConfig;
use oxdrive_core::db::ReplicaDb;
use oxdrive_core::drive::{DriveApi, DriveClient};
use oxdrive_core::fake_drive::{FakeDrive, FaultConfig};
use oxdrive_core::probe::{run_concurrency_probe, run_smoke_probe};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn smoke_probe_against_wiremock_http_client() {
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
                    "sha256Checksum": "deadbeef",
                    "version": "12",
                    "headRevisionId": "rev-9",
                    "trashed": false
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
                    "trashed": false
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
    assert_eq!(report.my_drive_sample_count, 1);
    assert_eq!(report.shared_with_me_sample_count, 1);
    assert_eq!(report.db_schema_version, 9);
    assert_eq!(report.db_accounts, 1);

    let acct = db.get_account("default").unwrap().unwrap();
    assert_eq!(acct.email, "oscar@example.com");
}

#[tokio::test]
async fn fake_drive_supports_change_feed_fault_injection_and_no_cas_revision_recovery() {
    let fake = FakeDrive::new("sim@oxstack.eu");
    fake.add_shared_drive("sd-1", "Core Team");
    let token_before = fake.get_start_page_token(None).await.unwrap();

    let seeded = fake.seed_file(
        None,
        "notes.md",
        "text/markdown",
        vec!["root".into()],
        "hello world",
        false,
    );
    fake.seed_file(
        None,
        "shared.pdf",
        "application/pdf",
        vec![],
        "pdf-bytes",
        true,
    );

    // Smoke probe works identically over FakeDrive via DriveApi trait.
    let mut db = ReplicaDb::open_in_memory().unwrap();
    let smoke = run_smoke_probe(&fake, &mut db, "default").await.unwrap();
    assert_eq!(smoke.account_email, "sim@oxstack.eu");
    assert_eq!(smoke.shared_drives_discovered, 1);
    assert_eq!(smoke.my_drive_sample_count, 1);
    assert_eq!(smoke.shared_with_me_sample_count, 1);

    // Change feed replays events after token_before.
    let changes = fake.list_changes(&token_before, None).await.unwrap();
    assert_eq!(changes.changes.len(), 2);

    // Injected download fault returns an error, never empty bytes (Invariant 7).
    fake.set_faults(FaultConfig {
        enforce_if_match: false,
        fail_next_downloads: 1,
        ..Default::default()
    });
    assert!(fake.download_file(&seeded.id).await.is_err());
    assert_eq!(
        fake.download_file(&seeded.id).await.unwrap().as_ref(),
        b"hello world"
    );

    // Concurrency probe under realistic no-CAS mode detects the interleaved revision via revisions.list!
    let race = run_concurrency_probe(&fake).await.unwrap();
    assert!(race.pregenerated_id_honored);
    assert!(!race.server_enforced_cas);
    assert!(race.interleaved_revision_detected);
    assert_eq!(race.revision_count_after_race, 3);
    assert!(race.cleaned_up);

    // Concurrency probe when server enforces If-Match detects 412 CAS.
    fake.set_faults(FaultConfig {
        enforce_if_match: true,
        ..Default::default()
    });
    let cas = run_concurrency_probe(&fake).await.unwrap();
    assert!(cas.server_enforced_cas);
    assert!(cas.stale_commit_rejected_412);
    assert!(cas.cleaned_up);
}

#[tokio::test]
async fn concurrency_probe_http_client_detects_412() {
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

    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-1"))
        .and(header("If-Match", "\"etag-v1\""))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_a.as_str()))
        .mount(&server)
        .await;

    Mock::given(method("PATCH"))
        .and(path("/upload/drive/v3/files/pregen-id-1"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", session_b.as_str()))
        .mount(&server)
        .await;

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

    Mock::given(method("PUT"))
        .and(path("/upload/session/update-a"))
        .and(header("If-Match", "\"etag-v1\""))
        .respond_with(ResponseTemplate::new(412).set_body_string("Precondition Failed"))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/drive/v3/files/pregen-id-1/revisions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "revisions": [
                { "id": "rev-1" },
                { "id": "rev-2" }
            ]
        })))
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
    assert_eq!(report.revision_count_after_race, 2);
    assert!(report.cleaned_up);
}

#[tokio::test]
async fn oauth_invalid_grant_on_refresh_explains_testing_status_expiry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": "invalid_grant",
            "error_description": "Token has been expired or revoked."
        })))
        .mount(&server)
        .await;

    let oauth = OAuthClient::with_endpoints(
        OAuthClientConfig {
            client_id: "cid".into(),
            client_secret: None,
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
                access_token: "expired".into(),
                refresh_token: Some("old-refresh".into()),
                token_type: "Bearer".into(),
                scope: None,
                expires_at: Utc::now() - Duration::seconds(30),
            },
        )
        .unwrap();

    let err = oauth.valid_token(&store, "default").await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("invalid_grant"));
    assert!(msg.contains("7 days"));
    assert!(msg.contains("In production"));
}

#[tokio::test]
async fn drive_client_retries_429_and_503_and_streams_upload_from_file() {
    let server = MockServer::start().await;

    // First two attempts return 429 (with Retry-After: 0) and 503; third succeeds!
    Mock::given(method("GET"))
        .and(path("/drive/v3/changes/startPageToken"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/drive/v3/changes/startPageToken"))
        .respond_with(ResponseTemplate::new(503).set_body_string("temporary outage"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/drive/v3/changes/startPageToken"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "startPageToken": "tok-after-retry"
        })))
        .mount(&server)
        .await;

    let upload_uri = format!("{}/upload/session/stream-1", server.uri());
    Mock::given(method("POST"))
        .and(path("/upload/drive/v3/files"))
        .respond_with(ResponseTemplate::new(200).insert_header("Location", upload_uri.as_str()))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/upload/session/stream-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "streamed-file-1",
            "name": "streamed.bin",
            "mimeType": "application/octet-stream",
            "version": "1",
            "headRevisionId": "rev-1"
        })))
        .mount(&server)
        .await;

    let client = DriveClient::with_bases(
        "test-token",
        format!("{}/drive/v3", server.uri()),
        format!("{}/upload/drive/v3", server.uri()),
    );
    let token = client.get_start_page_token(None).await.unwrap();
    assert_eq!(token, "tok-after-retry");

    // Stream upload directly from a file on disk (no Vec<u8> buffering!).
    let tmp = tempfile::tempdir().unwrap();
    let file_path = tmp.path().join("payload.bin");
    std::fs::write(&file_path, b"streamed from disk!").unwrap();
    let created = client
        .create_file_resumable(
            &oxdrive_core::drive::CreateFileMetadata {
                id: None,
                name: "streamed.bin".into(),
                mime_type: Some("application/octet-stream".into()),
                parents: Vec::new(),
                modified_time: None,
            },
            "application/octet-stream",
            oxdrive_core::drive::UploadPayload::File(file_path),
        )
        .await
        .unwrap();
    assert_eq!(created.file.id, "streamed-file-1");
}

#[tokio::test]
async fn update_checker_parses_latest_release_and_matches_platform_asset() {
    let server = MockServer::start().await;
    let asset_name = oxdrive_core::update::platform_asset_name();

    Mock::given(method("GET"))
        .and(path("/releases/latest"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tag_name": "v0.2.0",
            "html_url": "https://github.com/oxstack/oxdrive/releases/tag/v0.2.0",
            "draft": false,
            "prerelease": false,
            "assets": [
                {
                    "name": asset_name,
                    "browser_download_url": "https://example.invalid/oxdrive.tar.gz"
                },
                {
                    "name": "SHA256SUMS",
                    "browser_download_url": "https://example.invalid/SHA256SUMS"
                }
            ]
        })))
        .mount(&server)
        .await;

    let url = format!("{}/releases/latest", server.uri());
    let newer = oxdrive_core::update::check_latest_release_from(&url, "0.1.0")
        .await
        .unwrap()
        .expect("0.2.0 must be newer than 0.1.0");
    assert_eq!(newer.tag, "v0.2.0");
    assert_eq!(newer.version, "0.2.0");
    assert_eq!(
        newer.asset_url.as_deref(),
        Some("https://example.invalid/oxdrive.tar.gz")
    );
    assert_eq!(
        newer.checksums_url.as_deref(),
        Some("https://example.invalid/SHA256SUMS")
    );

    // Same version returns None.
    assert!(
        oxdrive_core::update::check_latest_release_from(&url, "0.2.0")
            .await
            .unwrap()
            .is_none()
    );
}
