use serde::Serialize;
use uuid::Uuid;

use crate::db::{ReplicaDb, ReplicaStats};
use crate::drive::{
    CreateFileMetadata, DriveApi, ListFilesParams, UpdateFileMetadata, UploadOutcome, UploadPayload,
};
use crate::error::Result;

#[derive(Debug, Clone, Serialize)]
pub struct SmokeProbeReport {
    pub account_email: String,
    pub display_name: Option<String>,
    pub quota_limit: Option<i64>,
    pub quota_usage: Option<i64>,
    pub user_start_page_token: String,
    pub shared_drives_discovered: usize,
    pub my_drive_sample_count: usize,
    pub shared_with_me_sample_count: usize,
    pub db_schema_version: i64,
    pub db_accounts: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConcurrencyProbeReport {
    pub pregenerated_id: String,
    pub pregenerated_id_honored: bool,
    pub initial_etag: Option<String>,
    pub initial_version: Option<i64>,
    pub initial_head_revision: Option<String>,
    pub concurrent_etag: Option<String>,
    pub concurrent_version: Option<i64>,
    pub concurrent_head_revision: Option<String>,
    pub stale_session_init_rejected: bool,
    pub stale_commit_rejected_412: bool,
    pub interleaved_revision_detected: bool,
    pub revision_count_after_race: usize,
    pub final_version: Option<i64>,
    pub server_enforced_cas: bool,
    pub cleaned_up: bool,
    pub recommendation: String,
}

/// Phase 0 smoke probe: verifies Drive v3 auth, `about.get`, `changes.getStartPageToken`,
/// `drives.list`, `files.list` (My Drive + Shared with me), and records the account in SQLite.
pub async fn run_smoke_probe(
    client: &dyn DriveApi,
    db: &mut ReplicaDb,
    account_id: &str,
) -> Result<SmokeProbeReport> {
    let about = client.about().await?;
    let quota_limit = about
        .storage_quota
        .as_ref()
        .and_then(|q| q.limit.as_deref())
        .and_then(|s| s.parse::<i64>().ok());
    let quota_usage = about
        .storage_quota
        .as_ref()
        .and_then(|q| q.usage.as_deref())
        .and_then(|s| s.parse::<i64>().ok());

    db.upsert_account(
        account_id,
        &about.user.email_address,
        about.user.display_name.as_deref(),
        None,
        quota_limit,
        quota_usage,
    )?;

    let start_token = client.get_start_page_token(None).await?;
    let my_drive_sample = client
        .list_files(&ListFilesParams {
            query: Some("trashed = false and 'me' in owners".into()),
            page_size: Some(25),
            ..Default::default()
        })
        .await?;
    let shared_drives = client.list_shared_drives(None).await?;
    let shared_with_me_sample = client
        .list_files(&ListFilesParams {
            query: Some("sharedWithMe and trashed = false".into()),
            page_size: Some(25),
            ..Default::default()
        })
        .await?;

    let stats: ReplicaStats = db.stats()?;
    Ok(SmokeProbeReport {
        account_email: about.user.email_address,
        display_name: about.user.display_name,
        quota_limit,
        quota_usage,
        user_start_page_token: start_token,
        shared_drives_discovered: shared_drives.drives.len(),
        my_drive_sample_count: my_drive_sample.files.len(),
        shared_with_me_sample_count: shared_with_me_sample.files.len(),
        db_schema_version: stats.schema_version,
        db_accounts: stats.accounts,
    })
}

/// Phase 0/3 concurrency probe:
/// 1. Pre-generates a Drive file ID (`files.generateIds`) and creates a temp probe file.
/// 2. Initiates resumable update session A with `If-Match: <v1 etag>`.
/// 3. Simulates Client B updating the file concurrently before session A commits.
/// 4. Commits session A and checks both HTTP 412 AND `revisions.list` for interleaved revisions.
/// 5. Always cleans up the temporary probe file.
pub async fn run_concurrency_probe(client: &dyn DriveApi) -> Result<ConcurrencyProbeReport> {
    let generated = client.generate_ids(1).await?;
    let pregenerated_id =
        generated
            .ids
            .into_iter()
            .next()
            .ok_or_else(|| crate::CoreError::DriveApi {
                status: 200,
                message: "files.generateIds returned empty list".into(),
            })?;

    let probe_name = format!("oxdrive-phase0-probe-{}.txt", Uuid::new_v4());
    let created = client
        .create_file_resumable(
            &CreateFileMetadata {
                id: Some(pregenerated_id.clone()),
                name: probe_name,
                mime_type: Some("text/plain".into()),
                parents: Vec::new(),
                modified_time: None,
            },
            "text/plain",
            UploadPayload::Bytes(b"v1-initial-body\n".to_vec()),
        )
        .await?;

    let file_id = created.file.id.clone();
    let pregenerated_id_honored = file_id == pregenerated_id;
    let initial_etag = created.etag.clone();
    let initial_version = created.file.parsed_version();
    let initial_head_revision = created.file.head_revision_id.clone();

    let session_a_result = client
        .initiate_update_resumable(
            &file_id,
            &UpdateFileMetadata::default(),
            "text/plain",
            b"v2-from-client-a\n".len() as u64,
            initial_etag.as_deref(),
        )
        .await?;

    let mut stale_session_init_rejected = false;
    let mut stale_commit_rejected_412 = false;
    let mut concurrent_etag = None;
    let mut concurrent_version = None;
    let mut concurrent_head_revision = None;
    let mut final_version = initial_version;
    let mut client_a_revision = None;

    match session_a_result {
        Err(_) => {
            stale_session_init_rejected = true;
        }
        Ok(session_a_uri) => {
            if let Ok(session_b_uri) = client
                .initiate_update_resumable(
                    &file_id,
                    &UpdateFileMetadata::default(),
                    "text/plain",
                    b"v2-from-client-b\n".len() as u64,
                    None,
                )
                .await?
                && let UploadOutcome::Committed(b_committed) = client
                    .commit_resumable_upload(
                        &session_b_uri,
                        "text/plain",
                        UploadPayload::Bytes(b"v2-from-client-b\n".to_vec()),
                        None,
                    )
                    .await?
            {
                concurrent_etag = b_committed.etag;
                concurrent_version = b_committed.file.parsed_version();
                concurrent_head_revision = b_committed.file.head_revision_id;
                final_version = concurrent_version;
            }

            match client
                .commit_resumable_upload(
                    &session_a_uri,
                    "text/plain",
                    UploadPayload::Bytes(b"v2-from-client-a\n".to_vec()),
                    initial_etag.as_deref(),
                )
                .await?
            {
                UploadOutcome::PreconditionFailed { .. } => {
                    stale_commit_rejected_412 = true;
                }
                UploadOutcome::Committed(a_committed) => {
                    final_version = a_committed.file.parsed_version();
                    client_a_revision = a_committed.file.head_revision_id;
                }
            }
        }
    }

    // Post-upload revision check per DESIGN.md Section 5.4:
    // verify whether Client B's interleaved revision is recoverable in revision history.
    let revisions = client
        .list_revisions(&file_id)
        .await
        .map(|r| r.revisions)
        .unwrap_or_default();
    let revision_count_after_race = revisions.len();
    let interleaved_revision_detected = match (&initial_head_revision, &client_a_revision) {
        (Some(base), Some(ours)) => revisions.iter().any(|r| r.id != *base && r.id != *ours),
        _ => false,
    };

    let cleaned_up = match client.delete_file_permanent(&file_id).await {
        Ok(()) => true,
        Err(_) => client.trash_file(&file_id).await.is_ok(),
    };

    let server_enforced_cas = stale_commit_rejected_412;
    let recommendation = if server_enforced_cas {
        "Drive rejected stale resumable commit with 412; ETag guard can act as an optimisation alongside revision checks.".into()
    } else if interleaved_revision_detected {
        "Drive did NOT enforce If-Match, and revisions.list preserved the interleaved revision: use pre-upload headRevisionId check + post-upload revisions.list conflict-copy recovery (DESIGN.md Section 5.4).".into()
    } else {
        "Drive did NOT enforce If-Match; default to pre-upload headRevisionId check + conservative conflict-copy uploads.".into()
    };

    Ok(ConcurrencyProbeReport {
        pregenerated_id,
        pregenerated_id_honored,
        initial_etag,
        initial_version,
        initial_head_revision,
        concurrent_etag,
        concurrent_version,
        concurrent_head_revision,
        stale_session_init_rejected,
        stale_commit_rejected_412,
        interleaved_revision_detected,
        revision_count_after_race,
        final_version,
        server_enforced_cas,
        cleaned_up,
        recommendation,
    })
}
