use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use crate::db::{ReplicaDb, ReplicaStats, ScopeCursor};
use crate::drive::{
    CreateFileMetadata, DriveClient, ListFilesParams, UpdateFileMetadata, UploadOutcome,
};
use crate::error::Result;
use crate::model::ScopeKind;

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
    pub db_accounts: i64,
    pub db_scopes: i64,
    pub db_items: i64,
    pub db_latest_change_seq: i64,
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
    pub stale_session_init_rejected: bool,
    pub stale_commit_rejected_412: bool,
    pub final_version: Option<i64>,
    pub server_enforced_cas: bool,
    pub cleaned_up: bool,
    pub recommendation: String,
}

/// Phase 0 smoke probe: verifies Drive v3 auth, `about.get`, `changes.getStartPageToken`,
/// `drives.list`, `files.list` (My Drive + Shared with me), and seeds the all-scope SQLite replica.
pub async fn run_smoke_probe(
    client: &DriveClient,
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

    // Capture startPageToken BEFORE crawling so no delta is missed.
    let start_token = client.get_start_page_token(None).await?;

    let my_drive_scope = format!("{account_id}:my_drive");
    db.ensure_scope(
        account_id,
        &my_drive_scope,
        ScopeKind::MyDrive,
        None,
        Some("My Drive"),
    )?;
    db.save_cursor(&ScopeCursor {
        scope_key: my_drive_scope.clone(),
        start_page_token: Some(start_token.clone()),
        next_page_token: None,
        bootstrap_state: "probe_sampled".into(),
        last_synced_at: Some(Utc::now()),
    })?;

    let my_drive_sample = client
        .list_files(&ListFilesParams {
            query: Some("trashed = false and 'me' in owners".into()),
            page_size: Some(25),
            ..Default::default()
        })
        .await?;
    for file in &my_drive_sample.files {
        db.upsert_remote_file(account_id, &my_drive_scope, file)?;
    }

    let shared_drives = client.list_shared_drives(None).await?;
    for sd in &shared_drives.drives {
        let scope_key = format!("{account_id}:shared_drive:{}", sd.id);
        db.ensure_scope(
            account_id,
            &scope_key,
            ScopeKind::SharedDrive,
            Some(&sd.id),
            Some(&sd.name),
        )?;
        let sd_token = client.get_start_page_token(Some(&sd.id)).await?;
        db.save_cursor(&ScopeCursor {
            scope_key,
            start_page_token: Some(sd_token),
            next_page_token: None,
            bootstrap_state: "discovered".into(),
            last_synced_at: Some(Utc::now()),
        })?;
    }

    let shared_with_me_scope = format!("{account_id}:shared_with_me");
    db.ensure_scope(
        account_id,
        &shared_with_me_scope,
        ScopeKind::SharedWithMe,
        None,
        Some("Shared with me"),
    )?;
    let shared_with_me_sample = client
        .list_files(&ListFilesParams {
            query: Some("sharedWithMe and trashed = false".into()),
            page_size: Some(25),
            ..Default::default()
        })
        .await?;
    for file in &shared_with_me_sample.files {
        db.upsert_remote_file(account_id, &shared_with_me_scope, file)?;
    }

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
        db_accounts: stats.accounts,
        db_scopes: stats.scopes,
        db_items: stats.items,
        db_latest_change_seq: stats.latest_change_seq,
    })
}

/// Phase 0 concurrency probe:
/// 1. Pre-generates a Drive file ID (`files.generateIds`) and creates a temp probe file.
/// 2. Initiates resumable update session A with `If-Match: <v1 etag>`.
/// 3. Simulates Client B updating the file concurrently before session A commits.
/// 4. Commits session A and observes whether Drive rejects with HTTP 412 or overwrites.
/// 5. Always cleans up the temporary probe file.
pub async fn run_concurrency_probe(client: &DriveClient) -> Result<ConcurrencyProbeReport> {
    let generated = client.generate_ids(1).await?;
    let pregenerated_id = generated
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
            },
            "text/plain",
            b"v1-initial-body\n".to_vec(),
        )
        .await?;

    let file_id = created.file.id.clone();
    let pregenerated_id_honored = file_id == pregenerated_id;
    let initial_etag = created.etag.clone();
    let initial_version = created.file.parsed_version();
    let initial_head_revision = created.file.head_revision_id.clone();

    // Client A opens a resumable update session against v1's ETag.
    let session_a_result = client
        .initiate_update_resumable(
            &file_id,
            &UpdateFileMetadata::default(),
            "text/plain",
            b"v2-from-client-a\n".len(),
            initial_etag.as_deref(),
        )
        .await?;

    let mut stale_session_init_rejected = false;
    let mut stale_commit_rejected_412 = false;
    let mut concurrent_etag = None;
    let mut concurrent_version = None;
    let mut final_version = initial_version;

    match session_a_result {
        Err(_) => {
            stale_session_init_rejected = true;
        }
        Ok(session_a_uri) => {
            // Client B updates the file before Client A commits its bytes.
            if let Ok(session_b_uri) = client
                .initiate_update_resumable(
                    &file_id,
                    &UpdateFileMetadata::default(),
                    "text/plain",
                    b"v2-from-client-b\n".len(),
                    None,
                )
                .await?
                && let UploadOutcome::Committed(b_committed) = client
                    .commit_resumable_upload(
                        &session_b_uri,
                        "text/plain",
                        b"v2-from-client-b\n".to_vec(),
                        None,
                    )
                    .await?
            {
                concurrent_etag = b_committed.etag;
                concurrent_version = b_committed.file.parsed_version();
                final_version = concurrent_version;
            }

            // Now Client A attempts to commit with v1's stale ETag.
            match client
                .commit_resumable_upload(
                    &session_a_uri,
                    "text/plain",
                    b"v2-from-client-a\n".to_vec(),
                    initial_etag.as_deref(),
                )
                .await?
            {
                UploadOutcome::PreconditionFailed { .. } => {
                    stale_commit_rejected_412 = true;
                }
                UploadOutcome::Committed(a_committed) => {
                    final_version = a_committed.file.parsed_version();
                }
            }
        }
    }

    let cleaned_up = match client.delete_file_permanent(&file_id).await {
        Ok(()) => true,
        Err(_) => client.trash_file(&file_id).await.is_ok(),
    };

    let server_enforced_cas = stale_commit_rejected_412;
    let recommendation = if server_enforced_cas {
        "Drive rejected stale resumable commit with 412; safe to use ETag-guarded updates with conflict fallback.".into()
    } else {
        "Drive did NOT enforce If-Match on resumable commit; default to pre-upload headRevisionId check + conservative conflict-copy uploads when concurrent edits are suspected.".into()
    };

    Ok(ConcurrencyProbeReport {
        pregenerated_id,
        pregenerated_id_honored,
        initial_etag,
        initial_version,
        initial_head_revision,
        concurrent_etag,
        concurrent_version,
        stale_session_init_rejected,
        stale_commit_rejected_412,
        final_version,
        server_enforced_cas,
        cleaned_up,
        recommendation,
    })
}
