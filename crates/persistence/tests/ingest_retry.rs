use serde_json::{Value, json};
use sooqa_inbox::{
    AssetNormalization, DuplicateDecisionData, DuplicateDecisionKind, IngestData,
    IngestFinalization, IngestProbe, IngestSourceData, IngestStatus, IngestSubmission,
    IngestSubmissionInput, SourceDownload, SourceInspection, SourceMediaKind, SubmittedVia,
    TelegramSubmissionInput,
};
use sooqa_jobs::{JobCommand, JobType, NewJob};
use sooqa_persistence::{Database, InboxRepositoryError};
use sooqa_publisher::NewChannel;
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

async fn failed_url_ingest(
    database: &Database,
    suffix: &str,
    error_code: &str,
    error_message: &str,
) -> sooqa_inbox::Ingest {
    let ingest = database
        .inbox()
        .create_ingest(
            IngestSubmission::try_new(IngestSubmissionInput::new(
                format!("https://example.test/retry-{suffix}.webm"),
                SubmittedVia::Api,
            ))
            .unwrap(),
        )
        .await
        .unwrap()
        .ingest;
    sqlx::query(
        "UPDATE ingests SET state = 'failed_terminal', error_code = $2, error_message = $3, completed_at = now(), updated_at = now() WHERE id = $1",
    )
    .bind(ingest.id)
    .bind(error_code)
    .bind(error_message)
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "UPDATE queue.jobs SET state = 'failed', attempt_count = max_attempts, error_class = $2, error_message = $3, completed_at = now(), updated_at = now() WHERE kind = 'inspect_source' AND payload->>'ingest_id' = $1",
    )
    .bind(ingest.id.to_string())
    .bind(error_code)
    .bind(error_message)
    .execute(database.pool())
    .await
    .unwrap();
    database.inbox().find(ingest.id).await.unwrap().unwrap()
}

async fn set_pipeline_artifacts(database: &Database, ingest: &sooqa_inbox::Ingest) {
    let mut data = ingest.input_data().unwrap();
    data.inspection = Some(SourceInspection {
        adapter: "direct_http".to_owned(),
        source_url: ingest.source_url.clone(),
        resolved_url: None,
        media_kind: SourceMediaKind::Video,
        mime_type: Some("video/webm".to_owned()),
        content_length_bytes: Some(10),
        title: None,
        metadata: json!({}),
    });
    data.download = Some(SourceDownload {
        bytes: 10,
        mime_type: Some("video/webm".to_owned()),
        media_kind: SourceMediaKind::Video,
        selected_format: None,
    });
    data.probe = Some(IngestProbe::from_value(json!({"streams": []})));
    data.probed_media_kind = Some(SourceMediaKind::Video);
    data.normalization = Some(AssetNormalization {
        local_work_path: "/workspace/normalized/canonical.mp4".to_owned(),
        file_size_bytes: 10,
        sha256: "ab".repeat(32),
        media_kind: SourceMediaKind::Video,
        profile_version: Some("canonical_video_v3".to_owned()),
        mime_type: Some("video/mp4".to_owned()),
        container: Some("mp4".to_owned()),
        video_codec: Some("h264".to_owned()),
        audio_codec: None,
        width: Some(16),
        height: Some(16),
        duration_ms: Some(1_000),
        bit_rate: Some(100),
        thumbnail: None,
    });
    data.finalization = Some(IngestFinalization { media_id: Uuid::now_v7() });
    data.duplicate_decision = Some(DuplicateDecisionData {
        version: 1,
        kind: DuplicateDecisionKind::Accepted,
        media_id: Uuid::now_v7(),
    });
    sqlx::query("UPDATE ingests SET input_json = $2 WHERE id = $1")
        .bind(ingest.id)
        .bind(data.encode().unwrap())
        .execute(database.pool())
        .await
        .unwrap();
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn retry_restarts_from_a_fresh_workspace_and_preserves_old_job_history(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);
    let ingest = failed_url_ingest(
        &database,
        "fresh-generation",
        "two_ch_mirrors_exhausted",
        "all 2ch mirrors failed (2ch.org=dns_resolution, 2ch.su=upstream_http_status:404, 2ch.life=upstream_http_status:403)",
    )
    .await;
    let original_revision = ingest.updated_at;
    let original_workspace_id = ingest.workspace_id;
    set_pipeline_artifacts(&database, &ingest).await;

    let normalized = database
        .jobs()
        .enqueue(
            NewJob::normalize_asset(ingest.id)
                .dedupe_key(format!("ingest:{}:normalize_asset:v1", ingest.id)),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE queue.jobs SET state = 'succeeded', completed_at = now() WHERE id = $1")
        .bind(normalized.id)
        .execute(database.pool())
        .await
        .unwrap();

    let cleanup_key = format!("ingest:{}:cleanup_workspace:v1:{original_workspace_id}", ingest.id);
    let cleanup_run_at = OffsetDateTime::now_utc() + Duration::days(1);
    let cleanup = database
        .jobs()
        .enqueue(
            NewJob::cleanup_workspace(ingest.id, original_workspace_id)
                .run_at(cleanup_run_at)
                .dedupe_key(cleanup_key.clone()),
        )
        .await
        .unwrap();

    let before = database.inbox().list_admin(50, None).await.unwrap();
    assert!(before.items.iter().find(|item| item.id == ingest.id).unwrap().can_retry);

    let retried = database
        .inbox()
        .retry_failed_ingest(ingest.id, original_revision)
        .await
        .expect("known transient failure should be safely retryable");
    assert_eq!(retried.status, IngestStatus::Queued);
    assert_ne!(retried.workspace_id, original_workspace_id);
    assert_eq!(retried.media_id, None);
    assert_eq!(retried.error_code, None);
    assert_eq!(retried.error_message, None);
    assert_eq!(retried.completed_at, None);
    assert!(retried.updated_at > original_revision);
    let retried_data = retried.input_data().unwrap();
    assert_eq!(retried_data.source.url.as_deref(), Some(retried.source_url.as_str()));
    assert!(retried_data.inspection.is_none());
    assert!(retried_data.download.is_none());
    assert!(retried_data.probe.is_none());
    assert!(retried_data.probed_media_kind.is_none());
    assert!(retried_data.normalization.is_none());
    assert!(retried_data.finalization.is_none());
    assert!(retried_data.duplicate_decision.is_none());

    let pipeline_history: Vec<(String, Option<String>, String, Option<String>)> = sqlx::query_as(
        "SELECT kind, dedupe_key, state, error_class FROM queue.jobs WHERE payload->>'ingest_id' = $1 AND kind IN ('inspect_source', 'normalize_asset') ORDER BY kind, id",
    )
    .bind(ingest.id.to_string())
    .fetch_all(database.pool())
    .await
    .unwrap();
    assert_eq!(pipeline_history.len(), 3, "failed, succeeded, and new jobs remain visible");
    assert_eq!(
        pipeline_history
            .iter()
            .filter(|(_, key, state, _)| key.is_none() && state == "failed")
            .count(),
        1,
        "the failed job remains in history with its dedupe key retired"
    );
    assert_eq!(
        pipeline_history
            .iter()
            .filter(|(_, key, state, _)| key.is_none() && state == "succeeded")
            .count(),
        1,
        "a completed stage history row remains after its key is retired"
    );
    assert_eq!(
        pipeline_history
            .iter()
            .filter(|(kind, key, state, _)| {
                kind == "inspect_source"
                    && key.as_deref()
                        == Some(format!("ingest:{}:inspect_source:v1", ingest.id).as_str())
                    && state == "queued"
            })
            .count(),
        1,
        "the fresh inspect job owns the normal dedupe key"
    );
    assert!(
        pipeline_history.iter().any(|(kind, _, state, class)| {
            kind == "inspect_source"
                && state == "failed"
                && class.as_deref() == Some("two_ch_mirrors_exhausted")
        }),
        "the original terminal error remains on its history row"
    );

    let cleanup_payload: Value = sqlx::query_scalar("SELECT payload FROM queue.jobs WHERE id = $1")
        .bind(cleanup.id)
        .fetch_one(database.pool())
        .await
        .unwrap();
    let cleanup_command =
        JobCommand::from_payload(JobType::CleanupWorkspace, cleanup_payload).unwrap();
    assert!(
        matches!(cleanup_command, JobCommand::CleanupWorkspace(payload) if payload.workspace_id == original_workspace_id)
    );
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>("SELECT dedupe_key FROM queue.jobs WHERE id = $1")
            .bind(cleanup.id)
            .fetch_one(database.pool())
            .await
            .unwrap(),
        Some(cleanup_key)
    );

    let stale = database.inbox().retry_failed_ingest(ingest.id, original_revision).await;
    assert!(matches!(stale, Err(InboxRepositoryError::RetryConflict)));
    let after = database.inbox().list_admin(50, None).await.unwrap();
    assert!(!after.items.iter().find(|item| item.id == ingest.id).unwrap().can_retry);
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_manual_retries_have_one_revision_fenced_winner(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);
    let ingest = failed_url_ingest(
        &database,
        "concurrent",
        "dns_resolution",
        "temporary DNS resolution failure",
    )
    .await;
    let inbox_a = database.inbox();
    let inbox_b = database.inbox();
    let revision = ingest.updated_at;
    let (first, second) = tokio::join!(
        inbox_a.retry_failed_ingest(ingest.id, revision),
        inbox_b.retry_failed_ingest(ingest.id, revision),
    );
    let success_count =
        [first.is_ok(), second.is_ok()].into_iter().filter(|result| *result).count();
    assert_eq!(success_count, 1);
    assert!(matches!(
        (first, second),
        (Err(InboxRepositoryError::RetryConflict), Ok(_))
            | (Ok(_), Err(InboxRepositoryError::RetryConflict))
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM queue.jobs WHERE kind = 'inspect_source' AND payload->>'ingest_id' = $1 AND state = 'queued'",
        )
        .bind(ingest.id.to_string())
        .fetch_one(database.pool())
        .await
        .unwrap(),
        1,
        "a racing repeated click must not enqueue duplicate pipeline work"
    );
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn telegram_retry_preserves_its_durable_file_and_queues_probe(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);
    let source = IngestSourceData {
        telegram_file_id: Some("durable-telegram-file".to_owned()),
        telegram_file_unique_id: Some("durable-unique-file".to_owned()),
        media_kind: Some(SourceMediaKind::Video),
        ..IngestSourceData::default()
    };
    let data = IngestData::new(source);
    let submission = IngestSubmission::try_new_telegram(TelegramSubmissionInput {
        source_reference: "telegram://42/99".to_owned(),
        submitted_via: SubmittedVia::TelegramBot,
        original_input: data.encode().unwrap(),
        supplied_caption: None,
        idempotency_key: Some(format!("telegram-retry:{}", Uuid::now_v7())),
    })
    .unwrap();
    let ingest = database.inbox().create_ingest(submission).await.unwrap().ingest;
    sqlx::query(
        "UPDATE ingests SET state = 'failed_terminal', error_code = 'telegram_source_download_transient', error_message = 'Telegram API request failed: retry after 30 seconds', completed_at = now(), updated_at = now() WHERE id = $1",
    )
    .bind(ingest.id)
    .execute(database.pool())
    .await
    .unwrap();
    sqlx::query(
        "UPDATE queue.jobs SET state = 'failed', attempt_count = max_attempts, error_class = 'telegram_source_download_transient', error_message = 'Telegram API request failed: retry after 30 seconds', completed_at = now(), updated_at = now() WHERE kind = 'probe_asset' AND payload->>'ingest_id' = $1",
    )
    .bind(ingest.id.to_string())
    .execute(database.pool())
    .await
    .unwrap();
    let failed = database.inbox().find(ingest.id).await.unwrap().unwrap();
    assert!(failed.can_retry());

    let retried = database
        .inbox()
        .retry_failed_ingest(failed.id, failed.updated_at)
        .await
        .expect("Telegram file IDs are durable source references");
    assert_eq!(retried.status, IngestStatus::Queued);
    let retried_source = retried.input_data().unwrap().source;
    assert_eq!(retried_source.telegram_file_id.as_deref(), Some("durable-telegram-file"));
    assert_eq!(retried_source.telegram_file_unique_id.as_deref(), Some("durable-unique-file"));
    assert_eq!(retried_source.media_kind, Some(SourceMediaKind::Video));

    let probe_key = format!("ingest:{}:probe_asset:v1", ingest.id);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM queue.jobs WHERE kind = 'probe_asset' AND payload->>'ingest_id' = $1 AND state = 'queued' AND dedupe_key = $2",
        )
        .bind(ingest.id.to_string())
        .bind(probe_key)
        .fetch_one(database.pool())
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM queue.jobs WHERE kind = 'inspect_source' AND payload->>'ingest_id' = $1",
        )
        .bind(ingest.id.to_string())
        .fetch_one(database.pool())
        .await
        .unwrap(),
        0,
        "Telegram retry resumes at probe_asset instead of URL inspection"
    );
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn retry_list_and_command_exclude_ambiguous_or_live_work(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);

    let deterministic = failed_url_ingest(
        &database,
        "deterministic",
        "normalize",
        "ffmpeg exited unsuccessfully with status Some(1): invalid statistics",
    )
    .await;
    let denied =
        database.inbox().retry_failed_ingest(deterministic.id, deterministic.updated_at).await;
    assert!(matches!(denied, Err(InboxRepositoryError::RetryNotAllowed(_))));

    let all_http_rejections = failed_url_ingest(
        &database,
        "all-http-rejections",
        "two_ch_mirrors_exhausted",
        "all 2ch mirrors failed (2ch.org=upstream_http_status:403, 2ch.su=upstream_http_status:404, 2ch.life=upstream_http_status:403)",
    )
    .await;
    let live = failed_url_ingest(
        &database,
        "active-job",
        "dns_resolution",
        "temporary DNS resolution failure",
    )
    .await;
    database
        .jobs()
        .enqueue(
            NewJob::inspect_source(live.id).dedupe_key(format!("test-live-inspect:{}", live.id)),
        )
        .await
        .unwrap();

    let with_post = failed_url_ingest(
        &database,
        "post-exists",
        "dns_resolution",
        "temporary DNS resolution failure",
    )
    .await;
    let media_id =
        sqlx::query_scalar::<_, Uuid>("INSERT INTO media (kind) VALUES ('video') RETURNING id")
            .fetch_one(database.pool())
            .await
            .unwrap();
    let channel = database
        .publisher()
        .create_channel(
            NewChannel::try_new(format!("retry-{}", Uuid::now_v7()), -1003971399001).unwrap(),
        )
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO posts (media_id, channel_id, origin_ingest_id, state) VALUES ($1, $2, $3, 'unknown')",
    )
    .bind(media_id)
    .bind(channel.id)
    .bind(with_post.id)
    .execute(database.pool())
    .await
    .unwrap();

    let with_media = failed_url_ingest(
        &database,
        "storage-effect",
        "dns_resolution",
        "temporary DNS resolution failure",
    )
    .await;
    sqlx::query("UPDATE ingests SET media_id = $2 WHERE id = $1")
        .bind(with_media.id)
        .bind(media_id)
        .execute(database.pool())
        .await
        .unwrap();

    let page = database.inbox().list_admin(50, None).await.unwrap();
    let can_retry = |id| page.items.iter().find(|item| item.id == id).unwrap().can_retry;
    assert!(!can_retry(deterministic.id));
    assert!(!can_retry(all_http_rejections.id));
    assert!(!can_retry(live.id), "a live job blocks a second retry");
    assert!(!can_retry(with_post.id), "an existing unknown post blocks retry");
    assert!(!can_retry(with_media.id), "a media/storage effect blocks ingest retry");

    for ingest in [&live, &with_post, &with_media] {
        let error =
            database.inbox().retry_failed_ingest(ingest.id, ingest.updated_at).await.unwrap_err();
        assert!(matches!(error, InboxRepositoryError::RetryNotAllowed(_)));
    }
}
