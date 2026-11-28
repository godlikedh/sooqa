use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use sooqa_api::{ApiSettings, ApiState, router};
use sooqa_inbox::{IngestSubmission, IngestSubmissionInput, SubmittedVia};
use sooqa_persistence::Database;
use tower::ServiceExt;
use uuid::Uuid;

fn app(database: &Database) -> Router {
    router(
        ApiSettings::default(),
        ApiState::new(database.inbox(), "test-api-token", database.library(), database.publisher()),
    )
}

async fn call(
    app: &Router,
    method: &str,
    path: &str,
    body: Value,
    auth: bool,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header("x-request-id", "ingest-retry-test");
    if auth {
        request = request.header("authorization", "Bearer test-api-token");
    }
    let response =
        app.clone().oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
    assert_eq!(response.headers()["x-request-id"], "ingest-retry-test");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn failed_ingest(database: &Database, code: &str, message: &str) -> Uuid {
    let ingest = database
        .inbox()
        .create_ingest(
            IngestSubmission::try_new(IngestSubmissionInput::new(
                format!("https://example.test/{}.mp4", Uuid::new_v4()),
                SubmittedVia::Api,
            ))
            .unwrap(),
        )
        .await
        .unwrap()
        .ingest;
    sqlx::query("UPDATE ingests SET state='failed_terminal', error_code=$2, error_message=$3, completed_at=now(), updated_at=clock_timestamp() WHERE id=$1")
        .bind(ingest.id).bind(code).bind(message).execute(database.pool()).await.unwrap();
    sqlx::query(
        "UPDATE queue.jobs SET state='failed', completed_at=now() WHERE payload->>'ingest_id'=$1",
    )
    .bind(ingest.id.to_string())
    .execute(database.pool())
    .await
    .unwrap();
    ingest.id
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn admin_retries_eligible_ingest_once_with_a_revision_fence(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);
    let app = app(&database);
    let id = failed_ingest(
        &database,
        "two_ch_mirrors_exhausted",
        "all 2ch mirrors failed (2ch.org=dns_resolution, 2ch.su=dns_resolution, 2ch.life=upstream_http_status:403)",
    )
    .await;
    let original = database.inbox().find(id).await.unwrap().unwrap();
    let (_, list) = call(&app, "GET", "/api/v1/ingests", Value::Null, true).await;
    assert_eq!(list["items"][0]["can_retry"], true);
    let body = json!({"expected_updated_at": list["items"][0]["updated_at"]});
    let path = format!("/api/v1/ingests/{id}/retry");
    let (status, result) = call(&app, "POST", &path, body.clone(), true).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(result["id"], id.to_string());
    assert_eq!(result["status"], "queued");
    let fresh = database.inbox().find(id).await.unwrap().unwrap();
    assert_ne!(fresh.workspace_id, original.workspace_id);
    assert_eq!(fresh.source_url, original.source_url);
    let (status, result) = call(&app, "POST", &path, body, true).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(result["error"]["code"], "ingest_changed");
    let (_, list) = call(&app, "GET", "/api/v1/ingests", Value::Null, true).await;
    assert_eq!(list["items"][0]["can_retry"], false);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM queue.jobs WHERE payload->>'ingest_id'=$1 AND kind='inspect_source' AND state='queued'")
        .bind(id.to_string()).fetch_one(database.pool()).await.unwrap();
    assert_eq!(count, 1);
}

#[sqlx::test(migrations = "../../migrations")]
#[ignore = "requires PostgreSQL"]
async fn retry_rejects_unauthorized_invalid_missing_and_permanent_requests(pool: sqlx::PgPool) {
    let database = Database::from_pool(pool);
    let app = app(&database);
    let id = failed_ingest(&database, "unsupported_source", "unsupported media").await;
    let (_, list) = call(&app, "GET", "/api/v1/ingests", Value::Null, true).await;
    assert_eq!(list["items"][0]["can_retry"], false);
    let body = json!({"expected_updated_at": list["items"][0]["updated_at"]});
    let path = format!("/api/v1/ingests/{id}/retry");
    assert_eq!(call(&app, "POST", &path, body.clone(), false).await.0, StatusCode::UNAUTHORIZED);
    for invalid in [
        json!({}),
        json!({"expected_updated_at":"invalid"}),
        json!({"expected_updated_at": list["items"][0]["updated_at"], "force": true}),
    ] {
        assert_eq!(call(&app, "POST", &path, invalid, true).await.0, StatusCode::BAD_REQUEST);
    }
    let (status, result) = call(&app, "POST", &path, body.clone(), true).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(result["error"]["code"], "ingest_retry_not_allowed");
    let missing = format!("/api/v1/ingests/{}/retry", Uuid::new_v4());
    assert_eq!(call(&app, "POST", &missing, body, true).await.0, StatusCode::NOT_FOUND);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM queue.jobs WHERE payload->>'ingest_id'=$1 AND state='queued'",
    )
    .bind(id.to_string())
    .fetch_one(database.pool())
    .await
    .unwrap();
    assert_eq!(count, 0);
}
