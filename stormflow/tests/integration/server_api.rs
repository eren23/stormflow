//! Integration tests for the StormFlow HTTP server API.
//!
//! Tests the REST endpoints: submit, list, inspect, cancel, manual checkpoint,
//! and invalid SQL handling.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use stormflow_engine::dag::ExecutionDag;
use stormflow_server::http_api::{router, AppState, HealthResponse};
use stormflow_server::job_manager::JobManager;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn test_app() -> axum::Router {
    let mgr = Arc::new(JobManager::new());
    router(mgr)
}

fn test_app_with_state() -> (axum::Router, AppState) {
    let mgr = Arc::new(JobManager::new());
    let app = router(mgr.clone());
    (app, mgr)
}

fn json_request(method: &str, uri: &str, body: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    builder
        .body(body.map(|b| Body::from(b.to_string())).unwrap_or(Body::empty()))
        .unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_submit_and_list_jobs() {
    let (app, mgr) = test_app_with_state();

    // Submit a job directly via manager
    let dag = ExecutionDag::new();
    let id = mgr.submit("test-job".into(), "SELECT * FROM events".into(), dag)
        .await
        .unwrap();
    assert!(!id.is_empty());

    // List jobs via HTTP
    let req = json_request("GET", "/api/v1/jobs", None);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(json["jobs"][0]["name"], "test-job");
}

#[tokio::test]
async fn test_inspect_job_detail() {
    let (app, mgr) = test_app_with_state();

    let dag = ExecutionDag::new();
    let id = mgr.submit("inspect-job".into(), "SELECT id FROM stream".into(), dag)
        .await
        .unwrap();

    // Wait for job to start running
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let req = json_request("GET", &format!("/api/v1/jobs/{}", id), None);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["id"], id);
    assert_eq!(json["name"], "inspect-job");
    assert_eq!(json["query"], "SELECT id FROM stream");
}

#[tokio::test]
async fn test_cancel_job() {
    let (app, mgr) = test_app_with_state();

    // Submit a job with empty DAG (completes quickly)
    let dag = ExecutionDag::new();
    let id = mgr.submit("cancel-me".into(), "q".into(), dag).await.unwrap();

    // Give it a moment to start
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Try to cancel — may succeed or fail depending on timing
    let req = json_request("DELETE", &format!("/api/v1/jobs/{}", id), None);
    let resp = app.oneshot(req).await.unwrap();
    // Either OK (cancelled) or BAD_REQUEST (already completed)
    assert!(resp.status() == StatusCode::OK || resp.status() == StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_manual_checkpoint_nonexistent() {
    let app = test_app();

    let req = json_request("POST", "/api/v1/jobs/nonexistent-id/checkpoint", None);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(json["error"].as_str().unwrap().contains("not found"));
}

#[tokio::test]
async fn test_invalid_sql_submit() {
    let app = test_app();

    // Submit with missing required field — axum returns 422/400
    let req = json_request(
        "POST",
        "/api/v1/submit",
        Some(r#"{"name": "bad-job"}"#),
    );
    let resp = app.oneshot(req).await.unwrap();
    assert!(resp.status().is_client_error());
}

#[tokio::test]
async fn test_health_endpoint() {
    let app = test_app();

    let req = json_request("GET", "/api/v1/health", None);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let health: HealthResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(health.status, "ok");
    assert!(!health.version.is_empty());
}

#[tokio::test]
async fn test_submit_returns_job_id_and_status() {
    let app = test_app();

    let req = json_request(
        "POST",
        "/api/v1/submit",
        Some(r#"{"name": "my-job", "query": "CREATE STREAM events (id INT, name STRING) WITH (connector = 'stdin'); SELECT * FROM events"}"#),
    );
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(json["job_id"].is_string());
    assert_eq!(json["status"], "pending");
}

#[tokio::test]
async fn test_get_nonexistent_job_returns_404() {
    let app = test_app();

    let req = json_request("GET", "/api/v1/jobs/does-not-exist", None);
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}
