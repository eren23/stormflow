use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use stormflow_core::Catalog;
use stormflow_dsl::{Lexer, Parser, Planner};
use stormflow_engine::physical_plan::PhysicalPlanBuilder;
use stormflow_connectors::ConnectorRegistry;

use crate::job_manager::{JobDetail, JobManager, JobSummary};
use crate::job_state::JobStatus;

/// Shared application state for all HTTP handlers.
pub type AppState = Arc<JobManager>;

/// Build the axum Router with all API routes.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/submit", post(submit_job))
        .route("/api/v1/jobs", get(list_jobs))
        .route("/api/v1/jobs/:id", get(get_job))
        .route("/api/v1/jobs/:id/checkpoint", post(checkpoint_job))
        .route("/api/v1/jobs/:id", delete(cancel_job))
        .with_state(state)
}

// -- Request / Response types ------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct SubmitRequest {
    pub name: String,
    pub query: String,
}

#[derive(Debug, Serialize)]
pub struct SubmitResponse {
    pub job_id: String,
    pub status: JobStatus,
}

#[derive(Debug, Serialize)]
pub struct JobListResponse {
    pub jobs: Vec<JobSummary>,
}

#[derive(Debug, Serialize)]
pub struct JobDetailResponse {
    pub job: JobDetail,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
}

// -- Handlers ----------------------------------------------------------------

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".into(),
        version: env!("CARGO_PKG_VERSION").into(),
    })
}

/// Build an ExecutionDag from a SQL query string by running it through the
/// full pipeline: lex -> parse -> plan -> optimize -> physical build.
fn build_dag_from_sql(sql: &str) -> std::result::Result<stormflow_engine::dag::ExecutionDag, String> {
    let mut lexer = Lexer::new(sql);
    let tokens = lexer.tokenize();
    let mut parser = Parser::new(tokens);
    let statements = parser.parse().map_err(|e| format!("parse error: {e}"))?;

    let catalog = Catalog::new();
    let mut planner = Planner::with_builtins(catalog)
        .map_err(|e| format!("planner error: {e}"))?;
    let plans = planner.plan_statements(&statements)
        .map_err(|e| format!("planning error: {e}"))?;

    if plans.is_empty() {
        return Ok(stormflow_engine::dag::ExecutionDag::new());
    }

    let mut builder = PhysicalPlanBuilder::new();

    for stream_name in planner.catalog().list_streams() {
        if let Some(stream_def) = planner.catalog().get_stream(stream_name) {
            let schema = stream_def.schema.clone();
            let properties = stream_def.properties.clone();
            // Use the 'connector' WITH property if present, otherwise fall back to source_type
            let connector = properties.get("connector")
                .cloned()
                .unwrap_or_else(|| stream_def.source_type.clone());

            builder.register_source(
                stream_name,
                Box::new(move |_name: &str| {
                    ConnectorRegistry::create_source(&connector, schema.clone(), &properties)
                }),
            );
        }
    }

    builder.register_sink(
        "stdout",
        Box::new(|_name: &str| {
            let schema = stormflow_core::Schema::new(vec![
                ("_out".into(), stormflow_core::DataType::String),
            ]);
            Ok(Box::new(stormflow_connectors::sinks::StdoutSink::new(
                stormflow_connectors::serde_format::SerdeFormat::Json,
                schema,
            )) as Box<dyn stormflow_core::Sink>)
        }),
    );

    builder.build(&plans[0]).map_err(|e| format!("build error: {e}"))
}

async fn submit_job(
    State(mgr): State<AppState>,
    Json(req): Json<SubmitRequest>,
) -> (StatusCode, Json<serde_json::Value>) {
    // Build DAG synchronously (all non-Send types are contained here)
    let dag = match build_dag_from_sql(&req.query) {
        Ok(d) => d,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            );
        }
    };

    match mgr.submit(req.name, req.query, dag).await {
        Ok(job_id) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "job_id": job_id,
                "status": "pending"
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn list_jobs(State(mgr): State<AppState>) -> Json<JobListResponse> {
    let jobs = mgr.list_jobs().await;
    Json(JobListResponse { jobs })
}

async fn get_job(
    State(mgr): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match mgr.get_job(&id).await {
        Some(detail) => (StatusCode::OK, Json(serde_json::json!(detail))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("Job '{}' not found", id) })),
        )
            .into_response(),
    }
}

async fn checkpoint_job(
    State(mgr): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match mgr.checkpoint_job(&id).await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({ "status": "checkpoint_triggered" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn cancel_job(
    State(mgr): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match mgr.cancel_job(&id).await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({ "status": "cancelled" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn test_app() -> Router {
        let mgr = Arc::new(JobManager::new());
        router(mgr)
    }

    fn test_app_with_state() -> (Router, AppState) {
        let mgr = Arc::new(JobManager::new());
        let app = router(mgr.clone());
        (app, mgr)
    }

    #[tokio::test]
    async fn test_health_endpoint() {
        let app = test_app();
        let req = Request::builder()
            .uri("/api/v1/health")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert!(json["version"].is_string());
    }

    #[tokio::test]
    async fn test_submit_job() {
        let app = test_app();
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/submit")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "name": "test-job",
                    "query": "CREATE STREAM events (id INT, name STRING) WITH (connector = 'stdin'); SELECT * FROM events"
                })
                .to_string(),
            ))
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(json["job_id"].is_string());
        assert_eq!(json["status"], "pending");
    }

    #[tokio::test]
    async fn test_submit_invalid_json() {
        let app = test_app();
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/submit")
            .header("content-type", "application/json")
            .body(Body::from("not json"))
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        // axum returns 400 for unparseable JSON bodies
        assert!(resp.status().is_client_error());
    }

    #[tokio::test]
    async fn test_list_jobs_empty() {
        let app = test_app();
        let req = Request::builder()
            .uri("/api/v1/jobs")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["jobs"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn test_list_jobs_after_submit() {
        let (app, mgr) = test_app_with_state();

        // Submit a job directly via manager
        let dag = stormflow_engine::dag::ExecutionDag::new();
        mgr.submit("j1".into(), "q".into(), dag).await.unwrap();

        let req = Request::builder()
            .uri("/api/v1/jobs")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["jobs"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_get_job_not_found() {
        let app = test_app();
        let req = Request::builder()
            .uri("/api/v1/jobs/nonexistent-id")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_get_job_found() {
        let (app, mgr) = test_app_with_state();
        let dag = stormflow_engine::dag::ExecutionDag::new();
        let id = mgr.submit("j1".into(), "q".into(), dag).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let req = Request::builder()
            .uri(&format!("/api/v1/jobs/{}", id))
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["id"], id);
    }

    #[tokio::test]
    async fn test_cancel_job_not_found() {
        let app = test_app();
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/v1/jobs/nonexistent")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_checkpoint_not_found() {
        let app = test_app();
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/jobs/nonexistent/checkpoint")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_health_response_format() {
        let app = test_app();
        let req = Request::builder()
            .uri("/api/v1/health")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: HealthResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(json.status, "ok");
    }

    #[tokio::test]
    async fn test_submit_missing_fields() {
        let app = test_app();
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/submit")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name": "only-name"}"#))
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        // Missing `query` field should fail validation
        assert!(resp.status().is_client_error());
    }
}
