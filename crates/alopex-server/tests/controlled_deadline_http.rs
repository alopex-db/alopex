//! Router-bound checks use a virtual clock or an already elapsed deadline.
//! They do not infer SQL execution time from response transfer time.
use alopex_server::{config::ServerConfig, http, Server};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

async fn query(app: axum::Router) -> axum::response::Response {
    app.oneshot(
        Request::post("/sql")
            .header("content-type", "application/json")
            .body(Body::from(json!({"sql":"SELECT 1"}).to_string()))
            .unwrap(),
    )
    .await
    .unwrap()
}

fn server(timeout: Duration) -> (Server, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::new(ServerConfig {
        data_dir: dir.path().join("data"),
        query_timeout: timeout,
        audit_log_enabled: false,
        tracing_enabled: false,
        metrics_enabled: false,
        ..ServerConfig::default()
    })
    .unwrap();
    (server, dir)
}

#[tokio::test(start_paused = true)]
async fn controlled_deadline_expired_request_is_classified() {
    let (server, _dir) = server(Duration::from_millis(1));
    let request = query(http::router(Arc::clone(&server.state)));
    tokio::pin!(request);
    assert!(futures::poll!(request.as_mut()).is_pending());
    // The request has submitted SQL coordination but its task has not run.
    tokio::time::advance(Duration::from_millis(2)).await;
    let response = request.await;
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["error"]["code"], "QUERY_TIMEOUT");
    // A rejected HTTP deadline must not poison the underlying transaction path.
    use alopex_sql::storage::AsyncSqlTransaction;
    let mut txn = server.state.begin_sql_txn().await.unwrap();
    let result = txn.async_execute("SELECT 1").await.unwrap();
    assert!(matches!(
        result,
        alopex_sql::executor::ExecutionResult::Query { .. }
    ));
    txn.async_rollback().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn controlled_deadline_completed_response_survives_delayed_body_observation() {
    let (server, _dir) = server(Duration::from_secs(300));
    // Keep the executor runnable while SQL uses blocking workers, so virtual
    // time advances only at the explicit test barrier below.
    let runnable = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let response = query(http::router(Arc::clone(&server.state))).await;
    assert_eq!(response.status(), StatusCode::OK);
    tokio::time::advance(Duration::from_secs(600)).await;
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["rows"], json!([[{"Integer":1}]]));
    runnable.abort();
}
