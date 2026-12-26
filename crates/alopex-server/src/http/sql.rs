use std::convert::Infallible;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use alopex_cluster::{
    CatalogTableRef, CatalogTableSnapshot, ClusterStatusSnapshot, PlacementCatalog, PlanId,
    QueryRouter, QueryRoutingRequest, QueryTableReference, QueryTableReferenceAccess,
    QueryTableReferenceSource, RequestId, RoutingDecisionKind, RoutingDiagnostics,
    StableDiagnosticCode, TableLifecycleEffect, TableRef,
};
use alopex_core::kv::async_adapter::AsyncKVTransactionAdapter;
use alopex_core::kv::{KVStore, KVTransaction};
use alopex_core::storage::format::bincode_config;
use alopex_core::types::TxnMode;
use alopex_sql::ast::Statement;
use alopex_sql::catalog::persistent::{PersistedTableMeta, TableFqn, TABLES_PREFIX};
use alopex_sql::catalog::{Catalog, IndexMetadata, TableMetadata};
use alopex_sql::planner::{
    LogicalPlan, PlannedStatement, TableReference, TableReferenceAccess, TableReferenceSource,
};
use alopex_sql::storage::async_storage::{AsyncTxnBridge, OneRoundAutocommit};
use alopex_sql::storage::erased::ErasedAsyncSqlTransaction;
use alopex_sql::storage::AsyncSqlTransaction;
use alopex_sql::AlopexDialect;
use axum::extract::{Extension, Path};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bincode::Options;
use futures::StreamExt;
use serde::ser::{SerializeSeq, SerializeStruct};
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::error::{Result, ServerError};
use crate::http::{error_response, json_response, json_response_with_output_limit, RequestContext};
use crate::ops::distributed_read::{
    PreparedReadLease, ReadCancellation, ReadExecutionOutcome, ReadExecutionSummary,
};
use crate::server::{CatalogTxnOperation, ServerState};
use crate::session::{
    CatalogRollbackEffect, CatalogTableState, SessionCatalogTxnGuardKind, SessionId, TxnHandle,
};

#[cfg(test)]
thread_local! {
    static POISON_BEFORE_EFFECT_COLLECTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Current-thread tests can hold the coordinator alive after its response.
    static CATALOG_RESPONSE_BARRIER: std::cell::RefCell<Option<tokio::sync::oneshot::Receiver<()>>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Debug, Deserialize)]
pub struct SqlRequest {
    pub sql: String,
    pub session_id: Option<String>,
    #[serde(default)]
    pub streaming: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnInfoResponse {
    pub name: String,
    pub data_type: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SqlResultResponse {
    pub columns: Vec<ColumnInfoResponse>,
    pub rows: Vec<Vec<alopex_sql::storage::SqlValue>>,
    pub affected_rows: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct SqlResponse {
    /// Legacy single-result fields. They contain the last statement result so
    /// existing clients can migrate to `results` without an abrupt break.
    #[serde(flatten)]
    pub last_result: SqlResultResponse,
    /// Results in input statement order.
    pub results: Vec<SqlResultResponse>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub routing_diagnostics: Vec<RoutingDiagnostics>,
    /// Set when this response created the session named by `Alopex-Begin-Session`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
}

fn wants_scalar_sql_values(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get("alopex-sql-values")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("scalar"))
}

/// The Python client sends this on the first statement of a transaction it
/// has not yet opened. The session id in the body is the one `begin()` minted.
fn wants_begin_session(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get("alopex-begin-session")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == "1")
}

/// Opt-in response for `Alopex-Sql-Values: scalar`.
///
/// Flat columns, rows, and affected_rows stay. Row cells that have a bare JSON
/// form are written that way. `results` keeps per-statement columns and
/// affected_rows, and does not repeat the row payload. Callers that omit the
/// header still receive the tagged `SqlResponse`.
struct ScalarSqlResponse {
    inner: SqlResponse,
}

impl ScalarSqlResponse {
    fn new(mut inner: SqlResponse) -> Self {
        for result in &mut inner.results {
            result.rows.clear();
        }
        Self { inner }
    }
}

struct ScalarValue<'a>(&'a alopex_sql::storage::SqlValue);

impl Serialize for ScalarValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use alopex_sql::storage::SqlValue;
        match self.0 {
            SqlValue::Null => serializer.serialize_none(),
            SqlValue::Boolean(value) => serializer.serialize_bool(*value),
            SqlValue::Integer(value) => serializer.serialize_i32(*value),
            SqlValue::BigInt(value) => serializer.serialize_i64(*value),
            SqlValue::Float(value) => {
                if !value.is_finite() {
                    return Err(serde::ser::Error::custom("non-finite SQL float"));
                }
                serializer.serialize_f32(*value)
            }
            SqlValue::Double(value) => {
                if !value.is_finite() {
                    return Err(serde::ser::Error::custom("non-finite SQL float"));
                }
                serializer.serialize_f64(*value)
            }
            SqlValue::Text(value) => serializer.serialize_str(value),
            other => other.serialize(serializer),
        }
    }
}

struct ScalarRow<'a>(&'a [alopex_sql::storage::SqlValue]);

impl Serialize for ScalarRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut row = serializer.serialize_seq(Some(self.0.len()))?;
        for value in self.0 {
            row.serialize_element(&ScalarValue(value))?;
        }
        row.end()
    }
}

struct ScalarRows<'a>(&'a [Vec<alopex_sql::storage::SqlValue>]);

impl Serialize for ScalarRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut rows = serializer.serialize_seq(Some(self.0.len()))?;
        for row in self.0 {
            rows.serialize_element(&ScalarRow(row))?;
        }
        rows.end()
    }
}

struct ScalarStatement<'a>(&'a SqlResultResponse);

impl Serialize for ScalarStatement<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("SqlResult", 2)?;
        state.serialize_field("columns", &self.0.columns)?;
        state.serialize_field("affected_rows", &self.0.affected_rows)?;
        state.end()
    }
}

struct ScalarStatements<'a>(&'a [SqlResultResponse]);

impl Serialize for ScalarStatements<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut results = serializer.serialize_seq(Some(self.0.len()))?;
        for result in self.0 {
            results.serialize_element(&ScalarStatement(result))?;
        }
        results.end()
    }
}

impl Serialize for ScalarSqlResponse {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let diagnostics = !self.inner.routing_diagnostics.is_empty();
        let session_fields = usize::from(self.inner.session_id.is_some())
            + usize::from(self.inner.expires_at.is_some());
        let mut state = serializer
            .serialize_struct("SqlResponse", 5 + usize::from(diagnostics) + session_fields)?;
        state.serialize_field("columns", &self.inner.last_result.columns)?;
        state.serialize_field("rows", &ScalarRows(&self.inner.last_result.rows))?;
        state.serialize_field("affected_rows", &self.inner.last_result.affected_rows)?;
        state.serialize_field("results", &ScalarStatements(&self.inner.results))?;
        state.serialize_field("values", "scalar")?;
        if diagnostics {
            state.serialize_field("routing_diagnostics", &self.inner.routing_diagnostics)?;
        }
        if let Some(session_id) = &self.inner.session_id {
            state.serialize_field("session_id", session_id)?;
        }
        if let Some(expires_at) = &self.inner.expires_at {
            state.serialize_field("expires_at", expires_at)?;
        }
        state.end()
    }
}

/// Explicit remote-read entry point. The coordinator registration is kept
/// separate from legacy `/sql`, so an unsupported distributed request can
/// never silently execute as a local SQL query.
#[derive(Debug, Deserialize)]
pub struct DistributedReadRequest {
    pub sql: String,
    pub session_id: Option<String>,
    #[serde(default)]
    pub read_mode: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum DistributedReadStreamItem {
    Prepared {
        execution_id: RequestId,
        columns: Vec<ColumnInfoResponse>,
    },
    Row {
        values: Vec<alopex_sql::storage::SqlValue>,
    },
    Terminal {
        summary: ReadExecutionSummary,
    },
}

#[derive(Debug, Serialize)]
struct DistributedReadCancelResponse {
    #[serde(flatten)]
    cancellation: ReadCancellation,
}

#[derive(Debug, Serialize)]
struct StreamItem {
    row: Option<Vec<alopex_sql::storage::SqlValue>>,
    error: Option<StreamError>,
    done: bool,
}

#[derive(Debug, Serialize)]
struct StreamError {
    code: String,
    message: String,
    correlation_id: String,
}

type AsyncTxn = AsyncTxnBridge<'static, AsyncKVTransactionAdapter>;

enum StreamSource {
    Txn {
        txn: AsyncTxn,
        _catalog_txn_operation: CatalogTxnOperation,
    },
    Handle {
        handle: TxnHandle,
        operation: tokio::sync::OwnedMutexGuard<()>,
        _catalog_txn_operation: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    },
}

struct RoutingPlan {
    planned: Vec<PlannedStatement>,
    diagnostics: Vec<RoutingDiagnostics>,
}

#[derive(Clone)]
struct TableLifecycleState {
    table_ref: TableRef,
    table_id: u32,
    table: TableMetadata,
}

#[derive(Clone)]
enum TableLifecycleCandidate {
    SchemaTables {
        before: Vec<CatalogTableState>,
        renames: Vec<(String, String)>,
    },
    Created {
        table_name: String,
        before: Option<TableLifecycleState>,
    },
    Dropped {
        table_name: String,
        before: Option<TableLifecycleState>,
        indexes: Vec<IndexMetadata>,
    },
    CreateIndex {
        index_name: String,
        before: Option<(TableLifecycleState, IndexMetadata)>,
    },
    DropIndex {
        index_name: String,
        before: Option<(TableLifecycleState, IndexMetadata)>,
    },
}

// This diagnostic is disabled unless the dedicated private lane opts in.
// A parsed UUID cannot carry SQL, row values, a URL or a machine path into logs.
fn sql_timing_id(correlation_id: &str) -> Option<Uuid> {
    #[cfg(test)]
    if let Some(enabled) = SQL_TIMING_TEST_OVERRIDE.with(|override_| override_.get()) {
        return sql_timing_id_when(enabled, correlation_id);
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    let enabled = *ENABLED
        .get_or_init(|| matches!(std::env::var("ALOPEX_SQL_TIMING"), Ok(value) if value == "1"));
    sql_timing_id_when(enabled, correlation_id)
}

#[cfg(test)]
thread_local! {
    static SQL_TIMING_TEST_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

fn sql_timing_id_when(enabled: bool, correlation_id: &str) -> Option<Uuid> {
    enabled
        .then(|| {
            correlation_id
                .strip_prefix("diag-")
                .and_then(|id| Uuid::parse_str(id).ok())
        })
        .flatten()
}

#[cfg(test)]
mod sql_timing_tests {
    use super::{log_sql_inner_timing, log_sql_timing, sql_timing_id_when};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;
    use tracing::{Event, Subscriber};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    struct EventCounter(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for EventCounter {
        fn on_event(&self, _event: &Event<'_>, _ctx: Context<'_, S>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct TargetCounter {
        outer: Arc<AtomicUsize>,
        inner: Arc<AtomicUsize>,
    }

    impl<S: Subscriber> Layer<S> for TargetCounter {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            match event.metadata().target() {
                "alopex_sql_private_timing" => {
                    self.outer.fetch_add(1, Ordering::SeqCst);
                }
                "alopex_sql_private_inner" => {
                    self.inner.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
        }
    }

    #[test]
    fn disabled_diagnostic_emits_no_id() {
        assert!(sql_timing_id_when(false, "diag-550e8400-e29b-41d4-a716-446655440000").is_none());
    }

    #[test]
    fn rejects_correlation_text_that_could_leak_private_data() {
        assert!(sql_timing_id_when(true, "SELECT secret FROM /private/path").is_none());
        assert!(sql_timing_id_when(true, "550e8400-e29b-41d4-a716-446655440000").is_none());
        let id = sql_timing_id_when(true, "diag-550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(
            id.unwrap().to_string(),
            "550e8400-e29b-41d4-a716-446655440000"
        );
    }

    #[test]
    fn diagnostic_event_emits_only_with_trace_id() {
        let events = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(EventCounter(Arc::clone(&events)));
        tracing::subscriber::with_default(subscriber, || {
            log_sql_timing(None, "result_map", Duration::from_nanos(7));
            assert_eq!(events.load(Ordering::SeqCst), 0);
            let trace_id = sql_timing_id_when(true, "diag-550e8400-e29b-41d4-a716-446655440000");
            log_sql_timing(trace_id, "result_map", Duration::from_nanos(7));
        });
        assert_eq!(events.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn inner_diagnostic_uses_separate_target() {
        let outer = Arc::new(AtomicUsize::new(0));
        let inner = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(TargetCounter {
            outer: outer.clone(),
            inner: inner.clone(),
        });
        tracing::subscriber::with_default(subscriber, || {
            let trace_id = sql_timing_id_when(true, "diag-550e8400-e29b-41d4-a716-446655440000");
            log_sql_inner_timing(None, "session_txn_wait", Duration::from_nanos(7));
            assert_eq!(inner.load(Ordering::SeqCst), 0);
            log_sql_inner_timing(trace_id, "session_txn_wait", Duration::from_nanos(7));
            assert_eq!(inner.load(Ordering::SeqCst), 1);
            assert_eq!(outer.load(Ordering::SeqCst), 0);
            log_sql_timing(trace_id, "result_map", Duration::from_nanos(7));
        });
        assert_eq!(outer.load(Ordering::SeqCst), 1);
    }
}

fn log_sql_timing(trace_id: Option<Uuid>, stage: &'static str, elapsed: Duration) {
    if let Some(trace_id) = trace_id {
        tracing::info!(
            target: "alopex_sql_private_timing",
            %trace_id,
            stage,
            duration_ns = elapsed.as_nanos(),
            "sql diagnostic stage"
        );
    }
}

pub(crate) fn log_sql_inner_timing(trace_id: Option<Uuid>, stage: &'static str, elapsed: Duration) {
    if let Some(trace_id) = trace_id {
        tracing::info!(target: "alopex_sql_private_inner", %trace_id, stage,
            duration_ns = elapsed.as_nanos(), "sql inner diagnostic stage");
    }
}

pub async fn handle(
    Extension(state): Extension<Arc<ServerState>>,
    Extension(ctx): Extension<RequestContext>,
    headers: axum::http::HeaderMap,
    Json(request): Json<SqlRequest>,
) -> Response {
    if request.sql.trim().is_empty() {
        return error_response(
            ServerError::BadRequest("sql must not be empty".into()),
            &ctx,
        );
    }

    if request.streaming {
        return stream_response(state, request, &ctx);
    }

    let trace_id = sql_timing_id(&ctx.correlation_id);
    let started = Instant::now();
    let result =
        execute_non_streaming(state.clone(), &request, &ctx, wants_begin_session(&headers)).await;
    log_sql_timing(trace_id, "execute_and_map", started.elapsed());
    let response_started = Instant::now();
    let memory_policy = state.effective_memory_policy();
    let response = match result {
        Ok(response) => {
            if wants_scalar_sql_values(&headers) {
                json_response_with_output_limit(
                    ScalarSqlResponse::new(response),
                    state.config.max_response_size,
                    &memory_policy,
                    &ctx,
                )
            } else {
                json_response_with_output_limit(
                    response,
                    state.config.max_response_size,
                    &memory_policy,
                    &ctx,
                )
            }
        }
        Err(err) => error_response(err, &ctx),
    };
    log_sql_timing(trace_id, "response_build", response_started.elapsed());
    response
}

/// Reject an explicit distributed-read request when this server has no
/// registered fenced range-read coordinator. This route intentionally does
/// not call the legacy local SQL route: capability absence is observable and
/// classified before a query can produce local rows.
pub async fn begin_distributed_read(
    Extension(state): Extension<Arc<ServerState>>,
    Extension(ctx): Extension<RequestContext>,
    Json(request): Json<DistributedReadRequest>,
) -> Response {
    if request.sql.trim().is_empty() {
        return error_response(
            ServerError::BadRequest("sql must not be empty".into()),
            &ctx,
        );
    }
    if let Err(error) =
        crate::http::session::distributed_read_owner(&state, &ctx, request.session_id.as_deref())
            .await
    {
        return error_response(error, &ctx);
    }
    let requested_mode = request.read_mode.as_deref().unwrap_or("inherit");
    error_response(
        ServerError::CapabilityUnavailable(format!(
            "distributed read mode '{requested_mode}' has no registered fenced range-read coordinator; the SQL was not executed locally"
        )),
        &ctx,
    )
}

/// Stream an already prepared distributed result. A coordinator registers the
/// execution before dispatch and calls `publish_prepared` only after every
/// range has supplied its P2.10 cleanup acknowledgement through P2.11.
pub async fn stream_distributed_read(
    Extension(state): Extension<Arc<ServerState>>,
    Extension(ctx): Extension<RequestContext>,
    Path(execution_id): Path<String>,
) -> Response {
    if execution_id.trim().is_empty() {
        return error_response(
            ServerError::BadRequest("distributed read execution id must not be empty".into()),
            &ctx,
        );
    }
    let execution_id = RequestId::new(execution_id);
    let lease = match state
        .distributed_read_registry
        .open_prepared(&execution_id, ctx.actor.as_deref())
    {
        Ok(lease) => lease,
        Err(error) => return error_response(error, &ctx),
    };
    if let Err(error) = preflight_distributed_stream(&lease, state.config.max_response_size) {
        // Dropping an unconsumed lease dispatches the same cancellation and
        // cleanup callbacks as an explicit HTTP cancellation request.
        return error_response(error, &ctx);
    }

    let prepared = DistributedReadStreamItem::Prepared {
        execution_id: execution_id.clone(),
        columns: lease
            .columns()
            .iter()
            .map(|column| ColumnInfoResponse {
                name: column.name.clone(),
                data_type: type_to_string(&column.data_type),
            })
            .collect(),
    };
    let (sender, receiver) = mpsc::channel(32);
    tokio::spawn(async move {
        if sender.send(prepared).await.is_err() {
            return;
        }
        stream_prepared_distributed_rows(lease, sender).await;
    });

    let stream = ReceiverStream::new(receiver).map(|item| {
        let json = serde_json::to_string(&item).unwrap_or_else(|_| {
            "{\"type\":\"terminal\",\"summary\":{\"outcome\":\"terminal_failure\",\"reason\":\"response serialization failed\"}}".to_string()
        });
        Ok::<axum::body::Bytes, Infallible>(axum::body::Bytes::from(json + "\n"))
    });
    let body = axum::body::Body::from_stream(stream);
    axum::response::Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/jsonl")
        .body(body)
        .unwrap_or_else(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Deliver an idempotent cancellation to the coordinator and every registered
/// range peer. Ownership is verified against the authenticated HTTP profile.
pub async fn cancel_distributed_read(
    Extension(state): Extension<Arc<ServerState>>,
    Extension(ctx): Extension<RequestContext>,
    Path(execution_id): Path<String>,
) -> Response {
    if execution_id.trim().is_empty() {
        return error_response(
            ServerError::BadRequest("distributed read execution id must not be empty".into()),
            &ctx,
        );
    }
    let execution_id = RequestId::new(execution_id);
    match state
        .distributed_read_registry
        .cancel(&execution_id, ctx.actor.as_deref())
    {
        Ok(cancellation) => json_response(
            DistributedReadCancelResponse { cancellation },
            state.config.max_response_size,
            &ctx,
        ),
        Err(error) => error_response(error, &ctx),
    }
}

async fn stream_prepared_distributed_rows(
    mut lease: PreparedReadLease,
    sender: mpsc::Sender<DistributedReadStreamItem>,
) {
    loop {
        let summary = lease.summary();
        if summary.outcome != ReadExecutionOutcome::Success {
            let _ = sender
                .send(DistributedReadStreamItem::Terminal { summary })
                .await;
            lease.finish();
            return;
        }
        let Some(values) = lease.next_row() else {
            let summary = lease.summary();
            let _ = sender
                .send(DistributedReadStreamItem::Terminal { summary })
                .await;
            lease.finish();
            return;
        };
        if sender
            .send(DistributedReadStreamItem::Row { values })
            .await
            .is_err()
        {
            // The lease Drop implementation invokes the cancellation registry
            // and releases any still-active peer work exactly once.
            return;
        }
    }
}

fn preflight_distributed_stream(lease: &PreparedReadLease, max_size: usize) -> Result<()> {
    let header = DistributedReadStreamItem::Prepared {
        execution_id: lease.summary().execution_id,
        columns: lease
            .columns()
            .iter()
            .map(|column| ColumnInfoResponse {
                name: column.name.clone(),
                data_type: type_to_string(&column.data_type),
            })
            .collect(),
    };
    let mut total = serialized_jsonl_size(&header)?;
    let mut preview = lease.preview_stream().ok_or_else(|| {
        ServerError::Conflict("distributed read result has already been released".into())
    })?;
    while let Some(values) = preview.next_row() {
        total = total.saturating_add(serialized_jsonl_size(&DistributedReadStreamItem::Row {
            values,
        })?);
        if total > max_size {
            return Err(ServerError::PayloadTooLarge(
                "response size exceeds limit".into(),
            ));
        }
    }
    total = total.saturating_add(serialized_jsonl_size(
        &DistributedReadStreamItem::Terminal {
            summary: lease.summary(),
        },
    )?);
    if total > max_size {
        return Err(ServerError::PayloadTooLarge(
            "response size exceeds limit".into(),
        ));
    }
    Ok(())
}

fn serialized_jsonl_size<T: Serialize>(item: &T) -> Result<usize> {
    serde_json::to_vec(item)
        .map(|encoded| encoded.len().saturating_add(1))
        .map_err(|error| ServerError::Internal(error.to_string()))
}

/// SQL を非ストリーミングで実行する共有経路。
///
/// HTTP `/sql` と gRPC `ExecuteSql` (issue #25) の両方から呼ばれる。
/// SQL の実行セマンティクス (タイムアウト・コミット/ロールバック・
/// 監査ログ・カタログ同期・メトリクス) はこの関数に集約する。
pub(crate) async fn execute_non_streaming(
    state: Arc<ServerState>,
    request: &SqlRequest,
    ctx: &RequestContext,
    begin_session: bool,
) -> Result<SqlResponse> {
    let start = Instant::now();
    let sql = request.sql.as_str();
    let (effects, parsed) = SqlEffects::classify_with_statements(sql);
    if effects.write {
        state.lifecycle_state.check_write_allowed()?;
    }

    if begin_session && !effects.ddl && !effects.catalog_mutation {
        match open_and_run_fresh_session(
            &state,
            request,
            ctx,
            start,
            effects.write,
            parsed.as_deref().map(Vec::as_slice),
        )
        .await
        {
            OpenAndRunAttempt::Completed(result) => return result,
            OpenAndRunAttempt::Fallback => {}
        }
    }

    let opened = if begin_session {
        match open_client_session(&state, request.session_id.as_deref()).await {
            Ok(opened) => Some(opened),
            Err(err) => {
                state.metrics.record_query(start.elapsed(), false);
                return Err(err);
            }
        }
    } else {
        None
    };
    let session_id_text = opened
        .as_ref()
        .map(|(session_id, _)| session_id.to_string())
        .or_else(|| request.session_id.clone());

    let exec_result: Result<(
        Vec<alopex_sql::executor::ExecutionResult>,
        Vec<RoutingDiagnostics>,
    )> = async {
        if let Some(session_id) = session_id_text.as_deref() {
            let session_id = session_id
                .parse::<SessionId>()
                .map_err(|_| ServerError::BadRequest("invalid session_id".into()))?;
            execute_classified_session_statements(
                state.clone(),
                &session_id,
                sql,
                &ctx.correlation_id,
                state.config.query_timeout,
                effects,
            )
            .await
        } else {
            execute_non_session_statements_with_routing_inner(
                state.clone(),
                sql,
                &ctx.correlation_id,
                state.config.query_timeout,
                effects,
                parsed,
                None,
            )
            .await
        }
    }
    .await;
    let exec_result = match exec_result {
        Ok(result) => result,
        Err(err) => {
            if let Some((session_id, _)) = &opened {
                if let Err(rollback_err) = state
                    .finalize_session(
                        session_id,
                        crate::server::SessionFinalizationAction::Rollback,
                    )
                    .await
                {
                    tracing::error!(
                        error = %rollback_err,
                        "begin_session rollback failed after SQL error"
                    );
                }
            }
            state.metrics.record_query(start.elapsed(), false);
            return Err(err);
        }
    };

    if state.config.audit_log_enabled && effects.ddl {
        state
            .audit
            .log_ddl(sql, ctx.actor.as_deref(), &ctx.correlation_id);
    }

    state.metrics.record_query(start.elapsed(), true);

    let map_started = Instant::now();
    let mut response = map_execution_results(exec_result.0, exec_result.1);
    if let Some((session_id, expires_at)) = &opened {
        response.session_id = Some(session_id.to_string());
        response.expires_at = Some(chrono::DateTime::<chrono::Utc>::from(*expires_at).to_rfc3339());
    }
    log_sql_timing(
        sql_timing_id(&ctx.correlation_id),
        "result_map",
        map_started.elapsed(),
    );
    Ok(response)
}

pub(crate) async fn execute_session_statements_with_routing(
    state: Arc<ServerState>,
    session_id: &SessionId,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
) -> Result<(
    Vec<alopex_sql::executor::ExecutionResult>,
    Vec<RoutingDiagnostics>,
)> {
    execute_classified_session_statements(
        state,
        session_id,
        sql,
        correlation_id,
        timeout,
        SqlEffects::classify(sql),
    )
    .await
}

async fn execute_classified_session_statements(
    state: Arc<ServerState>,
    session_id: &SessionId,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
    effects: SqlEffects,
) -> Result<(
    Vec<alopex_sql::executor::ExecutionResult>,
    Vec<RoutingDiagnostics>,
)> {
    let deadline = tokio::time::Instant::now() + timeout;
    let trace_id = sql_timing_id(correlation_id);
    // Session SQL reuses an open transaction. Keep its acquisition and
    // bookkeeping stages distinct from non-session begin/commit timings.
    let setup_started = trace_id.map(|_| Instant::now());
    let operation_started = trace_id.map(|_| Instant::now());
    let handle = match wait_until_deadline(
        deadline,
        state.session_manager.get_transaction(session_id),
    )
    .await
    {
        SqlDeadline::Completed(result) => result?,
        SqlDeadline::TimedOut { .. } => {
            return Err(ServerError::Timeout("query timeout".into()));
        }
    };
    if let Some(started) = operation_started {
        log_sql_inner_timing(trace_id, "session_lookup_wait", started.elapsed());
    }
    let operation_started = trace_id.map(|_| Instant::now());
    let operation = match wait_until_deadline(deadline, handle.lock_operation()).await {
        SqlDeadline::Completed(operation) => operation,
        SqlDeadline::TimedOut { .. } => {
            return Err(ServerError::Timeout("query timeout".into()));
        }
    };
    if let Some(started) = operation_started {
        log_sql_inner_timing(trace_id, "session_operation_wait", started.elapsed());
    }
    let schema_mutation = effects.catalog_mutation;
    let retain_catalog_reader = effects.write && !schema_mutation;
    let guard_kind = handle.catalog_txn_guard_kind(&operation).await;
    let catalog_txn_operation = match (guard_kind, schema_mutation) {
        (SessionCatalogTxnGuardKind::Write, _) | (SessionCatalogTxnGuardKind::Read, false) => None,
        (SessionCatalogTxnGuardKind::Read, true) => {
            let ordering = Arc::clone(&state.catalog_ddl_order_gate)
                .try_lock_owned()
                .map_err(|_| {
                    ServerError::Conflict(
                        "catalog DDL is already waiting for this transaction; retry after rollback"
                            .into(),
                    )
                })?;
            drop(handle.take_catalog_txn_guard(&operation).await);
            let catalog = match wait_until_deadline(
                deadline,
                Arc::clone(&state.catalog_txn_gate).write_owned(),
            )
            .await
            {
                SqlDeadline::Completed(guard) => guard,
                SqlDeadline::TimedOut { .. } => {
                    let read = Arc::clone(&state.catalog_txn_gate).read_owned().await;
                    handle.store_catalog_read_guard(read, &operation).await;
                    drop(ordering);
                    return Err(ServerError::Timeout("query timeout".into()));
                }
            };
            handle
                .store_catalog_write_guard(catalog, ordering, &operation)
                .await;
            None
        }
        (SessionCatalogTxnGuardKind::None, true) => {
            let ordering = match wait_until_deadline(
                deadline,
                Arc::clone(&state.catalog_ddl_order_gate).lock_owned(),
            )
            .await
            {
                SqlDeadline::Completed(guard) => guard,
                SqlDeadline::TimedOut { .. } => {
                    return Err(ServerError::Timeout("query timeout".into()));
                }
            };
            let catalog = match wait_until_deadline(
                deadline,
                Arc::clone(&state.catalog_txn_gate).write_owned(),
            )
            .await
            {
                SqlDeadline::Completed(guard) => guard,
                SqlDeadline::TimedOut { .. } => {
                    return Err(ServerError::Timeout("query timeout".into()));
                }
            };
            Some(CatalogTxnOperation::Write {
                _guard: catalog,
                _ordering: ordering,
            })
        }
        (SessionCatalogTxnGuardKind::None, false) => {
            let catalog = match wait_until_deadline(
                deadline,
                Arc::clone(&state.catalog_txn_gate).read_owned(),
            )
            .await
            {
                SqlDeadline::Completed(guard) => guard,
                SqlDeadline::TimedOut { .. } => {
                    return Err(ServerError::Timeout("query timeout".into()));
                }
            };
            Some(CatalogTxnOperation::Read { _guard: catalog })
        }
    };
    if let Some(started) = setup_started {
        log_sql_timing(trace_id, "session_setup", started.elapsed());
    }
    let plan_started = trace_id.map(|_| Instant::now());
    let routing_plan = match wait_until_deadline(
        deadline,
        route_session_sql(&state, &handle, sql, correlation_id),
    )
    .await
    {
        SqlDeadline::Completed(result) => result?,
        SqlDeadline::TimedOut { .. } => {
            return Err(ServerError::Timeout("query timeout".into()));
        }
    };
    if let Some(started) = plan_started {
        log_sql_timing(trace_id, "route_plan", started.elapsed());
    }
    if let Some(diagnostic) = future_distributed_diagnostic(&routing_plan.diagnostics) {
        return Err(future_distributed_error(diagnostic));
    }
    let diagnostics = routing_plan.diagnostics;
    let planned = routing_plan.planned;
    let sql = sql.to_string();
    let (sender, response_rx) = tokio::sync::oneshot::channel();
    let response_tx = TimedSqlSender(sender);
    let cancel_on_drop = Arc::new(AtomicBool::new(false));
    let cancel_for_coordinator = Arc::clone(&cancel_on_drop);
    let coordinator = async move {
        // A caller that stops here has not started the statement.
        tokio::task::yield_now().await;
        let mut response_tx = Some(response_tx);
        let lifecycle_candidates = match table_lifecycle_candidates(&state, &planned) {
            Ok(candidates) => candidates,
            Err(err) => {
                if let Some(response_tx) = response_tx.take() {
                    let _ = response_tx.send(Err(err));
                }
                return;
            }
        };
        if cancel_for_coordinator.load(Ordering::Acquire)
            || response_tx
                .as_ref()
                .is_some_and(|sender| sender.0.is_closed())
        {
            drop(operation);
            return;
        }
        let acquired_catalog_writer = matches!(
            &catalog_txn_operation,
            Some(CatalogTxnOperation::Write { .. })
        );
        let _catalog_txn_operation = match catalog_txn_operation {
            Some(CatalogTxnOperation::Write {
                _guard: guard,
                _ordering: ordering,
            }) => {
                handle
                    .store_catalog_write_guard(guard, ordering, &operation)
                    .await;
                None
            }
            Some(CatalogTxnOperation::Read { _guard: guard }) if retain_catalog_reader => {
                handle.store_catalog_read_guard(guard, &operation).await;
                None
            }
            operation => operation,
        };
        let execution_started = trace_id.map(|_| Instant::now());
        // A later statement can observe the catalog after earlier ones run.
        // Reuse the routed plan only when this request has one statement.
        let plans = if planned.len() == 1 {
            Some(
                planned
                    .into_iter()
                    .map(|statement| statement.plan)
                    .collect(),
            )
        } else {
            None
        };
        let execution_outcome = {
            let execution =
                handle.execute_plans_with_operation_and_trace(plans, &sql, &operation, trace_id);
            tokio::pin!(execution);
            match wait_for_sql_deadline(execution.as_mut(), deadline).await {
                SqlDeadline::TimedOut { started: false } => {
                    if let Some(response_tx) = response_tx.take() {
                        let _ = response_tx.send(Err(ServerError::Timeout("query timeout".into())));
                    }
                    None
                }
                SqlDeadline::TimedOut { started: true } => {
                    if let Some(response_tx) = response_tx.take() {
                        let _ = response_tx.send(Err(ServerError::Timeout("query timeout".into())));
                    }
                    Some((execution.as_mut().await, true))
                }
                SqlDeadline::Completed(result) => Some((result, false)),
            }
        };
        if let Some(started) = execution_started {
            log_sql_timing(trace_id, "execute_multi", started.elapsed());
        }
        let Some((result, timed_out)) = execution_outcome else {
            if acquired_catalog_writer || retain_catalog_reader {
                drop(handle.take_catalog_txn_guard(&operation).await);
            }
            drop(operation);
            return;
        };

        let completion_started = trace_id.map(|_| Instant::now());
        let bookkeeping = statement_effects_after_execution(&state, &lifecycle_candidates);
        let completion = match bookkeeping {
            Ok((lifecycle_effects, catalog_rollback_effects)) => {
                if acquired_catalog_writer
                    && result.is_err()
                    && lifecycle_effects.is_empty()
                    && catalog_rollback_effects.is_empty()
                {
                    drop(handle.take_catalog_txn_guard(&operation).await);
                }
                handle
                    .buffer_table_lifecycle_effects(lifecycle_effects)
                    .await;
                handle
                    .buffer_catalog_rollback_effects(catalog_rollback_effects)
                    .await;
                result.map_err(|err| ServerError::Sql(err.into()))
            }
            Err(effect_error) => {
                let mut rollback = handle
                    .clone()
                    .finalize_rollback_with_operation(&operation)
                    .await;
                rollback.catalog_rollback_effects.extend(
                    catalog_rollback_effects_after_bookkeeping_failure(
                        &state,
                        &lifecycle_candidates,
                    ),
                );
                let transaction_rollback = rollback
                    .transaction
                    .map_err(|err| ServerError::Sql(err.into()));
                let catalog_rollback =
                    state.rollback_catalog(rollback.catalog_rollback_effects, true);
                drop(handle.take_catalog_txn_guard(&operation).await);
                match (transaction_rollback, catalog_rollback) {
                    (Ok(()), Ok(())) => Err(effect_error),
                    (transaction, catalog) => Err(ServerError::Internal(format!(
                        "SQL effect collection failed: {effect_error}; transaction rollback: {}; catalog rollback: {}",
                        cleanup_result(&transaction),
                        cleanup_result(&catalog),
                    ))),
                }
            }
        };

        if let Some(started) = completion_started {
            log_sql_timing(trace_id, "session_completion", started.elapsed());
        }
        if timed_out {
            if let Err(err) = completion {
                tracing::error!(error = %err, "timed-out session SQL coordinator failed after responding");
            }
        } else if let Some(response_tx) = response_tx.take() {
            let _ = response_tx.send(completion);
        }
        drop(operation);
    };
    let result =
        await_detached_coordinator_when(coordinator, response_rx, deadline, cancel_on_drop).await?;
    Ok((result, diagnostics))
}

pub(crate) async fn execute_session_statement_with_routing(
    state: Arc<ServerState>,
    session_id: &SessionId,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
) -> Result<(
    alopex_sql::executor::ExecutionResult,
    Vec<RoutingDiagnostics>,
)> {
    let (mut results, diagnostics) =
        execute_session_statements_with_routing(state, session_id, sql, correlation_id, timeout)
            .await?;
    let result = results
        .pop()
        .ok_or_else(|| ServerError::BadRequest("sql must not be empty".into()))?;
    Ok((result, diagnostics))
}

pub(crate) async fn execute_non_session_statements_with_routing(
    state: Arc<ServerState>,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
) -> Result<(
    Vec<alopex_sql::executor::ExecutionResult>,
    Vec<RoutingDiagnostics>,
)> {
    execute_non_session_statements_with_routing_inner(
        state,
        sql,
        correlation_id,
        timeout,
        SqlEffects::classify(sql),
        None,
        None,
    )
    .await
}

pub(crate) async fn execute_non_session_statements_with_routing_under_catalog_read(
    state: Arc<ServerState>,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
    catalog_read: tokio::sync::OwnedRwLockReadGuard<()>,
) -> Result<(
    Vec<alopex_sql::executor::ExecutionResult>,
    Vec<RoutingDiagnostics>,
)> {
    let effects = SqlEffects::classify(sql);
    if effects.catalog_mutation {
        return Err(ServerError::Internal(
            "pre-acquired catalog read guard cannot execute DDL".into(),
        ));
    }
    execute_non_session_statements_with_routing_inner(
        state,
        sql,
        correlation_id,
        timeout,
        effects,
        None,
        Some(catalog_read),
    )
    .await
}

async fn execute_non_session_statements_with_routing_inner(
    state: Arc<ServerState>,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
    effects: SqlEffects,
    parsed: Option<Arc<Vec<Statement>>>,
    catalog_read: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
) -> Result<(
    Vec<alopex_sql::executor::ExecutionResult>,
    Vec<RoutingDiagnostics>,
)> {
    let deadline = tokio::time::Instant::now() + timeout;
    let trace_id = sql_timing_id(correlation_id);
    let sql = sql.to_string();
    let correlation_id = correlation_id.to_string();
    let schema_mutation = effects.catalog_mutation;
    let mode = sql_transaction_mode(effects.write);
    let (sender, response_rx) = tokio::sync::oneshot::channel();
    let response_tx = TimedSqlSender(sender);
    let cancel_on_drop = Arc::new(AtomicBool::new(false));
    let cancel_for_coordinator = Arc::clone(&cancel_on_drop);
    let coordinator = async move {
        // A caller that stops here has not started the statement.
        tokio::task::yield_now().await;
        let setup_started = Instant::now();
        let mut response_tx = Some(response_tx);
        let catalog_txn_operation = if schema_mutation {
            let ordering = match wait_until_deadline(
                deadline,
                Arc::clone(&state.catalog_ddl_order_gate).lock_owned(),
            )
            .await
            {
                SqlDeadline::Completed(guard) => guard,
                SqlDeadline::TimedOut { .. } => {
                    let _ = response_tx
                        .take()
                        .expect("response sender")
                        .send(Err(ServerError::Timeout("query timeout".into())));
                    return;
                }
            };
            match wait_until_deadline(deadline, Arc::clone(&state.catalog_txn_gate).write_owned())
                .await
            {
                SqlDeadline::Completed(guard) => CatalogTxnOperation::Write {
                    _guard: guard,
                    _ordering: ordering,
                },
                SqlDeadline::TimedOut { .. } => {
                    let _ = response_tx
                        .take()
                        .expect("response sender")
                        .send(Err(ServerError::Timeout("query timeout".into())));
                    return;
                }
            }
        } else if let Some(guard) = catalog_read {
            CatalogTxnOperation::Read { _guard: guard }
        } else {
            match wait_until_deadline(deadline, Arc::clone(&state.catalog_txn_gate).read_owned())
                .await
            {
                SqlDeadline::Completed(guard) => CatalogTxnOperation::Read { _guard: guard },
                SqlDeadline::TimedOut { .. } => {
                    let _ = response_tx
                        .take()
                        .expect("response sender")
                        .send(Err(ServerError::Timeout("query timeout".into())));
                    return;
                }
            }
        };
        if !schema_mutation && !cancel_for_coordinator.load(Ordering::Acquire) {
            if let Some(completion) = one_round_autocommit(
                &state,
                mode,
                ParsedSql {
                    sql: &sql,
                    parsed: parsed.as_deref().map(Vec::as_slice),
                },
                &correlation_id,
                trace_id,
                deadline,
                Arc::clone(&cancel_for_coordinator),
            )
            .await
            {
                drop(catalog_txn_operation);
                if let Some(response_tx) = response_tx.take() {
                    let _ = response_tx.send(completion);
                }
                return;
            }
        }
        let mut txn = match wait_until_deadline(deadline, state.begin_sql_txn_with_mode(mode)).await
        {
            SqlDeadline::Completed(Ok(txn)) => txn,
            SqlDeadline::Completed(Err(err)) => {
                let _ = response_tx.take().expect("response sender").send(Err(err));
                return;
            }
            SqlDeadline::TimedOut { .. } => {
                let _ = response_tx
                    .take()
                    .expect("response sender")
                    .send(Err(ServerError::Timeout("query timeout".into())));
                return;
            }
        };
        log_sql_timing(trace_id, "transaction_setup", setup_started.elapsed());
        let plan_started = trace_id.map(|_| Instant::now());
        let routing_plan = match wait_until_deadline(
            deadline,
            route_non_session_sql(&state, &txn, &sql, &correlation_id),
        )
        .await
        {
            SqlDeadline::Completed(Ok(plan)) => plan,
            SqlDeadline::Completed(Err(err)) => {
                let _ = txn.async_rollback().await;
                let _ = response_tx.take().expect("response sender").send(Err(err));
                return;
            }
            SqlDeadline::TimedOut { .. } => {
                let _ = response_tx
                    .take()
                    .expect("response sender")
                    .send(Err(ServerError::Timeout("query timeout".into())));
                let _ = txn.async_rollback().await;
                return;
            }
        };
        if let Some(started) = plan_started {
            log_sql_timing(trace_id, "route_plan", started.elapsed());
        }
        if let Some(diagnostic) = future_distributed_diagnostic(&routing_plan.diagnostics) {
            let err = future_distributed_error(diagnostic);
            let _ = txn.async_rollback().await;
            let _ = response_tx.take().expect("response sender").send(Err(err));
            return;
        }
        let diagnostics = routing_plan.diagnostics;
        let lifecycle_candidates = match table_lifecycle_candidates(&state, &routing_plan.planned) {
            Ok(candidates) => candidates,
            Err(err) => {
                let _ = txn.async_rollback().await;
                let _ = response_tx.take().expect("response sender").send(Err(err));
                return;
            }
        };
        if cancel_for_coordinator.load(Ordering::Acquire)
            || response_tx
                .as_ref()
                .is_some_and(|sender| sender.0.is_closed())
        {
            let _ = txn.async_rollback().await;
            drop(catalog_txn_operation);
            return;
        }
        let execution_started = trace_id.map(|_| Instant::now());
        // A later statement can observe the catalog after earlier ones run.
        // Reuse the routed plan only when this request has one statement.
        let execution = if routing_plan.planned.len() == 1 {
            let plans = routing_plan
                .planned
                .into_iter()
                .map(|statement| statement.plan)
                .collect();
            txn.async_execute_plans_with_trace(plans, &sql, trace_id)
        } else {
            txn.async_execute_multi_with_trace(&sql, trace_id)
        };
        let execution_outcome = {
            tokio::pin!(execution);
            match wait_for_sql_deadline(execution.as_mut(), deadline).await {
                SqlDeadline::TimedOut { started: false } => {
                    if let Some(response_tx) = response_tx.take() {
                        let _ = response_tx.send(Err(ServerError::Timeout("query timeout".into())));
                    }
                    None
                }
                SqlDeadline::TimedOut { started: true } => {
                    if let Some(response_tx) = response_tx.take() {
                        let _ = response_tx.send(Err(ServerError::Timeout("query timeout".into())));
                    }
                    Some((execution.as_mut().await, true))
                }
                SqlDeadline::Completed(result) => Some((result, false)),
            }
        };
        if let Some(started) = execution_started {
            log_sql_timing(trace_id, "execute_multi", started.elapsed());
        }
        let Some((execution_result, timed_out)) = execution_outcome else {
            let _ = txn.async_rollback().await;
            drop(catalog_txn_operation);
            return;
        };

        if timed_out {
            let (catalog_rollback_effects, bookkeeping_error) =
                match statement_effects_after_execution(&state, &lifecycle_candidates) {
                    Ok((_, effects)) => (effects, None),
                    Err(error) => (
                        catalog_rollback_effects_after_bookkeeping_failure(
                            &state,
                            &lifecycle_candidates,
                        ),
                        Some(error),
                    ),
                };
            let execution_status = execution_result
                .as_ref()
                .map(|_| "ok".to_string())
                .unwrap_or_else(|err| err.to_string());
            let transaction_rollback = txn
                .async_rollback()
                .await
                .map_err(|err| ServerError::Sql(err.into()));
            let catalog_rollback =
                state.rollback_catalog(catalog_rollback_effects, bookkeeping_error.is_some());
            if transaction_rollback.is_err() || catalog_rollback.is_err() {
                tracing::error!(
                    execution = %execution_status,
                    transaction_rollback = %cleanup_result(&transaction_rollback),
                    catalog_rollback = %cleanup_result(&catalog_rollback),
                    "timed-out non-session SQL coordinator cleanup failed after responding"
                );
            }
            if let Some(error) = bookkeeping_error {
                tracing::error!(error = %error, "timed-out non-session SQL bookkeeping failed; rollback was attempted");
            }
            drop(catalog_txn_operation);
            return;
        }

        let completion_started = Instant::now();
        let completion = match execution_result {
            Ok(result) => match statement_effects_after_execution(&state, &lifecycle_candidates) {
                Ok((lifecycle_effects, catalog_rollback_effects)) => {
                    match txn.async_commit().await {
                        Ok(()) => state
                            .apply_table_lifecycle_effects(lifecycle_effects)
                            .and_then(|()| {
                                if schema_mutation {
                                    sync_catalog_to_store(&state)
                                } else {
                                    Ok(())
                                }
                            })
                            .map(|()| result),
                        Err(commit_error) => {
                            let catalog_rollback =
                                state.apply_catalog_rollback_effects(catalog_rollback_effects);
                            match catalog_rollback {
                                Ok(()) => Err(ServerError::Sql(commit_error.into())),
                                Err(catalog_error) => Err(ServerError::Internal(format!(
                                    "SQL commit failed: {commit_error}; catalog rollback: {catalog_error}"
                                ))),
                            }
                        }
                    }
                }
                Err(effect_error) => {
                    let catalog_rollback_effects =
                        catalog_rollback_effects_after_bookkeeping_failure(
                            &state,
                            &lifecycle_candidates,
                        );
                    let transaction_rollback = txn
                        .async_rollback()
                        .await
                        .map_err(|err| ServerError::Sql(err.into()));
                    let catalog_rollback = state.rollback_catalog(catalog_rollback_effects, true);
                    match (transaction_rollback, catalog_rollback) {
                        (Ok(()), Ok(())) => Err(effect_error),
                        (transaction, catalog) => Err(ServerError::Internal(format!(
                            "SQL effect collection failed: {effect_error}; transaction rollback: {}; catalog rollback: {}",
                            cleanup_result(&transaction),
                            cleanup_result(&catalog),
                        ))),
                    }
                }
            },
            Err(execution_error) => {
                let (catalog_rollback_effects, bookkeeping_failed) =
                    match statement_effects_after_execution(&state, &lifecycle_candidates) {
                        Ok((_, effects)) => (effects, false),
                        Err(_) => (
                            catalog_rollback_effects_after_bookkeeping_failure(
                                &state,
                                &lifecycle_candidates,
                            ),
                            true,
                        ),
                    };
                let transaction_rollback = txn
                    .async_rollback()
                    .await
                    .map_err(|err| ServerError::Sql(err.into()));
                let catalog_rollback =
                    state.rollback_catalog(catalog_rollback_effects, bookkeeping_failed);
                match (transaction_rollback, catalog_rollback) {
                    (Ok(()), Ok(())) => Err(ServerError::Sql(execution_error.into())),
                    (transaction, catalog) => Err(ServerError::Internal(format!(
                        "SQL execution failed: {execution_error}; transaction rollback: {}; catalog rollback: {}",
                        cleanup_result(&transaction),
                        cleanup_result(&catalog),
                    ))),
                }
            }
        };
        log_sql_timing(
            trace_id,
            "completion_and_commit",
            completion_started.elapsed(),
        );
        // Completion is observable on another runtime worker as soon as we send.
        // Release both gates first so a following session upgrade cannot mistake
        // this completed DDL for a foreign writer waiting on its read guard.
        drop(catalog_txn_operation);
        if let Some(response_tx) = response_tx.take() {
            let _ = response_tx.send(completion.map(|result| (result, diagnostics)));
        }
        #[cfg(test)]
        {
            let barrier = CATALOG_RESPONSE_BARRIER.with(|slot| slot.borrow_mut().take());
            if let Some(barrier) = barrier {
                let _ = barrier.await;
            }
        }
    };
    await_detached_coordinator_when(coordinator, response_rx, deadline, cancel_on_drop).await
}

fn cleanup_result(result: &Result<()>) -> String {
    match result {
        Ok(()) => "ok".to_string(),
        Err(err) => err.to_string(),
    }
}

struct TimedSqlSender<T>(tokio::sync::oneshot::Sender<(tokio::time::Instant, Result<T>)>);

impl<T> TimedSqlSender<T> {
    fn send(self, result: Result<T>) -> std::result::Result<(), ()> {
        self.0
            .send((tokio::time::Instant::now(), result))
            .map_err(|_| ())
    }
}

#[cfg(test)]
async fn await_detached_coordinator<F, T>(
    work: F,
    response_rx: tokio::sync::oneshot::Receiver<(tokio::time::Instant, Result<T>)>,
    deadline: tokio::time::Instant,
) -> Result<T>
where
    F: std::future::Future<Output = ()> + Send + 'static,
    T: Send + 'static,
{
    await_detached_coordinator_when(
        work,
        response_rx,
        deadline,
        Arc::new(AtomicBool::new(false)),
    )
    .await
}

async fn await_detached_coordinator_when<F, T>(
    work: F,
    response_rx: tokio::sync::oneshot::Receiver<(tokio::time::Instant, Result<T>)>,
    deadline: tokio::time::Instant,
    cancel_on_drop: Arc<AtomicBool>,
) -> Result<T>
where
    F: std::future::Future<Output = ()> + Send + 'static,
    T: Send + 'static,
{
    let wait =
        alopex_core::async_runtime::await_or_detach_when(work, response_rx, Some(cancel_on_drop));
    tokio::pin!(wait);
    tokio::select! {
        biased;
        response = &mut wait => {
            let Some((completed_at, result)) = response else {
                return Err(ServerError::Internal(
                    "SQL coordinator stopped before responding".into(),
                ));
            };
            if completed_at > deadline {
                Err(ServerError::Timeout("query timeout".into()))
            } else {
                result
            }
        }
        _ = tokio::time::sleep_until(deadline) => Err(ServerError::Timeout("query timeout".into())),
    }
}

enum SqlDeadline<T> {
    Completed(T),
    TimedOut { started: bool },
}

async fn wait_for_sql_deadline<F>(
    mut execution: std::pin::Pin<&mut F>,
    deadline: tokio::time::Instant,
) -> SqlDeadline<F::Output>
where
    F: std::future::Future + ?Sized,
{
    if deadline <= tokio::time::Instant::now() {
        return SqlDeadline::TimedOut { started: false };
    }
    let deadline_sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(deadline_sleep);
    let started = Arc::new(AtomicBool::new(false));
    let started_for_poll = Arc::clone(&started);
    let tracked_execution = futures::future::poll_fn(move |cx| {
        started_for_poll.store(true, Ordering::Release);
        execution.as_mut().poll(cx)
    });
    tokio::pin!(tracked_execution);
    tokio::select! {
        biased;
        _ = deadline_sleep.as_mut() => SqlDeadline::TimedOut {
            started: started.load(Ordering::Acquire),
        },
        result = tracked_execution.as_mut() => SqlDeadline::Completed(result),
    }
}

async fn wait_until_deadline<F>(deadline: tokio::time::Instant, future: F) -> SqlDeadline<F::Output>
where
    F: Future,
{
    tokio::pin!(future);
    wait_for_sql_deadline(future.as_mut(), deadline).await
}

enum StreamStart<T> {
    Completed(T),
    TimedOut,
    Closed,
}

// Queue payload only: excludes decoded rows and bytes handed to HTTP transport.
#[derive(Default)]
struct QueueAllocationObservation {
    current: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}
struct QueueAllocationGuard {
    observation: Arc<QueueAllocationObservation>,
    bytes: usize,
}
impl Drop for QueueAllocationGuard {
    fn drop(&mut self) {
        self.observation
            .current
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::SeqCst);
    }
}
impl EncodedStreamFrame {
    fn observe_queue_allocation(&mut self, observation: Arc<QueueAllocationObservation>) {
        let bytes = self.bytes.len();
        let current = observation
            .current
            .fetch_add(bytes, std::sync::atomic::Ordering::SeqCst)
            + bytes;
        observation
            .peak
            .fetch_max(current, std::sync::atomic::Ordering::SeqCst);
        self._allocation = Some(QueueAllocationGuard { observation, bytes });
    }
}

struct EncodedStreamFrame {
    bytes: axum::body::Bytes,
    is_terminal: bool,
    _queue_permit: Option<OwnedSemaphorePermit>,
    _allocation: Option<QueueAllocationGuard>,
}

// Count before reserving: no encoded payload is staged outside the queue budget.
fn stream_frame_len(item: &StreamItem) -> std::result::Result<usize, serde_json::Error> {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("stream frame length overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(1); // JSONL newline
    serde_json::to_writer(&mut counter, item)?;
    Ok(counter.0)
}

fn encode_stream_frame_bytes(
    item: &StreamItem,
) -> std::result::Result<axum::body::Bytes, serde_json::Error> {
    encode_stream_frame_sized(item, stream_frame_len(item)?)
}

// A fixed slice writer cannot grow beyond the reservation, even if the count
// and serialization ever disagree. Bytes owns the boxed allocation directly.
fn encode_stream_frame_sized(
    item: &StreamItem,
    expected: usize,
) -> std::result::Result<axum::body::Bytes, serde_json::Error> {
    use std::io::Write;
    let mut storage = vec![0u8; expected].into_boxed_slice();
    let mut writer = std::io::Cursor::new(storage.as_mut());
    serde_json::to_writer(&mut writer, item)?;
    writer.write_all(b"\n").map_err(serde_json::Error::io)?;
    if writer.position() != expected as u64 {
        return Err(serde_json::Error::io(std::io::Error::other(
            "stream frame count mismatch",
        )));
    }
    Ok(axum::body::Bytes::from_owner(storage))
}

fn encode_stream_error_frame(err: ServerError, correlation_id: &str) -> EncodedStreamFrame {
    let item = stream_item_error(err, correlation_id);
    let bytes = encode_stream_frame_bytes(&item).unwrap_or_else(|_| {
        axum::body::Bytes::from_static(
            br#"{"row":null,"error":{"code":"INTERNAL","message":"stream error serialization failed","correlation_id":""},"done":false}
"#,
        )
    });
    EncodedStreamFrame {
        bytes,
        is_terminal: true,
        _queue_permit: None,
        _allocation: None,
    }
}

async fn wait_for_stream_start<F>(
    sender: &mpsc::Sender<EncodedStreamFrame>,
    deadline: tokio::time::Instant,
    future: F,
) -> StreamStart<F::Output>
where
    F: Future,
{
    if sender.is_closed() {
        return StreamStart::Closed;
    }
    tokio::select! {
        biased;
        _ = sender.closed() => StreamStart::Closed,
        _ = tokio::time::sleep_until(deadline) => StreamStart::TimedOut,
        result = future => StreamStart::Completed(result),
    }
}

async fn send_stream_item_until(
    sender: &mpsc::Sender<EncodedStreamFrame>,
    item: EncodedStreamFrame,
    deadline: tokio::time::Instant,
) -> bool {
    tokio::select! {
        biased;
        _ = sender.closed() => false,
        _ = tokio::time::sleep_until(deadline) => false,
        result = sender.send(item) => result.is_ok(),
    }
}

async fn send_stream_error_until(
    sender: &mpsc::Sender<EncodedStreamFrame>,
    err: ServerError,
    correlation_id: &str,
    deadline: tokio::time::Instant,
) {
    let _ = send_stream_item_until(
        sender,
        encode_stream_error_frame(err, correlation_id),
        deadline,
    )
    .await;
}

enum QueuePermitWait {
    Acquired(OwnedSemaphorePermit),
    Closed,
    TimedOut,
}

async fn acquire_stream_queue_permit(
    queue_bytes_sem: &Arc<Semaphore>,
    sender: &mpsc::Sender<EncodedStreamFrame>,
    permits: u32,
    deadline: tokio::time::Instant,
    metrics: &crate::metrics::Metrics,
) -> QueuePermitWait {
    if sender.is_closed() {
        return QueuePermitWait::Closed;
    }
    if let Ok(permit) = queue_bytes_sem.clone().try_acquire_many_owned(permits) {
        return QueuePermitWait::Acquired(permit);
    }
    metrics.record_backpressure();
    tokio::select! {
        biased;
        _ = sender.closed() => QueuePermitWait::Closed,
        _ = tokio::time::sleep_until(deadline) => QueuePermitWait::TimedOut,
        result = queue_bytes_sem.clone().acquire_many_owned(permits) => match result {
            Ok(permit) => QueuePermitWait::Acquired(permit),
            Err(_) => QueuePermitWait::Closed,
        },
    }
}

fn response_stream_until(
    receiver: mpsc::Receiver<EncodedStreamFrame>,
    deadline: tokio::time::Instant,
    correlation_id: String,
) -> impl futures::Stream<Item = axum::body::Bytes> + Send + 'static {
    futures::stream::unfold(Some(receiver), move |receiver| {
        let correlation_id = correlation_id.clone();
        async move {
            let mut receiver = receiver?;
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => Some((
                    encode_stream_error_frame(
                        ServerError::Timeout("query timeout".into()),
                        &correlation_id,
                    ).bytes,
                    None,
                )),
                item = receiver.recv() => item.map(|frame| {
                    let next = (!frame.is_terminal).then_some(receiver);
                    (frame.bytes, next)
                }),
            }
        }
    })
}

pub(crate) async fn execute_non_session_statement_with_routing(
    state: Arc<ServerState>,
    sql: &str,
    correlation_id: &str,
    timeout: Duration,
) -> Result<(
    alopex_sql::executor::ExecutionResult,
    Vec<RoutingDiagnostics>,
)> {
    let (mut results, diagnostics) =
        execute_non_session_statements_with_routing(state, sql, correlation_id, timeout).await?;
    let result = results
        .pop()
        .ok_or_else(|| ServerError::BadRequest("sql must not be empty".into()))?;
    Ok((result, diagnostics))
}

pub(crate) async fn route_session_statement_for_execution(
    state: &ServerState,
    handle: &TxnHandle,
    sql: &str,
    correlation_id: &str,
) -> Result<Vec<RoutingDiagnostics>> {
    let routing_plan = route_session_sql(state, handle, sql, correlation_id).await?;
    if let Some(diagnostic) = future_distributed_diagnostic(&routing_plan.diagnostics) {
        return Err(future_distributed_error(diagnostic));
    }
    Ok(routing_plan.diagnostics)
}

async fn route_non_session_sql(
    state: &ServerState,
    txn: &AsyncTxn,
    sql: &str,
    correlation_id: &str,
) -> Result<RoutingPlan> {
    let planned = txn
        .async_plan_for_routing(sql)
        .await
        .map_err(|err| ServerError::Sql(err.into()))?;
    route_planned_sql(state, planned, correlation_id)
}

async fn route_session_sql(
    state: &ServerState,
    handle: &TxnHandle,
    sql: &str,
    correlation_id: &str,
) -> Result<RoutingPlan> {
    let planned = handle
        .plan_for_routing(sql)
        .await
        .map_err(|err| ServerError::Sql(err.into()))?;
    route_planned_sql(state, planned, correlation_id)
}

fn route_planned_sql(
    state: &ServerState,
    planned: Vec<PlannedStatement>,
    correlation_id: &str,
) -> Result<RoutingPlan> {
    let cluster_snapshot = state.cluster_status_snapshot()?;
    if cluster_snapshot.placement.placements.is_empty() {
        return Ok(absent_placement_plan(
            &cluster_snapshot,
            planned,
            correlation_id,
        ));
    }
    let placement_catalog = PlacementCatalog::from_view(cluster_snapshot.placement);
    let membership = cluster_snapshot.membership;
    let catalog_snapshot = catalog_table_snapshot(state, cluster_snapshot.identity.update_epoch)?;
    let router = QueryRouter::new(&placement_catalog, &membership);

    let mut diagnostics = Vec::with_capacity(planned.len());
    for (index, statement) in planned.iter().enumerate() {
        let plan_id = PlanId::new(format!("{correlation_id}:{index}"));
        let request = query_routing_request(plan_id, statement, &catalog_snapshot);
        let diagnostic = router.route(request);
        trace_planned_route(correlation_id, index, statement, &diagnostic);
        diagnostics.push(diagnostic);
    }
    Ok(RoutingPlan {
        planned,
        diagnostics,
    })
}

fn absent_placement_plan(
    snapshot: &ClusterStatusSnapshot,
    planned: Vec<PlannedStatement>,
    correlation_id: &str,
) -> RoutingPlan {
    let update_epoch = snapshot
        .placement
        .update_epoch
        .max(snapshot.membership.update_epoch)
        .max(snapshot.identity.update_epoch);
    let diagnostics = planned
        .iter()
        .enumerate()
        .map(|(index, statement)| {
            let reason = if statement.table_references().is_empty() {
                StableDiagnosticCode::PlanningInputUnavailable
            } else {
                StableDiagnosticCode::PlacementAbsent
            };
            let diagnostic = RoutingDiagnostics::new(
                RoutingDecisionKind::LocalOnly,
                reason,
                PlanId::new(format!("{correlation_id}:{index}")),
                update_epoch,
            );
            trace_planned_route(correlation_id, index, statement, &diagnostic);
            diagnostic
        })
        .collect();
    RoutingPlan {
        planned,
        diagnostics,
    }
}

fn trace_planned_route(
    correlation_id: &str,
    index: usize,
    statement: &PlannedStatement,
    diagnostic: &RoutingDiagnostics,
) {
    let Some(trace_id) = sql_timing_id(correlation_id).filter(|_| index < 16) else {
        return;
    };
    let route = match diagnostic.decision {
        RoutingDecisionKind::LocalOnly => "local_only",
        RoutingDecisionKind::FutureDistributedExecutionRequired => "future_distributed_required",
        RoutingDecisionKind::ScatterGatherSimulated => "scatter_gather_simulated",
    };
    let root = match &statement.plan {
        LogicalPlan::Aggregate { .. } => "aggregate",
        LogicalPlan::Sort { .. } => "sort",
        LogicalPlan::Filter { .. } => "filter",
        LogicalPlan::Scan { .. } => "scan",
        LogicalPlan::Limit { .. } => "limit",
        LogicalPlan::Project { .. } => "project",
        _ => "other",
    };
    tracing::info!(target: "alopex_sql_private_inner", %trace_id,
        statement_index = index, route, root, "sql diagnostic route");
}

/// A request's SQL text with the parse classification already made of exactly that text.
#[derive(Clone, Copy)]
struct ParsedSql<'a> {
    sql: &'a str,
    parsed: Option<&'a [Statement]>,
}

/// Plan `sql` for routing, reusing the request's single parse when classification made one.
fn plan_statements_once(
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    sql: &str,
    parsed: Option<&[Statement]>,
    memory: Option<&alopex_sql::executor::MemoryPolicy>,
    copy_security: &alopex_sql::executor::bulk::CopySecurityConfig,
) -> alopex_sql::executor::Result<Vec<PlannedStatement>> {
    match parsed {
        Some(statements) => alopex_sql::storage::async_storage::plan_parsed_statements_for_routing(
            catalog,
            sql,
            statements,
            memory,
            Some(copy_security),
        ),
        None => alopex_sql::storage::async_storage::plan_statements_for_routing(
            catalog,
            sql,
            memory,
            Some(copy_security),
        ),
    }
}

async fn one_round_autocommit(
    state: &Arc<ServerState>,
    mode: TxnMode,
    request_sql: ParsedSql<'_>,
    correlation_id: &str,
    trace_id: Option<Uuid>,
    deadline: tokio::time::Instant,
    cancel: Arc<AtomicBool>,
) -> Option<
    Result<(
        Vec<alopex_sql::executor::ExecutionResult>,
        Vec<RoutingDiagnostics>,
    )>,
> {
    if deadline <= tokio::time::Instant::now() {
        return Some(Err(ServerError::Timeout("query timeout".into())));
    }
    let copy_security = match state.config.copy_security_config() {
        Ok(config) => config,
        Err(error) => return Some(Err(error)),
    };
    let memory = state.effective_memory_policy().sql_policy();
    let planned = match plan_statements_once(
        &state.catalog,
        request_sql.sql,
        request_sql.parsed,
        memory.as_ref(),
        &copy_security,
    ) {
        Ok(planned) => planned,
        Err(error) => return Some(Err(ServerError::Sql(error.into()))),
    };
    if planned.len() != 1 {
        return None;
    }
    let plan_started = trace_id.map(|_| Instant::now());
    let routing = match route_planned_sql(state, planned, correlation_id) {
        Ok(plan) => plan,
        Err(error) => return Some(Err(error)),
    };
    if let Some(diagnostic) = future_distributed_diagnostic(&routing.diagnostics) {
        return Some(Err(future_distributed_error(diagnostic)));
    }
    match table_lifecycle_candidates(state, &routing.planned) {
        Ok(candidates) if candidates.is_empty() => {}
        Ok(_) => return None,
        Err(error) => return Some(Err(error)),
    }
    if let Some(started) = plan_started {
        log_sql_timing(trace_id, "route_plan", started.elapsed());
    }
    if cancel.load(Ordering::Acquire) || deadline <= tokio::time::Instant::now() {
        return Some(Err(ServerError::Timeout("query timeout".into())));
    }
    let diagnostics = routing.diagnostics;
    let plans = routing
        .planned
        .into_iter()
        .map(|statement| statement.plan)
        .collect();
    let execution_started = trace_id.map(|_| Instant::now());
    let execution = alopex_sql::storage::async_storage::autocommit_planned_statements(
        state.async_store.as_ref(),
        Arc::clone(&state.catalog),
        plans,
        mode,
        memory,
        Some(copy_security),
        alopex_sql::storage::async_storage::OneRoundControl {
            trace_id,
            cancel: Arc::clone(&cancel),
        },
    );
    tokio::pin!(execution);
    let result = match wait_for_sql_deadline(execution.as_mut(), deadline).await {
        SqlDeadline::TimedOut { started: false } => {
            return Some(Err(ServerError::Timeout("query timeout".into())));
        }
        SqlDeadline::TimedOut { started: true } => {
            cancel.store(true, Ordering::Release);
            execution.await
        }
        SqlDeadline::Completed(result) => result,
    };
    if let Some(started) = execution_started {
        log_sql_timing(trace_id, "execute_multi", started.elapsed());
    }
    let after_deadline = tokio::time::Instant::now() > deadline;
    Some(match result {
        Ok(OneRoundAutocommit::Cancelled) => Err(ServerError::Timeout("query timeout".into())),
        Ok(OneRoundAutocommit::Finished(Ok(rows))) => Ok((rows, diagnostics)),
        Ok(OneRoundAutocommit::Finished(Err(_))) if after_deadline => {
            Err(ServerError::Timeout("query timeout".into()))
        }
        Ok(OneRoundAutocommit::Finished(Err(error))) => Err(ServerError::Sql(error.into())),
        Err(_) if after_deadline => Err(ServerError::Timeout("query timeout".into())),
        Err(error) => Err(ServerError::Sql(error.into())),
    })
}

fn future_distributed_diagnostic(
    diagnostics: &[RoutingDiagnostics],
) -> Option<&RoutingDiagnostics> {
    diagnostics.iter().find(|diagnostic| {
        diagnostic.decision == RoutingDecisionKind::FutureDistributedExecutionRequired
    })
}

fn future_distributed_error(diagnostic: &RoutingDiagnostics) -> ServerError {
    ServerError::FutureDistributedExecutionRequired(format!(
        "routing decision {:?} for plan {}: {:?}",
        diagnostic.decision,
        diagnostic.plan_id.as_str(),
        diagnostic.reason
    ))
}

fn query_routing_request(
    plan_id: PlanId,
    statement: &PlannedStatement,
    catalog_snapshot: &CatalogTableSnapshot,
) -> QueryRoutingRequest {
    let table_references = statement
        .table_references()
        .iter()
        .map(|reference| query_table_reference(reference, catalog_snapshot))
        .collect();

    QueryRoutingRequest::new(plan_id, catalog_snapshot.clone(), table_references)
}

fn query_table_reference(
    reference: &TableReference,
    catalog_snapshot: &CatalogTableSnapshot,
) -> QueryTableReference {
    QueryTableReference::new(
        table_ref_for_reference(&reference.table_name, catalog_snapshot),
        query_table_reference_access(reference.access),
        query_table_reference_source(reference.source),
    )
}

fn query_table_reference_access(access: TableReferenceAccess) -> QueryTableReferenceAccess {
    match access {
        TableReferenceAccess::Read => QueryTableReferenceAccess::Read,
        TableReferenceAccess::Write => QueryTableReferenceAccess::Write,
        TableReferenceAccess::Create => QueryTableReferenceAccess::Create,
        TableReferenceAccess::Drop => QueryTableReferenceAccess::Drop,
        TableReferenceAccess::Metadata => QueryTableReferenceAccess::Metadata,
    }
}

fn query_table_reference_source(source: TableReferenceSource) -> QueryTableReferenceSource {
    match source {
        TableReferenceSource::TopLevelPlanTableName => {
            QueryTableReferenceSource::TopLevelPlanTableName
        }
        TableReferenceSource::LogicalPlanScan => QueryTableReferenceSource::LogicalPlanScan,
        TableReferenceSource::LogicalPlanMutationTarget => {
            QueryTableReferenceSource::LogicalPlanMutationTarget
        }
        TableReferenceSource::LogicalPlanDdlTarget => {
            QueryTableReferenceSource::LogicalPlanDdlTarget
        }
        TableReferenceSource::LogicalPlanIndexTarget => {
            QueryTableReferenceSource::LogicalPlanIndexTarget
        }
        TableReferenceSource::TypedExprSubquery => QueryTableReferenceSource::TypedExprSubquery,
    }
}

fn catalog_table_snapshot(state: &ServerState, update_epoch: u64) -> Result<CatalogTableSnapshot> {
    let guard = state
        .catalog
        .read()
        .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
    let tables = guard
        .list_tables()
        .iter()
        .map(|table| CatalogTableRef::new(table_fqn_string(table), table.table_id))
        .collect();
    Ok(CatalogTableSnapshot::from_tables(update_epoch, tables))
}

fn table_ref_for_reference(table_name: &str, snapshot: &CatalogTableSnapshot) -> TableRef {
    snapshot
        .tables
        .iter()
        .find(|table| {
            table.table_ref.as_str() == table_name
                || table.table_ref.as_str().rsplit('.').next() == Some(table_name)
        })
        .map(|table| table.table_ref.clone())
        .unwrap_or_else(|| TableRef::new(default_table_ref(table_name)))
}

fn table_fqn_string(table: &TableMetadata) -> String {
    let fqn = TableFqn::from(table);
    format!("{}.{}.{}", fqn.catalog, fqn.namespace, fqn.table)
}

fn table_lifecycle_candidates(
    state: &ServerState,
    planned: &[PlannedStatement],
) -> Result<Vec<TableLifecycleCandidate>> {
    fn executing_plan(statement: &PlannedStatement) -> &LogicalPlan {
        let mut plan = &statement.plan;
        while let LogicalPlan::Explain {
            analyze: true,
            input,
            ..
        } = plan
        {
            plan = input;
        }
        plan
    }
    // An ALTER can change metadata without changing the table ID, or rename a
    // table used by another statement in the batch. Snapshot the affected names
    // together so mixed CREATE/DROP/ALTER batches can be undone atomically.
    if planned
        .iter()
        .any(|statement| matches!(executing_plan(statement), LogicalPlan::AlterTable { .. }))
    {
        let guard = state
            .catalog
            .read()
            .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
        let mut names = std::collections::BTreeSet::new();
        let mut renames = Vec::new();
        for statement in planned {
            match executing_plan(statement) {
                LogicalPlan::CreateTable { table, .. }
                | LogicalPlan::CreateTableAs { table, .. }
                | LogicalPlan::CreateView { table, .. } => {
                    names.insert(table.name.clone());
                }
                LogicalPlan::AlterTable { name, action, .. } => {
                    names.insert(name.clone());
                    if let alopex_sql::ast::AlterTableAction::RenameTable { new_name } = action {
                        names.insert(new_name.clone());
                        renames.push((name.clone(), new_name.clone()));
                    }
                }
                LogicalPlan::DropTable { name, .. }
                | LogicalPlan::DropView { name, .. }
                | LogicalPlan::Truncate { name } => {
                    names.insert(name.clone());
                }
                LogicalPlan::CreateIndex { index, .. } => {
                    names.insert(index.table.clone());
                }
                LogicalPlan::DropIndex { name, .. } => {
                    if let Some(index) = guard.get_index(name) {
                        names.insert(index.table.clone());
                    }
                }
                _ => {}
            }
        }
        return Ok(vec![TableLifecycleCandidate::SchemaTables {
            before: crate::catalog_rollback::capture(
                &*guard,
                &names.into_iter().collect::<Vec<_>>(),
            ),
            renames,
        }]);
    }
    let mut candidates = Vec::new();
    for statement in planned {
        let mut plan = &statement.plan;
        while let LogicalPlan::Explain {
            analyze: true,
            input,
            ..
        } = plan
        {
            plan = input;
        }
        match plan {
            LogicalPlan::CreateTable { table, .. }
            | LogicalPlan::CreateTableAs { table, .. }
            | LogicalPlan::CreateView { table, .. } => {
                candidates.push(TableLifecycleCandidate::Created {
                    table_name: table.name.clone(),
                    before: table_lifecycle_state(state, &table.name)?,
                });
            }
            LogicalPlan::DropTable { name, .. } | LogicalPlan::DropView { name, .. } => {
                // Capture the table and its dependent indexes under one read guard.
                // Other statements do not need an all-index snapshot.
                let guard = state
                    .catalog
                    .read()
                    .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
                let before = guard.get_table(name).map(|table| TableLifecycleState {
                    table_ref: TableRef::new(table_fqn_string(table)),
                    table_id: table.table_id,
                    table: table.clone(),
                });
                let indexes = guard
                    .get_indexes_for_table(name)
                    .into_iter()
                    .cloned()
                    .collect();
                candidates.push(TableLifecycleCandidate::Dropped {
                    table_name: name.clone(),
                    before,
                    indexes,
                });
            }
            LogicalPlan::CreateIndex { index, .. } => {
                candidates.push(TableLifecycleCandidate::CreateIndex {
                    index_name: index.name.clone(),
                    before: index_table_lifecycle_state(state, &index.name)?,
                });
            }
            LogicalPlan::DropIndex { name, .. } => {
                candidates.push(TableLifecycleCandidate::DropIndex {
                    index_name: name.clone(),
                    before: index_table_lifecycle_state(state, name)?,
                });
            }
            _ => {}
        }
    }
    Ok(candidates)
}

fn statement_effects_after_execution(
    state: &ServerState,
    candidates: &[TableLifecycleCandidate],
) -> Result<(Vec<TableLifecycleEffect>, Vec<CatalogRollbackEffect>)> {
    #[cfg(test)]
    if POISON_BEFORE_EFFECT_COLLECTION.with(|flag| flag.replace(false)) {
        let catalog = state.catalog.clone();
        assert!(std::thread::spawn(move || {
            let _guard = catalog.write().expect("catalog lock");
            panic!("inject DDL bookkeeping failure");
        })
        .join()
        .is_err());
    }
    let mut lifecycle_effects = Vec::new();
    let mut catalog_rollback_effects = Vec::new();
    for candidate in candidates.iter().cloned() {
        match candidate {
            TableLifecycleCandidate::SchemaTables { before, renames } => {
                let after = {
                    let guard = state
                        .catalog
                        .read()
                        .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
                    crate::catalog_rollback::capture(
                        &*guard,
                        &before
                            .iter()
                            .map(|state| state.name.clone())
                            .collect::<Vec<_>>(),
                    )
                };
                let mut changed = false;
                let initial: std::collections::HashSet<_> = before
                    .iter()
                    .filter_map(|entry| entry.table.as_ref().map(|table| table.table_id))
                    .collect();
                let surviving: std::collections::HashSet<_> = after
                    .iter()
                    .filter_map(|entry| entry.table.as_ref().map(|table| table.table_id))
                    .collect();
                let mut moving = std::collections::HashMap::new();
                for entry in &before {
                    if let Some(table) = &entry.table {
                        if surviving.contains(&table.table_id) {
                            moving.insert(table.name.clone(), table.clone());
                        } else {
                            lifecycle_effects.push(TableLifecycleEffect::Dropped {
                                table_ref: TableRef::new(table_fqn_string(table)),
                                table_id: table.table_id,
                            });
                        }
                    }
                }
                // Replay the actual intermediate names of surviving tables so a
                // swap cannot mark the other table's placement stale.
                for (old, new) in renames {
                    if let Some(mut table) = moving.remove(&old) {
                        let old_ref = TableRef::new(table_fqn_string(&table));
                        table.name.clone_from(&new);
                        lifecycle_effects.push(TableLifecycleEffect::Renamed {
                            old_ref,
                            new_ref: TableRef::new(table_fqn_string(&table)),
                            table_id: table.table_id,
                        });
                        moving.insert(new, table);
                    }
                }
                for (old, new) in before.iter().zip(&after) {
                    if crate::catalog_rollback::same(old, new)? {
                        continue;
                    }
                    changed = true;
                    if let Some(table) = &new.table {
                        let table_ref = TableRef::new(table_fqn_string(table));
                        let table_id = table.table_id;
                        if !initial.contains(&table_id) {
                            lifecycle_effects.push(TableLifecycleEffect::Created {
                                table_ref,
                                table_id,
                            });
                        } else if old
                            .table
                            .as_ref()
                            .is_some_and(|old| old.table_id == table_id)
                        {
                            lifecycle_effects.push(TableLifecycleEffect::SchemaChanged {
                                table_ref,
                                table_id,
                            });
                        }
                    }
                }
                if changed {
                    catalog_rollback_effects
                        .push(CatalogRollbackEffect::RestoreTables { before, after });
                }
            }
            TableLifecycleCandidate::Created { table_name, before } => {
                let after = table_lifecycle_state(state, &table_name)?;
                if let Some(after) = after {
                    let changed = match before.as_ref() {
                        Some(before) => before.table_id != after.table_id,
                        None => true,
                    };
                    if changed {
                        push_lifecycle_effect(
                            &mut lifecycle_effects,
                            TableLifecycleEffect::Created {
                                table_ref: after.table_ref,
                                table_id: after.table_id,
                            },
                        );
                        push_catalog_rollback_effect(
                            &mut catalog_rollback_effects,
                            CatalogRollbackEffect::DropTable {
                                table_name: after.table.name,
                                table_id: after.table_id,
                            },
                        );
                    }
                }
            }
            TableLifecycleCandidate::Dropped {
                table_name,
                before,
                indexes,
            } => {
                let after = table_lifecycle_state(state, &table_name)?;
                if let Some(before) = before {
                    let changed = match after.as_ref() {
                        Some(after) => after.table_id != before.table_id,
                        None => true,
                    };
                    if changed {
                        push_lifecycle_effect(
                            &mut lifecycle_effects,
                            TableLifecycleEffect::Dropped {
                                table_ref: before.table_ref.clone(),
                                table_id: before.table_id,
                            },
                        );
                        push_catalog_rollback_effect(
                            &mut catalog_rollback_effects,
                            CatalogRollbackEffect::CreateTable {
                                table: Box::new(before.table),
                                indexes,
                            },
                        );
                    }
                }
            }
            TableLifecycleCandidate::CreateIndex { index_name, before } => {
                if let Some((after, index)) = index_table_lifecycle_state(state, &index_name)? {
                    let changed = before
                        .as_ref()
                        .is_none_or(|(_, before)| before.index_id != index.index_id);
                    if changed {
                        push_lifecycle_effect(
                            &mut lifecycle_effects,
                            TableLifecycleEffect::SchemaChanged {
                                table_ref: after.table_ref,
                                table_id: after.table_id,
                            },
                        );
                        push_catalog_rollback_effect(
                            &mut catalog_rollback_effects,
                            CatalogRollbackEffect::DropIndex {
                                index_name: index.name,
                                index_id: index.index_id,
                            },
                        );
                    }
                }
            }
            TableLifecycleCandidate::DropIndex { index_name, before } => {
                if let Some((before, index)) = before {
                    let after = index_table_lifecycle_state(state, &index_name)?;
                    let changed = after
                        .as_ref()
                        .is_none_or(|(_, after)| after.index_id != index.index_id);
                    if changed {
                        push_lifecycle_effect(
                            &mut lifecycle_effects,
                            TableLifecycleEffect::SchemaChanged {
                                table_ref: before.table_ref,
                                table_id: before.table_id,
                            },
                        );
                        push_catalog_rollback_effect(
                            &mut catalog_rollback_effects,
                            CatalogRollbackEffect::CreateIndex {
                                index: Box::new(index),
                                table_id: before.table_id,
                            },
                        );
                    }
                }
            }
        }
    }
    Ok((lifecycle_effects, catalog_rollback_effects))
}

fn catalog_rollback_effects_after_bookkeeping_failure(
    state: &ServerState,
    candidates: &[TableLifecycleCandidate],
) -> Vec<CatalogRollbackEffect> {
    // Effect collection can fail after the executor has already changed the
    // in-memory catalog. Re-read through a poisoned lock so the owner can still
    // construct rollback effects while it retains the catalog transaction gate.
    let catalog = state
        .catalog
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut effects = Vec::new();
    for candidate in candidates {
        match candidate {
            TableLifecycleCandidate::SchemaTables { before, .. } => {
                effects.push(
                    CatalogRollbackEffect::RestoreTablesAfterBookkeepingFailure {
                        before: before.clone(),
                    },
                );
            }
            TableLifecycleCandidate::Created { table_name, before } => {
                if let Some(after) = catalog.get_table(table_name) {
                    if before.as_ref().map(|table| table.table_id) != Some(after.table_id) {
                        effects.push(CatalogRollbackEffect::DropTable {
                            table_name: after.name.clone(),
                            table_id: after.table_id,
                        });
                    }
                }
            }
            TableLifecycleCandidate::Dropped {
                table_name,
                before,
                indexes,
            } => {
                if let Some(before) = before {
                    if catalog.get_table(table_name).map(|table| table.table_id)
                        != Some(before.table_id)
                    {
                        effects.push(CatalogRollbackEffect::CreateTable {
                            table: Box::new(before.table.clone()),
                            indexes: indexes.clone(),
                        });
                    }
                }
            }
            TableLifecycleCandidate::CreateIndex { index_name, before } => {
                if let Some(after) = catalog.get_index(index_name) {
                    if before.as_ref().map(|(_, index)| index.index_id) != Some(after.index_id) {
                        effects.push(CatalogRollbackEffect::DropIndex {
                            index_name: after.name.clone(),
                            index_id: after.index_id,
                        });
                    }
                }
            }
            TableLifecycleCandidate::DropIndex { before, .. } => {
                if let Some((table, index)) = before {
                    if catalog.get_index(&index.name).map(|after| after.index_id)
                        != Some(index.index_id)
                    {
                        effects.push(CatalogRollbackEffect::CreateIndex {
                            index: Box::new(index.clone()),
                            table_id: table.table_id,
                        });
                    }
                }
            }
        }
    }
    effects
}

fn push_lifecycle_effect(effects: &mut Vec<TableLifecycleEffect>, effect: TableLifecycleEffect) {
    effects.retain(|existing| existing != &effect);
    effects.push(effect);
}

fn push_catalog_rollback_effect(
    effects: &mut Vec<CatalogRollbackEffect>,
    effect: CatalogRollbackEffect,
) {
    effects.retain(|existing| !same_catalog_rollback_identity(existing, &effect));
    effects.push(effect);
}

fn same_catalog_rollback_identity(
    left: &CatalogRollbackEffect,
    right: &CatalogRollbackEffect,
) -> bool {
    match (left, right) {
        (
            CatalogRollbackEffect::DropTable {
                table_name: left_name,
                table_id: left_id,
            },
            CatalogRollbackEffect::DropTable {
                table_name: right_name,
                table_id: right_id,
            },
        ) => left_name == right_name && left_id == right_id,
        (
            CatalogRollbackEffect::CreateTable {
                table: left_table, ..
            },
            CatalogRollbackEffect::CreateTable {
                table: right_table, ..
            },
        ) => left_table.name == right_table.name && left_table.table_id == right_table.table_id,
        (
            CatalogRollbackEffect::DropIndex {
                index_name: left_name,
                index_id: left_id,
            },
            CatalogRollbackEffect::DropIndex {
                index_name: right_name,
                index_id: right_id,
            },
        ) => left_name == right_name && left_id == right_id,
        (
            CatalogRollbackEffect::CreateIndex {
                index: left_index,
                table_id: left_table_id,
            },
            CatalogRollbackEffect::CreateIndex {
                index: right_index,
                table_id: right_table_id,
            },
        ) => {
            left_index.name == right_index.name
                && left_index.index_id == right_index.index_id
                && left_table_id == right_table_id
        }
        _ => false,
    }
}

fn table_lifecycle_state(
    state: &ServerState,
    table_name: &str,
) -> Result<Option<TableLifecycleState>> {
    let guard = state
        .catalog
        .read()
        .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
    Ok(guard
        .get_table(table_name)
        .map(|table| TableLifecycleState {
            table_ref: TableRef::new(table_fqn_string(table)),
            table_id: table.table_id,
            table: table.clone(),
        }))
}

fn index_table_lifecycle_state(
    state: &ServerState,
    index_name: &str,
) -> Result<Option<(TableLifecycleState, IndexMetadata)>> {
    let guard = state
        .catalog
        .read()
        .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
    let Some(index) = guard.get_index(index_name) else {
        return Ok(None);
    };
    Ok(guard.get_table(&index.table).map(|table| {
        (
            TableLifecycleState {
                table_ref: TableRef::new(table_fqn_string(table)),
                table_id: table.table_id,
                table: table.clone(),
            },
            index.clone(),
        )
    }))
}

fn default_table_ref(table_name: &str) -> String {
    if table_name.matches('.').count() >= 2 {
        table_name.to_string()
    } else {
        format!("default.default.{table_name}")
    }
}

pub(crate) fn sync_catalog_to_store(state: &ServerState) -> Result<()> {
    let guard = state
        .catalog
        .read()
        .map_err(|_| ServerError::Internal("catalog lock poisoned".into()))?;
    let tables = guard.list_tables();
    let mut txn = state.store.begin(TxnMode::ReadWrite)?;
    delete_prefix(&mut txn, TABLES_PREFIX)?;
    for table in tables {
        let persisted = PersistedTableMeta::try_from(&table)
            .map_err(|err| ServerError::Internal(err.to_string()))?;
        let value = bincode_config()
            .serialize(&persisted)
            .map_err(|err| ServerError::Internal(err.to_string()))?;
        txn.put(
            table_key(&table.catalog_name, &table.namespace_name, &table.name),
            value,
        )?;
    }
    txn.commit_self()?;
    Ok(())
}

fn delete_prefix<'a, T: KVTransaction<'a>>(txn: &mut T, prefix: &[u8]) -> Result<()> {
    let mut keys = Vec::new();
    for (key, _) in txn.scan_prefix(prefix)? {
        keys.push(key);
    }
    for key in keys {
        txn.delete(key)?;
    }
    Ok(())
}

fn table_key(catalog_name: &str, namespace_name: &str, table_name: &str) -> Vec<u8> {
    let mut key = TABLES_PREFIX.to_vec();
    key.extend_from_slice(catalog_name.as_bytes());
    key.push(b'/');
    key.extend_from_slice(namespace_name.as_bytes());
    key.push(b'/');
    key.extend_from_slice(table_name.as_bytes());
    key
}

fn stream_response(state: Arc<ServerState>, request: SqlRequest, ctx: &RequestContext) -> Response {
    let requires_write = is_write_sql(&request.sql);
    if requires_write {
        if let Err(err) = state.lifecycle_state.check_write_allowed() {
            return error_response(err, ctx);
        }
    }
    let (sender, receiver) = mpsc::channel::<EncodedStreamFrame>(256);
    let sql = request.sql.clone();
    let correlation_id = ctx.correlation_id.clone();
    let max_response_size = state.config.max_response_size;
    let timeout = state.config.query_timeout;
    let memory_policy = state.effective_memory_policy();
    let queue_max_bytes = memory_policy.stream_queue_max_bytes();
    let queue_bytes_sem = Arc::new(Semaphore::new(queue_max_bytes));
    let done_bytes = encode_stream_frame_bytes(&StreamItem {
        row: None,
        error: None,
        done: true,
    })
    .unwrap_or_else(|_| {
        axum::body::Bytes::from_static(b"{\"row\":null,\"error\":null,\"done\":true}\n")
    });
    let done_len = done_bytes.len();
    let metrics = state.metrics.clone();
    let actor = ctx.actor.clone();
    let mut audit = None;
    if state.config.audit_log_enabled && is_ddl(&sql) {
        audit = Some(state.audit.clone());
    }

    let session_id = request.session_id.clone();
    let state_clone = state.clone();
    let memory_policy = memory_policy.clone();
    let deadline = tokio::time::Instant::now() + timeout;
    let response_correlation_id = correlation_id.clone();
    tokio::spawn(async move {
        let start = Instant::now();
        if sender.is_closed() {
            return;
        }
        let mut bytes_sent = 0usize;
        let queue_observation = Arc::new(QueueAllocationObservation::default());
        let mut success = true;
        let mut source = match session_id {
            Some(id) => {
                let parsed = match id.parse::<SessionId>() {
                    Ok(id) => id,
                    Err(_) => {
                        send_stream_error_until(
                            &sender,
                            ServerError::BadRequest("invalid session_id".into()),
                            &correlation_id,
                            deadline,
                        )
                        .await;
                        return;
                    }
                };
                match wait_for_stream_start(
                    &sender,
                    deadline,
                    state_clone.session_manager.get_transaction(&parsed),
                )
                .await
                {
                    StreamStart::Completed(Ok(handle)) => {
                        let operation =
                            match wait_for_stream_start(&sender, deadline, handle.lock_operation())
                                .await
                            {
                                StreamStart::Completed(operation) => operation,
                                StreamStart::Closed => return,
                                StreamStart::TimedOut => {
                                    send_stream_error_until(
                                        &sender,
                                        ServerError::Timeout("query timeout".into()),
                                        &correlation_id,
                                        deadline,
                                    )
                                    .await;
                                    return;
                                }
                            };
                        let catalog_txn_guard_kind = match wait_for_stream_start(
                            &sender,
                            deadline,
                            handle.catalog_txn_guard_kind(&operation),
                        )
                        .await
                        {
                            StreamStart::Completed(kind) => kind,
                            StreamStart::Closed => return,
                            StreamStart::TimedOut => {
                                send_stream_error_until(
                                    &sender,
                                    ServerError::Timeout("query timeout".into()),
                                    &correlation_id,
                                    deadline,
                                )
                                .await;
                                return;
                            }
                        };
                        let catalog_txn_operation =
                            if catalog_txn_guard_kind != SessionCatalogTxnGuardKind::None {
                                None
                            } else {
                                let catalog_txn_guard = match wait_for_stream_start(
                                    &sender,
                                    deadline,
                                    Arc::clone(&state_clone.catalog_txn_gate).read_owned(),
                                )
                                .await
                                {
                                    StreamStart::Completed(guard) => guard,
                                    StreamStart::Closed => return,
                                    StreamStart::TimedOut => {
                                        send_stream_error_until(
                                            &sender,
                                            ServerError::Timeout("query timeout".into()),
                                            &correlation_id,
                                            deadline,
                                        )
                                        .await;
                                        return;
                                    }
                                };
                                Some(catalog_txn_guard)
                            };
                        match wait_for_stream_start(
                            &sender,
                            deadline,
                            route_session_statement_for_execution(
                                &state_clone,
                                &handle,
                                &sql,
                                &correlation_id,
                            ),
                        )
                        .await
                        {
                            StreamStart::Completed(Ok(_)) => {}
                            StreamStart::Completed(Err(err)) => {
                                send_stream_error_until(&sender, err, &correlation_id, deadline)
                                    .await;
                                return;
                            }
                            StreamStart::Closed => return,
                            StreamStart::TimedOut => {
                                send_stream_error_until(
                                    &sender,
                                    ServerError::Timeout("query timeout".into()),
                                    &correlation_id,
                                    deadline,
                                )
                                .await;
                                return;
                            }
                        }
                        StreamSource::Handle {
                            handle,
                            operation,
                            _catalog_txn_operation: catalog_txn_operation,
                        }
                    }
                    StreamStart::Completed(Err(err)) => {
                        send_stream_error_until(&sender, err, &correlation_id, deadline).await;
                        return;
                    }
                    StreamStart::Closed => return,
                    StreamStart::TimedOut => {
                        send_stream_error_until(
                            &sender,
                            ServerError::Timeout("query timeout".into()),
                            &correlation_id,
                            deadline,
                        )
                        .await;
                        return;
                    }
                }
            }
            None => {
                let catalog_txn_operation = if mutates_catalog(&sql) {
                    let ordering = match wait_for_stream_start(
                        &sender,
                        deadline,
                        Arc::clone(&state_clone.catalog_ddl_order_gate).lock_owned(),
                    )
                    .await
                    {
                        StreamStart::Completed(guard) => guard,
                        StreamStart::Closed => return,
                        StreamStart::TimedOut => {
                            send_stream_error_until(
                                &sender,
                                ServerError::Timeout("query timeout".into()),
                                &correlation_id,
                                deadline,
                            )
                            .await;
                            return;
                        }
                    };
                    match wait_for_stream_start(
                        &sender,
                        deadline,
                        Arc::clone(&state_clone.catalog_txn_gate).write_owned(),
                    )
                    .await
                    {
                        StreamStart::Completed(guard) => CatalogTxnOperation::Write {
                            _guard: guard,
                            _ordering: ordering,
                        },
                        StreamStart::Closed => return,
                        StreamStart::TimedOut => {
                            send_stream_error_until(
                                &sender,
                                ServerError::Timeout("query timeout".into()),
                                &correlation_id,
                                deadline,
                            )
                            .await;
                            return;
                        }
                    }
                } else {
                    match wait_for_stream_start(
                        &sender,
                        deadline,
                        Arc::clone(&state_clone.catalog_txn_gate).read_owned(),
                    )
                    .await
                    {
                        StreamStart::Completed(guard) => {
                            CatalogTxnOperation::Read { _guard: guard }
                        }
                        StreamStart::Closed => return,
                        StreamStart::TimedOut => {
                            send_stream_error_until(
                                &sender,
                                ServerError::Timeout("query timeout".into()),
                                &correlation_id,
                                deadline,
                            )
                            .await;
                            return;
                        }
                    }
                };
                let txn_mode = sql_transaction_mode(requires_write);
                match wait_for_stream_start(
                    &sender,
                    deadline,
                    state_clone.begin_sql_txn_with_mode(txn_mode),
                )
                .await
                {
                    StreamStart::Completed(Ok(txn)) => StreamSource::Txn {
                        txn,
                        _catalog_txn_operation: catalog_txn_operation,
                    },
                    StreamStart::Completed(Err(err)) => {
                        send_stream_error_until(&sender, err, &correlation_id, deadline).await;
                        return;
                    }
                    StreamStart::Closed => return,
                    StreamStart::TimedOut => {
                        send_stream_error_until(
                            &sender,
                            ServerError::Timeout("query timeout".into()),
                            &correlation_id,
                            deadline,
                        )
                        .await;
                        return;
                    }
                }
            }
        };

        if sender.is_closed() {
            if let StreamSource::Txn { txn, .. } = source {
                let _ = txn.async_rollback().await;
            }
            return;
        }
        let mut stream = match &mut source {
            StreamSource::Handle {
                handle, operation, ..
            } => handle.query_with_operation(&sql, operation),
            StreamSource::Txn { txn, .. } => txn.async_query(&sql),
        };
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                send_stream_error_until(
                    &sender,
                    ServerError::Timeout("query timeout".into()),
                    &correlation_id,
                    deadline,
                )
                .await;
                success = false;
                break;
            }

            tokio::select! {
                _ = sender.closed() => {
                    success = false;
                    break;
                }
                item = tokio::time::timeout(remaining, stream.next()) => {
                    let next = match item {
                        Ok(value) => value,
                        Err(_) => {
                            send_stream_error_until(
                                &sender,
                                ServerError::Timeout("query timeout".into()),
                                &correlation_id,
                                deadline,
                            )
                            .await;
                            success = false;
                            break;
                        }
                    };

                    match next {
                        Some(Ok(row)) => {
                            let item = StreamItem {
                                row: Some(row.values),
                                error: None,
                                done: false,
                            };
                            let frame_len = match stream_frame_len(&item) {
                                Ok(bytes) => bytes,
                                Err(err) => {
                                    send_stream_error_until(
                                        &sender,
                                        ServerError::Internal(err.to_string()),
                                        &correlation_id,
                                        deadline,
                                    )
                                    .await;
                                    success = false;
                                    break;
                                }
                            };
                            if frame_len > queue_max_bytes || frame_len > u32::MAX as usize {
                                send_stream_error_until(
                                    &sender,
                                    ServerError::PayloadTooLarge("stream frame exceeds queue byte limit".into()),
                                    &correlation_id,
                                    deadline,
                                ).await;
                                success = false;
                                break;
                            }
                            let projected_total = bytes_sent
                                .checked_add(frame_len)
                                .and_then(|total| total.checked_add(done_len));
                            let Some(projected_total) = projected_total else {
                                send_stream_error_until(
                                    &sender,
                                    ServerError::PayloadTooLarge("response size exceeds limit".into()),
                                    &correlation_id,
                                    deadline,
                                )
                                .await;
                                success = false;
                                break;
                            };
                            if let Err(err) =
                                memory_policy.enforce_output_bytes(projected_total as u64)
                            {
                                send_stream_error_until(
                                    &sender,
                                    err,
                                    &correlation_id,
                                    deadline,
                                )
                                .await;
                                success = false;
                                break;
                            }
                            if projected_total > max_response_size {
                                send_stream_error_until(
                                    &sender,
                                    ServerError::PayloadTooLarge(
                                        "response size exceeds limit".into(),
                                    ),
                                    &correlation_id,
                                    deadline,
                                )
                                .await;
                                success = false;
                                break;
                            }
                            let permits = u32::try_from(frame_len)
                                .unwrap_or(u32::MAX);
                            let permit = match acquire_stream_queue_permit(
                                &queue_bytes_sem,
                                &sender,
                                permits,
                                deadline,
                                &metrics,
                            )
                            .await
                            {
                                QueuePermitWait::Acquired(permit) => permit,
                                QueuePermitWait::Closed => {
                                    success = false;
                                    break;
                                }
                                QueuePermitWait::TimedOut => {
                                    send_stream_error_until(
                                        &sender,
                                        ServerError::Timeout("query timeout".into()),
                                        &correlation_id,
                                        deadline,
                                    )
                                    .await;
                                    success = false;
                                    break;
                                }
                            };
                            let frame_bytes = match encode_stream_frame_bytes(&item) {
                                Ok(bytes) => bytes,
                                Err(err) => {
                                    drop(permit);
                                    send_stream_error_until(&sender, ServerError::Internal(err.to_string()), &correlation_id, deadline).await;
                                    success = false;
                                    break;
                                }
                            };
                            bytes_sent += frame_len;
                            let mut frame = EncodedStreamFrame {
                                bytes: frame_bytes,
                                is_terminal: false,
                                _queue_permit: Some(permit),
                                _allocation: None,
                            };
                            frame.observe_queue_allocation(queue_observation.clone());
                            match sender.try_send(frame) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(frame)) => {
                                    metrics.record_backpressure();
                                    if !send_stream_item_until(&sender, frame, deadline).await {
                                        success = false;
                                        break;
                                    }
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                    success = false;
                                    break;
                                }
                            }
                        }
                        Some(Err(err)) => {
                            send_stream_error_until(
                                &sender,
                                ServerError::Sql(err.into()),
                                &correlation_id,
                                deadline,
                            )
                            .await;
                            success = false;
                            break;
                        }
                        None => break,
                    }
                }
            }
        }

        drop(stream);
        if let StreamSource::Handle {
            handle, operation, ..
        } = &source
        {
            let _ = handle.wait_for_idle_with_operation(operation).await;
        }
        if let StreamSource::Txn { txn, .. } = source {
            // A SELECT can allocate a sequence value. Finalize that write only
            // after successful streaming; errors or cancellation roll it back.
            let result = if success && !sender.is_closed() && requires_write {
                txn.async_commit().await
            } else {
                txn.async_rollback().await
            };
            if let Err(err) = result {
                success = false;
                send_stream_error_until(
                    &sender,
                    ServerError::Sql(err.into()),
                    &correlation_id,
                    deadline,
                )
                .await;
            }
        }
        if let Some(logger) = audit {
            logger.log_ddl(&sql, actor.as_deref(), &correlation_id);
        }
        metrics.record_query(start.elapsed(), success);
        if success && !sender.is_closed() {
            let final_total = bytes_sent.saturating_add(done_len);
            if let Err(err) = memory_policy.enforce_output_bytes(final_total as u64) {
                send_stream_error_until(&sender, err, &correlation_id, deadline).await;
            } else if final_total > max_response_size {
                send_stream_error_until(
                    &sender,
                    ServerError::PayloadTooLarge("response size exceeds limit".into()),
                    &correlation_id,
                    deadline,
                )
                .await;
            } else {
                let _ = send_stream_item_until(
                    &sender,
                    EncodedStreamFrame {
                        bytes: done_bytes,
                        is_terminal: true,
                        _queue_permit: None,
                        _allocation: None,
                    },
                    deadline,
                )
                .await;
            }
        }
    });

    let stream = response_stream_until(receiver, deadline, response_correlation_id)
        .map(Ok::<axum::body::Bytes, Infallible>);

    let body = axum::body::Body::from_stream(stream);
    axum::response::Response::builder()
        .status(axum::http::StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/jsonl")
        .body(body)
        .unwrap_or_else(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn stream_item_error(err: ServerError, correlation_id: &str) -> StreamItem {
    StreamItem {
        row: None,
        error: Some(StreamError {
            code: err.error_code(),
            message: err.to_string(),
            correlation_id: correlation_id.to_string(),
        }),
        done: false,
    }
}

fn map_execution_results(
    exec_results: Vec<alopex_sql::executor::ExecutionResult>,
    routing_diagnostics: Vec<RoutingDiagnostics>,
) -> SqlResponse {
    let results: Vec<SqlResultResponse> =
        exec_results.into_iter().map(map_execution_result).collect();
    let last_result = results
        .last()
        .cloned()
        .unwrap_or_else(|| SqlResultResponse {
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
        });
    SqlResponse {
        last_result,
        results,
        routing_diagnostics,
        session_id: None,
        expires_at: None,
    }
}

enum OpenAndRunAttempt {
    Completed(Result<SqlResponse>),
    Fallback,
}

/// Begin and run the first statement of a new session on one worker command.
///
/// Plan and routing failures return before any KV transaction exists. A batch
/// or a non-empty table lifecycle stays on the begin-then-execute path.
async fn open_and_run_fresh_session(
    state: &Arc<ServerState>,
    request: &SqlRequest,
    ctx: &RequestContext,
    start: Instant,
    retain_catalog_reader: bool,
    parsed: Option<&[Statement]>,
) -> OpenAndRunAttempt {
    let raw = match request.session_id.as_deref() {
        Some(raw) => raw,
        None => {
            return OpenAndRunAttempt::Completed(Err(ServerError::BadRequest(
                "begin_session requires session_id".into(),
            )));
        }
    };
    let session_id = match raw.parse::<SessionId>() {
        Ok(session_id) => session_id,
        Err(_) => {
            return OpenAndRunAttempt::Completed(Err(ServerError::BadRequest(
                "invalid session_id".into(),
            )));
        }
    };
    let deadline = tokio::time::Instant::now() + state.config.query_timeout;
    let copy_security = match state.config.copy_security_config() {
        Ok(config) => config,
        Err(error) => return OpenAndRunAttempt::Completed(Err(error)),
    };
    let memory = state.effective_memory_policy().sql_policy();
    let planned = match plan_statements_once(
        &state.catalog,
        request.sql.as_str(),
        parsed,
        memory.as_ref(),
        &copy_security,
    ) {
        Ok(planned) => planned,
        Err(error) => {
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(ServerError::Sql(error.into())));
        }
    };
    if planned.len() != 1 {
        return OpenAndRunAttempt::Fallback;
    }
    let trace_id = sql_timing_id(&ctx.correlation_id);
    let plan_started = trace_id.map(|_| Instant::now());
    let routing = match route_planned_sql(state, planned, &ctx.correlation_id) {
        Ok(plan) => plan,
        Err(error) => {
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(error));
        }
    };
    if let Some(diagnostic) = future_distributed_diagnostic(&routing.diagnostics) {
        state.metrics.record_query(start.elapsed(), false);
        return OpenAndRunAttempt::Completed(Err(future_distributed_error(diagnostic)));
    }
    match table_lifecycle_candidates(state, &routing.planned) {
        Ok(candidates) if candidates.is_empty() => {}
        Ok(_) => return OpenAndRunAttempt::Fallback,
        Err(error) => {
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(error));
        }
    }
    if let Some(started) = plan_started {
        log_sql_timing(trace_id, "route_plan", started.elapsed());
    }
    let catalog_read =
        match wait_until_deadline(deadline, Arc::clone(&state.catalog_txn_gate).read_owned()).await
        {
            SqlDeadline::Completed(guard) => guard,
            SqlDeadline::TimedOut { .. } => {
                state.metrics.record_query(start.elapsed(), false);
                return OpenAndRunAttempt::Completed(Err(ServerError::Timeout(
                    "query timeout".into(),
                )));
            }
        };
    let diagnostics = routing.diagnostics;
    let plans = routing
        .planned
        .into_iter()
        .map(|statement| statement.plan)
        .collect();
    // A client session stays writable after its first statement, including a read.
    let execution = alopex_sql::storage::async_storage::open_and_run_planned_statements(
        state.async_store.as_ref(),
        Arc::clone(&state.catalog),
        plans,
        TxnMode::ReadWrite,
        memory,
        Some(copy_security),
        trace_id,
    );
    tokio::pin!(execution);
    let opened = match wait_for_sql_deadline(execution.as_mut(), deadline).await {
        SqlDeadline::TimedOut { started: false } => {
            drop(catalog_read);
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(ServerError::Timeout("query timeout".into())));
        }
        SqlDeadline::TimedOut { started: true } => {
            if let Ok(opened) = execution.await {
                let _ = opened.bridge.async_rollback().await;
            }
            drop(catalog_read);
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(ServerError::Timeout("query timeout".into())));
        }
        SqlDeadline::Completed(result) => result,
    };
    let opened = match opened {
        Ok(opened) => opened,
        Err(error) => {
            drop(catalog_read);
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(ServerError::Sql(error.into())));
        }
    };
    let handle = TxnHandle::new(Box::new(opened.bridge) as Box<dyn ErasedAsyncSqlTransaction>);
    if retain_catalog_reader {
        let operation = handle.lock_operation().await;
        handle
            .store_catalog_read_guard(catalog_read, &operation)
            .await;
    } else {
        drop(catalog_read);
    }
    let (session_id, expires_at) = match state
        .session_manager
        .insert_open_transaction(session_id, handle)
        .await
    {
        Ok(opened) => opened,
        Err(error) => {
            state.metrics.record_query(start.elapsed(), false);
            return OpenAndRunAttempt::Completed(Err(error));
        }
    };
    state.metrics.record_query(start.elapsed(), true);
    let map_started = trace_id.map(|_| Instant::now());
    let mut response = map_execution_results(opened.rows, diagnostics);
    response.session_id = Some(session_id.to_string());
    response.expires_at = Some(chrono::DateTime::<chrono::Utc>::from(expires_at).to_rfc3339());
    if let Some(started) = map_started {
        log_sql_timing(trace_id, "result_map", started.elapsed());
    }
    OpenAndRunAttempt::Completed(Ok(response))
}

async fn open_client_session(
    state: &Arc<ServerState>,
    session_id: Option<&str>,
) -> Result<(SessionId, std::time::SystemTime)> {
    let raw = session_id
        .ok_or_else(|| ServerError::BadRequest("begin_session requires session_id".into()))?;
    let session_id = raw
        .parse::<SessionId>()
        .map_err(|_| ServerError::BadRequest("invalid session_id".into()))?;
    state
        .session_manager
        .create_and_begin_with_id(session_id)
        .await
}

fn map_execution_result(exec_result: alopex_sql::executor::ExecutionResult) -> SqlResultResponse {
    match exec_result {
        alopex_sql::executor::ExecutionResult::Query(query) => SqlResultResponse {
            columns: query
                .columns
                .into_iter()
                .map(|col| ColumnInfoResponse {
                    name: col.name,
                    data_type: type_to_string(&col.data_type),
                })
                .collect(),
            rows: query.rows,
            affected_rows: None,
        },
        alopex_sql::executor::ExecutionResult::RowsAffected(rows) => SqlResultResponse {
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: Some(rows),
        },
        alopex_sql::executor::ExecutionResult::Success => SqlResultResponse {
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
        },
    }
}

fn type_to_string(data_type: &alopex_sql::planner::ResolvedType) -> String {
    match data_type {
        alopex_sql::planner::ResolvedType::Integer => "INTEGER".to_string(),
        alopex_sql::planner::ResolvedType::BigInt => "BIGINT".to_string(),
        alopex_sql::planner::ResolvedType::Float => "FLOAT".to_string(),
        alopex_sql::planner::ResolvedType::Double => "DOUBLE".to_string(),
        alopex_sql::planner::ResolvedType::Text => "TEXT".to_string(),
        alopex_sql::planner::ResolvedType::Blob => "BLOB".to_string(),
        alopex_sql::planner::ResolvedType::Boolean => "BOOLEAN".to_string(),
        alopex_sql::planner::ResolvedType::Timestamp => "TIMESTAMP".to_string(),
        alopex_sql::planner::ResolvedType::Date => "DATE".to_string(),
        alopex_sql::planner::ResolvedType::Time => "TIME".to_string(),
        alopex_sql::planner::ResolvedType::Interval => "INTERVAL".to_string(),
        alopex_sql::planner::ResolvedType::Decimal { precision, scale } => {
            format!("DECIMAL({precision},{scale})")
        }
        alopex_sql::planner::ResolvedType::Json => "JSON".to_string(),
        alopex_sql::planner::ResolvedType::Array(_)
        | alopex_sql::planner::ResolvedType::Map { .. }
        | alopex_sql::planner::ResolvedType::Struct(_) => data_type.to_string(),
        alopex_sql::planner::ResolvedType::Vector { dimension, metric } => {
            format!("VECTOR({dimension}, {metric:?})")
        }
        alopex_sql::planner::ResolvedType::Null => "NULL".to_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatementSchemaClass {
    SchemaMutation,
    SequenceDdl,
    NonSchema,
    Unsupported,
}

impl StatementSchemaClass {
    fn is_schema_mutation(self) -> bool {
        matches!(self, Self::SchemaMutation | Self::SequenceDdl)
    }
}

fn classify_statement_schema(
    statement_kind: &alopex_sql::ast::StatementKind,
) -> StatementSchemaClass {
    // A statement owned by a future specialized host must not inherit schema
    // authorization merely because the generic classifier predates it.
    #[allow(unreachable_patterns)]
    match statement_kind {
        alopex_sql::ast::StatementKind::Explain {
            analyze: true,
            statement,
            ..
        } => classify_statement_schema(&statement.kind),
        alopex_sql::ast::StatementKind::Explain { .. } => StatementSchemaClass::NonSchema,
        alopex_sql::ast::StatementKind::CreateTable(_)
        | alopex_sql::ast::StatementKind::DropTable(_)
        | alopex_sql::ast::StatementKind::CreateView(_)
        | alopex_sql::ast::StatementKind::DropView(_)
        | alopex_sql::ast::StatementKind::AlterTable(_)
        | alopex_sql::ast::StatementKind::Truncate(_)
        | alopex_sql::ast::StatementKind::CreateIndex(_)
        | alopex_sql::ast::StatementKind::DropIndex(_) => StatementSchemaClass::SchemaMutation,
        alopex_sql::ast::StatementKind::CreateSequence(_)
        | alopex_sql::ast::StatementKind::AlterSequence(_)
        | alopex_sql::ast::StatementKind::DropSequence(_) => StatementSchemaClass::SequenceDdl,
        alopex_sql::ast::StatementKind::Select(_)
        | alopex_sql::ast::StatementKind::Values(_)
        | alopex_sql::ast::StatementKind::Insert(_)
        | alopex_sql::ast::StatementKind::Update(_)
        | alopex_sql::ast::StatementKind::Delete(_)
        | alopex_sql::ast::StatementKind::Merge(_)
        | alopex_sql::ast::StatementKind::Pragma { .. } => StatementSchemaClass::NonSchema,
        _ => StatementSchemaClass::Unsupported,
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SqlEffects {
    write: bool,
    ddl: bool,
    catalog_mutation: bool,
}

impl SqlEffects {
    fn classify(sql: &str) -> Self {
        // Classification depends only on the exact statement text and the fixed dialect.
        // Bound retained SQL per executor thread and avoid contention between requests.
        thread_local! {
            static LAST: std::cell::RefCell<Option<(String, SqlEffects)>> = const {
                std::cell::RefCell::new(None)
            };
        }
        if sql.len() > 4096 {
            return Self::parse(sql).unwrap_or_default();
        }
        LAST.with(|last| {
            if let Some((_, effects)) = last.borrow().as_ref().filter(|(text, _)| text == sql) {
                return *effects;
            }
            let Some(effects) = Self::parse(sql) else {
                return Self::default();
            };
            last.replace(Some((sql.to_owned(), effects)));
            effects
        })
    }

    fn parse(sql: &str) -> Option<Self> {
        let statements = alopex_sql::parser::Parser::parse_sql(&AlopexDialect, sql).ok()?;
        Some(Self::of_statements(&statements))
    }

    fn of_statements(statements: &[Statement]) -> Self {
        let mut effects = Self::default();
        for statement in statements {
            let schema = classify_statement_schema(&statement.kind);
            effects.write |= statement.kind.requires_write();
            effects.ddl |= schema.is_schema_mutation();
            effects.catalog_mutation |= schema == StatementSchemaClass::SchemaMutation;
        }
        effects
    }

    /// Classify `sql` and hand back the parse so the planner does not parse it again.
    ///
    /// The parse is returned only when this call performed it. A statement that the
    /// per-thread memo already knows is classified without any parse; the planner then
    /// either hits its plan cache or parses once itself. A statement that does not parse
    /// yields default effects and no statements, so the planner reports the parse error.
    fn classify_with_statements(sql: &str) -> (Self, Option<Arc<Vec<Statement>>>) {
        thread_local! {
            static LAST: std::cell::RefCell<Option<(String, SqlEffects)>> = const {
                std::cell::RefCell::new(None)
            };
        }
        let memoised = sql.len() <= 4096;
        if memoised {
            let known = LAST.with(|last| {
                last.borrow()
                    .as_ref()
                    .filter(|(text, _)| text == sql)
                    .map(|(_, effects)| *effects)
            });
            if let Some(effects) = known {
                return (effects, None);
            }
        }
        let Ok(statements) = alopex_sql::parser::Parser::parse_sql(&AlopexDialect, sql) else {
            return (Self::default(), None);
        };
        let effects = Self::of_statements(&statements);
        if memoised {
            LAST.with(|last| last.replace(Some((sql.to_owned(), effects))));
        }
        (effects, Some(Arc::new(statements)))
    }
}

fn mutates_catalog(sql: &str) -> bool {
    SqlEffects::classify(sql).catalog_mutation
}

fn is_ddl(sql: &str) -> bool {
    SqlEffects::classify(sql).ddl
}

fn is_write_sql(sql: &str) -> bool {
    SqlEffects::classify(sql).write
}

fn sql_transaction_mode(requires_write: bool) -> TxnMode {
    if requires_write {
        TxnMode::ReadWrite
    } else {
        TxnMode::ReadOnly
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_hands_its_single_parse_to_the_planner_once() {
        // The memo is per thread; use text no other test shares.
        let sql = "INSERT INTO classify_once_t (id, v) VALUES (1, 'a'), (2, 'b')";
        let (effects, parsed) = SqlEffects::classify_with_statements(sql);
        assert!(effects.write && !effects.ddl && !effects.catalog_mutation);
        let statements = parsed.expect("the first classification parses and returns the parse");
        assert_eq!(statements.len(), 1);
        // A memoised statement is classified without any parse, so there is nothing to hand over.
        let (again, parsed_again) = SqlEffects::classify_with_statements(sql);
        assert_eq!(again, effects);
        assert!(parsed_again.is_none());
        // The returned parse classifies exactly like the standalone classifier.
        assert_eq!(SqlEffects::of_statements(&statements), effects);
        assert_eq!(SqlEffects::classify(sql), effects);
    }

    #[test]
    fn classification_of_unparseable_sql_returns_defaults_and_no_parse() {
        let (effects, parsed) = SqlEffects::classify_with_statements("SELEC nope FROM");
        assert_eq!(effects, SqlEffects::default());
        assert!(parsed.is_none());
    }

    #[test]
    fn classification_keeps_schema_effects_when_it_returns_the_parse() {
        let (effects, parsed) =
            SqlEffects::classify_with_statements("CREATE TABLE classify_once_ddl (id INTEGER)");
        assert!(effects.ddl && effects.catalog_mutation && effects.write);
        assert!(parsed.is_some());
        let (long_effects, long_parsed) = SqlEffects::classify_with_statements(&format!(
            "INSERT INTO classify_once_t (id, v) VALUES {}",
            (0..400)
                .map(|n| format!("({n}, '{n:040}')"))
                .collect::<Vec<_>>()
                .join(",")
        ));
        // Text beyond the memo bound is parsed on every call and always hands the parse over.
        assert!(long_effects.write);
        assert!(long_parsed.is_some());
    }

    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use tracing::field::{Field, Visit};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    #[test]
    fn scalar_sql_response_writes_each_row_once_as_bare_json() {
        use alopex_sql::storage::SqlValue;

        let row = vec![
            SqlValue::Integer(1),
            SqlValue::Double(0.5),
            SqlValue::Null,
            SqlValue::Text("Null".into()),
            SqlValue::Boolean(true),
            SqlValue::Blob(vec![1, 2]),
        ];
        let response = SqlResponse {
            last_result: SqlResultResponse {
                columns: vec![ColumnInfoResponse {
                    name: "id".into(),
                    data_type: "INTEGER".into(),
                }],
                rows: vec![row.clone()],
                affected_rows: None,
            },
            results: vec![SqlResultResponse {
                columns: vec![ColumnInfoResponse {
                    name: "id".into(),
                    data_type: "INTEGER".into(),
                }],
                rows: vec![row],
                affected_rows: None,
            }],
            routing_diagnostics: Vec::new(),
            session_id: None,
            expires_at: None,
        };
        let json = serde_json::to_string(&ScalarSqlResponse::new(response)).unwrap();
        assert!(json.contains("\"values\":\"scalar\""));
        assert!(json.contains("[1,0.5,null,\"Null\",true,{\"Blob\":[1,2]}]"));
        assert_eq!(json.matches("0.5").count(), 1);
        assert!(!json.contains("\"Integer\""));
        let tagged = SqlResponse {
            last_result: SqlResultResponse {
                columns: Vec::new(),
                rows: vec![vec![SqlValue::Integer(1)]],
                affected_rows: None,
            },
            results: Vec::new(),
            routing_diagnostics: Vec::new(),
            session_id: None,
            expires_at: None,
        };
        let tagged_json = serde_json::to_string(&tagged).unwrap();
        assert!(tagged_json.contains("\"Integer\""));
        assert!(!tagged_json.contains("\"values\""));
        let non_finite = SqlResponse {
            last_result: SqlResultResponse {
                columns: Vec::new(),
                rows: vec![vec![SqlValue::Double(f64::NAN)]],
                affected_rows: None,
            },
            results: Vec::new(),
            routing_diagnostics: Vec::new(),
            session_id: None,
            expires_at: None,
        };
        assert!(serde_json::to_vec(&ScalarSqlResponse::new(non_finite)).is_err());

        let begun = SqlResponse {
            last_result: SqlResultResponse {
                columns: Vec::new(),
                rows: Vec::new(),
                affected_rows: Some(1),
            },
            results: Vec::new(),
            routing_diagnostics: Vec::new(),
            session_id: Some("11111111-1111-1111-1111-111111111111".into()),
            expires_at: Some("2026-12-20T00:00:00+00:00".into()),
        };
        let begun_json = serde_json::to_string(&ScalarSqlResponse::new(begun)).unwrap();
        assert!(begun_json.contains("\"session_id\":\"11111111-1111-1111-1111-111111111111\""));
        assert!(begun_json.contains("\"expires_at\":\"2026-12-20T00:00:00+00:00\""));
    }

    #[test]
    fn batch_effects_preserve_earlier_schema_and_write_statements() {
        let effects =
            SqlEffects::classify("CREATE TABLE t (id INT); INSERT INTO t VALUES (1); SELECT 1");
        assert!(effects.ddl && effects.catalog_mutation && effects.write);
        let effects = SqlEffects::classify("CREATE SEQUENCE ids; SELECT 1");
        assert!(effects.ddl && !effects.catalog_mutation);
        let effects = SqlEffects::classify("EXPLAIN INSERT INTO t VALUES (1)");
        assert!(!effects.write && !effects.ddl && !effects.catalog_mutation);
    }

    struct TimingFields(BTreeMap<String, String>);

    impl Visit for TimingFields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    struct PrivateTimingEvents(Arc<Mutex<Vec<TimingFields>>>);

    struct TimingOverrideReset;

    impl Drop for TimingOverrideReset {
        fn drop(&mut self) {
            SQL_TIMING_TEST_OVERRIDE.with(|override_| override_.set(None));
        }
    }

    impl<S: Subscriber> Layer<S> for PrivateTimingEvents {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            if event.metadata().target() != "alopex_sql_private_timing" {
                return;
            }
            let mut fields = TimingFields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().expect("timing event lock").push(fields);
        }
    }

    async fn controlled_response(completed_ms: u64, observed_ms: u64) -> Result<u8> {
        let start = tokio::time::Instant::now();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::time::advance(Duration::from_millis(completed_ms)).await;
        TimedSqlSender(sender).send(Ok(1)).unwrap();
        tokio::time::advance(Duration::from_millis(observed_ms - completed_ms)).await;
        await_detached_coordinator(async {}, receiver, start + Duration::from_millis(10)).await
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_completion_before_deadline() {
        assert_eq!(controlled_response(2, 3).await.unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_completion_after_deadline() {
        assert!(matches!(
            controlled_response(12, 15).await,
            Err(ServerError::Timeout(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_observation_delay_preserves_completion() {
        assert_eq!(controlled_response(2, 30).await.unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_start_after_deadline_remains_timeout() {
        assert!(matches!(
            controlled_response(15, 16).await,
            Err(ServerError::Timeout(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_deadline_equality_is_accepted() {
        assert_eq!(controlled_response(10, 30).await.unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_disconnected_coordinator_is_internal_error() {
        let (sender, receiver) =
            tokio::sync::oneshot::channel::<(tokio::time::Instant, Result<()>)>();
        drop(sender);
        assert!(matches!(
            await_detached_coordinator(
                async {},
                receiver,
                tokio::time::Instant::now() + Duration::from_millis(10)
            )
            .await,
            Err(ServerError::Internal(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_json_delay_does_not_change_query_completion() {
        let result = controlled_response(2, 3).await.unwrap();
        tokio::time::advance(Duration::from_millis(30)).await;
        assert_eq!(serde_json::to_string(&result).unwrap(), "1");
    }

    #[tokio::test(start_paused = true)]
    async fn controlled_cleanup_guard_hold_does_not_reclassify_completed_response() {
        let (_dir, state) = catalog_guard_test_server();
        let guard = Arc::clone(&state.catalog_txn_gate).read_owned().await;
        let start = tokio::time::Instant::now();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        TimedSqlSender(sender).send(Ok(1)).unwrap();
        tokio::time::advance(Duration::from_millis(50)).await;
        assert_eq!(
            await_detached_coordinator(async {}, receiver, start + Duration::from_millis(10))
                .await
                .unwrap(),
            1
        );
        drop(guard);
    }

    #[tokio::test]
    async fn coordinator_response_detaches_the_remainder() {
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        let work = async move {
            TimedSqlSender(response_tx).send(Ok(1u8)).expect("response");
            gate_rx.await.expect("gate");
            done_tx.send(2u8).expect("done");
        };
        let result = await_detached_coordinator(
            work,
            response_rx,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("response");
        assert_eq!(result, 1);
        gate_tx.send(()).expect("open gate");
        assert_eq!(done_rx.await.expect("remainder"), 2);
    }

    fn done_stream_item() -> EncodedStreamFrame {
        EncodedStreamFrame {
            bytes: encode_stream_frame_bytes(&StreamItem {
                row: None,
                error: None,
                done: true,
            })
            .expect("done json"),
            is_terminal: true,
            _queue_permit: None,
            _allocation: None,
        }
    }

    #[test]
    fn fixed_stream_encoder_rejects_count_mismatch() {
        let item = StreamItem {
            row: None,
            error: None,
            done: true,
        };
        let wire = b"{\"row\":null,\"error\":null,\"done\":true}\n";
        assert!(encode_stream_frame_sized(&item, 0).is_err());
        assert!(encode_stream_frame_sized(&item, wire.len() - 1).is_err());
        assert_eq!(
            encode_stream_frame_sized(&item, wire.len())
                .unwrap()
                .as_ref(),
            wire
        );
        assert!(encode_stream_frame_sized(&item, wire.len() + 1).is_err());
    }

    #[test]
    fn stream_frame_count_matches_independent_jsonl_wire() {
        // Literal wire contract, independent of the production encoder.
        let item = StreamItem {
            row: None,
            error: None,
            done: true,
        };
        let wire = b"{\"row\":null,\"error\":null,\"done\":true}\n";
        assert_eq!(stream_frame_len(&item).unwrap(), wire.len());
        assert_eq!(encode_stream_frame_bytes(&item).unwrap().as_ref(), wire);
    }

    #[tokio::test]
    async fn fixed_queue_allocation_peak_and_release() {
        // Exact boxed storage has no spare capacity; only queue-owned payload is measured.
        let sem = Arc::new(Semaphore::new(256));
        let (tx, rx) = mpsc::channel(8);
        let literal = b"{\"row\":null,\"error\":null,\"done\":true}\n";
        let observation = Arc::new(QueueAllocationObservation::default());
        for n in 1..=4 {
            let mut frame = done_stream_item();
            assert_eq!(frame.bytes.as_ref(), literal);
            frame._queue_permit = Some(
                sem.clone()
                    .acquire_many_owned(literal.len() as u32)
                    .await
                    .unwrap(),
            );
            frame.observe_queue_allocation(observation.clone());
            tx.send(frame)
                .await
                .unwrap_or_else(|_| panic!("receiver open"));
            let owned = observation
                .current
                .load(std::sync::atomic::Ordering::SeqCst);
            assert_eq!(owned, n * literal.len());
        }
        assert_eq!(
            observation.peak.load(std::sync::atomic::Ordering::SeqCst),
            4 * literal.len()
        );
        drop(rx);
        assert_eq!(
            observation
                .current
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        assert_eq!(sem.available_permits(), 256);
    }

    #[tokio::test]
    async fn queue_retained_bytes_release_and_blocked_wait_termination() {
        let sem = Arc::new(Semaphore::new(128));
        let (sender, receiver) = mpsc::channel(2);
        let permit = sem.clone().acquire_many_owned(100).await.unwrap();
        let mut frame = done_stream_item();
        frame._queue_permit = Some(permit);
        sender
            .send(frame)
            .await
            .unwrap_or_else(|_| panic!("open receiver"));
        assert_eq!(sem.available_permits(), 28, "queued bytes remain reserved");
        let (_dir, state) = catalog_guard_test_server();
        assert!(matches!(
            acquire_stream_queue_permit(
                &sem,
                &sender,
                29,
                tokio::time::Instant::now(),
                &state.metrics
            )
            .await,
            QueuePermitWait::TimedOut
        ));
        assert_eq!(
            sem.available_permits(),
            28,
            "timeout cannot leak a reservation"
        );
        drop(receiver);
        assert_eq!(
            sem.available_permits(),
            128,
            "disconnect drops queued reservations"
        );
        assert!(matches!(
            acquire_stream_queue_permit(
                &sem,
                &sender,
                1,
                tokio::time::Instant::now() + Duration::from_secs(1),
                &state.metrics
            )
            .await,
            QueuePermitWait::Closed
        ));
        let recovered = sem
            .clone()
            .try_acquire_many_owned(128)
            .expect("full capacity reusable");
        drop(recovered);
        assert_eq!(sem.available_permits(), 128);
    }

    #[tokio::test]
    async fn stream_send_stops_at_absolute_deadline_or_receiver_close() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender.send(done_stream_item()).await.expect("fill channel");
        assert!(
            !send_stream_item_until(&sender, done_stream_item(), tokio::time::Instant::now()).await
        );
        receiver.close();
        assert!(
            !send_stream_item_until(
                &sender,
                done_stream_item(),
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await
        );
    }

    #[tokio::test(start_paused = true)]
    async fn response_stream_times_out_once_and_closes_receiver_before_producer_cleanup() {
        let (sender, receiver) = mpsc::channel(1);
        let (cleanup_started_tx, cleanup_started_rx) = tokio::sync::oneshot::channel();
        let (release_cleanup_tx, release_cleanup_rx) = tokio::sync::oneshot::channel();
        let producer = tokio::spawn(async move {
            sender.closed().await;
            cleanup_started_tx.send(()).expect("cleanup observer");
            release_cleanup_rx.await.expect("cleanup release");
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let stream = response_stream_until(receiver, deadline, "stream-deadline".into());
        tokio::pin!(stream);

        let timeout = {
            let next = stream.next();
            tokio::pin!(next);
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_secs(5)).await;
            next.await.expect("timeout item")
        };
        let timeout: serde_json::Value = serde_json::from_slice(&timeout).expect("timeout json");
        assert_eq!(
            timeout["error"]["code"].as_str(),
            Some(
                ServerError::Timeout("query timeout".into())
                    .error_code()
                    .as_str()
            )
        );
        cleanup_started_rx
            .await
            .expect("deadline must release the producer");
        assert!(stream.next().await.is_none(), "timeout must be terminal");
        assert!(
            !producer.is_finished(),
            "response must finish while producer cleanup continues"
        );
        release_cleanup_tx.send(()).expect("cleanup receiver");
        producer.await.expect("producer cleanup");
    }

    #[tokio::test]
    async fn closed_stream_does_not_poll_pre_start_work() {
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        let polled = Arc::new(AtomicBool::new(false));
        let polled_by_future = Arc::clone(&polled);
        let future = futures::future::poll_fn(move |_| {
            polled_by_future.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(())
        });

        assert!(matches!(
            wait_for_stream_start(
                &sender,
                tokio::time::Instant::now() + Duration::from_secs(1),
                future,
            )
            .await,
            StreamStart::Closed
        ));
        assert!(!polled.load(Ordering::SeqCst));
    }

    fn catalog_guard_test_server() -> (tempfile::TempDir, Arc<ServerState>) {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        (temp_dir, server.state)
    }

    #[tokio::test]
    async fn session_sql_http_route_emits_seven_private_stages_only_when_enabled() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(PrivateTimingEvents(events.clone()));
        let _subscriber_guard = tracing::subscriber::set_default(subscriber);
        let sql = "SELECT 1 AS private_sql_marker";
        let diagnostic_id = "diag-550e8400-e29b-41d4-a716-446655440000";
        let _override_reset = TimingOverrideReset;
        SQL_TIMING_TEST_OVERRIDE.with(|override_| override_.set(Some(true)));
        let response = handle(
            Extension(state.clone()),
            Extension(RequestContext {
                correlation_id: diagnostic_id.into(),
                actor: None,
            }),
            axum::http::HeaderMap::new(),
            Json(SqlRequest {
                sql: sql.into(),
                session_id: Some(session_id.to_string()),
                streaming: false,
            }),
        )
        .await;
        assert!(response.status().is_success(), "session SQL response");
        {
            let captured = events.lock().expect("timing event lock");
            let mut stages = BTreeMap::<String, usize>::new();
            for event in captured.iter() {
                let stage = event.0.get("stage").expect("stage field");
                *stages
                    .entry(stage.trim_matches('"').to_string())
                    .or_default() += 1;
                assert_eq!(
                    event.0.get("trace_id").map(|value| value.trim_matches('"')),
                    Some("550e8400-e29b-41d4-a716-446655440000")
                );
                assert_eq!(
                    event.0.keys().map(String::as_str).collect::<Vec<_>>(),
                    ["duration_ns", "message", "stage", "trace_id"]
                );
                let payload = format!("{:?}", event.0);
                assert!(
                    !payload.contains("private_sql_marker"),
                    "SQL leaked into timing event"
                );
                assert!(!payload.contains("/sql"), "URL leaked into timing event");
            }
            assert_eq!(
                stages,
                BTreeMap::from([
                    ("execute_and_map".into(), 1),
                    ("execute_multi".into(), 1),
                    ("response_build".into(), 1),
                    ("result_map".into(), 1),
                    ("route_plan".into(), 1),
                    ("session_completion".into(), 1),
                    ("session_setup".into(), 1),
                ])
            );
        }

        for (enabled, correlation_id) in [(false, diagnostic_id), (true, "ordinary-request")] {
            SQL_TIMING_TEST_OVERRIDE.with(|override_| override_.set(Some(enabled)));
            let response = handle(
                Extension(state.clone()),
                Extension(RequestContext {
                    correlation_id: correlation_id.into(),
                    actor: None,
                }),
                axum::http::HeaderMap::new(),
                Json(SqlRequest {
                    sql: sql.into(),
                    session_id: Some(session_id.to_string()),
                    streaming: false,
                }),
            )
            .await;
            assert!(response.status().is_success(), "session SQL response");
            assert_eq!(events.lock().expect("timing event lock").len(), 7);
        }
    }

    #[tokio::test]
    async fn alter_table_rename_preserves_rows_and_moves_active_placement() {
        use alopex_cluster::{
            ClusterId, ClusterIdentity, ClusterManager, ClusterManagerConfig, Endpoint,
            MemberIdentity, MemberStatus, MembershipSource, MembershipView, NodeId, NodeRole,
            NodeState, PlacementMetadata, RoutingTarget,
        };

        let (_temp_dir, state) = catalog_guard_test_server();
        for sql in [
            "CREATE TABLE users(id INTEGER PRIMARY KEY)",
            "INSERT INTO users VALUES (7)",
        ] {
            execute_non_session_statements_with_routing(
                state.clone(),
                sql,
                "rename-setup",
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        }
        let table_id = state
            .catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .table_id;
        let old_ref = TableRef::new("default.default.users");
        let new_ref = TableRef::new("default.default.accounts");
        let mut placement = PlacementMetadata::new(old_ref.clone(), table_id, 1);
        placement
            .targets
            .push(RoutingTarget::table("local", old_ref.clone(), table_id));
        let identity = ClusterIdentity {
            cluster_id: Some(ClusterId::new("cluster-a")),
            advertised_endpoint: Some(Endpoint::new("127.0.0.1:7001")),
            ..ClusterIdentity::new("local", NodeRole::Worker, NodeState::Active)
        };
        let mut membership = MembershipView::new(MembershipSource::Persisted, 1);
        membership.members.push(MemberStatus {
            identity: MemberIdentity {
                node_id: NodeId::new("local"),
                cluster_id: Some(ClusterId::new("cluster-a")),
                advertised_endpoint: Some(Endpoint::new("127.0.0.1:7001")),
                role: NodeRole::Worker,
            },
            raw_reachability_state: None,
            derived_state: NodeState::Active,
            transition_reason: Some("test".to_string()),
        });
        let mut config = ClusterManagerConfig::cluster_aware(identity);
        config.membership_source = MembershipSource::Persisted;
        config.initial_membership = Some(membership);
        config.initial_placements.push(placement);
        *state.cluster_manager.write().unwrap() = ClusterManager::new(config).unwrap();

        execute_non_session_statements_with_routing(
            state.clone(),
            "ALTER TABLE users RENAME TO accounts",
            "rename",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(
            state
                .catalog
                .read()
                .unwrap()
                .get_table("accounts")
                .unwrap()
                .table_id,
            table_id
        );
        let (results, diagnostics) = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT id FROM accounts",
            "rename-read",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let [alopex_sql::executor::ExecutionResult::Query(rows)] = results.as_slice() else {
            panic!("expected one query result");
        };
        assert_eq!(rows.rows, vec![vec![alopex_sql::SqlValue::Integer(7)]]);
        let manager = state.cluster_manager.read().unwrap();
        assert!(manager
            .placement_catalog()
            .active_placement_for(&old_ref, table_id)
            .is_none());
        let moved = manager
            .placement_catalog()
            .active_placement_for(&new_ref, table_id)
            .expect("renamed placement remains active");
        assert_eq!(moved.targets.len(), 1);
        assert_eq!(moved.targets[0].table_ref, new_ref);
        assert!(
            diagnostics.iter().any(|diagnostic| diagnostic
                .targets
                .iter()
                .any(|target| { target.table_ref == new_ref && target.table_id == table_id })),
            "{diagnostics:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_ddl_session_does_not_block_idle_foreign_reads() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "SELECT 1",
            "idle-session-read",
            Duration::from_secs(2),
        )
        .await
        .expect("session SELECT");

        let foreign_read = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT 2",
            "foreign-read",
            Duration::from_millis(100),
        )
        .await;
        foreign_read.expect("an idle non-DDL session must not block a foreign SELECT");

        let foreign_ddl = execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE idle_session_foreign_ddl (id INTEGER)",
            "foreign-ddl-after-idle-session-read",
            Duration::from_secs(2),
        )
        .await;
        foreign_ddl.expect("an idle SELECT-only session must not block foreign DDL");
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_dml_blocks_foreign_drop_until_commit() {
        use alopex_sql::storage::KeyEncoder;

        let (_temp_dir, state) = catalog_guard_test_server();
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE guarded_rows (value INTEGER)",
            "create-guarded-rows",
            Duration::from_secs(2),
        )
        .await
        .expect("table creation");
        let table_id = state
            .catalog
            .read()
            .expect("catalog")
            .get_table("guarded_rows")
            .expect("table")
            .table_id;
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "INSERT INTO guarded_rows VALUES (7)",
            "stage-guarded-row",
            Duration::from_secs(2),
        )
        .await
        .expect("session insert");
        assert!(Arc::clone(&state.catalog_txn_gate)
            .try_write_owned()
            .is_err());

        let drop_state = state.clone();
        let foreign_drop = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                drop_state,
                "DROP TABLE guarded_rows",
                "drop-guarded-rows",
                Duration::from_secs(2),
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!foreign_drop.is_finished());

        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Commit,
            )
            .await
            .expect("session commit");
        foreign_drop
            .await
            .expect("foreign DROP task")
            .expect("foreign DROP");

        assert!(!state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("guarded_rows"));
        let mut raw = state.store.begin(TxnMode::ReadOnly).expect("raw read");
        assert!(raw
            .scan_prefix(&KeyEncoder::table_prefix(table_id))
            .expect("row prefix")
            .next()
            .is_none());
        assert!(raw
            .get(&KeyEncoder::sequence_key(table_id))
            .expect("sequence key")
            .is_none());
    }

    #[tokio::test]
    async fn non_session_ddl_response_releases_both_catalog_gates() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let (release, barrier) = tokio::sync::oneshot::channel();
        CATALOG_RESPONSE_BARRIER.with(|slot| *slot.borrow_mut() = Some(barrier));
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE response_boundary (value INTEGER)",
            "ddl-response-boundary",
            Duration::from_secs(2),
        )
        .await
        .expect("table creation");
        // The coordinator cannot exit until we release it below. No sleeps or
        // scheduler timing determine whether these assertions catch a held guard.
        let _ordering = Arc::clone(&state.catalog_ddl_order_gate)
            .try_lock_owned()
            .expect("completed DDL must not look like a waiting foreign DDL");
        let _catalog = Arc::clone(&state.catalog_txn_gate)
            .try_write_owned()
            .expect("completed DDL must release the catalog before responding");
        release.send(()).expect("release coordinator");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_dml_upgrades_to_ddl_without_catalog_gap() {
        use alopex_sql::storage::KeyEncoder;

        let (_temp_dir, state) = catalog_guard_test_server();
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE upgraded_rows (value INTEGER)",
            "create-upgraded-rows",
            Duration::from_secs(2),
        )
        .await
        .expect("table creation");
        let table_id = state
            .catalog
            .read()
            .expect("catalog")
            .get_table("upgraded_rows")
            .expect("table")
            .table_id;
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "INSERT INTO upgraded_rows VALUES (11)",
            "stage-upgraded-row",
            Duration::from_secs(2),
        )
        .await
        .expect("session insert");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "DROP TABLE upgraded_rows",
            "upgrade-session-to-ddl",
            Duration::from_secs(2),
        )
        .await
        .expect("session DDL upgrade");
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Commit,
            )
            .await
            .expect("session commit");

        assert!(!state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("upgraded_rows"));
        let mut raw = state.store.begin(TxnMode::ReadOnly).expect("raw read");
        assert!(raw
            .scan_prefix(&KeyEncoder::table_prefix(table_id))
            .expect("row prefix")
            .next()
            .is_none());
        assert!(raw
            .get(&KeyEncoder::sequence_key(table_id))
            .expect("sequence key")
            .is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_dml_upgrade_conflicts_with_waiting_foreign_ddl() {
        let (_temp_dir, state) = catalog_guard_test_server();
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE upgrade_conflict_rows (value INTEGER)",
            "create-upgrade-conflict-rows",
            Duration::from_secs(2),
        )
        .await
        .expect("table creation");
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "INSERT INTO upgrade_conflict_rows VALUES (13)",
            "stage-upgrade-conflict-row",
            Duration::from_secs(2),
        )
        .await
        .expect("session insert");

        let ddl_state = state.clone();
        let foreign_ddl = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                ddl_state,
                "CREATE TABLE waiting_foreign_ddl (id INTEGER)",
                "waiting-foreign-ddl",
                Duration::from_secs(2),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if Arc::clone(&state.catalog_ddl_order_gate)
                    .try_lock_owned()
                    .is_err()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("foreign DDL must acquire the ordering gate");

        let upgrade = execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "DROP TABLE upgrade_conflict_rows",
            "conflicting-session-upgrade",
            Duration::from_secs(2),
        )
        .await;
        assert!(matches!(upgrade, Err(ServerError::Conflict(_))));
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        foreign_ddl
            .await
            .expect("foreign DDL task")
            .expect("foreign DDL");

        assert!(state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("upgrade_conflict_rows"));
        assert!(state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("waiting_foreign_ddl"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_dml_failed_ddl_planning_retains_catalog_guard() {
        let (_temp_dir, state) = catalog_guard_test_server();
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE guarded_after_planning_error (value INTEGER)",
            "create-guarded-after-planning-error",
            Duration::from_secs(2),
        )
        .await
        .expect("table creation");
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "INSERT INTO guarded_after_planning_error VALUES (17)",
            "stage-before-planning-error",
            Duration::from_secs(2),
        )
        .await
        .expect("session insert");

        let planning = execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "CREATE INDEX invalid_planning_idx ON missing_table (id)",
            "failed-upgrade-planning",
            Duration::from_secs(2),
        )
        .await;
        assert!(matches!(planning, Err(ServerError::Sql(_))));
        assert!(Arc::clone(&state.catalog_txn_gate)
            .try_write_owned()
            .is_err());

        let drop_state = state.clone();
        let foreign_drop = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                drop_state,
                "DROP TABLE guarded_after_planning_error",
                "drop-after-planning-error",
                Duration::from_secs(2),
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!foreign_drop.is_finished());
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        foreign_drop
            .await
            .expect("foreign DROP task")
            .expect("foreign DROP");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_session_ddl_planning_does_not_hold_catalog_writer() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let ddl = execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "CREATE INDEX invalid_idx ON missing_table (id)",
            "failed-ddl-planning",
            Duration::from_secs(2),
        )
        .await;
        assert!(matches!(ddl, Err(ServerError::Sql(_))));
        let foreign_read = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT 2",
            "foreign-read-after-failed-ddl",
            Duration::from_millis(100),
        )
        .await;
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        foreign_read.expect("failed DDL planning must release a newly acquired catalog writer");
    }

    #[tokio::test]
    async fn cancelled_session_ddl_before_execution_does_not_hold_catalog_writer() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let mut execution = Box::pin(execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "CREATE TABLE cancelled_unstarted_ddl (id INTEGER)",
            "cancelled-before-execution",
            Duration::from_secs(2),
        ));
        assert!(futures::poll!(execution.as_mut()).is_pending());
        drop(execution);
        let foreign_read = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT 2",
            "foreign-read-after-cancel",
            Duration::from_millis(100),
        )
        .await;
        assert!(!state
            .catalog
            .read()
            .unwrap()
            .table_exists("cancelled_unstarted_ddl"));
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        foreign_read.expect("cancelled unstarted DDL must release its new catalog writer");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_ddl_execution_errors_release_only_unused_new_catalog_writer() {
        for (case, prior_ddl, ddl, retain_writer) in [
            (
                "no-catalog-effects",
                false,
                "CREATE UNIQUE INDEX failed_unique_idx ON duplicate_items (duplicate_value)",
                false,
            ),
            (
                "partial-batch-success",
                false,
                "CREATE INDEX retained_idx ON duplicate_items (id); \
                 CREATE UNIQUE INDEX failed_unique_idx ON duplicate_items (duplicate_value)",
                true,
            ),
            (
                "previous-operation-writer",
                true,
                "CREATE UNIQUE INDEX failed_unique_idx ON duplicate_items (duplicate_value)",
                true,
            ),
        ] {
            let (_temp_dir, state) = catalog_guard_test_server();
            for sql in [
                "CREATE TABLE duplicate_items (id INTEGER, duplicate_value INTEGER)",
                "INSERT INTO duplicate_items VALUES (1, 7), (2, 7)",
            ] {
                execute_non_session_statements_with_routing(
                    state.clone(),
                    sql,
                    case,
                    Duration::from_secs(2),
                )
                .await
                .expect("committed duplicate-value fixture");
            }
            let session_id = state
                .session_manager
                .create_session()
                .await
                .expect("session");
            let handle = state
                .session_manager
                .begin_transaction(&session_id)
                .await
                .expect("transaction");
            if prior_ddl {
                execute_session_statements_with_routing(
                    state.clone(),
                    &session_id,
                    "CREATE INDEX retained_idx ON duplicate_items (id)",
                    case,
                    Duration::from_secs(2),
                )
                .await
                .expect("earlier successful DDL");
            }
            handle
                .plan_for_routing(ddl)
                .await
                .expect("DDL planning succeeds before duplicate-value execution failure");
            let ddl_result = execute_session_statements_with_routing(
                state.clone(),
                &session_id,
                ddl,
                case,
                Duration::from_secs(2),
            )
            .await;
            assert!(
                matches!(
                    ddl_result,
                    Err(ServerError::Sql(alopex_sql::SqlError::Execution { .. }))
                ),
                "{case}: duplicate values must fail in execution: {ddl_result:?}"
            );
            {
                let catalog = state.catalog.read().expect("catalog");
                assert!(!catalog.index_exists("failed_unique_idx"));
                assert_eq!(
                    catalog.index_exists("retained_idx"),
                    retain_writer,
                    "{case}"
                );
            }
            let foreign_read = execute_non_session_statements_with_routing(
                state.clone(),
                "SELECT 2",
                case,
                Duration::from_millis(100),
            )
            .await;
            state
                .finalize_session(
                    &session_id,
                    crate::server::SessionFinalizationAction::Rollback,
                )
                .await
                .expect("session rollback");
            assert!(!state
                .catalog
                .read()
                .expect("catalog")
                .index_exists("retained_idx"));
            if retain_writer {
                assert!(
                    matches!(foreign_read, Err(ServerError::Timeout(_))),
                    "{case}: pending catalog effects must retain the writer"
                );
            } else {
                foreign_read
                    .expect("failed DDL without catalog effects must release its new writer");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn streaming_session_does_not_block_idle_foreign_reads() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let response = stream_response(
            state.clone(),
            SqlRequest {
                sql: "SELECT 1".into(),
                session_id: Some(session_id.to_string()),
                streaming: true,
            },
            &RequestContext {
                correlation_id: "idle-stream-session".into(),
                actor: None,
            },
        );
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("stream body");
        let body = String::from_utf8(body.to_vec()).expect("stream text");
        assert!(
            body.contains("\"row\":["),
            "stream must emit its SELECT result: {body}"
        );
        let foreign_read = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT 2",
            "foreign-read-after-stream",
            Duration::from_millis(100),
        )
        .await;
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        foreign_read.expect("a completed session SELECT stream must not retain a catalog writer");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_session_fts_selects_use_read_only_transactions() {
        let (_temp_dir, state) = catalog_guard_test_server();
        for sql in [
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO docs VALUES (1, 'token'), (2, 'other'), (3, 'other')",
        ] {
            execute_non_session_statements_with_routing(
                state.clone(),
                sql,
                "streaming-fts-fixture",
                Duration::from_secs(2),
            )
            .await
            .expect("fixture SQL");
        }

        let response = handle(
            Extension(state.clone()),
            Extension(RequestContext {
                correlation_id: "non-session-fts-json".into(),
                actor: None,
            }),
            axum::http::HeaderMap::new(),
            Json(SqlRequest {
                sql: "SELECT row_id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 1"
                    .into(),
                session_id: None,
                streaming: false,
            }),
        )
        .await;
        assert!(
            response.status().is_success(),
            "HTTP response: {:?}",
            response.status()
        );
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("JSON response body");
        let body = String::from_utf8(body.to_vec()).expect("JSON response text");
        assert!(
            body.contains("\"BigInt\":1"),
            "unexpected non-streaming FTS response: {body}"
        );

        let response = handle(
            Extension(state.clone()),
            Extension(RequestContext {
                correlation_id: "non-session-fts-stream".into(),
                actor: None,
            }),
            axum::http::HeaderMap::new(),
            Json(SqlRequest {
                sql: "SELECT row_id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 1"
                    .into(),
                session_id: None,
                streaming: true,
            }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("stream response body");
        let body = String::from_utf8(body.to_vec()).expect("stream text");
        assert!(
            body.contains("\"BigInt\":1"),
            "unexpected FTS response: {body}"
        );
        assert!(
            body.contains("\"done\":true"),
            "stream did not complete: {body}"
        );

        state.set_memory_policy(Some(
            crate::ops::memory::MemoryControlPolicy::from_env().with_limit_bytes(None),
        ));
        let response = handle(
            Extension(state.clone()),
            Extension(RequestContext {
                correlation_id: "non-session-fts-stream-owned-cursor".into(),
                actor: None,
            }),
            axum::http::HeaderMap::new(),
            Json(SqlRequest {
                sql: "SELECT row_id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 1"
                    .into(),
                session_id: None,
                streaming: true,
            }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("unlimited-policy stream body");
        let body = String::from_utf8(body.to_vec()).expect("unlimited-policy stream text");
        assert!(
            body.contains("\"BigInt\":1") && body.contains("\"done\":true"),
            "unexpected owned-cursor FTS response: {body}"
        );

        let read_only = state
            .begin_sql_txn_with_mode(TxnMode::ReadOnly)
            .await
            .expect("read-only transaction");
        assert_eq!(read_only.mode(), TxnMode::ReadOnly);
        read_only
            .async_rollback()
            .await
            .expect("read-only rollback");
        let read_write = state
            .begin_sql_txn_with_mode(TxnMode::ReadWrite)
            .await
            .expect("read-write transaction");
        assert_eq!(read_write.mode(), TxnMode::ReadWrite);
        read_write
            .async_rollback()
            .await
            .expect("read-write rollback");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_ddl_session_finalization_shares_the_catalog_read_gate() {
        let (_temp_dir, state) = catalog_guard_test_server();
        for action in [
            crate::server::SessionFinalizationAction::Commit,
            crate::server::SessionFinalizationAction::Rollback,
        ] {
            let session_id = state
                .session_manager
                .create_session()
                .await
                .expect("session");
            state
                .session_manager
                .begin_transaction(&session_id)
                .await
                .expect("transaction");
            let reader = Arc::clone(&state.catalog_txn_gate).read_owned().await;
            let finalization = state.finalize_session(&session_id, action);
            tokio::pin!(finalization);
            let result =
                tokio::time::timeout(Duration::from_millis(100), finalization.as_mut()).await;
            drop(reader);
            if result.is_err() {
                finalization
                    .await
                    .expect("finalization after reader release");
            }
            result
                .expect("non-DDL finalization must share the catalog read gate")
                .expect("finalization");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn elapsed_deadline_wins_when_execution_becomes_ready_before_the_next_poll() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let execution = async move { release_rx.await.expect("execution release") };
        tokio::pin!(execution);
        let timeout_at = tokio::time::Instant::now() + Duration::from_secs(5);
        let deadline = wait_for_sql_deadline(execution.as_mut(), timeout_at);
        tokio::pin!(deadline);
        assert!(futures::poll!(deadline.as_mut()).is_pending());

        tokio::time::advance(Duration::from_secs(5)).await;
        release_tx.send(()).expect("execution receiver");

        assert!(matches!(
            deadline.await,
            SqlDeadline::TimedOut { started: true }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn session_operation_gate_timeout_does_not_execute_after_release() {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = server.state.clone();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        let handle = state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let operation = handle.lock_operation().await;

        let execution = execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "CREATE TABLE late_session_sql (id INTEGER)",
            "session-operation-deadline",
            Duration::from_secs(5),
        );
        tokio::pin!(execution);
        assert!(futures::poll!(execution.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(execution.await, Err(ServerError::Timeout(_))));

        drop(operation);
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        assert!(!state
            .catalog
            .read()
            .unwrap()
            .table_exists("late_session_sql"));
    }

    #[tokio::test(start_paused = true)]
    async fn non_session_catalog_gate_timeout_does_not_execute_after_release() {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = server.state.clone();
        let gate = Arc::clone(&state.catalog_txn_gate).write_owned().await;

        let execution = execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE late_non_session_sql (id INTEGER)",
            "catalog-gate-deadline",
            Duration::from_secs(5),
        );
        tokio::pin!(execution);
        assert!(futures::poll!(execution.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(execution.await, Err(ServerError::Timeout(_))));

        drop(gate);
        tokio::task::yield_now().await;
        assert!(!state
            .catalog
            .read()
            .unwrap()
            .table_exists("late_non_session_sql"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_session_create_is_isolated_until_rollback() {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = server.state.clone();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "CREATE TABLE pending_session_table (id INTEGER)",
            "pending-session-create",
            Duration::from_secs(5),
        )
        .await
        .expect("session create");
        assert!(Arc::clone(&state.catalog_txn_gate)
            .try_read_owned()
            .is_err());

        let foreign_insert = execute_non_session_statements_with_routing(
            state.clone(),
            "INSERT INTO pending_session_table VALUES (1)",
            "foreign-insert",
            Duration::from_secs(5),
        );
        tokio::pin!(foreign_insert);
        assert!(futures::poll!(foreign_insert.as_mut()).is_pending());

        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("session rollback");
        let foreign_error = foreign_insert.await.expect_err("foreign insert must fail");
        assert!(matches!(foreign_error, ServerError::Sql(_)));
        assert!(!state
            .catalog
            .read()
            .unwrap()
            .table_exists("pending_session_table"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_same_name_ddl_keeps_the_successful_table() {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = server.state.clone();
        let gate = Arc::clone(&state.catalog_txn_gate).write_owned().await;

        let first_state = state.clone();
        let first = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                first_state,
                "CREATE TABLE concurrent_ddl (id INTEGER)",
                "first-ddl",
                Duration::from_secs(2),
            )
            .await
        });
        let second_state = state.clone();
        let second = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                second_state,
                "CREATE TABLE concurrent_ddl (id INTEGER)",
                "second-ddl",
                Duration::from_secs(2),
            )
            .await
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        drop(gate);

        let first = first.await.expect("first task");
        let second = second.await.expect("second task");
        assert_ne!(first.is_ok(), second.is_ok());
        assert!(state.catalog.read().unwrap().table_exists("concurrent_ddl"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn session_rollback_serializes_with_session_and_non_session_ddl() {
        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = server.state.clone();
        let session_id = state
            .session_manager
            .create_session()
            .await
            .expect("session");
        let handle = state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .expect("transaction");
        let catalog_gate = Arc::clone(&state.catalog_txn_gate).write_owned().await;

        let session_state = state.clone();
        let session_id_for_ddl = session_id.clone();
        let session_ddl = tokio::spawn(async move {
            execute_session_statements_with_routing(
                session_state,
                &session_id_for_ddl,
                "CREATE TABLE rolled_back_session_ddl (id INTEGER)",
                "session-ddl",
                Duration::from_secs(10),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !handle.operation_is_locked() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("session DDL must acquire the operation gate before the catalog gate");

        let finalization = state.finalize_session(
            &session_id,
            crate::server::SessionFinalizationAction::Rollback,
        );
        let non_session_state = state.clone();
        let non_session_ddl = tokio::spawn(async move {
            execute_non_session_statements_with_routing(
                non_session_state,
                "CREATE TABLE foreign_concurrent_ddl (id INTEGER)",
                "non-session-ddl",
                Duration::from_secs(10),
            )
            .await
        });
        drop(catalog_gate);

        // Rollback runs on the caller that polls it. The catalog gates stay
        // with the session DDL until that poll, so the non-session DDL cannot
        // be awaited ahead of finalization.
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                async {
                    session_ddl
                        .await
                        .expect("session DDL task")
                        .expect("session DDL result");
                },
                async {
                    non_session_ddl
                        .await
                        .expect("non-session DDL task")
                        .expect("non-session DDL result");
                },
                async {
                    finalization.await.expect("session rollback");
                },
            )
        })
        .await
        .expect("consistent lock ordering must avoid a deadlock");

        let catalog = state.catalog.read().unwrap();
        assert!(!catalog.table_exists("rolled_back_session_ddl"));
        assert!(catalog.table_exists("foreign_concurrent_ddl"));
    }

    fn assert_index_metadata_eq(actual: &IndexMetadata, expected: &IndexMetadata) {
        assert_eq!(actual.index_id, expected.index_id);
        assert_eq!(actual.name, expected.name);
        assert_eq!(actual.catalog_name, expected.catalog_name);
        assert_eq!(actual.namespace_name, expected.namespace_name);
        assert_eq!(actual.table, expected.table);
        assert_eq!(actual.columns, expected.columns);
        assert_eq!(actual.column_indices, expected.column_indices);
        assert_eq!(actual.unique, expected.unique);
        assert_eq!(actual.method, expected.method);
        assert_eq!(actual.options, expected.options);
    }

    #[tokio::test]
    async fn standalone_ddl_bookkeeping_failure_restores_usable_catalog() {
        for (setup, statement, expected_table, expected_index) in [
            ("", "CREATE TABLE t (id INTEGER)", false, false),
            ("CREATE TABLE t (id INTEGER)", "DROP TABLE t", true, false),
            (
                "CREATE TABLE t (id INTEGER)",
                "CREATE INDEX idx ON t (id)",
                true,
                false,
            ),
            (
                "CREATE TABLE t (id INTEGER); CREATE INDEX idx ON t (id)",
                "DROP INDEX idx",
                true,
                true,
            ),
        ] {
            let (_temp_dir, state) = catalog_guard_test_server();
            let timeout = Duration::from_secs(2);
            for prerequisite in setup.split("; ").filter(|sql| !sql.is_empty()) {
                execute_non_session_statements_with_routing(
                    state.clone(),
                    prerequisite,
                    "setup",
                    timeout,
                )
                .await
                .expect("prepare DDL state");
            }
            POISON_BEFORE_EFFECT_COLLECTION.with(|flag| flag.set(true));
            let error = execute_non_session_statements_with_routing(
                state.clone(),
                statement,
                "fault",
                timeout,
            )
            .await
            .expect_err(statement);
            assert!(
                error.to_string().contains("catalog lock poisoned"),
                "{statement}: {error}"
            );
            {
                let catalog = state.catalog.read().expect("catalog usable after rollback");
                assert_eq!(catalog.table_exists("t"), expected_table, "{statement}");
                assert_eq!(
                    catalog.get_index("idx").is_some(),
                    expected_index,
                    "{statement}"
                );
            }
            execute_non_session_statements_with_routing(
                state.clone(),
                "CREATE TABLE follow_up (id INTEGER)",
                "recovery",
                timeout,
            )
            .await
            .expect("subsequent DDL succeeds");
        }
    }

    #[tokio::test]
    async fn failed_schema_effect_collection_restores_catalog_snapshot() {
        let (_temp_dir, state) = catalog_guard_test_server();
        let timeout = Duration::from_secs(2);
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE bookkeeping_items (id INTEGER)",
            "setup",
            timeout,
        )
        .await
        .expect("create table");
        POISON_BEFORE_EFFECT_COLLECTION.with(|flag| flag.set(true));
        let failure = execute_non_session_statements_with_routing(
            state.clone(),
            "ALTER TABLE bookkeeping_items ADD COLUMN added INTEGER",
            "fault",
            timeout,
        )
        .await
        .expect_err("bookkeeping must fail the transaction");
        assert!(
            failure.to_string().contains("catalog lock poisoned"),
            "{failure}"
        );
        execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT id FROM bookkeeping_items",
            "bookkeeping-recovery",
            Duration::from_secs(2),
        )
        .await
        .expect("subsequent routed query sees the restored catalog");
        let catalog = state.catalog.read().expect("restored catalog lock");
        let restored = catalog
            .get_table("bookkeeping_items")
            .expect("restored table");
        assert_eq!(restored.columns.len(), 1);
        assert_eq!(restored.columns[0].name, "id");
    }

    #[tokio::test]
    async fn rename_then_recreate_old_name_emits_rename_and_create_effects() {
        use alopex_sql::planner::plan_sql_for_routing;
        let (_temp_dir, state) = catalog_guard_test_server();
        let timeout = Duration::from_secs(3);
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE lifecycle_a (id INTEGER); CREATE TABLE lifecycle_b (id INTEGER); CREATE TABLE external_parent(id INTEGER PRIMARY KEY)",
            "setup",
            timeout,
        )
        .await
        .expect("create original tables");
        let table_id = |name: &str| {
            state
                .catalog
                .read()
                .unwrap()
                .get_table(name)
                .unwrap()
                .table_id
        };
        let a = table_id("lifecycle_a");
        let b = table_id("lifecycle_b");
        let batch = "DROP TABLE lifecycle_b; ALTER TABLE lifecycle_a RENAME TO lifecycle_b; CREATE TABLE lifecycle_a (id INTEGER REFERENCES external_parent(id))";
        let planned =
            plan_sql_for_routing(&*state.catalog.read().unwrap(), batch).expect("plan real batch");
        let candidates = table_lifecycle_candidates(&state, &planned).expect("snapshot");
        execute_non_session_statements_with_routing(state.clone(), batch, "rename", timeout)
            .await
            .expect("execute batch");
        let replacement = table_id("lifecycle_a");
        assert_eq!(table_id("lifecycle_b"), a);
        assert_ne!(replacement, a);
        let (effects, _) = statement_effects_after_execution(&state, &candidates).expect("effects");
        assert!(matches!(effects.as_slice(), [
            TableLifecycleEffect::Dropped { table_id: dropped, .. },
            TableLifecycleEffect::Renamed { table_id: moved, .. },
            TableLifecycleEffect::Created { table_id: created, .. },
        ] if (*dropped,*moved,*created) == (b,a,replacement)));
        let missing_parent = execute_non_session_statements_with_routing(
            state.clone(),
            "INSERT INTO lifecycle_a VALUES(123)",
            "fk",
            timeout,
        )
        .await
        .expect_err("foreign key to a table outside the DDL batch survives");
        assert!(
            missing_parent
                .to_string()
                .to_lowercase()
                .contains("foreign key"),
            "{missing_parent}"
        );
        let swap = "ALTER TABLE lifecycle_a RENAME TO tmp; ALTER TABLE lifecycle_b RENAME TO lifecycle_a; ALTER TABLE tmp RENAME TO lifecycle_b";
        execute_non_session_statements_with_routing(state.clone(), swap, "swap", timeout)
            .await
            .expect("swap via temporary name");
        assert_eq!(table_id("lifecycle_b"), replacement);
        assert_eq!(table_id("lifecycle_a"), a);
    }

    #[tokio::test]
    async fn index_replacement_rollback_restores_original_metadata() {
        use alopex_sql::ast::ddl::IndexMethod;
        use alopex_sql::planner::plan_sql_for_routing;

        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = &server.state;

        let table = {
            let catalog = state.catalog.read().expect("catalog");
            let planned = plan_sql_for_routing(&*catalog, "CREATE TABLE items (id INTEGER)")
                .expect("plan table creation");
            let LogicalPlan::CreateTable { table, .. } = &planned[0].plan else {
                panic!("expected CREATE TABLE plan");
            };
            table.clone()
        };
        state
            .catalog
            .write()
            .expect("catalog")
            .create_table(table)
            .expect("register table");

        let original = IndexMetadata::new(41, "idx_items_id", "items", vec!["id".into()])
            .with_column_indices(vec![0])
            .with_unique(true)
            .with_method(IndexMethod::BTree)
            .with_option("fillfactor", "70");
        state
            .catalog
            .write()
            .expect("catalog")
            .create_index(original.clone())
            .expect("register original index");

        let planned = {
            let catalog = state.catalog.read().expect("catalog");
            plan_sql_for_routing(
                &*catalog,
                "DROP INDEX IF EXISTS idx_items_id; \
                 CREATE INDEX IF NOT EXISTS idx_items_id ON items (id)",
            )
            .expect("plan index replacement")
        };
        let candidates =
            table_lifecycle_candidates(state, &planned).expect("index lifecycle candidates");

        let replacement = IndexMetadata::new(42, "idx_items_id", "items", vec!["id".into()])
            .with_column_indices(vec![0])
            .with_method(IndexMethod::BTree)
            .with_option("fillfactor", "90");
        {
            let mut catalog = state.catalog.write().expect("catalog");
            catalog
                .drop_index("idx_items_id")
                .expect("drop original index");
            catalog
                .create_index(replacement)
                .expect("register replacement index");
        }

        let (_, rollback) =
            statement_effects_after_execution(state, &candidates).expect("replacement effects");
        state
            .apply_catalog_rollback_effects(rollback)
            .expect("rollback replacement");

        let catalog = state.catalog.read().expect("catalog");
        let restored = catalog
            .get_index("idx_items_id")
            .expect("original index restored");
        assert_index_metadata_eq(restored, &original);
    }

    #[tokio::test]
    async fn ctas_lifecycle_tracks_creation_and_rolls_back_only_new_tables() {
        use alopex_sql::planner::plan_sql_for_routing;

        let temp_dir = tempfile::tempdir().expect("temporary server data");
        let server = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp_dir.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server");
        let state = &server.state;
        let planned = {
            let catalog = state.catalog.read().expect("catalog");
            plan_sql_for_routing(&*catalog, "CREATE TABLE copied AS SELECT 1 AS id")
                .expect("plan CTAS")
        };
        let candidates = table_lifecycle_candidates(state, &planned).expect("CTAS candidates");
        assert!(matches!(
            candidates.as_slice(),
            [TableLifecycleCandidate::Created { table_name, before: None }]
                if table_name == "copied"
        ));

        let LogicalPlan::CreateTableAs { table, .. } = &planned[0].plan else {
            panic!("expected CTAS plan");
        };
        // Isolate lifecycle bookkeeping from row execution: expose the catalog
        // mutation that the executor makes before effects are collected.
        state
            .catalog
            .write()
            .expect("catalog")
            .create_table(table.clone())
            .expect("register created table");
        let (effects, rollback) =
            statement_effects_after_execution(state, &candidates).expect("creation effects");
        assert!(matches!(
            effects.as_slice(),
            [TableLifecycleEffect::Created { table_id, .. }] if *table_id == table.table_id
        ));
        assert!(matches!(
            rollback.as_slice(),
            [CatalogRollbackEffect::DropTable { table_name, .. }] if table_name == "copied"
        ));

        let no_op = {
            let catalog = state.catalog.read().expect("catalog");
            plan_sql_for_routing(
                &*catalog,
                "CREATE TABLE IF NOT EXISTS copied AS SELECT 2 AS id",
            )
            .expect("plan no-op CTAS")
        };
        let no_op_candidates = table_lifecycle_candidates(state, &no_op).expect("no-op candidates");
        let (no_op_effects, no_op_rollback) =
            statement_effects_after_execution(state, &no_op_candidates).expect("no-op effects");
        assert!(no_op_effects.is_empty());
        assert!(no_op_rollback.is_empty());
        state
            .apply_catalog_rollback_effects(no_op_rollback)
            .expect("no-op rollback");
        assert!(state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("copied"));

        state
            .apply_catalog_rollback_effects(rollback)
            .expect("rollback new CTAS table");
        assert!(!state
            .catalog
            .read()
            .expect("catalog")
            .table_exists("copied"));
    }

    fn continuous_aggregate_statement_kind() -> alopex_sql::ast::StatementKind {
        alopex_sql::ast::StatementKind::CreateContinuousAggregate(
            alopex_sql::ast::CreateContinuousAggregate {
                name: "hourly_metrics".to_string(),
                name_span: alopex_sql::ast::Span::default(),
                query: alopex_sql::ast::Select {
                    with: None,
                    distinct: false,
                    distinct_on: vec![],
                    set_operations: vec![],
                    projection: vec![alopex_sql::ast::SelectItem::Wildcard {
                        span: alopex_sql::ast::Span::default(),
                    }],
                    from: vec![],
                    selection: None,
                    group_by: None,
                    having: None,
                    windows: vec![],
                    qualify: None,
                    order_by: vec![],
                    limit: None,
                    offset: None,
                    limit_with_ties: false,
                    knn_options: vec![],
                    span: alopex_sql::ast::Span::default(),
                },
                options: vec![],
                span: alopex_sql::ast::Span::default(),
            },
        )
    }

    #[test]
    fn unsupported_generic_statement_is_not_schema_ddl() {
        assert!(!StatementSchemaClass::Unsupported.is_schema_mutation());
    }

    #[test]
    fn continuous_aggregate_is_unsupported_and_not_schema_ddl() {
        let class = classify_statement_schema(&continuous_aggregate_statement_kind());

        assert_eq!(class, StatementSchemaClass::Unsupported);
        assert!(!class.is_schema_mutation());
    }

    #[test]
    fn current_schema_and_non_schema_statements_keep_their_classification() {
        assert!(is_ddl("CREATE TABLE items (id INT PRIMARY KEY);"));
        assert!(is_ddl("DROP TABLE items;"));
        assert!(!is_ddl("SELECT 1;"));
        assert!(!is_ddl("VALUES (1);"));
        assert!(!is_write_sql("VALUES (1);"));
        assert!(!is_ddl("INSERT INTO items (id) VALUES (1);"));
    }

    #[tokio::test]
    async fn fresh_session_insert_stays_open_until_the_client_rolls_back() {
        use alopex_sql::executor::ExecutionResult;
        use alopex_sql::storage::SqlValue;

        let temp = tempfile::tempdir().expect("temporary server data");
        let state = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp.path().join("data"),
            audit_log_enabled: false,
            tracing_enabled: false,
            metrics_enabled: false,
            ..crate::config::ServerConfig::default()
        })
        .expect("server")
        .state;
        execute_non_session_statements_with_routing(
            state.clone(),
            "CREATE TABLE perf_items (id INTEGER, label TEXT)",
            "open-and-run-setup",
            Duration::from_secs(3),
        )
        .await
        .expect("create table");
        let ctx = RequestContext {
            actor: None,
            correlation_id: "open-and-run".into(),
        };
        let session_id = SessionId::new();
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            execute_non_streaming(
                state.clone(),
                &SqlRequest {
                    sql: "INSERT INTO perf_items VALUES (3, 'returning')".into(),
                    session_id: Some(session_id.to_string()),
                    streaming: false,
                },
                &ctx,
                true,
            ),
        )
        .await
        .expect("insert timeout")
        .expect("insert");
        assert_eq!(
            response.session_id.as_deref(),
            Some(session_id.to_string().as_str())
        );
        assert!(matches!(
            response.results.as_slice(),
            [SqlResultResponse {
                affected_rows: Some(1),
                ..
            }]
        ));
        let (visible, _) = execute_session_statements_with_routing(
            state.clone(),
            &session_id,
            "SELECT id FROM perf_items",
            "open-and-run-read",
            Duration::from_secs(3),
        )
        .await
        .expect("session read");
        match visible.as_slice() {
            [ExecutionResult::Query(query)] => {
                assert_eq!(query.rows, vec![vec![SqlValue::Integer(3)]]);
            }
            other => panic!("expected the uncommitted row, got {other:?}"),
        }
        let hidden = SessionId::new();
        let hidden_insert = execute_non_streaming(
            state.clone(),
            &SqlRequest {
                sql: "SELECT id FROM perf_items".into(),
                session_id: Some(hidden.to_string()),
                streaming: false,
            },
            &ctx,
            true,
        )
        .await
        .expect("other session");
        assert!(hidden_insert.results[0].rows.is_empty());
        state
            .finalize_session(&hidden, crate::server::SessionFinalizationAction::Rollback)
            .await
            .expect("rollback reader");
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Rollback,
            )
            .await
            .expect("rollback writer");
        let (after, _) = execute_non_session_statements_with_routing(
            state.clone(),
            "SELECT id FROM perf_items",
            "open-and-run-after",
            Duration::from_secs(3),
        )
        .await
        .expect("after rollback");
        match after.as_slice() {
            [ExecutionResult::Query(query)] => assert!(query.rows.is_empty()),
            other => panic!("expected no rows after rollback, got {other:?}"),
        }
        let missing_id = SessionId::new();
        let missing = execute_non_streaming(
            state.clone(),
            &SqlRequest {
                sql: "INSERT INTO missing_items VALUES (1)".into(),
                session_id: Some(missing_id.to_string()),
                streaming: false,
            },
            &ctx,
            true,
        )
        .await
        .expect_err("missing table");
        assert!(matches!(missing, ServerError::Sql(_)));
        assert!(matches!(
            state.session_manager.get_session(&missing_id).await,
            Err(ServerError::NotFound(_))
        ));

        let occupied = SessionId::new();
        let kept = execute_non_streaming(
            state.clone(),
            &SqlRequest {
                sql: "INSERT INTO perf_items VALUES (4, 'kept')".into(),
                session_id: Some(occupied.to_string()),
                streaming: false,
            },
            &ctx,
            true,
        )
        .await
        .expect("reopen");
        assert_eq!(
            kept.session_id.as_deref(),
            Some(occupied.to_string().as_str())
        );
        let conflict = execute_non_streaming(
            state.clone(),
            &SqlRequest {
                sql: "INSERT INTO perf_items VALUES (5, 'conflict')".into(),
                session_id: Some(occupied.to_string()),
                streaming: false,
            },
            &ctx,
            true,
        )
        .await
        .expect_err("occupied id");
        assert!(matches!(conflict, ServerError::Conflict(_)));
        let (still_there, _) = execute_session_statements_with_routing(
            state.clone(),
            &occupied,
            "SELECT id FROM perf_items",
            "open-and-run-kept",
            Duration::from_secs(3),
        )
        .await
        .expect("existing session");
        match still_there.as_slice() {
            [ExecutionResult::Query(query)] => {
                assert_eq!(query.rows, vec![vec![SqlValue::Integer(4)]]);
            }
            other => panic!("existing session changed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn sequence_ddl_audits_the_request_actor_without_a_catalog_writer() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("audit.jsonl");
        let state = crate::Server::new(crate::config::ServerConfig {
            data_dir: temp.path().join("data"),
            audit_log_enabled: true,
            audit_log_output: crate::audit::AuditLogOutput::File { path: path.clone() },
            ..Default::default()
        })
        .unwrap()
        .state;
        let ctx = RequestContext {
            actor: Some("sequence-owner".into()),
            correlation_id: "seq-audit".into(),
        };
        let _reader = state.catalog_txn_gate.clone().read_owned().await;
        let request = SqlRequest {
            sql: "CREATE SEQUENCE ids".into(),
            session_id: None,
            streaming: false,
        };
        tokio::time::timeout(
            Duration::from_secs(3),
            execute_non_streaming(state.clone(), &request, &ctx, false),
        )
        .await
        .unwrap()
        .expect("ordinary sequence request");
        let response = stream_response(
            state.clone(),
            SqlRequest {
                sql: "DROP SEQUENCE ids".into(),
                streaming: true,
                ..request
            },
            &ctx,
        );
        let bytes = tokio::time::timeout(
            Duration::from_secs(3),
            axum::body::to_bytes(response.into_body(), 8192),
        )
        .await
        .unwrap()
        .unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(body.contains("query API requires SELECT"), "{body}");
        // A terminal error closes the response before the producer finishes rollback
        // and logs the rejected statement. Observe that audit entry before issuing ALTER.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                state.audit.flush().unwrap();
                let log = std::fs::read_to_string(&path).unwrap();
                if log.lines().any(|line| {
                    let entry: serde_json::Value = serde_json::from_str(line).unwrap();
                    entry["details"]["sql"] == "DROP SEQUENCE ids"
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("rejected streaming DDL should reach the audit log");
        // The stream only accepts reads: the rejected DROP must leave ids available.
        let session_id = state.session_manager.create_session().await.unwrap();
        state
            .session_manager
            .begin_transaction(&session_id)
            .await
            .unwrap();
        let session_request = SqlRequest {
            sql: "ALTER SEQUENCE ids RESTART WITH 17".into(),
            session_id: Some(session_id.to_string()),
            streaming: false,
        };
        tokio::time::timeout(
            Duration::from_secs(3),
            execute_non_streaming(state.clone(), &session_request, &ctx, false),
        )
        .await
        .unwrap()
        .expect("session sequence request with concurrent catalog reader");
        state
            .finalize_session(
                &session_id,
                crate::server::SessionFinalizationAction::Commit,
            )
            .await
            .unwrap();
        state.audit.flush().unwrap();
        let log = std::fs::read_to_string(path).unwrap();
        let entries: Vec<serde_json::Value> = log
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(entries.len(), 3, "{log}");
        for (entry, sql) in entries.iter().zip([
            "CREATE SEQUENCE ids",
            "DROP SEQUENCE ids",
            "ALTER SEQUENCE ids RESTART WITH 17",
        ]) {
            assert_eq!(entry["event_type"], "ddl_execute");
            assert_eq!(entry["actor"], "sequence-owner");
            assert_eq!(entry["correlation_id"], "seq-audit");
            assert_eq!(entry["details"]["sql"], sql);
        }
    }

    #[test]
    fn sequence_ddl_is_included_in_schema_audit_classification() {
        assert!(is_ddl("CREATE SEQUENCE ids"));
        assert!(!mutates_catalog("CREATE SEQUENCE ids"));
        assert!(mutates_catalog(
            "CREATE SEQUENCE ids; CREATE TABLE items (id INTEGER)"
        ));
        assert!(is_ddl("ALTER SEQUENCE ids RESTART WITH 10"));
        assert!(is_ddl("DROP SEQUENCE ids"));
        assert!(!is_ddl("SELECT nextval('ids')"));
    }

    #[test]
    fn explain_only_inherits_nested_write_classification_when_analyzing() {
        assert!(!is_write_sql("EXPLAIN INSERT INTO items VALUES (1)"));
        assert!(is_write_sql("EXPLAIN ANALYZE INSERT INTO items VALUES (1)"));
        assert!(!is_ddl("EXPLAIN CREATE TABLE items (id INT)"));
        assert!(is_ddl("EXPLAIN ANALYZE CREATE TABLE items (id INT)"));
    }
    #[tokio::test]
    async fn schema_evolution_retains_catalog_writer_until_rollback() {
        let (_temp_dir, state) = catalog_guard_test_server();
        for sql in [
            "CREATE TABLE items (id INTEGER)",
            "CREATE VIEW visible AS SELECT id FROM items",
        ] {
            execute_non_session_statements_with_routing(
                state.clone(),
                sql,
                "schema-setup",
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        }
        for sql in [
            "ALTER TABLE items ADD COLUMN value TEXT",
            "TRUNCATE TABLE items",
            "CREATE VIEW another AS SELECT id FROM items",
            "DROP VIEW visible",
        ] {
            // The existing view prevents ALTER; remove it for that case only.
            if sql.starts_with("ALTER") {
                execute_non_session_statements_with_routing(
                    state.clone(),
                    "DROP VIEW visible",
                    "schema-drop",
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
            }
            let session = state.session_manager.create_session().await.unwrap();
            state
                .session_manager
                .begin_transaction(&session)
                .await
                .unwrap();
            execute_session_statements_with_routing(
                state.clone(),
                &session,
                sql,
                "schema-change",
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            assert!(
                state.catalog_txn_gate.clone().try_read_owned().is_err(),
                "{sql}"
            );
            state
                .finalize_session(&session, crate::server::SessionFinalizationAction::Rollback)
                .await
                .unwrap();
            assert!(
                state.catalog_txn_gate.clone().try_write_owned().is_ok(),
                "{sql}"
            );
            if sql.starts_with("ALTER") {
                execute_non_session_statements_with_routing(
                    state.clone(),
                    "CREATE VIEW visible AS SELECT id FROM items",
                    "schema-view",
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
            }
        }
    }
}
