use std::collections::HashMap;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use uuid::Uuid;

use alopex_core::async_runtime::{BoxFuture, BoxStream, MaybeSend};
use alopex_core::kv::async_adapter::AsyncKVStoreAdapter;
use alopex_core::kv::async_kv::{AsyncKVTransaction, WorkerFinish};
use alopex_core::kv::{
    KVStore, KVTransaction, KeySearchCancellation, KeySearchPage, KeySearchRequest,
};
use alopex_core::txn::TxnManager;
use alopex_core::types::{Key, TxnId, TxnMode, Value};
use alopex_core::vector::hnsw::HnswIndex;

use crate::ast::Statement;
use crate::catalog::{Catalog, TableMetadata};
use crate::dialect::AlopexDialect;
use crate::executor::memory::MemoryPolicy;
use crate::executor::{
    ExecutionResult, ExecutorError, Result as ExecResult, Row, bulk, copy_format, ddl, dml, query,
};
use crate::parser::Parser;
use crate::planner::{LogicalPlan, PlannedStatement, Planner};
use crate::storage::bridge::HnswTxnEntry;
use crate::storage::error::{Result as StorageResult, StorageError};
use crate::storage::{KeyEncoder, RowCodec};

use futures::{Stream, stream::StreamExt};

mod worker;
use worker::{WorkerStore, WorkerTransaction};

thread_local! {
    static SQL_DIAGNOSTIC_TRACE: std::cell::Cell<Option<Uuid>> = const { std::cell::Cell::new(None) };
    static SQL_DIAGNOSTIC_EVENTS_LEFT: std::cell::Cell<u16> = const { std::cell::Cell::new(0) };
}

struct DiagnosticTraceGuard(Option<Uuid>, u16);

impl DiagnosticTraceGuard {
    fn enter(trace_id: Option<Uuid>) -> Self {
        let previous = SQL_DIAGNOSTIC_TRACE.with(|cell| cell.replace(trace_id));
        let previous_budget = SQL_DIAGNOSTIC_EVENTS_LEFT
            .with(|cell| cell.replace(if trace_id.is_some() { 64 } else { 0 }));
        Self(previous, previous_budget)
    }
}

impl Drop for DiagnosticTraceGuard {
    fn drop(&mut self) {
        SQL_DIAGNOSTIC_TRACE.with(|cell| cell.set(self.0));
        SQL_DIAGNOSTIC_EVENTS_LEFT.with(|cell| cell.set(self.1));
    }
}

pub(crate) fn diagnostic_start() -> Option<Instant> {
    SQL_DIAGNOSTIC_TRACE.with(|cell| cell.get().map(|_| Instant::now()))
}

pub(crate) fn log_diagnostic_stage(stage: &'static str, started: Option<Instant>) {
    let Some(started) = started else { return };
    SQL_DIAGNOSTIC_TRACE.with(|cell| {
        if let Some(trace_id) = cell.get().filter(|_| diagnostic_event_available()) {
            tracing::info!(target: "alopex_sql_private_inner", %trace_id, stage,
                duration_ns = started.elapsed().as_nanos(), "sql diagnostic stage");
        }
    });
}

pub(crate) fn log_diagnostic_choice(branch: &'static str) {
    SQL_DIAGNOSTIC_TRACE.with(|cell| {
        if let Some(trace_id) = cell.get().filter(|_| diagnostic_event_available()) {
            tracing::info!(target: "alopex_sql_private_inner", %trace_id, branch,
                "sql diagnostic branch");
        }
    });
}

fn diagnostic_event_available() -> bool {
    SQL_DIAGNOSTIC_EVENTS_LEFT.with(|cell| {
        let remaining = cell.get();
        if remaining == 0 {
            false
        } else {
            cell.set(remaining - 1);
            true
        }
    })
}

fn log_diagnostic_stage_for(trace_id: Option<Uuid>, stage: &'static str, started: Option<Instant>) {
    if let (Some(trace_id), Some(started)) = (trace_id, started) {
        tracing::info!(target: "alopex_sql_private_inner", %trace_id, stage,
            duration_ns = started.elapsed().as_nanos(), "sql diagnostic stage");
    }
}

struct AsyncTxnState<T> {
    txn: Option<T>,
    hnsw_indices: HashMap<String, HnswTxnEntry>,
}

impl<T> AsyncTxnState<T> {
    fn new(txn: T) -> Self {
        Self {
            txn: Some(txn),
            hnsw_indices: HashMap::new(),
        }
    }
}

/// Async transaction bridge wrapping an async KV transaction.
pub struct AsyncTxnBridge<'txn, T>
where
    T: for<'a> AsyncKVTransaction<'a>,
{
    state: Arc<tokio::sync::Mutex<AsyncTxnState<T>>>,
    operation_gate: Arc<tokio::sync::Semaphore>,
    mode: TxnMode,
    catalog: Option<Arc<RwLock<dyn Catalog + Send + Sync>>>,
    memory_policy: Option<MemoryPolicy>,
    copy_security: Option<bulk::CopySecurityConfig>,
    _marker: PhantomData<&'txn ()>,
}

impl<'txn, T> AsyncTxnBridge<'txn, T>
where
    T: for<'a> AsyncKVTransaction<'a>,
{
    /// Create a new async bridge with an explicit transaction mode.
    pub fn new(txn: T, mode: TxnMode) -> Self {
        Self {
            state: Arc::new(tokio::sync::Mutex::new(AsyncTxnState::new(txn))),
            operation_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            mode,
            catalog: None,
            memory_policy: None,
            copy_security: None,
            _marker: PhantomData,
        }
    }

    /// Create a new async bridge with a catalog handle for SQL execution.
    pub fn with_catalog(
        txn: T,
        mode: TxnMode,
        catalog: Arc<RwLock<dyn Catalog + Send + Sync>>,
    ) -> Self {
        let mut bridge = Self::new(txn, mode);
        bridge.catalog = Some(catalog);
        bridge
    }

    /// Attach a memory policy for query execution.
    pub fn set_memory_policy(&mut self, policy: Option<MemoryPolicy>) {
        self.memory_policy = policy;
    }

    /// Restrict file paths used by COPY statements.
    pub fn set_copy_security(&mut self, config: bulk::CopySecurityConfig) {
        self.copy_security = Some(config);
    }

    /// Replace index state produced while this transaction was opened on a worker.
    pub async fn replace_hnsw_indices(&self, indices: HashMap<String, HnswTxnEntry>) {
        self.state.lock().await.hnsw_indices = indices;
    }

    /// Attach a memory policy and return the updated bridge.
    pub fn with_memory_policy(mut self, policy: MemoryPolicy) -> Self {
        self.memory_policy = Some(policy);
        self
    }

    /// Returns the transaction mode.
    pub fn mode(&self) -> TxnMode {
        self.mode
    }

    /// Parse and plan SQL for routing analysis without executing it.
    ///
    /// This uses the same catalog handle configured on the transaction bridge
    /// and leaves the underlying KV transaction untouched.
    pub fn async_plan_for_routing<'a>(
        &'a self,
        sql: &'a str,
    ) -> BoxFuture<'a, ExecResult<Vec<PlannedStatement>>> {
        let catalog = self.catalog.as_ref();
        let memory = self.memory_policy.as_ref();
        let copy_security = self.copy_security.as_ref();
        Box::pin(async move {
            let catalog = catalog.ok_or_else(|| ExecutorError::InvalidOperation {
                operation: "async_plan_for_routing".into(),
                reason: "catalog not configured".into(),
            })?;
            plan_statements_for_routing(catalog, sql, memory, copy_security)
        })
    }

    /// Fetch a row by row id.
    pub fn async_get_row<'a>(
        &'a self,
        table: &'a TableMetadata,
        row_id: u64,
    ) -> BoxFuture<'a, StorageResult<Option<Row>>> {
        let operation_gate = Arc::clone(&self.operation_gate);
        Box::pin(async move {
            let _permit = operation_gate
                .acquire_owned()
                .await
                .map_err(|_| StorageError::TransactionClosed)?;
            let guard = self.state.lock().await;
            let txn = guard.txn.as_ref().ok_or(StorageError::TransactionClosed)?;
            let key = KeyEncoder::row_key(table.table_id, row_id);
            let value = txn.async_get(&key).await?;
            match value {
                Some(bytes) => {
                    let row = RowCodec::decode(&bytes)?;
                    Ok(Some(Row::new(row_id, row)))
                }
                None => Ok(None),
            }
        })
    }

    /// Insert or update a row by row id.
    pub fn async_put_row<'a>(
        &'a self,
        table: &'a TableMetadata,
        row: Row,
    ) -> BoxFuture<'a, StorageResult<()>> {
        let operation_gate = Arc::clone(&self.operation_gate);
        Box::pin(async move {
            let _permit = operation_gate
                .acquire_owned()
                .await
                .map_err(|_| StorageError::TransactionClosed)?;
            if self.mode != TxnMode::ReadWrite {
                return Err(StorageError::TransactionReadOnly);
            }
            let mut guard = self.state.lock().await;
            let txn = guard.txn.as_mut().ok_or(StorageError::TransactionClosed)?;
            let key = KeyEncoder::row_key(table.table_id, row.row_id);
            let encoded = RowCodec::encode(&row.values);
            txn.async_put(&key, &encoded).await?;
            Ok(())
        })
    }

    /// Scan all rows in a table (streaming).
    pub fn async_scan_table<'a>(
        &'a self,
        table: &'a TableMetadata,
    ) -> BoxStream<'a, StorageResult<Row>>
    where
        T: Send + 'static,
    {
        let (sender, receiver) = tokio::sync::mpsc::channel(32);
        let state = Arc::clone(&self.state);
        let operation_gate = Arc::clone(&self.operation_gate);
        let table_id = table.table_id;

        tokio::spawn(async move {
            if sender.is_closed() {
                return;
            }
            let _permit = match operation_gate.acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => {
                    let _ = sender.send(Err(StorageError::TransactionClosed)).await;
                    return;
                }
            };
            if sender.is_closed() {
                return;
            }
            let (txn, hnsw_indices) = {
                let mut guard = state.lock().await;
                let txn = match guard.txn.take() {
                    Some(txn) => txn,
                    None => {
                        let _ = sender.send(Err(StorageError::TransactionClosed)).await;
                        return;
                    }
                };
                let hnsw = std::mem::take(&mut guard.hnsw_indices);
                (txn, hnsw)
            };

            let prefix = KeyEncoder::table_prefix(table_id);
            let mut stream = txn.async_scan_prefix(&prefix);
            while let Some(entry) = stream.next().await {
                match entry {
                    Ok((key, value)) => {
                        let (decoded_table, row_id) = match KeyEncoder::decode_row_key(&key) {
                            Ok(decoded) => decoded,
                            Err(err) => {
                                let _ = sender.send(Err(err)).await;
                                break;
                            }
                        };
                        if decoded_table != table_id {
                            let _ = sender.send(Err(StorageError::InvalidKeyFormat)).await;
                            break;
                        }
                        let values = match RowCodec::decode(&value) {
                            Ok(row) => row,
                            Err(err) => {
                                let _ = sender.send(Err(err)).await;
                                break;
                            }
                        };
                        if sender.send(Ok(Row::new(row_id, values))).await.is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = sender.send(Err(StorageError::from(err))).await;
                        break;
                    }
                }
            }

            drop(stream);
            let mut guard = state.lock().await;
            guard.txn = Some(txn);
            guard.hnsw_indices = hnsw_indices;
        });

        Box::pin(ReceiverStream { receiver })
    }

    /// Commit the transaction (storage-level).
    pub fn async_commit(self) -> BoxFuture<'txn, StorageResult<()>>
    where
        T: Send + 'static,
    {
        let state = self.state;
        let operation_gate = self.operation_gate;
        let mode = self.mode;
        Box::pin(async move {
            let (result_tx, result_rx) = tokio::sync::oneshot::channel();
            let task = async move {
                let permit = match operation_gate.acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => {
                        let _ = result_tx.send(Err(StorageError::TransactionClosed));
                        return;
                    }
                };
                let (txn, hnsw_indices) = {
                    let mut guard = state.lock().await;
                    let Some(txn) = guard.txn.take() else {
                        let _ = result_tx.send(Err(StorageError::TransactionClosed));
                        return;
                    };
                    let hnsw = std::mem::take(&mut guard.hnsw_indices);
                    (txn, hnsw)
                };
                if hnsw_indices.is_empty() {
                    let result = txn.async_commit().await.map_err(StorageError::from);
                    drop(permit);
                    let _ = result_tx.send(result);
                    return;
                }
                let handle = tokio::runtime::Handle::current();
                let result = tokio::task::spawn_blocking(move || {
                    let mut blocking_txn =
                        BlockingSqlTransaction::new(txn, mode, handle, hnsw_indices, None);
                    blocking_txn.commit_hnsw()?;
                    blocking_txn.inner.commit_self().map_err(StorageError::from)
                })
                .await
                .map_err(|_| StorageError::TransactionClosed)
                .and_then(|result| result);
                drop(permit);
                let _ = result_tx.send(result);
            };
            alopex_core::async_runtime::await_or_detach(task, result_rx)
                .await
                .unwrap_or(Err(StorageError::TransactionClosed))
        })
    }

    /// Roll back the transaction (storage-level).
    pub fn async_rollback(self) -> BoxFuture<'txn, StorageResult<()>>
    where
        T: Send + 'static,
    {
        let state = self.state;
        let operation_gate = self.operation_gate;
        let mode = self.mode;
        Box::pin(async move {
            alopex_core::async_runtime::resume_on_cancel(async move {
                let _permit = operation_gate
                    .acquire_owned()
                    .await
                    .map_err(|_| StorageError::TransactionClosed)?;
                let (txn, hnsw_indices) = {
                    let mut guard = state.lock().await;
                    let txn = guard.txn.take().ok_or(StorageError::TransactionClosed)?;
                    let hnsw = std::mem::take(&mut guard.hnsw_indices);
                    (txn, hnsw)
                };
                if hnsw_indices.is_empty() {
                    return txn.async_rollback().await.map_err(StorageError::from);
                }
                let handle = tokio::runtime::Handle::current();
                tokio::task::spawn_blocking(move || {
                    let mut blocking_txn =
                        BlockingSqlTransaction::new(txn, mode, handle, hnsw_indices, None);
                    blocking_txn.rollback_hnsw()?;
                    blocking_txn
                        .inner
                        .rollback_self()
                        .map_err(StorageError::from)
                })
                .await
                .map_err(|_| StorageError::TransactionClosed)?
            })
            .await
        })
    }
}

/// Async SQL transaction trait for executing SQL within a transaction context.
pub trait AsyncSqlTransaction<'txn>: MaybeSend {
    fn async_execute<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, ExecResult<ExecutionResult>>;
    fn async_execute_multi<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>>;
    /// Executes SQL while attaching an optional private diagnostic trace ID.
    fn async_execute_multi_with_trace<'a>(
        &'a mut self,
        sql: &'a str,
        _trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        self.async_execute_multi(sql)
    }
    /// Executes plans already produced for this statement.
    ///
    /// The default parses `sql` again. Storage bridges that already planned the
    /// statement override this and execute `plans`.
    fn async_execute_plans_with_trace<'a>(
        &'a mut self,
        plans: Vec<LogicalPlan>,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        let _ = plans;
        self.async_execute_multi_with_trace(sql, trace_id)
    }
    fn async_query<'a>(&'a self, sql: &'a str) -> BoxStream<'a, ExecResult<Row>>;
    fn async_plan_for_routing<'a>(
        &'a self,
        sql: &'a str,
    ) -> BoxFuture<'a, ExecResult<Vec<PlannedStatement>>>;
    fn async_wait_for_idle(&self) -> BoxFuture<'_, ExecResult<()>>;
    fn async_commit(self) -> BoxFuture<'txn, ExecResult<()>>;
    fn async_rollback(self) -> BoxFuture<'txn, ExecResult<()>>;
}

impl<'txn, T> AsyncSqlTransaction<'txn> for AsyncTxnBridge<'txn, T>
where
    T: for<'a> AsyncKVTransaction<'a> + Send + 'static,
{
    fn async_execute<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, ExecResult<ExecutionResult>> {
        Box::pin(async move {
            self.async_execute_multi(sql)
                .await?
                .into_iter()
                .last()
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "async_execute".into(),
                    reason: "empty SQL".into(),
                })
        })
    }

    fn async_execute_multi<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        self.async_execute_multi_with_trace(sql, None)
    }

    fn async_execute_multi_with_trace<'a>(
        &'a mut self,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        self.begin_execute(WorkerQuery::Sql(sql.to_string()), trace_id)
    }

    fn async_execute_plans_with_trace<'a>(
        &'a mut self,
        plans: Vec<LogicalPlan>,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        let _ = sql;
        self.begin_execute(WorkerQuery::Plans(plans), trace_id)
    }
    fn async_query<'a>(&'a self, sql: &'a str) -> BoxStream<'a, ExecResult<Row>> {
        let (sender, receiver) = tokio::sync::mpsc::channel(32);
        let catalog = match self.catalog.clone() {
            Some(catalog) => catalog,
            None => {
                let _ = sender.try_send(Err(ExecutorError::InvalidOperation {
                    operation: "async_query".into(),
                    reason: "catalog not configured".into(),
                }));
                return Box::pin(ReceiverStream { receiver });
            }
        };
        let sql = sql.to_string();
        let state = Arc::clone(&self.state);
        let operation_gate = Arc::clone(&self.operation_gate);
        let mode = self.mode;
        let memory_policy = self.memory_policy.clone();
        let read_security = self.copy_security.clone();
        let sender_for_task = sender.clone();

        tokio::spawn(async move {
            if sender_for_task.is_closed() {
                return;
            }
            let _permit = match operation_gate.acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => {
                    let _ = sender_for_task
                        .send(Err(ExecutorError::Storage(StorageError::TransactionClosed)))
                        .await;
                    return;
                }
            };
            if sender_for_task.is_closed() {
                return;
            }
            let (txn, hnsw_indices) = {
                let mut guard = state.lock().await;
                let txn = match guard.txn.take() {
                    Some(txn) => txn,
                    None => {
                        let _ = sender_for_task
                            .send(Err(ExecutorError::Storage(StorageError::TransactionClosed)))
                            .await;
                        return;
                    }
                };
                let hnsw = std::mem::take(&mut guard.hnsw_indices);
                (txn, hnsw)
            };

            // Execute against the transaction already held by the KV worker. Routing
            // individual index reads back through the async adapter repeatedly scans
            // and filters the keyspace on backends without a native async range scan.
            if txn.supports_worker_tasks() {
                let mut txn = txn;
                let response = txn
                    .async_worker_task(Box::new(move |raw| {
                        let mut worker = WorkerSqlTransaction::<WorkerStore<'_>>::from_inner(
                            WorkerTransaction { raw },
                            mode,
                            hnsw_indices,
                            memory_policy,
                        );
                        let completed = catch_unwind(AssertUnwindSafe(|| {
                            stream_query_blocking(
                                &mut worker,
                                &catalog,
                                &sql,
                                sender,
                                read_security.as_ref(),
                            );
                        }))
                        .is_ok();
                        Box::new((completed, worker.hnsw_indices))
                    }))
                    .await;
                let result = response
                    .map_err(|err| ExecutorError::Storage(err.into()))
                    .and_then(|value| {
                        value
                            .downcast::<(bool, HashMap<String, HnswTxnEntry>)>()
                            .map_err(|_| ExecutorError::InvalidOperation {
                                operation: "async_query".into(),
                                reason: "invalid transaction worker response".into(),
                            })
                    });
                let error = match result {
                    Ok(value) => {
                        let (completed, indices) = *value;
                        let mut guard = state.lock().await;
                        guard.txn = Some(txn);
                        guard.hnsw_indices = indices;
                        (!completed).then(|| ExecutorError::InvalidOperation {
                            operation: "async_query".into(),
                            reason: "query worker panicked".into(),
                        })
                    }
                    Err(error) => Some(error),
                };
                if let Some(error) = error {
                    let _ = sender_for_task.send(Err(error)).await;
                }
                return;
            }

            let handle = tokio::runtime::Handle::current();
            let sender_blocking = sender.clone();
            let join = tokio::task::spawn_blocking(move || {
                let mut blocking_txn =
                    BlockingSqlTransaction::new(txn, mode, handle, hnsw_indices, memory_policy);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    stream_query_blocking(
                        &mut blocking_txn,
                        &catalog,
                        &sql,
                        sender_blocking,
                        read_security.as_ref(),
                    );
                }));
                let (txn, hnsw_indices) = blocking_txn.into_parts();
                (result, txn, hnsw_indices)
            });

            match join.await {
                Ok((result, txn, hnsw_indices)) => {
                    let mut guard = state.lock().await;
                    guard.txn = Some(txn);
                    guard.hnsw_indices = hnsw_indices;
                    drop(guard);
                    if result.is_err() {
                        let _ = sender_for_task
                            .send(Err(ExecutorError::InvalidOperation {
                                operation: "async_query".into(),
                                reason: "blocking task panicked".into(),
                            }))
                            .await;
                    }
                }
                Err(_) => {
                    let _ = sender_for_task
                        .send(Err(ExecutorError::InvalidOperation {
                            operation: "async_query".into(),
                            reason: "blocking task cancelled".into(),
                        }))
                        .await;
                }
            }
        });

        Box::pin(ReceiverStream { receiver })
    }

    fn async_plan_for_routing<'a>(
        &'a self,
        sql: &'a str,
    ) -> BoxFuture<'a, ExecResult<Vec<PlannedStatement>>> {
        AsyncTxnBridge::async_plan_for_routing(self, sql)
    }

    fn async_wait_for_idle(&self) -> BoxFuture<'_, ExecResult<()>> {
        let operation_gate = Arc::clone(&self.operation_gate);
        Box::pin(async move {
            let permit = operation_gate
                .acquire_owned()
                .await
                .map_err(|_| ExecutorError::Storage(StorageError::TransactionClosed))?;
            drop(permit);
            Ok(())
        })
    }

    fn async_commit(self) -> BoxFuture<'txn, ExecResult<()>> {
        Box::pin(async move {
            AsyncTxnBridge::async_commit(self)
                .await
                .map_err(ExecutorError::from)
        })
    }

    fn async_rollback(self) -> BoxFuture<'txn, ExecResult<()>> {
        Box::pin(async move {
            AsyncTxnBridge::async_rollback(self)
                .await
                .map_err(ExecutorError::from)
        })
    }
}

enum WorkerQuery {
    Sql(String),
    Plans(Vec<LogicalPlan>),
}

impl<'txn, T> AsyncTxnBridge<'txn, T>
where
    T: for<'a> AsyncKVTransaction<'a> + Send + 'static,
{
    fn begin_execute<'a>(
        &'a mut self,
        query: WorkerQuery,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, ExecResult<Vec<ExecutionResult>>> {
        let catalog = match self.catalog.clone() {
            Some(catalog) => catalog,
            None => {
                return Box::pin(async move {
                    Err(ExecutorError::InvalidOperation {
                        operation: "async_execute_multi".into(),
                        reason: "catalog not configured".into(),
                    })
                });
            }
        };
        let state = Arc::clone(&self.state);
        let operation_gate = Arc::clone(&self.operation_gate);
        let mode = self.mode;
        let memory_policy = self.memory_policy.clone();
        let read_security = self.copy_security.clone();
        let copy_security = read_security.clone().unwrap_or_default();
        Box::pin(async move {
            let operation_started = trace_id.map(|_| Instant::now());
            let permit = operation_gate
                .acquire_owned()
                .await
                .map_err(|_| ExecutorError::Storage(StorageError::TransactionClosed))?;
            if operation_started.is_some() {
                log_diagnostic_stage_for(trace_id, "bridge_operation_wait", operation_started);
            }
            let state_started = trace_id.map(|_| Instant::now());
            let (txn, hnsw_indices) = {
                let mut guard = state.lock().await;
                let txn = guard
                    .txn
                    .take()
                    .ok_or(ExecutorError::Storage(StorageError::TransactionClosed))?;
                let hnsw = std::mem::take(&mut guard.hnsw_indices);
                (txn, hnsw)
            };
            if state_started.is_some() {
                log_diagnostic_stage_for(trace_id, "bridge_state_wait", state_started);
            }

            let (result_tx, result_rx) = tokio::sync::oneshot::channel();
            let task = async move {
                let result = if txn.supports_worker_tasks() {
                    let dispatch_started = trace_id.map(|_| Instant::now());
                    let mut txn = txn;
                    let response = txn
                        .async_worker_task(Box::new(move |raw| {
                            let _diagnostic_guard =
                                trace_id.map(|id| DiagnosticTraceGuard::enter(Some(id)));
                            if trace_id.is_some() {
                                log_diagnostic_stage("worker_dispatch", dispatch_started);
                            }
                            let mut worker = WorkerSqlTransaction::<WorkerStore<'_>>::from_inner(
                                WorkerTransaction { raw },
                                mode,
                                hnsw_indices,
                                memory_policy,
                            );
                            let result = run_worker_query(
                                &mut worker,
                                &catalog,
                                query,
                                mode,
                                &copy_security,
                                read_security.as_ref(),
                            );
                            Box::new((result, worker.hnsw_indices))
                        }))
                        .await;
                    match response {
                        Ok(response) => match response.downcast::<(
                            ExecResult<Vec<ExecutionResult>>,
                            HashMap<String, HnswTxnEntry>,
                        )>() {
                            Ok(response) => {
                                let (result, hnsw_indices) = *response;
                                let mut guard = state.lock().await;
                                guard.txn = Some(txn);
                                guard.hnsw_indices = hnsw_indices;
                                result
                            }
                            Err(_) => Err(ExecutorError::InvalidOperation {
                                operation: "async_execute_multi".into(),
                                reason: "invalid transaction worker response".into(),
                            }),
                        },
                        Err(error) => Err(ExecutorError::Storage(StorageError::from(error))),
                    }
                } else {
                    let dispatch_started = trace_id.map(|_| Instant::now());
                    let handle = tokio::runtime::Handle::current();
                    let join = tokio::task::spawn_blocking(move || {
                        let _diagnostic_guard =
                            trace_id.map(|id| DiagnosticTraceGuard::enter(Some(id)));
                        if trace_id.is_some() {
                            log_diagnostic_stage("blocking_dispatch", dispatch_started);
                        }
                        let mut blocking_txn = BlockingSqlTransaction::new(
                            txn,
                            mode,
                            handle,
                            hnsw_indices,
                            memory_policy,
                        );
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            run_worker_query(
                                &mut blocking_txn,
                                &catalog,
                                query,
                                mode,
                                &copy_security,
                                read_security.as_ref(),
                            )
                        }));
                        let (txn, hnsw) = blocking_txn.into_parts();
                        (result, txn, hnsw)
                    });
                    match join.await {
                        Ok((result, txn, hnsw_indices)) => {
                            let mut guard = state.lock().await;
                            guard.txn = Some(txn);
                            guard.hnsw_indices = hnsw_indices;
                            result.unwrap_or_else(|_| {
                                Err(ExecutorError::InvalidOperation {
                                    operation: "async_execute_multi".into(),
                                    reason: "blocking task panicked".into(),
                                })
                            })
                        }
                        Err(_) => Err(ExecutorError::InvalidOperation {
                            operation: "async_execute_multi".into(),
                            reason: "blocking task cancelled".into(),
                        }),
                    }
                };
                drop(permit);
                let _ = result_tx.send(result);
            };

            alopex_core::async_runtime::await_or_detach(task, result_rx)
                .await
                .unwrap_or_else(|| {
                    Err(ExecutorError::InvalidOperation {
                        operation: "async_execute_multi".into(),
                        reason: "blocking task cancelled".into(),
                    })
                })
        })
    }
}

/// Outcome of one begin/execute/finish worker command.
pub enum OneRoundAutocommit {
    /// The worker committed or rolled back before the caller cancelled it.
    Finished(ExecResult<Vec<ExecutionResult>>),
    /// The cancel flag was set before commit, and the worker rolled back.
    Cancelled,
}

/// Plan SQL for routing without opening a KV transaction.
pub fn plan_statements_for_routing(
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    sql: &str,
    memory: Option<&MemoryPolicy>,
    copy_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<Vec<PlannedStatement>> {
    let catalog_id = Arc::as_ptr(catalog) as *const () as usize;
    let guard = catalog.read().expect("catalog lock poisoned");
    super::plan_cache::plan_with_cache(catalog_id, sql, copy_security, memory, &*guard)
}

/// Plan SQL for routing from statements the caller already parsed from `sql`.
///
/// Identical to [`plan_statements_for_routing`] for the same text, except that a
/// plan-cache miss does not parse again. `statements` must be the exact parse of `sql`
/// with the Alopex dialect; the cache is still keyed by the SQL text.
pub fn plan_parsed_statements_for_routing(
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    sql: &str,
    statements: &[crate::ast::Statement],
    memory: Option<&MemoryPolicy>,
    copy_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<Vec<PlannedStatement>> {
    let catalog_id = Arc::as_ptr(catalog) as *const () as usize;
    let guard = catalog.read().expect("catalog lock poisoned");
    if let [statement] = statements {
        if matches!(statement.kind, crate::ast::StatementKind::Select(_))
            || matches!(&statement.kind, crate::ast::StatementKind::Insert(insert) if matches!(insert.source, crate::ast::InsertSource::Values { .. }))
        {
            let (plans, _) = crate::planner::plan_parsed_statements_for_routing_with_read_options(
                &*guard,
                statements,
                copy_security,
                memory,
            )?;
            return Ok(plans);
        }
    }
    super::plan_cache::plan_with_cache_parsed(
        catalog_id,
        sql,
        Some(statements),
        copy_security,
        memory,
        &*guard,
    )
}

/// Cancel flag and optional diagnostic id for one autocommit worker command.
pub struct OneRoundControl {
    /// Diagnostic correlation, when stage timing is enabled.
    pub trace_id: Option<Uuid>,
    /// Set when the deadline expires after the worker command has started.
    pub cancel: Arc<AtomicBool>,
}

/// Execute already planned statements and finish them on one worker command.
pub async fn autocommit_planned_statements<S>(
    store: &AsyncKVStoreAdapter<S>,
    catalog: Arc<RwLock<dyn Catalog + Send + Sync>>,
    plans: Vec<LogicalPlan>,
    mode: TxnMode,
    memory_policy: Option<MemoryPolicy>,
    copy_security: Option<bulk::CopySecurityConfig>,
    control: OneRoundControl,
) -> ExecResult<OneRoundAutocommit>
where
    S: KVStore + Send + Sync + 'static,
{
    let OneRoundControl { trace_id, cancel } = control;
    let read_security = copy_security.clone();
    let copy_for_worker = read_security.clone().unwrap_or_default();
    let dispatch_started = trace_id.map(|_| Instant::now());
    let response = store
        .autocommit_worker_task(
            mode,
            Box::new(move |raw| {
                let _diagnostic_guard = trace_id.map(|id| DiagnosticTraceGuard::enter(Some(id)));
                if trace_id.is_some() {
                    log_diagnostic_stage("worker_dispatch", dispatch_started);
                }
                let mut worker = WorkerSqlTransaction::<WorkerStore<'_>>::from_inner(
                    WorkerTransaction { raw },
                    mode,
                    HashMap::new(),
                    memory_policy,
                );
                let result = run_worker_query(
                    &mut worker,
                    &catalog,
                    WorkerQuery::Plans(plans),
                    mode,
                    &copy_for_worker,
                    read_security.as_ref(),
                );
                let (finish, outcome) = if cancel.load(Ordering::Acquire) {
                    let _ = worker.rollback_hnsw();
                    (WorkerFinish::Rollback, OneRoundAutocommit::Cancelled)
                } else {
                    match result {
                        Ok(rows) => match worker.commit_hnsw() {
                            Ok(()) => {
                                (WorkerFinish::Commit, OneRoundAutocommit::Finished(Ok(rows)))
                            }
                            Err(error) => {
                                let _ = worker.rollback_hnsw();
                                (
                                    WorkerFinish::Rollback,
                                    OneRoundAutocommit::Finished(Err(ExecutorError::Storage(
                                        error,
                                    ))),
                                )
                            }
                        },
                        Err(error) => {
                            let _ = worker.rollback_hnsw();
                            (
                                WorkerFinish::Rollback,
                                OneRoundAutocommit::Finished(Err(error)),
                            )
                        }
                    }
                };
                (finish, Box::new(outcome))
            }),
        )
        .await
        .map_err(|error| ExecutorError::Storage(StorageError::from(error)))?;
    match response.downcast::<OneRoundAutocommit>() {
        Ok(outcome) => Ok(*outcome),
        Err(_) => Err(ExecutorError::InvalidOperation {
            operation: "autocommit".into(),
            reason: "invalid transaction worker response".into(),
        }),
    }
}

/// An open transaction whose first statement already ran.
pub struct OpenAndRunStatement {
    /// The transaction, still open.
    pub bridge: AsyncTxnBridge<'static, alopex_core::kv::async_adapter::AsyncKVTransactionAdapter>,
    /// Rows from the statement that opened it.
    pub rows: Vec<ExecutionResult>,
}

/// Begin a KV transaction, run one planned batch, and leave that transaction open.
///
/// An execution error rolls the new transaction back. A worker panic has already
/// rolled it back and returns an error without a bridge.
pub async fn open_and_run_planned_statements<S>(
    store: &AsyncKVStoreAdapter<S>,
    catalog: Arc<RwLock<dyn Catalog + Send + Sync>>,
    plans: Vec<LogicalPlan>,
    mode: TxnMode,
    memory_policy: Option<MemoryPolicy>,
    copy_security: Option<bulk::CopySecurityConfig>,
    trace_id: Option<Uuid>,
) -> ExecResult<OpenAndRunStatement>
where
    S: KVStore + Send + Sync + 'static,
{
    let worker_catalog = Arc::clone(&catalog);
    let worker_memory = memory_policy.clone();
    let worker_security = copy_security.clone();
    let copy_for_worker = worker_security.clone().unwrap_or_default();
    let dispatch_started = trace_id.map(|_| Instant::now());
    let (adapter, response) = store
        .open_and_run_worker_task(
            mode,
            Box::new(move |raw| {
                let _diagnostic_guard = trace_id.map(|id| DiagnosticTraceGuard::enter(Some(id)));
                if trace_id.is_some() {
                    log_diagnostic_stage("worker_dispatch", dispatch_started);
                }
                let mut worker = WorkerSqlTransaction::<WorkerStore<'_>>::from_inner(
                    WorkerTransaction { raw },
                    mode,
                    HashMap::new(),
                    worker_memory,
                );
                let result = run_worker_query(
                    &mut worker,
                    &worker_catalog,
                    WorkerQuery::Plans(plans),
                    mode,
                    &copy_for_worker,
                    worker_security.as_ref(),
                );
                Box::new((result, worker.hnsw_indices))
            }),
        )
        .await
        .map_err(|error| ExecutorError::Storage(StorageError::from(error)))?;
    let (result, indices) = *response
        .downcast::<(
            ExecResult<Vec<ExecutionResult>>,
            HashMap<String, HnswTxnEntry>,
        )>()
        .map_err(|_| ExecutorError::InvalidOperation {
            operation: "open_and_run".into(),
            reason: "invalid transaction worker response".into(),
        })?;
    let mut bridge = AsyncTxnBridge::with_catalog(adapter, mode, catalog);
    if let Some(policy) = memory_policy {
        bridge.set_memory_policy(Some(policy));
    }
    if let Some(security) = copy_security {
        bridge.set_copy_security(security);
    }
    if !indices.is_empty() {
        bridge.replace_hnsw_indices(indices).await;
    }
    match result {
        Ok(rows) => Ok(OpenAndRunStatement { bridge, rows }),
        Err(error) => {
            let _ = bridge.async_rollback().await;
            Err(error)
        }
    }
}

fn run_worker_query<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    query: WorkerQuery,
    mode: TxnMode,
    copy_security: &bulk::CopySecurityConfig,
    read_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<Vec<ExecutionResult>> {
    match query {
        WorkerQuery::Sql(sql) => {
            execute_sql_blocking_multi(txn, catalog, &sql, mode, copy_security, read_security)
        }
        WorkerQuery::Plans(plans) => {
            execute_plans_blocking(txn, catalog, plans, mode, copy_security, read_security)
        }
    }
}

fn execute_plans_blocking<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    plans: Vec<LogicalPlan>,
    mode: TxnMode,
    copy_security: &bulk::CopySecurityConfig,
    read_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<Vec<ExecutionResult>> {
    txn.read_security = read_security.cloned();
    if plans.is_empty() {
        return Err(ExecutorError::InvalidOperation {
            operation: "execute_sql".into(),
            reason: "empty SQL".into(),
        });
    }
    let mut results = Vec::with_capacity(plans.len());
    for plan in plans {
        log_diagnostic_plan(&plan);
        let execute_started = diagnostic_start();
        results.push(execute_plan_blocking(
            txn,
            catalog,
            plan,
            mode,
            copy_security,
            read_security,
        )?);
        if execute_started.is_some() {
            log_diagnostic_stage("worker_execute_plan", execute_started);
        }
    }
    Ok(results)
}

fn execute_sql_blocking_multi<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    sql: &str,
    mode: TxnMode,
    copy_security: &bulk::CopySecurityConfig,
    read_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<Vec<ExecutionResult>> {
    txn.read_security = read_security.cloned();
    let parse_started = diagnostic_start();
    let statements = parse_sql(sql)?;
    if parse_started.is_some() {
        log_diagnostic_stage("worker_parse", parse_started);
    }
    if statements.is_empty() {
        return Err(ExecutorError::InvalidOperation {
            operation: "execute_sql".into(),
            reason: "empty SQL".into(),
        });
    }

    let mut results = Vec::with_capacity(statements.len());
    for stmt in statements {
        let plan_started = diagnostic_start();
        let plan = {
            let guard = catalog.read().expect("catalog lock poisoned");
            let planner = match read_security {
                Some(config) => Planner::with_copy_security(&*guard, config.clone()),
                None => Planner::new(&*guard),
            }
            .with_memory_policy(txn.memory_policy());
            planner.plan(&stmt)?
        };
        if plan_started.is_some() {
            log_diagnostic_stage("worker_plan", plan_started);
            log_diagnostic_plan(&plan);
        }

        let execute_started = diagnostic_start();
        results.push(execute_plan_blocking(
            txn,
            catalog,
            plan,
            mode,
            copy_security,
            read_security,
        )?);
        if execute_started.is_some() {
            log_diagnostic_stage("worker_execute_plan", execute_started);
        }
    }

    Ok(results)
}

fn log_diagnostic_plan(plan: &LogicalPlan) {
    SQL_DIAGNOSTIC_TRACE.with(|cell| {
        if let Some(trace_id) = cell.get().filter(|_| diagnostic_event_available()) {
            let branch = match plan {
                LogicalPlan::Aggregate { .. } => "aggregate",
                LogicalPlan::Sort { .. } => "sort",
                LogicalPlan::Filter { .. } => "filter",
                LogicalPlan::Scan { .. } => "scan",
                LogicalPlan::Limit { .. } => "limit",
                LogicalPlan::Project { .. } => "project",
                LogicalPlan::Explain { .. } => "explain",
                _ => "other",
            };
            tracing::info!(target: "alopex_sql_private_inner", %trace_id, branch,
                "sql diagnostic plan");
        }
    });
}

fn execute_plan_blocking<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    plan: LogicalPlan,
    mode: TxnMode,
    copy_security: &bulk::CopySecurityConfig,
    read_security: Option<&bulk::CopySecurityConfig>,
) -> ExecResult<ExecutionResult> {
    let op_name = plan.operation_name();
    Ok(match plan {
        LogicalPlan::Explain {
            analyze,
            format,
            input,
        } => {
            let _statement_timestamp = crate::executor::evaluator::begin_statement();
            let (btree_indexes, hnsw_path) = {
                let guard = catalog.read().expect("catalog lock poisoned");
                (
                    query::selected_btree_indexes(&input, &*guard, txn.memory_policy()),
                    query::explain_knn_path(txn, &*guard, &input)?,
                )
            };
            if !analyze {
                return Ok(crate::executor::explain_result(
                    &input,
                    hnsw_path,
                    &btree_indexes,
                    format,
                    None,
                ));
            }
            let started = Instant::now();
            let btree_trace = query::BtreeTrace::start();
            let execution = if hnsw_path.is_some() {
                let guard = catalog.read().expect("catalog lock poisoned");
                query::execute_query_with_knn_stats(txn, &*guard, &input)?
            } else {
                None
            };
            let (result, stats) = match execution {
                Some((result, stats)) => (result, Some(stats)),
                None => (
                    execute_plan_blocking(
                        txn,
                        catalog,
                        (*input).clone(),
                        mode,
                        copy_security,
                        read_security,
                    )?,
                    None,
                ),
            };
            let btree_stats = btree_trace.finish();
            crate::executor::explain_result(
                &input,
                hnsw_path,
                &btree_indexes,
                format,
                Some(crate::executor::ExplainAnalysis {
                    knn_stats: stats.as_ref(),
                    btree_stats: Some(&btree_stats),
                    elapsed_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    rows: crate::executor::result_rows(&result),
                }),
            )
        }
        LogicalPlan::CreateTable {
            table,
            if_not_exists,
            with_options,
        } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            ddl::create_table::execute_create_table(
                txn,
                &mut *guard,
                table,
                with_options,
                if_not_exists,
            )?
        }
        LogicalPlan::CreateView {
            table,
            if_not_exists,
        } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            ddl::create_table::execute_create_table(
                txn,
                &mut *guard,
                table,
                Vec::new(),
                if_not_exists,
            )?
        }
        LogicalPlan::DropView { name, if_exists } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            if let Some(view) =
                ddl::schema_evolution::prepare_drop_view(txn, &*guard, &name, if_exists)?
            {
                guard.drop_table(&view.name)?;
            }
            ExecutionResult::Success
        }
        LogicalPlan::AlterTable {
            name,
            if_exists,
            action,
        } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            if !guard.table_exists(&name) && if_exists {
                return Ok(ExecutionResult::Success);
            }
            let outcome = ddl::schema_evolution::prepare_alter(txn, &*guard, &name, action)?;
            guard.drop_table(&outcome.old_table.name)?;
            guard.create_table(outcome.new_table)?;
            for (_, index) in outcome.updated_indexes {
                guard.create_index(index)?;
            }
            ExecutionResult::Success
        }
        LogicalPlan::Truncate { name } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            ddl::schema_evolution::execute_truncate(txn, &*guard, &name)?
        }
        LogicalPlan::CreateTableAs {
            table,
            if_not_exists,
            with_options,
            source,
        } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            execute_create_table_as_blocking(
                txn,
                &mut *guard,
                table,
                with_options,
                if_not_exists,
                *source,
            )?
        }
        LogicalPlan::DropTable { name, if_exists } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            ddl::drop_table::execute_drop_table(txn, &mut *guard, &name, if_exists)?
        }
        LogicalPlan::CreateIndex {
            index,
            if_not_exists,
        } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            ddl::create_index::execute_create_index(txn, &mut *guard, index, if_not_exists)?
        }
        LogicalPlan::DropIndex { name, if_exists } => {
            ensure_write(mode, op_name)?;
            let mut guard = catalog.write().expect("catalog lock poisoned");
            ddl::drop_index::execute_drop_index(txn, &mut *guard, &name, if_exists)?
        }
        LogicalPlan::CreateSequence(statement) => {
            ensure_write(mode, op_name)?;
            ddl::sequence::create(txn, statement)?
        }
        LogicalPlan::AlterSequence(statement) => {
            ensure_write(mode, op_name)?;
            ddl::sequence::alter(txn, statement)?
        }
        LogicalPlan::DropSequence(statement) => {
            ensure_write(mode, op_name)?;
            ddl::sequence::drop(txn, statement)?
        }
        LogicalPlan::Insert {
            table,
            columns,
            values,
            conflict,
            returning,
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            dml::execute_insert_with_plan(
                txn, &*guard, &table, columns, values, conflict, returning,
            )?
        }
        LogicalPlan::InsertSelect {
            table,
            columns,
            source,
            conflict,
            returning,
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            let policy = txn.memory_policy().cloned();
            let ExecutionResult::Query(result) =
                query::execute_query_with_policy_and_copy_security(
                    txn,
                    &*guard,
                    *source,
                    policy.as_ref(),
                    read_security,
                )?
            else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "INSERT ... SELECT".into(),
                    reason: "SELECT source did not return query rows".into(),
                });
            };
            dml::execute_insert_rows_with_plan(
                txn,
                &*guard,
                &table,
                columns,
                result.rows,
                conflict,
                returning,
            )?
        }
        LogicalPlan::Update {
            table,
            assignments,
            filter,
            join_source,
            returning,
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            dml::execute_update_with_returning(
                txn,
                &*guard,
                &table,
                assignments,
                filter,
                join_source,
                returning,
            )?
        }
        LogicalPlan::Delete {
            table,
            filter,
            join_source,
            returning,
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            dml::execute_delete_with_returning(
                txn,
                &*guard,
                &table,
                filter,
                join_source,
                returning,
            )?
        }
        LogicalPlan::Merge {
            target,
            source,
            on,
            clauses,
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            dml::execute_merge(txn, &*guard, &target, &source, on, clauses)?
        }
        LogicalPlan::Copy {
            query: Some(_),
            direction: crate::ast::CopyDirection::From,
            ..
        } => {
            return Err(ExecutorError::InvalidOperation {
                operation: "COPY FROM".into(),
                reason: "COPY FROM requires a table source and file input".into(),
            });
        }
        LogicalPlan::Copy {
            query: Some(query),
            path,
            options,
            direction: crate::ast::CopyDirection::To,
            ..
        } => {
            let header = options.iter().any(|option| {
                option.name.eq_ignore_ascii_case("header")
                    && option.value.eq_ignore_ascii_case("true")
            });
            let format = copy_format(&path, &options)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            let ExecutionResult::Query(result) =
                query::execute_query_with_policy_and_copy_security(
                    txn,
                    &*guard,
                    *query,
                    None,
                    read_security,
                )?
            else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "COPY TO".into(),
                    reason: "query source did not return rows".into(),
                });
            };
            bulk::execute_copy_query_to(
                &result,
                &path,
                format,
                bulk::CopyOptions { header },
                copy_security,
            )?
        }
        LogicalPlan::Copy {
            table,
            path,
            options,
            direction: crate::ast::CopyDirection::To,
            query: None,
        } => {
            let guard = catalog.read().expect("catalog lock poisoned");
            let header = options.iter().any(|option| {
                option.name.eq_ignore_ascii_case("header")
                    && option.value.eq_ignore_ascii_case("true")
            });
            let format = copy_format(&path, &options)?;
            bulk::execute_copy_to(
                txn,
                &*guard,
                &table,
                &path,
                format,
                bulk::CopyOptions { header },
                copy_security,
            )?
        }
        LogicalPlan::Copy {
            table,
            path,
            options,
            direction: crate::ast::CopyDirection::From,
            query: None,
            ..
        } => {
            ensure_write(mode, op_name)?;
            let guard = catalog.read().expect("catalog lock poisoned");
            let header = options.iter().any(|option| {
                option.name.eq_ignore_ascii_case("header")
                    && option.value.eq_ignore_ascii_case("true")
            });
            let format = copy_format(&path, &options)?;
            bulk::execute_copy(
                txn,
                &*guard,
                &table,
                &path,
                format,
                bulk::CopyOptions { header },
                copy_security,
            )?
        }
        query_plan => {
            if let Some(result) = crate::executor::execute_sequence(txn, &query_plan)? {
                return Ok(ExecutionResult::Query(result));
            }
            let guard = catalog.read().expect("catalog lock poisoned");
            let policy = txn.memory_policy().cloned();
            query::execute_query_with_policy_and_copy_security(
                txn,
                &*guard,
                query_plan,
                policy.as_ref(),
                read_security,
            )?
        }
    })
}

fn execute_create_table_as_blocking<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &mut (dyn Catalog + Send + Sync),
    table: TableMetadata,
    with_options: Vec<(String, String)>,
    if_not_exists: bool,
    source: LogicalPlan,
) -> ExecResult<ExecutionResult> {
    let table_name = table.name.clone();
    if catalog.table_exists(&table_name) {
        return if if_not_exists {
            Ok(ExecutionResult::Success)
        } else {
            Err(ExecutorError::TableAlreadyExists(table_name))
        };
    }
    ddl::create_table::validate_ctas_storage(&with_options)?;
    let columns = table
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    let ExecutionResult::Query(result) = query::execute_query(txn, &*catalog, source)? else {
        return Err(ExecutorError::InvalidOperation {
            operation: "CREATE TABLE AS".into(),
            reason: "SELECT source did not return query rows".into(),
        });
    };
    ddl::create_table::execute_create_table(txn, catalog, table, with_options, false)?;
    dml::execute_insert_rows_with_plan(
        txn,
        &*catalog,
        &table_name,
        columns,
        result.rows,
        None,
        None,
    )
}

fn stream_query_blocking<'ctx, S: KVStore + 'ctx>(
    txn: &mut WorkerSqlTransaction<'ctx, S>,
    catalog: &Arc<RwLock<dyn Catalog + Send + Sync>>,
    sql: &str,
    sender: tokio::sync::mpsc::Sender<ExecResult<Row>>,
    read_security: Option<&bulk::CopySecurityConfig>,
) {
    let statements = match parse_sql(sql) {
        Ok(stmts) => stmts,
        Err(err) => {
            let _ = sender.blocking_send(Err(err));
            return;
        }
    };
    if statements.len() != 1 {
        let _ = sender.blocking_send(Err(ExecutorError::InvalidOperation {
            operation: "async_query".into(),
            reason: "expected a single statement".into(),
        }));
        return;
    }

    let plan = {
        let guard = catalog.read().expect("catalog lock poisoned");
        let planner = match read_security {
            Some(config) => Planner::with_copy_security(&*guard, config.clone()),
            None => Planner::new(&*guard),
        }
        .with_memory_policy(txn.memory_policy());
        let result = planner.plan(&statements[0]);
        match result {
            Ok(plan) => plan,
            Err(err) => {
                let _ = sender.blocking_send(Err(err.into()));
                return;
            }
        }
    };

    if !is_query_plan(&plan) {
        let _ = sender.blocking_send(Err(ExecutorError::InvalidOperation {
            operation: "async_query".into(),
            reason: "query API requires SELECT".into(),
        }));
        return;
    }

    match crate::executor::execute_sequence(txn, &plan) {
        Ok(Some(result)) => {
            for (index, values) in result.rows.into_iter().enumerate() {
                if sender
                    .blocking_send(Ok(Row::new(index as u64 + 1, values)))
                    .is_err()
                {
                    break;
                }
            }
            return;
        }
        Err(err) => {
            let _ = sender.blocking_send(Err(err));
            return;
        }
        Ok(None) => {}
    }

    let guard = catalog.read().expect("catalog lock poisoned");
    let policy = txn.memory_policy().cloned();
    let mut iter = match query::execute_query_streaming_borrowed_with_policy_and_copy_security(
        txn,
        &*guard,
        plan,
        policy.as_ref(),
        read_security,
    ) {
        Ok(iter) => iter,
        Err(err) => {
            let _ = sender.blocking_send(Err(err));
            return;
        }
    };

    let mut row_id = 0u64;
    loop {
        match iter.next_row() {
            Ok(Some(values)) => {
                row_id = row_id.saturating_add(1);
                if sender.blocking_send(Ok(Row::new(row_id, values))).is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(err) => {
                let _ = sender.blocking_send(Err(err));
                break;
            }
        }
    }
}

fn parse_sql(sql: &str) -> ExecResult<Vec<Statement>> {
    Parser::parse_sql(&AlopexDialect, sql).map_err(|err| ExecutorError::InvalidOperation {
        operation: "parse_sql".into(),
        reason: err.to_string(),
    })
}

fn ensure_write(mode: TxnMode, operation: &str) -> ExecResult<()> {
    if mode != TxnMode::ReadWrite {
        return Err(ExecutorError::ReadOnlyTransaction {
            operation: operation.to_string(),
        });
    }
    Ok(())
}

fn is_query_plan(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Scan { .. }
            | LogicalPlan::Values { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Join { .. }
            | LogicalPlan::LateralJoin { .. }
            | LogicalPlan::TableFunction { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::RecursiveCte { .. }
            | LogicalPlan::RecursiveReference { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::DistinctOn { .. }
            | LogicalPlan::Limit { .. }
    )
}

struct ReceiverStream<T> {
    receiver: tokio::sync::mpsc::Receiver<T>,
}

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        self.receiver.poll_recv(cx)
    }
}

type BlockingSqlTransaction<T> = WorkerSqlTransaction<'static, BlockingKVStore<T>>;

struct WorkerSqlTransaction<'ctx, S: KVStore + 'ctx> {
    inner: S::Transaction<'ctx>,
    mode: TxnMode,
    hnsw_indices: HashMap<String, HnswTxnEntry>,
    memory_policy: Option<MemoryPolicy>,
    read_security: Option<bulk::CopySecurityConfig>,
}

impl<T> WorkerSqlTransaction<'static, BlockingKVStore<T>>
where
    T: for<'a> AsyncKVTransaction<'a> + 'static,
{
    fn new(
        txn: T,
        mode: TxnMode,
        handle: tokio::runtime::Handle,
        hnsw_indices: HashMap<String, HnswTxnEntry>,
        memory_policy: Option<MemoryPolicy>,
    ) -> Self {
        Self {
            inner: BlockingKVTransaction::new(txn, mode, handle),
            mode,
            hnsw_indices,
            memory_policy,
            read_security: None,
        }
    }

    fn into_parts(self) -> (T, HashMap<String, HnswTxnEntry>) {
        (self.inner.into_inner(), self.hnsw_indices)
    }
}

impl<'ctx, S: KVStore + 'ctx> WorkerSqlTransaction<'ctx, S> {
    fn from_inner(
        inner: S::Transaction<'ctx>,
        mode: TxnMode,
        hnsw_indices: HashMap<String, HnswTxnEntry>,
        memory_policy: Option<MemoryPolicy>,
    ) -> Self {
        Self {
            inner,
            mode,
            hnsw_indices,
            memory_policy,
            read_security: None,
        }
    }

    fn memory_policy(&self) -> Option<&MemoryPolicy> {
        self.memory_policy.as_ref()
    }

    fn commit_hnsw(&mut self) -> StorageResult<()> {
        for entry in self.hnsw_indices.values_mut() {
            if entry.dirty {
                entry
                    .index
                    .commit_staged(&mut self.inner, &mut entry.state)?;
            }
        }
        self.hnsw_indices.clear();
        Ok(())
    }

    fn rollback_hnsw(&mut self) -> StorageResult<()> {
        for entry in self.hnsw_indices.values_mut() {
            if entry.dirty {
                entry.index.rollback(&mut entry.state)?;
            }
        }
        self.hnsw_indices.clear();
        Ok(())
    }
}

impl<'ctx, S: KVStore + 'ctx> crate::storage::bridge::SqlTxn<'ctx, S>
    for WorkerSqlTransaction<'ctx, S>
{
    fn memory_policy(&self) -> Option<&MemoryPolicy> {
        self.memory_policy.as_ref()
    }

    fn read_security(&self) -> Option<&bulk::CopySecurityConfig> {
        self.read_security.as_ref()
    }

    fn mode(&self) -> TxnMode {
        self.mode
    }

    fn ensure_write_txn(&self) -> alopex_core::Result<()> {
        if self.mode != TxnMode::ReadWrite {
            return Err(alopex_core::Error::TxnConflict);
        }
        Ok(())
    }

    fn inner_mut(&mut self) -> &mut S::Transaction<'ctx> {
        &mut self.inner
    }

    fn hnsw_node_count(&mut self, name: &str) -> alopex_core::Result<u64> {
        match self.hnsw_indices.get(name) {
            Some(entry) => Ok(entry.index.stats().node_count),
            None => HnswIndex::load_node_count(name, &mut self.inner),
        }
    }

    fn hnsw_entry(&mut self, name: &str) -> alopex_core::Result<&HnswIndex> {
        if !self.hnsw_indices.contains_key(name) {
            let index = HnswIndex::load(name, &mut self.inner)?;
            self.hnsw_indices
                .insert(name.to_string(), HnswTxnEntry::loaded(index));
        }
        Ok(&self.hnsw_indices.get(name).expect("inserted above").index)
    }

    fn hnsw_entry_mut(&mut self, name: &str) -> alopex_core::Result<&mut HnswTxnEntry> {
        if !self.hnsw_indices.contains_key(name) {
            let index = HnswIndex::load(name, &mut self.inner)?;
            self.hnsw_indices
                .insert(name.to_string(), HnswTxnEntry::loaded(index));
        }
        Ok(self.hnsw_indices.get_mut(name).expect("inserted above"))
    }

    fn flush_hnsw(&mut self) -> StorageResult<()> {
        self.commit_hnsw()
    }

    fn abandon_hnsw(&mut self) -> StorageResult<()> {
        self.rollback_hnsw()
    }

    fn delete_prefix(&mut self, prefix: &[u8]) -> StorageResult<()> {
        const BATCH: usize = 512;
        loop {
            let mut keys = Vec::with_capacity(BATCH);
            {
                let iter = self.inner.scan_prefix(prefix)?;
                for (key, _) in iter.take(BATCH) {
                    keys.push(key);
                }
            }

            if keys.is_empty() {
                break;
            }

            for key in keys {
                self.inner.delete(key)?;
            }
        }

        Ok(())
    }
}

struct BlockingKVStore<T>(PhantomData<fn() -> T>);

struct BlockingTxnManager<T>(PhantomData<fn() -> T>);

impl<'a, T> TxnManager<'a, BlockingKVTransaction<T>> for BlockingTxnManager<T> {
    fn begin(&'a self, _mode: TxnMode) -> alopex_core::Result<BlockingKVTransaction<T>> {
        Err(alopex_core::Error::InvalidFormat(
            "blocking store has no begin".into(),
        ))
    }

    fn commit(&'a self, _txn: BlockingKVTransaction<T>) -> alopex_core::Result<()> {
        Err(alopex_core::Error::InvalidFormat(
            "blocking store has no commit".into(),
        ))
    }

    fn rollback(&'a self, _txn: BlockingKVTransaction<T>) -> alopex_core::Result<()> {
        Err(alopex_core::Error::InvalidFormat(
            "blocking store has no rollback".into(),
        ))
    }
}

impl<T> KVStore for BlockingKVStore<T>
where
    T: for<'a> AsyncKVTransaction<'a>,
{
    type Transaction<'a>
        = BlockingKVTransaction<T>
    where
        Self: 'a;

    type Manager<'a>
        = BlockingTxnManager<T>
    where
        Self: 'a;

    fn txn_manager(&self) -> Self::Manager<'_> {
        BlockingTxnManager(PhantomData)
    }

    fn begin(&self, _mode: TxnMode) -> alopex_core::Result<Self::Transaction<'_>> {
        Err(alopex_core::Error::InvalidFormat(
            "blocking store has no begin".into(),
        ))
    }
}

struct BlockingKVTransaction<T> {
    txn: T,
    handle: tokio::runtime::Handle,
    mode: TxnMode,
    id: TxnId,
    scan_prefix_buf: Vec<u8>,
    scan_range_start: Vec<u8>,
    scan_range_end: Vec<u8>,
}

impl<T> BlockingKVTransaction<T> {
    fn new(txn: T, mode: TxnMode, handle: tokio::runtime::Handle) -> Self {
        Self {
            txn,
            handle,
            mode,
            id: TxnId(0),
            scan_prefix_buf: Vec::new(),
            scan_range_start: Vec::new(),
            scan_range_end: Vec::new(),
        }
    }

    fn into_inner(self) -> T {
        self.txn
    }
}

impl<'a, T> KVTransaction<'a> for BlockingKVTransaction<T>
where
    T: AsyncKVTransaction<'a>,
{
    fn id(&self) -> TxnId {
        self.id
    }

    fn mode(&self) -> TxnMode {
        self.mode
    }

    fn get(&mut self, key: &Key) -> alopex_core::Result<Option<Value>> {
        self.handle.block_on(self.txn.async_get(key))
    }

    fn put(&mut self, key: Key, value: Value) -> alopex_core::Result<()> {
        self.handle.block_on(self.txn.async_put(&key, &value))
    }

    fn delete(&mut self, key: Key) -> alopex_core::Result<()> {
        self.handle.block_on(self.txn.async_delete(&key))
    }

    fn scan_prefix(
        &mut self,
        prefix: &[u8],
    ) -> alopex_core::Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.scan_prefix_buf.clear();
        self.scan_prefix_buf.extend_from_slice(prefix);
        let stream = self.txn.async_scan_prefix(&self.scan_prefix_buf);
        let iter = BlockingScanIter::new(stream, self.handle.clone());
        Ok(Box::new(iter))
    }

    fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> alopex_core::Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.scan_range_start.clear();
        self.scan_range_start.extend_from_slice(start);
        self.scan_range_end.clear();
        self.scan_range_end.extend_from_slice(end);
        let start = self.scan_range_start.as_slice();
        let end = self.scan_range_end.as_slice();
        let stream = self.txn.async_scan_prefix(&[]);
        let iter = BlockingScanIter::new(stream, self.handle.clone())
            .filter(move |(key, _)| key.as_slice() >= start && key.as_slice() < end);
        Ok(Box::new(iter))
    }

    fn scan_from(
        &mut self,
        start: &[u8],
    ) -> alopex_core::Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.scan_range_start.clear();
        self.scan_range_start.extend_from_slice(start);
        let start = self.scan_range_start.as_slice();
        let stream = self.txn.async_scan_prefix(&[]);
        let iter = BlockingScanIter::new(stream, self.handle.clone())
            .filter(move |(key, _)| key.as_slice() >= start);
        Ok(Box::new(iter))
    }

    fn search_keys_with_cancellation(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
    ) -> alopex_core::Result<KeySearchPage> {
        self.handle.block_on(
            self.txn
                .async_search_keys_with_cancellation(request.clone(), cancellation.clone()),
        )
    }

    fn commit_self(self) -> alopex_core::Result<()> {
        self.handle.block_on(self.txn.async_commit())
    }

    fn rollback_self(self) -> alopex_core::Result<()> {
        self.handle.block_on(self.txn.async_rollback())
    }
}

struct BlockingScanIter<S> {
    stream: S,
    handle: tokio::runtime::Handle,
    done: bool,
}

impl<S> BlockingScanIter<S> {
    fn new(stream: S, handle: tokio::runtime::Handle) -> Self {
        Self {
            stream,
            handle,
            done: false,
        }
    }
}

impl<S> Iterator for BlockingScanIter<S>
where
    S: Stream<Item = alopex_core::Result<(Key, Value)>> + Unpin,
{
    type Item = (Key, Value);

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let next_item = self.handle.block_on(self.stream.next());
        match next_item {
            Some(Ok(item)) => Some(item),
            Some(Err(err)) => {
                self.done = true;
                panic!("async scan failed: {err}");
            }
            None => {
                self.done = true;
                None
            }
        }
    }
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;
    use crate::catalog::MemoryCatalog;
    use crate::storage::erased::ErasedAsyncSqlTransaction;
    use alopex_core::kv::AsyncKVStore;
    use alopex_core::kv::async_adapter::AsyncKVStoreAdapter;
    use alopex_core::kv::memory::MemoryKV;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::{Event, Subscriber};
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    struct CountEvents(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for CountEvents {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            if event.metadata().target() == "alopex_sql_private_inner" {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[test]
    fn diagnostic_scope_restores_trace_after_panic_and_caps_events() {
        let events = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(CountEvents(events.clone()));
        tracing::subscriber::with_default(subscriber, || {
            log_diagnostic_stage("worker_parse", Some(Instant::now()));
            assert_eq!(events.load(Ordering::SeqCst), 0);
            let trace_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
            let _ = std::panic::catch_unwind(|| {
                let _guard = DiagnosticTraceGuard::enter(Some(trace_id));
                for _ in 0..70 {
                    log_diagnostic_stage("worker_parse", Some(Instant::now()));
                }
                panic!("test panic");
            });
            assert_eq!(events.load(Ordering::SeqCst), 64);
            log_diagnostic_stage("worker_parse", Some(Instant::now()));
            assert_eq!(events.load(Ordering::SeqCst), 64);
        });
    }

    #[tokio::test]
    async fn erased_transaction_emits_only_for_diagnostic_execution() {
        let events = Arc::new(AtomicUsize::new(0));
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(CountEvents(events.clone())),
        )
        .expect("diagnostic test owns the process subscriber");
        let store = AsyncKVStoreAdapter::from_arc(Arc::new(MemoryKV::new()), TxnMode::ReadWrite);
        let transaction = store.begin_async().await.unwrap();
        let catalog: Arc<RwLock<dyn Catalog + Send + Sync>> =
            Arc::new(RwLock::new(MemoryCatalog::new()));
        let mut txn: Box<dyn ErasedAsyncSqlTransaction> = Box::new(AsyncTxnBridge::with_catalog(
            transaction,
            TxnMode::ReadWrite,
            catalog,
        ));
        let trace_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let result = txn
            .execute_multi_with_trace("SELECT 1", Some(trace_id))
            .await
            .unwrap();
        assert_eq!(result.len(), 1);
        let traced_events = events.load(Ordering::SeqCst);
        assert!(traced_events > 0, "trace must reach the blocking worker");
        let ordinary_result = txn.execute_multi("SELECT 2").await.unwrap();
        assert_eq!(ordinary_result.len(), 1);
        assert_eq!(events.load(Ordering::SeqCst), traced_events);
        txn.rollback_boxed().await.unwrap();
    }
}

#[cfg(test)]
mod ctas_tests {
    use super::*;
    use crate::catalog::MemoryCatalog;
    use crate::storage::SqlValue;
    use alopex_core::kv::AsyncKVStore;
    use alopex_core::kv::async_adapter::AsyncKVStoreAdapter;
    use alopex_core::kv::memory::MemoryKV;

    #[tokio::test]
    async fn ctas_and_dml_plans_recheck_inherited_read_security() {
        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use parquet::arrow::ArrowWriter;
        let temp = tempfile::tempdir().unwrap();
        let allowed = temp.path().join("allowed");
        std::fs::create_dir(&allowed).unwrap();
        let outside = temp.path().join("outside.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![7]))])
            .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&outside).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let security = bulk::CopySecurityConfig {
            allowed_base_dirs: Some(vec![allowed.canonicalize().unwrap()]),
            allow_symlinks: false,
        };
        let store = AsyncKVStoreAdapter::from_arc(Arc::new(MemoryKV::new()), TxnMode::ReadWrite);
        let transaction = store.begin_async().await.unwrap();
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let mut txn = BlockingSqlTransaction::new(
                transaction,
                TxnMode::ReadWrite,
                handle.clone(),
                HashMap::new(),
                None,
            );
            let catalog: Arc<RwLock<dyn Catalog + Send + Sync>> =
                Arc::new(RwLock::new(MemoryCatalog::new()));
            execute_sql_blocking_multi(
                &mut txn,
                &catalog,
                "CREATE TABLE target (id INT, value INT); INSERT INTO target VALUES (7, 1)",
                TxnMode::ReadWrite,
                &security,
                Some(&security),
            )
            .unwrap();
            let path = outside.display();
            // Unrestricted planning isolates the execution-time policy check.
            for sql in [
                format!("CREATE TABLE copied AS SELECT * FROM read_parquet('{path}')"),
                format!("UPDATE target SET value = (SELECT id FROM read_parquet('{path}'))"),
                format!("DELETE FROM target WHERE id IN (SELECT id FROM read_parquet('{path}'))"),
            ] {
                let statement = parse_sql(&sql).unwrap().remove(0);
                let plan = Planner::new(&*catalog.read().unwrap())
                    .plan(&statement)
                    .unwrap();
                let error = match plan {
                    LogicalPlan::CreateTableAs {
                        table,
                        source,
                        with_options,
                        if_not_exists,
                    } => execute_create_table_as_blocking(
                        &mut txn,
                        &mut *catalog.write().unwrap(),
                        table,
                        with_options,
                        if_not_exists,
                        *source,
                    )
                    .unwrap_err(),
                    LogicalPlan::Update {
                        table,
                        assignments,
                        filter,
                        ..
                    } => dml::execute_update(
                        &mut txn,
                        &*catalog.read().unwrap(),
                        &table,
                        assignments,
                        filter,
                    )
                    .unwrap_err(),
                    LogicalPlan::Delete { table, filter, .. } => {
                        dml::execute_delete(&mut txn, &*catalog.read().unwrap(), &table, filter)
                            .unwrap_err()
                    }
                    _ => panic!("unexpected test plan"),
                };
                assert!(
                    matches!(error, ExecutorError::PathValidationFailed { .. }),
                    "{sql}: {error}"
                );
                assert!(!catalog.read().unwrap().table_exists("copied"));
            }
            let results = execute_sql_blocking_multi(
                &mut txn,
                &catalog,
                "SELECT id, value FROM target",
                TxnMode::ReadWrite,
                &security,
                Some(&security),
            )
            .unwrap();
            let ExecutionResult::Query(query) = &results[0] else {
                panic!("expected target rows");
            };
            assert_eq!(
                query.rows,
                vec![vec![SqlValue::Integer(7), SqlValue::Integer(1)]]
            );
            let (transaction, _) = txn.into_parts();
            handle.block_on(transaction.async_rollback()).unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn async_columnar_ctas_rejects_before_catalog_mutation_and_preserves_noop() {
        let store = AsyncKVStoreAdapter::from_arc(Arc::new(MemoryKV::new()), TxnMode::ReadWrite);
        let transaction = store.begin_async().await.unwrap();
        let handle = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let mut txn = BlockingSqlTransaction::new(
                transaction,
                TxnMode::ReadWrite,
                handle.clone(),
                HashMap::new(),
                None,
            );
            let mut catalog = MemoryCatalog::new();
            let statement = parse_sql("CREATE TABLE copied AS SELECT 1 AS id")
                .unwrap()
                .remove(0);
            let LogicalPlan::CreateTableAs { table, source, .. } =
                Planner::new(&catalog).plan(&statement).unwrap()
            else {
                panic!("expected CTAS plan");
            };
            let options = vec![("storage".into(), "columnar".into())];
            assert!(matches!(execute_create_table_as_blocking(
                &mut txn, &mut catalog, table.clone(), options.clone(), true, *source.clone(),
            ), Err(ExecutorError::UnsupportedOperation(message)) if message.contains("columnar")));
            assert!(!catalog.table_exists("copied"));
            execute_create_table_as_blocking(
                &mut txn,
                &mut catalog,
                table.clone(),
                vec![],
                false,
                *source.clone(),
            )
            .unwrap();
            assert_eq!(
                execute_create_table_as_blocking(
                    &mut txn,
                    &mut catalog,
                    table,
                    options,
                    true,
                    *source,
                )
                .unwrap(),
                ExecutionResult::Success
            );
            let statement = parse_sql("SELECT id FROM copied").unwrap().remove(0);
            let plan = Planner::new(&catalog).plan(&statement).unwrap();
            let ExecutionResult::Query(result) =
                query::execute_query(&mut txn, &catalog, plan).unwrap()
            else {
                panic!("expected preserved rows");
            };
            assert_eq!(result.rows, vec![vec![SqlValue::Integer(1)]]);
            let (transaction, _) = txn.into_parts();
            handle.block_on(transaction.async_rollback()).unwrap();
        })
        .await
        .unwrap();
    }
}
