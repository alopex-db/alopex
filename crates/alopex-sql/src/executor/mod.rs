//! SQL Executor module for Alopex SQL.
//!
//! This module provides the execution engine for SQL statements.
//!
//! # Overview
//!
//! The Executor takes a [`LogicalPlan`] from the Planner and executes it
//! against the storage layer. It supports DDL, DML, and Query operations.
//!
//! Query execution currently materializes intermediate results per stage;
//! future versions may add streaming pipelines as requirements grow.

//! # Components
//!
//! - [`Executor`]: Main executor struct
//! - [`ExecutorError`]: Error types for execution
//! - [`ExecutionResult`]: Execution result types
//!
//! # Example
//!
//! ```ignore
//! use std::sync::{Arc, RwLock};
//! use alopex_core::kv::memory::MemoryKV;
//! use alopex_sql::executor::Executor;
//! use alopex_sql::catalog::MemoryCatalog;
//! use alopex_sql::planner::LogicalPlan;
//!
//! // Create storage and catalog
//! let store = Arc::new(MemoryKV::new());
//! let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
//!
//! // Create executor
//! let mut executor = Executor::new(store, catalog);
//!
//! // Execute a plan
//! let result = executor.execute(plan)?;
//! ```

#[cfg(feature = "tokio")]
pub mod async_executor;
pub mod bulk;
mod columnar_constraints;
pub(crate) mod ddl;
pub(crate) mod dml;
mod error;
pub mod evaluator;
mod fts_bridge;
mod hnsw_bridge;
pub mod memory;
pub mod query;
mod result;
mod system;
#[cfg(feature = "tokio")]
pub(crate) use system::execute_sequence;

#[cfg(feature = "tokio")]
pub use async_executor::AsyncExecutor;
pub use ddl::sequence::SequenceInfo;
pub use error::{ConstraintViolation, EvaluationError, ExecutorError, Result};
pub use memory::{MemoryPolicy, SpillPolicy};
pub use query::{RowIterator, ScanIterator, build_streaming_pipeline};
pub use result::{
    ColumnInfo, CommitMetadata, ExecutionResult, ExecutionStep, ExecutionStepError,
    ExecutionStepErrorKind, ExecutionStepKind, ExecutionStepOutcome, ExecutionStepResult,
    QueryResult, QueryRowIterator, Row, SharedExecutionReport, SharedExecutionRequest,
};

// Standalone plans only. Both stores commit an empty write set without
// conflict validation. Keep unknown expressions on the writable path.
fn read_only_fts_plan(plan: &LogicalPlan) -> bool {
    use crate::planner::{Projection, TableFunctionKind, TypedExpr, TypedExprKind};

    fn pure(expr: &TypedExpr) -> bool {
        match &expr.kind {
            TypedExprKind::ColumnRef { .. } | TypedExprKind::Literal(_) => true,
            TypedExprKind::BinaryOp { left, right, .. } => pure(left) && pure(right),
            TypedExprKind::FunctionCall {
                name,
                args,
                filter: None,
                over: None,
                order_by,
                ..
            } => {
                ["to_tsvector", "to_tsquery", "plainto_tsquery"]
                    .iter()
                    .any(|f| name.eq_ignore_ascii_case(f))
                    && order_by.is_empty()
                    && args.iter().all(pure)
            }
            _ => false,
        }
    }

    fn pure_projection(projection: &Projection) -> bool {
        match projection {
            Projection::All(_) => true,
            Projection::Columns(columns) => columns.iter().all(|column| pure(&column.expr)),
        }
    }

    match plan {
        LogicalPlan::TableFunction {
            function: TableFunctionKind::FtsSearch,
            args,
            ..
        } => args.iter().all(pure),
        LogicalPlan::LateralJoin {
            left,
            right,
            condition,
            join_type,
            ..
        } => {
            matches!(
                join_type,
                crate::planner::JoinType::Inner | crate::planner::JoinType::Left
            ) && matches!(left.as_ref(),LogicalPlan::Scan {projection,..} if pure_projection(projection))
                && matches!(right.as_ref(),LogicalPlan::TableFunction { function:TableFunctionKind::FtsSearch,args,.. } if args.iter().all(|a|matches!(a.kind,TypedExprKind::Literal(_))))
                && condition.as_ref().is_none_or(pure)
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            join_type: crate::planner::JoinType::Left | crate::planner::JoinType::Inner,
            ..
        } => {
            condition.as_ref().is_none_or(pure)
                && match (left.as_ref(), right.as_ref()) {
                    (
                        fts @ LogicalPlan::TableFunction { .. },
                        LogicalPlan::Scan { projection, .. },
                    )
                    | (
                        LogicalPlan::Scan { projection, .. },
                        fts @ LogicalPlan::TableFunction { .. },
                    ) => pure_projection(projection) && read_only_fts_plan(fts),
                    _ => false,
                }
        }
        LogicalPlan::Filter { input, predicate } => {
            pure(predicate)
                && (read_only_fts_plan(input)
                    || matches!((&**input, &predicate.kind), (LogicalPlan::Scan { projection, .. },
                TypedExprKind::BinaryOp { op: crate::ast::expr::BinaryOp::TsMatch, .. }) if pure_projection(projection)))
        }
        LogicalPlan::Project { input, projection } => {
            pure_projection(projection) && read_only_fts_plan(input)
        }
        LogicalPlan::Sort { input, order_by } => {
            order_by.iter().all(|key| pure(&key.expr)) && read_only_fts_plan(input)
        }
        LogicalPlan::Limit {
            input,
            ties,
            knn_options,
            ..
        } => ties.is_none() && knn_options.is_empty() && read_only_fts_plan(input),
        _ => false,
    }
}

fn contains_limit(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Limit { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. } => contains_limit(input),
        LogicalPlan::Join { left, right, .. } | LogicalPlan::LateralJoin { left, right, .. } => {
            contains_limit(left) || contains_limit(right)
        }
        _ => false,
    }
}

/// Returns whether a plan requires direct access to the backing KV store.
pub fn is_store_direct_plan(plan: &LogicalPlan) -> bool {
    system::is_store_direct_plan(plan)
}

use std::sync::{Arc, RwLock};

use alopex_core::kv::KVStore;
use alopex_core::types::TxnMode;

use crate::catalog::Catalog;
use crate::catalog::persistent::{IndexFqn, TableFqn};
use crate::catalog::{CatalogError, CatalogOverlay, PersistentCatalog, TxnCatalogView};
use crate::planner::LogicalPlan;
use crate::storage::{
    BorrowedSqlTransaction, KeyEncoder, SqlTransaction, SqlTxn as _, SqlValue, StorageError,
    TxnBridge,
};
use crate::{ExplainFormat, ResolvedType};
use std::time::Instant;

#[derive(Clone, Copy)]
pub(crate) struct ExplainAnalysis<'a> {
    pub(crate) knn_stats: Option<&'a query::KnnExecutionStats>,
    pub(crate) btree_stats: Option<&'a [query::BtreeAccessStats]>,
    pub(crate) elapsed_ns: u64,
    pub(crate) rows: u64,
}

pub(crate) fn explain_result(
    plan: &LogicalPlan,
    hnsw_path: Option<String>,
    btree_indexes: &[Option<query::BtreeChoice>],
    format: ExplainFormat,
    analysis: Option<ExplainAnalysis<'_>>,
) -> ExecutionResult {
    let elapsed_ns = analysis.map(|analysis| analysis.elapsed_ns);
    let rows = analysis.map(|analysis| analysis.rows);
    let knn_stats = analysis.and_then(|analysis| analysis.knn_stats);
    let btree_stats = analysis.and_then(|analysis| analysis.btree_stats);
    let (column, value) = match format {
        ExplainFormat::Text => {
            let mut text = plan.explain_text(elapsed_ns, rows);
            if let Some(path) = hnsw_path.as_deref() {
                text = if path.starts_with("HnswSearch") {
                    explain_hnsw_text(plan, path, knn_stats, elapsed_ns, rows)
                } else {
                    format!("{path}\n{text}")
                };
            }
            if hnsw_path
                .as_deref()
                .is_none_or(|path| !path.starts_with("HnswSearch"))
                && let Some(stats) = knn_stats
            {
                text.push('\n');
                text.push_str(&explain_knn_stats_text(stats));
            }
            let mut indexes = btree_indexes.iter();
            text = text
                .split_inclusive('\n')
                .map(|line| {
                    if line.trim_start().starts_with("Scan table=")
                        && let Some(Some(index_name)) = indexes.next()
                    {
                        return index_name.annotate_text(line, btree_stats);
                    }
                    line.to_owned()
                })
                .collect();
            ("QUERY PLAN", text)
        }
        ExplainFormat::Json => {
            let mut document: serde_json::Value =
                serde_json::from_str(&plan.explain_json(analysis.is_some(), elapsed_ns, rows))
                    .expect("logical plan must render valid JSON");
            if let Some(selected_path) = hnsw_path {
                document["physical_plan"]["selected_path"] =
                    serde_json::Value::String(selected_path);
            }
            fn annotate_scans<'a>(
                node: &mut serde_json::Value,
                indexes: &mut impl Iterator<Item = &'a Option<query::BtreeChoice>>,
                stats: Option<&[query::BtreeAccessStats]>,
            ) {
                if node["node"] == "Scan"
                    && let Some(Some(index_name)) = indexes.next()
                {
                    index_name.annotate_json(node, stats);
                }
                if let Some(children) = node["children"].as_array_mut() {
                    for child in children {
                        annotate_scans(child, indexes, stats);
                    }
                }
            }
            annotate_scans(
                &mut document["physical_plan"]["root"],
                &mut btree_indexes.iter(),
                btree_stats,
            );
            if let [Some(index_name)] = btree_indexes {
                document["physical_plan"]["access_path"] = serde_json::json!({
                    "node": "IndexScan",
                });
                index_name
                    .annotate_json(&mut document["physical_plan"]["access_path"], btree_stats);
            }
            ("query_plan", document.to_string())
        }
    };
    ExecutionResult::Query(QueryResult::new(
        vec![ColumnInfo::new(column, ResolvedType::Text)],
        vec![vec![SqlValue::Text(value)]],
    ))
}

fn explain_hnsw_text(
    plan: &LogicalPlan,
    path: &str,
    stats: Option<&query::KnnExecutionStats>,
    elapsed_ns: Option<u64>,
    rows: Option<u64>,
) -> String {
    let logical_text = plan.explain_text(elapsed_ns, rows);
    let mut physical_text = String::new();
    let mut omitted_sort = false;

    for line in logical_text.lines() {
        if line.starts_with("  Sort table=") {
            omitted_sort = true;
            continue;
        }
        if omitted_sort && let Some(line) = line.strip_prefix("  ") {
            let trimmed = line.trim_start();
            if trimmed.starts_with("Scan table=") {
                let indent = &line[..line.len() - trimmed.len()];
                physical_text.push_str(indent);
                physical_text.push_str(path);
                physical_text.push('\n');
                if let Some(stats) = stats {
                    physical_text.push_str(indent);
                    physical_text.push_str("  ");
                    physical_text.push_str(&explain_knn_stats_text(stats));
                    physical_text.push('\n');
                }
                continue;
            }
            physical_text.push_str(line);
            physical_text.push('\n');
            continue;
        }
        physical_text.push_str(line);
        physical_text.push('\n');
    }
    physical_text
}

fn explain_knn_stats_text(stats: &query::KnnExecutionStats) -> String {
    let (nodes_visited, distance_computations, search_time_us) = stats
        .hnsw_stats
        .as_ref()
        .map(|stats| {
            (
                stats.nodes_visited,
                stats.distance_computations,
                stats.search_time_us,
            )
        })
        .unwrap_or_default();
    let ef_search = stats
        .ef_search
        .map(|ef_search| ef_search.to_string())
        .unwrap_or_else(|| "none".to_string());
    let fallback = if stats.fallback {
        "ExactKnnScan"
    } else {
        "none"
    };
    format!(
        "nodes_visited={nodes_visited} distance_computations={distance_computations} search_time_us={search_time_us} ef_search={ef_search} fallback={fallback}"
    )
}

pub(crate) fn result_rows(result: &ExecutionResult) -> u64 {
    match result {
        ExecutionResult::Success => 0,
        ExecutionResult::RowsAffected(rows) => *rows,
        ExecutionResult::Query(result) => result.rows.len() as u64,
    }
}

/// Result of one [`Executor::migrate_row_keys`] batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKeyMigrationProgress {
    /// Table the batch worked on.
    pub table: String,
    /// Rows moved to their primary-key row key in this batch.
    pub rows_moved: u64,
    /// Whether the table now stores every row under its primary key.
    pub finished: bool,
}

/// SQL statement executor.
///
/// The Executor takes a [`LogicalPlan`] and executes it against the storage layer.
/// It manages transactions and coordinates between DDL, DML, and Query operations.
///
/// # Type Parameters
///
/// - `S`: The underlying KV store type (must implement [`KVStore`])
/// - `C`: The catalog type (must implement [`Catalog`])
pub struct Executor<S: KVStore, C: Catalog> {
    /// Transaction bridge for storage operations.
    bridge: TxnBridge<S>,

    /// Catalog for metadata operations.
    catalog: Arc<RwLock<C>>,

    /// Default query operator memory policy.
    memory_policy: Option<MemoryPolicy>,
}

/// Executes plans inside an HNSW batch owned by [`Executor`].
///
/// Values of this type are only supplied to [`Executor::execute_hnsw_batch_in_txn`], which
/// always flushes successful HNSW changes and abandons failed ones.
pub struct HnswBatchExecutor<'a, S: KVStore> {
    executor: &'a mut Executor<S, PersistentCatalog<S>>,
}

impl<S: KVStore> HnswBatchExecutor<'_, S> {
    /// Execute one plan without ending the enclosing batch's HNSW changes.
    pub fn execute<'a, 'b, 'c>(
        &mut self,
        plan: LogicalPlan,
        txn: &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
    ) -> Result<ExecutionResult> {
        self.executor.execute_in_txn_without_hnsw_flush(plan, txn)
    }
}

impl<S: KVStore, C: Catalog> Executor<S, C> {
    fn run_in_write_txn<R, F>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&mut SqlTransaction<'_, S>) -> Result<R>,
    {
        self.run_in_txn(self.bridge.begin_write()?, f)
    }

    fn run_in_txn<'txn, R>(
        &self,
        mut txn: SqlTransaction<'txn, S>,
        f: impl FnOnce(&mut SqlTransaction<'txn, S>) -> Result<R>,
    ) -> Result<R> {
        match f(&mut txn) {
            Ok(result) => {
                txn.commit().map_err(ExecutorError::from)?;
                Ok(result)
            }
            Err(err) => {
                txn.rollback().map_err(ExecutorError::from)?;
                Err(err)
            }
        }
    }

    /// Create a new Executor with the given store and catalog.
    ///
    /// # Arguments
    ///
    /// - `store`: The underlying KV store
    /// - `catalog`: The catalog for metadata operations
    pub fn new(store: Arc<S>, catalog: Arc<RwLock<C>>) -> Self {
        Self {
            bridge: TxnBridge::new(store),
            catalog,
            memory_policy: None,
        }
    }

    /// Configure the default query operator memory policy for this executor.
    pub fn with_memory_policy(mut self, policy: MemoryPolicy) -> Self {
        self.memory_policy = Some(policy);
        self
    }

    /// Set or clear the query operator memory policy for this executor.
    pub fn set_memory_policy(&mut self, policy: Option<MemoryPolicy>) {
        self.memory_policy = policy;
    }

    /// Stream CSV from an application-owned reader into `table` atomically.
    pub fn copy_from_csv_reader(
        &self,
        table: &str,
        reader: impl std::io::Read + 'static,
        header: bool,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            bulk::execute_copy_from_csv_reader(
                txn,
                &*catalog,
                table,
                reader,
                bulk::CopyOptions { header },
            )
        })
    }

    /// Stream `table` as CSV to an application-owned writer.
    pub fn copy_to_csv_writer(
        &self,
        table: &str,
        writer: &mut impl std::io::Write,
        header: bool,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            bulk::execute_copy_to_csv_writer(
                txn,
                &*catalog,
                table,
                writer,
                bulk::CopyOptions { header },
            )
        })
    }

    /// List persisted sequences in deterministic name order.
    pub fn list_sequences(&self) -> Result<Vec<SequenceInfo>> {
        let mut transaction = self.bridge.begin_read().map_err(ExecutorError::from)?;
        ddl::sequence::list(&mut transaction)
    }

    /// Move one batch of an existing table's rows to primary-key row keys.
    ///
    /// Tables created before that layout (row storage, one INTEGER/BIGINT
    /// primary key) keep sequence RowIDs. Each call moves up to `max_rows`
    /// rows of one such table in its own write transaction, keeping every
    /// index in step; the table switches to the primary-key layout once none
    /// is left. Reads stay correct throughout. Returns `None` when no table
    /// is left to move.
    ///
    /// The first batch of a table raises the catalog format version, so an
    /// older build refuses the database rather than misreading moved rows.
    pub fn migrate_row_keys(&self, max_rows: usize) -> Result<Option<RowKeyMigrationProgress>> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        let mut names = Vec::new();
        catalog.visit_table_names(&mut |name| names.push(name.to_string()));
        names.sort();
        let pending = names
            .iter()
            .filter_map(|name| catalog.get_table(name))
            .find(|table| table.row_key_migration_pending())
            .or_else(|| {
                names
                    .iter()
                    .filter_map(|name| catalog.get_table(name))
                    .find(|table| table.needs_row_key_migration())
            })
            .cloned();
        let Some(table) = pending else {
            return Ok(None);
        };
        let step = self.run_in_write_txn(|txn| {
            let table = if table.needs_row_key_migration() {
                dml::row_key_migration::begin(txn, &table)?
            } else {
                table.clone()
            };
            let step = dml::row_key_migration::step(txn, &*catalog, &table, max_rows)?;
            ddl::persistence::persist_table(txn.inner_mut(), &step.table)?;
            Ok(step)
        })?;
        let progress = RowKeyMigrationProgress {
            table: step.table.name.clone(),
            rows_moved: step.rows_moved,
            finished: step.finished,
        };
        let indexes: Vec<crate::catalog::IndexMetadata> = catalog
            .get_indexes_for_table(&step.table.name)
            .into_iter()
            .cloned()
            .collect();
        catalog.drop_table(&step.table.name)?;
        catalog.create_table(step.table)?;
        for index in indexes {
            catalog.create_index(index)?;
        }
        Ok(Some(progress))
    }

    /// Execute a logical plan and return the result.
    ///
    /// # Arguments
    ///
    /// - `plan`: The logical plan to execute
    ///
    /// # Returns
    ///
    /// Returns an [`ExecutionResult`] on success, or an [`ExecutorError`] on failure.
    ///
    /// # DDL Operations
    ///
    /// - `CreateTable`: Creates a new table with optional PK index
    /// - `DropTable`: Drops a table and its associated indexes
    /// - `CreateIndex`: Creates a new index
    /// - `DropIndex`: Drops an index
    ///
    /// # DML Operations
    ///
    /// - `Insert`: Inserts rows into a table
    /// - `Update`: Updates rows in a table
    /// - `Delete`: Deletes rows from a table
    ///
    /// # Query Operations
    ///
    /// - `Scan`, `Filter`, `Sort`, `Limit`: SELECT query execution
    pub fn execute(&mut self, plan: LogicalPlan) -> Result<ExecutionResult> {
        let _statement_timestamp = evaluator::begin_statement();
        let plan = match plan {
            LogicalPlan::Explain {
                analyze,
                format,
                input,
            } => {
                let btree_index = {
                    let catalog = self.catalog.read().expect("catalog lock poisoned");
                    query::selected_btree_indexes(&input, &*catalog, None)
                };
                let hnsw_path = self.run_in_write_txn(|txn| {
                    let catalog = self.catalog.read().expect("catalog lock poisoned");
                    query::explain_knn_path(txn, &*catalog, &input)
                })?;
                if !analyze {
                    return Ok(explain_result(
                        &input,
                        hnsw_path,
                        &btree_index,
                        format,
                        None,
                    ));
                }
                let started = Instant::now();
                let btree_trace = query::BtreeTrace::start();
                let (result, knn_stats) = if hnsw_path.is_some() {
                    let _statement_timestamp = evaluator::begin_statement();
                    let execution = self.run_in_write_txn(|txn| {
                        let catalog = self.catalog.read().expect("catalog lock poisoned");
                        query::execute_query_with_knn_stats(txn, &*catalog, &input)
                    })?;
                    match execution {
                        Some((result, stats)) => (result, Some(stats)),
                        None => (self.execute((*input).clone())?, None),
                    }
                } else {
                    (self.execute((*input).clone())?, None)
                };
                let btree_stats = btree_trace.finish();
                let elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                return Ok(explain_result(
                    &input,
                    hnsw_path,
                    &btree_index,
                    format,
                    Some(ExplainAnalysis {
                        knn_stats: knn_stats.as_ref(),
                        btree_stats: Some(&btree_stats),
                        elapsed_ns,
                        rows: result_rows(&result),
                    }),
                ));
            }
            plan => plan,
        };
        match plan {
            LogicalPlan::Explain { .. } => unreachable!("EXPLAIN handled before dispatch"),
            LogicalPlan::Pragma { name, value } => {
                system::execute_pragma(&self.bridge, &name, value.as_ref())
            }
            // DDL Operations
            LogicalPlan::CreateTable {
                table,
                if_not_exists,
                with_options,
            } => self.execute_create_table(table, with_options, if_not_exists),
            LogicalPlan::CreateTableAs {
                table,
                if_not_exists,
                with_options,
                source,
            } => self.execute_create_table_as(table, with_options, if_not_exists, *source),
            LogicalPlan::DropTable { name, if_exists } => self.execute_drop_table(&name, if_exists),
            LogicalPlan::CreateView {
                table,
                if_not_exists,
            } => self.execute_create_table(table, Vec::new(), if_not_exists),
            LogicalPlan::DropView { name, if_exists } => self.execute_drop_view(&name, if_exists),
            LogicalPlan::AlterTable {
                name,
                if_exists,
                action,
            } => self.execute_alter_table(&name, if_exists, action),
            LogicalPlan::Truncate { name } => self.execute_truncate(&name),
            LogicalPlan::CreateIndex {
                index,
                if_not_exists,
            } => self.execute_create_index(index, if_not_exists),
            LogicalPlan::DropIndex { name, if_exists } => self.execute_drop_index(&name, if_exists),
            LogicalPlan::Copy {
                query: Some(_),
                direction: crate::ast::CopyDirection::From,
                ..
            } => Err(ExecutorError::InvalidOperation {
                operation: "COPY FROM".into(),
                reason: "COPY FROM requires a table source and file input".into(),
            }),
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
                let ExecutionResult::Query(result) = self.execute_query(*query)? else {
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
                    &bulk::CopySecurityConfig::default(),
                )
            }
            LogicalPlan::Copy {
                table,
                path,
                options,
                direction: crate::ast::CopyDirection::To,
                query: None,
            } => {
                let catalog = self.catalog.read().expect("catalog lock poisoned");
                let header = options.iter().any(|option| {
                    option.name.eq_ignore_ascii_case("header")
                        && option.value.eq_ignore_ascii_case("true")
                });
                let format = copy_format(&path, &options)?;
                self.run_in_write_txn(|txn| {
                    bulk::execute_copy_to(
                        txn,
                        &*catalog,
                        &table,
                        &path,
                        format,
                        bulk::CopyOptions { header },
                        &bulk::CopySecurityConfig::default(),
                    )
                })
            }
            LogicalPlan::Copy {
                table,
                path,
                options,
                direction: crate::ast::CopyDirection::From,
                query: None,
                ..
            } => {
                let catalog = self.catalog.read().expect("catalog lock poisoned");
                self.run_in_write_txn(|txn| {
                    let format = copy_format(&path, &options)?;
                    let header = options.iter().any(|option| {
                        option.name.eq_ignore_ascii_case("header")
                            && option.value.eq_ignore_ascii_case("true")
                    });
                    bulk::execute_copy(
                        txn,
                        &*catalog,
                        &table,
                        &path,
                        format,
                        bulk::CopyOptions { header },
                        &bulk::CopySecurityConfig::default(),
                    )
                })
            }

            LogicalPlan::CreateSequence(statement) => {
                self.run_in_write_txn(|txn| ddl::sequence::create(txn, statement))
            }
            LogicalPlan::AlterSequence(statement) => {
                self.run_in_write_txn(|txn| ddl::sequence::alter(txn, statement))
            }
            LogicalPlan::DropSequence(statement) => {
                self.run_in_write_txn(|txn| ddl::sequence::drop(txn, statement))
            }

            // DML Operations
            LogicalPlan::Insert {
                table,
                columns,
                values,
                conflict,
                returning,
            } => self.execute_insert(&table, columns, values, conflict, returning),
            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                conflict,
                returning,
            } => self.execute_insert_select(&table, columns, *source, conflict, returning),
            LogicalPlan::Update {
                table,
                assignments,
                filter,
                join_source,
                returning,
            } => self.execute_update(&table, assignments, filter, join_source, returning),
            LogicalPlan::Delete {
                table,
                filter,
                join_source,
                returning,
            } => self.execute_delete(&table, filter, join_source, returning),
            LogicalPlan::Merge {
                target,
                source,
                on,
                clauses,
            } => self.execute_merge(&target, &source, on, clauses),

            // Query Operations
            LogicalPlan::Scan { .. }
            | LogicalPlan::Values { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Join { .. }
            | LogicalPlan::LateralJoin { .. }
            | LogicalPlan::TableFunction { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::RecursiveCte { .. }
            | LogicalPlan::RecursiveReference { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::DistinctOn { .. }
            | LogicalPlan::Limit { .. } => self.execute_query(plan),
        }
    }

    // ========================================================================
    // DDL Operations (to be implemented in Phase 2)
    // ========================================================================

    fn execute_create_table(
        &mut self,
        table: crate::catalog::TableMetadata,
        with_options: Vec<(String, String)>,
        if_not_exists: bool,
    ) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            ddl::create_table::execute_create_table(
                txn,
                &mut *catalog,
                table,
                with_options,
                if_not_exists,
            )
        })
    }

    fn execute_create_table_as(
        &mut self,
        table: crate::catalog::TableMetadata,
        with_options: Vec<(String, String)>,
        if_not_exists: bool,
        source: LogicalPlan,
    ) -> Result<ExecutionResult> {
        let table_name = table.name.clone();
        let columns = table
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let memory_policy = self.memory_policy.clone();
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            if catalog.table_exists(&table_name) {
                return if if_not_exists {
                    Ok(ExecutionResult::Success)
                } else {
                    Err(ExecutorError::TableAlreadyExists(table_name))
                };
            }
            ddl::create_table::validate_ctas_storage(&with_options)?;
            let ExecutionResult::Query(result) =
                query::execute_query_with_policy(txn, &*catalog, source, memory_policy.as_ref())?
            else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "CREATE TABLE AS".into(),
                    reason: "SELECT source did not return query rows".into(),
                });
            };
            ddl::create_table::execute_create_table(
                txn,
                &mut *catalog,
                table,
                with_options,
                false,
            )?;
            dml::execute_insert_rows_with_plan(
                txn,
                &*catalog,
                &table_name,
                columns,
                result.rows,
                None,
                None,
            )
        })
    }

    fn execute_drop_table(&mut self, name: &str, if_exists: bool) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            ddl::drop_table::execute_drop_table(txn, &mut *catalog, name, if_exists)
        })
    }

    fn execute_drop_view(&mut self, name: &str, if_exists: bool) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            let Some(view) =
                ddl::schema_evolution::prepare_drop_view(txn, &*catalog, name, if_exists)?
            else {
                return Ok(ExecutionResult::Success);
            };
            catalog.drop_table(&view.name)?;
            Ok(ExecutionResult::Success)
        })
    }

    fn execute_alter_table(
        &mut self,
        name: &str,
        if_exists: bool,
        action: crate::ast::AlterTableAction,
    ) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        if !catalog.table_exists(name) && if_exists {
            return Ok(ExecutionResult::Success);
        }
        self.run_in_write_txn(|txn| {
            let outcome = ddl::schema_evolution::prepare_alter(txn, &*catalog, name, action)?;
            catalog.drop_table(&outcome.old_table.name)?;
            catalog.create_table(outcome.new_table)?;
            for (_, index) in outcome.updated_indexes {
                catalog.create_index(index)?;
            }
            Ok(ExecutionResult::Success)
        })
    }

    fn execute_truncate(&mut self, name: &str) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| ddl::schema_evolution::execute_truncate(txn, &*catalog, name))
    }

    fn execute_create_index(
        &mut self,
        index: crate::catalog::IndexMetadata,
        if_not_exists: bool,
    ) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            ddl::create_index::execute_create_index(txn, &mut *catalog, index, if_not_exists)
        })
    }

    fn execute_drop_index(&mut self, name: &str, if_exists: bool) -> Result<ExecutionResult> {
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            ddl::drop_index::execute_drop_index(txn, &mut *catalog, name, if_exists)
        })
    }

    // ========================================================================
    // DML Operations (implemented in Phase 4)
    // ========================================================================

    fn execute_insert(
        &mut self,
        table: &str,
        columns: Vec<String>,
        values: Vec<Vec<crate::planner::TypedExpr>>,
        conflict: Option<crate::planner::OnConflictPlan>,
        returning: Option<crate::planner::typed_expr::Projection>,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            dml::execute_insert_with_plan(
                txn, &*catalog, table, columns, values, conflict, returning,
            )
        })
    }

    fn execute_insert_select(
        &mut self,
        table: &str,
        columns: Vec<String>,
        source: LogicalPlan,
        conflict: Option<crate::planner::OnConflictPlan>,
        returning: Option<crate::planner::typed_expr::Projection>,
    ) -> Result<ExecutionResult> {
        let memory_policy = self.memory_policy.clone();
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            let ExecutionResult::Query(result) =
                query::execute_query_with_policy(txn, &*catalog, source, memory_policy.as_ref())?
            else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "INSERT ... SELECT".into(),
                    reason: "SELECT source did not return query rows".into(),
                });
            };
            dml::execute_insert_rows_with_plan(
                txn,
                &*catalog,
                table,
                columns,
                result.rows,
                conflict,
                returning,
            )
        })
    }

    fn execute_update(
        &mut self,
        table: &str,
        assignments: Vec<crate::planner::TypedAssignment>,
        filter: Option<crate::planner::TypedExpr>,
        join_source: Option<crate::planner::JoinedDmlSource>,
        returning: Option<crate::planner::typed_expr::Projection>,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            dml::execute_update_with_returning(
                txn,
                &*catalog,
                table,
                assignments,
                filter,
                join_source,
                returning,
            )
        })
    }

    fn execute_delete(
        &mut self,
        table: &str,
        filter: Option<crate::planner::TypedExpr>,
        join_source: Option<crate::planner::JoinedDmlSource>,
        returning: Option<crate::planner::typed_expr::Projection>,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| {
            dml::execute_delete_with_returning(
                txn,
                &*catalog,
                table,
                filter,
                join_source,
                returning,
            )
        })
    }

    fn execute_merge(
        &mut self,
        target: &str,
        source: &str,
        on: crate::planner::TypedExpr,
        clauses: Vec<crate::planner::MergeClausePlan>,
    ) -> Result<ExecutionResult> {
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        self.run_in_write_txn(|txn| dml::execute_merge(txn, &*catalog, target, source, on, clauses))
    }

    // ========================================================================
    // Query Operations (to be implemented in Phase 5)
    // ========================================================================

    fn execute_query(&mut self, plan: LogicalPlan) -> Result<ExecutionResult> {
        if let Some(result) = system::try_execute(&self.bridge, &plan)? {
            return Ok(result);
        }
        let memory_policy = self.memory_policy.clone();
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        let txn = if read_only_fts_plan(&plan)
            && (memory_policy
                .as_ref()
                .and_then(MemoryPolicy::limit_bytes)
                .is_some()
                || contains_limit(&plan))
        {
            self.bridge.begin_read()?
        } else {
            self.bridge.begin_write()?
        };
        self.run_in_txn(txn, |txn| {
            query::execute_query_with_policy(txn, &*catalog, plan, memory_policy.as_ref())
        })
    }
}

impl<S: KVStore> Executor<S, PersistentCatalog<S>> {
    pub fn execute_in_txn<'a, 'b, 'c>(
        &mut self,
        plan: LogicalPlan,
        txn: &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
    ) -> Result<ExecutionResult> {
        let flush_hnsw = txn.mode() != TxnMode::ReadOnly;
        self.execute_in_txn_with_hnsw_flush(plan, txn, flush_hnsw)
    }

    /// Execute a bounded batch and finalize its HNSW changes before returning.
    ///
    /// The callback may execute several plans against the same transaction, but it cannot leave
    /// staged HNSW changes for its caller to finalize.
    pub fn execute_hnsw_batch_in_txn<'a, 'b, 'c, E, F, M>(
        &mut self,
        txn: &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
        execute: F,
        map_flush_error: M,
    ) -> std::result::Result<Vec<ExecutionResult>, E>
    where
        F: FnOnce(
            &mut HnswBatchExecutor<'_, S>,
            &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
        ) -> std::result::Result<Vec<ExecutionResult>, E>,
        M: FnOnce(StorageError) -> E,
    {
        let result = {
            let mut batch = HnswBatchExecutor { executor: self };
            execute(&mut batch, txn)
        };
        let (mut sql_txn, _) = txn.split_parts();
        match result {
            Ok(results) => sql_txn
                .flush_hnsw()
                .map_err(map_flush_error)
                .map(|_| results),
            Err(error) => {
                let _ = sql_txn.abandon_hnsw();
                Err(error)
            }
        }
    }

    fn execute_in_txn_without_hnsw_flush<'a, 'b, 'c>(
        &mut self,
        plan: LogicalPlan,
        txn: &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
    ) -> Result<ExecutionResult> {
        self.execute_in_txn_with_hnsw_flush(plan, txn, false)
    }

    fn execute_in_txn_with_hnsw_flush<'a, 'b, 'c>(
        &mut self,
        plan: LogicalPlan,
        txn: &mut BorrowedSqlTransaction<'a, 'b, 'c, S>,
        flush_hnsw: bool,
    ) -> Result<ExecutionResult> {
        let plan = match plan {
            LogicalPlan::Explain {
                analyze,
                format,
                input,
            } => {
                let (btree_index, hnsw_path) = {
                    let (mut sql_txn, overlay) = txn.split_parts();
                    let catalog = self.catalog.read().expect("catalog lock poisoned");
                    let view = TxnCatalogView::new(&*catalog, &*overlay);
                    (
                        query::selected_btree_indexes(&input, &view, None),
                        query::explain_knn_path(&mut sql_txn, &view, &input)?,
                    )
                };
                if !analyze {
                    return Ok(explain_result(
                        &input,
                        hnsw_path,
                        &btree_index,
                        format,
                        None,
                    ));
                }
                let started = Instant::now();
                let btree_trace = query::BtreeTrace::start();
                let (result, knn_stats) = if hnsw_path.is_some() {
                    let _statement_timestamp = evaluator::begin_statement();
                    let execution = {
                        let (mut sql_txn, overlay) = txn.split_parts();
                        let catalog = self.catalog.read().expect("catalog lock poisoned");
                        let view = TxnCatalogView::new(&*catalog, &*overlay);
                        query::execute_query_with_knn_stats(&mut sql_txn, &view, &input)?
                    };
                    match execution {
                        Some((result, stats)) => (result, Some(stats)),
                        None => (self.execute_in_txn((*input).clone(), txn)?, None),
                    }
                } else {
                    (self.execute_in_txn((*input).clone(), txn)?, None)
                };
                let btree_stats = btree_trace.finish();
                let elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                return Ok(explain_result(
                    &input,
                    hnsw_path,
                    &btree_index,
                    format,
                    Some(ExplainAnalysis {
                        knn_stats: knn_stats.as_ref(),
                        btree_stats: Some(&btree_stats),
                        elapsed_ns,
                        rows: result_rows(&result),
                    }),
                ));
            }
            plan => plan,
        };
        if txn.mode() == TxnMode::ReadOnly
            && !matches!(
                plan,
                LogicalPlan::Scan { .. }
                    | LogicalPlan::Values { .. }
                    | LogicalPlan::Filter { .. }
                    | LogicalPlan::Project { .. }
                    | LogicalPlan::Join { .. }
                    | LogicalPlan::LateralJoin { .. }
                    | LogicalPlan::TableFunction { .. }
                    | LogicalPlan::Aggregate { .. }
                    | LogicalPlan::Window { .. }
                    | LogicalPlan::SetOperation { .. }
                    | LogicalPlan::RecursiveCte { .. }
                    | LogicalPlan::RecursiveReference { .. }
                    | LogicalPlan::Sort { .. }
                    | LogicalPlan::DistinctOn { .. }
                    | LogicalPlan::Limit { .. }
            )
        {
            return Err(ExecutorError::ReadOnlyTransaction {
                operation: plan.operation_name().to_string(),
            });
        }

        let _statement_timestamp = evaluator::begin_statement();
        let mut catalog = self.catalog.write().expect("catalog lock poisoned");
        let (mut sql_txn, overlay) = txn.split_parts();

        let result = match plan {
            LogicalPlan::Explain { .. } => unreachable!("EXPLAIN handled before dispatch"),
            LogicalPlan::CreateTable {
                table,
                if_not_exists,
                with_options,
            } => self.execute_create_table_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                table,
                with_options,
                if_not_exists,
            ),
            LogicalPlan::CreateTableAs {
                table,
                if_not_exists,
                with_options,
                source,
            } => {
                let table_name = table.name.clone();
                let columns = table
                    .column_names()
                    .into_iter()
                    .map(str::to_owned)
                    .collect();
                if catalog.table_exists_in_txn(&table_name, overlay) {
                    return if if_not_exists {
                        Ok(ExecutionResult::Success)
                    } else {
                        Err(ExecutorError::TableAlreadyExists(table_name))
                    };
                }
                ddl::create_table::validate_ctas_storage(&with_options)?;
                let result = {
                    let view = TxnCatalogView::new(&*catalog, &*overlay);
                    let ExecutionResult::Query(result) = query::execute_query_with_policy(
                        &mut sql_txn,
                        &view,
                        *source,
                        self.memory_policy.as_ref(),
                    )?
                    else {
                        return Err(ExecutorError::InvalidOperation {
                            operation: "CREATE TABLE AS".into(),
                            reason: "SELECT source did not return query rows".into(),
                        });
                    };
                    result
                };
                self.execute_create_table_in_txn(
                    &mut *catalog,
                    &mut sql_txn,
                    overlay,
                    table,
                    with_options,
                    false,
                )?;
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                dml::execute_insert_rows_with_plan(
                    &mut sql_txn,
                    &view,
                    &table_name,
                    columns,
                    result.rows,
                    None,
                    None,
                )
            }
            LogicalPlan::DropTable { name, if_exists } => self.execute_drop_table_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                &name,
                if_exists,
            ),
            LogicalPlan::CreateView {
                table,
                if_not_exists,
            } => self.execute_create_table_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                table,
                Vec::new(),
                if_not_exists,
            ),
            LogicalPlan::DropView { name, if_exists } => self.execute_drop_view_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                &name,
                if_exists,
            ),
            LogicalPlan::AlterTable {
                name,
                if_exists,
                action,
            } => self.execute_alter_table_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                &name,
                if_exists,
                action,
            ),
            LogicalPlan::Truncate { name } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                ddl::schema_evolution::execute_truncate(&mut sql_txn, &view, &name)
            }
            LogicalPlan::CreateIndex {
                index,
                if_not_exists,
            } => self.execute_create_index_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                index,
                if_not_exists,
            ),
            LogicalPlan::DropIndex { name, if_exists } => self.execute_drop_index_in_txn(
                &mut *catalog,
                &mut sql_txn,
                overlay,
                &name,
                if_exists,
            ),
            LogicalPlan::Pragma { .. } => Err(ExecutorError::UnsupportedOperation(
                "PRAGMA is not available inside an external transaction".to_string(),
            )),
            LogicalPlan::Insert {
                table,
                columns,
                values,
                conflict,
                returning,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                dml::execute_insert_with_plan(
                    &mut sql_txn,
                    &view,
                    &table,
                    columns,
                    values,
                    conflict,
                    returning,
                )
            }
            LogicalPlan::Copy {
                query: Some(_),
                direction: crate::ast::CopyDirection::From,
                ..
            } => Err(ExecutorError::InvalidOperation {
                operation: "COPY FROM".into(),
                reason: "COPY FROM requires a table source and file input".into(),
            }),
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
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                let ExecutionResult::Query(result) = query::execute_query_with_policy(
                    &mut sql_txn,
                    &view,
                    *query,
                    self.memory_policy.as_ref(),
                )?
                else {
                    return Err(ExecutorError::InvalidOperation {
                        operation: "COPY TO".into(),
                        reason: "query source did not return rows".into(),
                    });
                };
                let format = copy_format(&path, &options)?;
                bulk::execute_copy_query_to(
                    &result,
                    &path,
                    format,
                    bulk::CopyOptions { header },
                    &bulk::CopySecurityConfig::default(),
                )
            }
            LogicalPlan::Copy {
                table,
                path,
                options,
                direction: crate::ast::CopyDirection::To,
                query: None,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                let header = options.iter().any(|option| {
                    option.name.eq_ignore_ascii_case("header")
                        && option.value.eq_ignore_ascii_case("true")
                });
                let format = copy_format(&path, &options)?;
                bulk::execute_copy_to(
                    &mut sql_txn,
                    &view,
                    &table,
                    &path,
                    format,
                    bulk::CopyOptions { header },
                    &bulk::CopySecurityConfig::default(),
                )
            }
            LogicalPlan::Copy {
                table,
                path,
                options,
                direction: crate::ast::CopyDirection::From,
                query: None,
                ..
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                let format = copy_format(&path, &options)?;
                let header = options.iter().any(|option| {
                    option.name.eq_ignore_ascii_case("header")
                        && option.value.eq_ignore_ascii_case("true")
                });
                bulk::execute_copy(
                    &mut sql_txn,
                    &view,
                    &table,
                    &path,
                    format,
                    bulk::CopyOptions { header },
                    &bulk::CopySecurityConfig::default(),
                )
            }
            LogicalPlan::CreateSequence(statement) => {
                ddl::sequence::create(&mut sql_txn, statement)
            }
            LogicalPlan::AlterSequence(statement) => ddl::sequence::alter(&mut sql_txn, statement),
            LogicalPlan::DropSequence(statement) => ddl::sequence::drop(&mut sql_txn, statement),
            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                conflict,
                returning,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                let ExecutionResult::Query(result) = query::execute_query_with_policy(
                    &mut sql_txn,
                    &view,
                    *source,
                    self.memory_policy.as_ref(),
                )?
                else {
                    return Err(ExecutorError::InvalidOperation {
                        operation: "INSERT ... SELECT".into(),
                        reason: "SELECT source did not return query rows".into(),
                    });
                };
                dml::execute_insert_rows_with_plan(
                    &mut sql_txn,
                    &view,
                    &table,
                    columns,
                    result.rows,
                    conflict,
                    returning,
                )
            }
            LogicalPlan::Update {
                table,
                assignments,
                filter,
                join_source,
                returning,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                dml::execute_update_with_returning(
                    &mut sql_txn,
                    &view,
                    &table,
                    assignments,
                    filter,
                    join_source,
                    returning,
                )
            }
            LogicalPlan::Delete {
                table,
                filter,
                join_source,
                returning,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                dml::execute_delete_with_returning(
                    &mut sql_txn,
                    &view,
                    &table,
                    filter,
                    join_source,
                    returning,
                )
            }
            LogicalPlan::Merge {
                target,
                source,
                on,
                clauses,
            } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                dml::execute_merge(&mut sql_txn, &view, &target, &source, on, clauses)
            }
            LogicalPlan::Scan { .. }
            | LogicalPlan::Values { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Join { .. }
            | LogicalPlan::LateralJoin { .. }
            | LogicalPlan::TableFunction { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::RecursiveCte { .. }
            | LogicalPlan::RecursiveReference { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::DistinctOn { .. }
            | LogicalPlan::Limit { .. } => {
                let view = TxnCatalogView::new(&*catalog, &*overlay);
                if let Some(result) = system::execute_sequence(&mut sql_txn, &plan)? {
                    Ok(ExecutionResult::Query(result))
                } else {
                    query::execute_query_with_policy(
                        &mut sql_txn,
                        &view,
                        plan,
                        self.memory_policy.as_ref(),
                    )
                }
            }
        };

        match result {
            Ok(value) => {
                if flush_hnsw {
                    sql_txn.flush_hnsw()?;
                }
                Ok(value)
            }
            Err(err) => {
                let _ = sql_txn.abandon_hnsw();
                Err(err)
            }
        }
    }

    fn map_catalog_error(err: CatalogError) -> ExecutorError {
        match err {
            CatalogError::Kv(e) => ExecutorError::Core(e),
            CatalogError::Serialize(e) => ExecutorError::InvalidOperation {
                operation: "CatalogPersistence".into(),
                reason: e.to_string(),
            },
            CatalogError::InvalidKey(reason)
            | CatalogError::InvalidMetadata(reason)
            | CatalogError::IndexRecovery(reason) => ExecutorError::InvalidOperation {
                operation: "CatalogPersistence".into(),
                reason,
            },
        }
    }

    fn execute_create_table_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        mut table: crate::catalog::TableMetadata,
        with_options: Vec<(String, String)>,
        if_not_exists: bool,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        if catalog.table_exists_in_txn(&table.name, overlay) {
            return if if_not_exists {
                Ok(ExecutionResult::Success)
            } else {
                Err(ExecutorError::TableAlreadyExists(table.name))
            };
        }

        table.storage_options = ddl::create_table::parse_storage_options(&with_options)?;
        ddl::create_table::assign_row_key_layout(&mut table);

        let unique_indexes = ddl::create_table::constraint_indexes(catalog, &table)?;
        let mut index_names = std::collections::HashSet::new();
        for index in &unique_indexes {
            if catalog.index_exists_in_txn(&index.name, overlay) || !index_names.insert(&index.name)
            {
                return Err(ExecutorError::IndexAlreadyExists(index.name.clone()));
            }
        }

        let table_id = catalog.next_table_id();
        table = table.with_table_id(table_id);

        // storage keyspace の初期化
        txn.delete_prefix(&KeyEncoder::table_prefix(table_id))?;
        txn.delete_prefix(&KeyEncoder::sequence_key(table_id))?;

        // 永続化（同一 KV トランザクション内）
        catalog
            .persist_create_table(txn.inner_mut(), &table)
            .map_err(Self::map_catalog_error)?;
        for column in &table.columns {
            if let Some(sequence) = &column.generated_sequence {
                ddl::sequence::create_generated(
                    txn,
                    sequence.clone(),
                    format!("{}.{}", table.name, column.name),
                    column
                        .generated_sequence_options
                        .clone()
                        .unwrap_or_default(),
                )?;
            }
        }
        for index in &unique_indexes {
            catalog
                .persist_create_index(txn.inner_mut(), index)
                .map_err(Self::map_catalog_error)?;
        }

        // オーバーレイに反映（ベースカタログはコミットまで不変）
        overlay.add_table(TableFqn::from(&table), table);
        for index in unique_indexes {
            overlay.add_index(IndexFqn::from(&index), index);
        }

        Ok(ExecutionResult::Success)
    }

    fn execute_drop_table_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        table_name: &str,
        if_exists: bool,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        let table_meta = match catalog.get_table_in_txn(table_name, overlay) {
            Some(table) => table.clone(),
            None => {
                return if if_exists {
                    Ok(ExecutionResult::Success)
                } else {
                    Err(ExecutorError::TableNotFound(table_name.to_string()))
                };
            }
        };
        if table_meta.catalog_name != "default" || table_meta.namespace_name != "default" {
            return if if_exists {
                Ok(ExecutionResult::Success)
            } else {
                Err(ExecutorError::TableNotFound(table_name.to_string()))
            };
        }

        if table_meta.table_type == crate::TableType::View {
            return Err(ExecutorError::InvalidOperation {
                operation: "DROP TABLE".into(),
                reason: format!("'{}' is a view; use DROP VIEW", table_meta.name),
            });
        }
        ddl::schema_evolution::ensure_no_dependent_views(
            &TxnCatalogView::new(catalog, overlay),
            table_name,
        )?;

        let indexes = TxnCatalogView::new(catalog, overlay)
            .get_indexes_for_table(table_name)
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();

        for index in &indexes {
            if matches!(index.method, Some(crate::ast::ddl::IndexMethod::Hnsw)) {
                crate::executor::hnsw_bridge::HnswBridge::drop_index(txn, index, false)?;
            } else {
                txn.delete_prefix(&KeyEncoder::index_prefix(index.index_id))?;
            }
        }

        txn.delete_prefix(&KeyEncoder::table_prefix(table_meta.table_id))?;
        txn.delete_prefix(&KeyEncoder::sequence_key(table_meta.table_id))?;
        ddl::sequence::drop_owned_by(txn, table_name)?;

        catalog
            .persist_drop_table(txn.inner_mut(), &TableFqn::from(&table_meta))
            .map_err(Self::map_catalog_error)?;

        overlay.drop_table(&TableFqn::from(&table_meta));

        Ok(ExecutionResult::Success)
    }

    fn execute_drop_view_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        name: &str,
        if_exists: bool,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        let view = TxnCatalogView::new(catalog, overlay);
        let Some(metadata) = ddl::schema_evolution::prepare_drop_view(txn, &view, name, if_exists)?
        else {
            return Ok(ExecutionResult::Success);
        };
        overlay.drop_table(&TableFqn::from(&metadata));
        Ok(ExecutionResult::Success)
    }

    fn execute_alter_table_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        name: &str,
        if_exists: bool,
        action: crate::ast::AlterTableAction,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        if catalog.get_table_in_txn(name, overlay).is_none() && if_exists {
            return Ok(ExecutionResult::Success);
        }
        let view = TxnCatalogView::new(catalog, overlay);
        let outcome = ddl::schema_evolution::prepare_alter(txn, &view, name, action)?;
        if outcome.old_table.name != outcome.new_table.name {
            overlay.drop_table(&TableFqn::from(&outcome.old_table));
        }
        overlay.add_table(TableFqn::from(&outcome.new_table), outcome.new_table);
        for (_, index) in outcome.updated_indexes {
            overlay.add_index(IndexFqn::from(&index), index);
        }
        Ok(ExecutionResult::Success)
    }

    fn execute_create_index_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        mut index: crate::catalog::IndexMetadata,
        if_not_exists: bool,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        if ddl::is_implicit_pk_index(&index.name) {
            return Err(ExecutorError::InvalidIndexName {
                name: index.name.clone(),
                reason: "Index names starting with '__pk_' are reserved for PRIMARY KEY".into(),
            });
        }

        if catalog.index_exists_in_txn(&index.name, overlay) {
            return if if_not_exists {
                Ok(ExecutionResult::Success)
            } else {
                Err(ExecutorError::IndexAlreadyExists(index.name))
            };
        }

        let table = catalog
            .get_table_in_txn(&index.table, overlay)
            .ok_or_else(|| ExecutorError::TableNotFound(index.table.clone()))?
            .clone();
        index.catalog_name = table.catalog_name.clone();
        index.namespace_name = table.namespace_name.clone();

        let column_indices = index
            .columns
            .iter()
            .map(|name| {
                table
                    .get_column_index(name)
                    .ok_or_else(|| ExecutorError::ColumnNotFound(name.clone()))
            })
            .collect::<Result<Vec<_>>>()?;

        let index_id = catalog.next_index_id();
        index.index_id = index_id;
        index.column_indices = column_indices.clone();
        if matches!(index.method, Some(crate::ast::ddl::IndexMethod::Fts)) {
            crate::executor::fts_bridge::FtsBridge::prepare(&mut index)?;
        }

        if matches!(index.method, Some(crate::ast::ddl::IndexMethod::Hnsw)) {
            crate::executor::hnsw_bridge::HnswBridge::create_index(txn, &table, &index)?;
        } else if matches!(index.method, Some(crate::ast::ddl::IndexMethod::Fts)) {
            crate::executor::fts_bridge::FtsBridge::validate(
                &index,
                &table.columns[column_indices[0]].data_type,
            )?;
            ddl::create_index::build_fts_index_for_existing_rows(txn, &table, &index)?;
        } else {
            ddl::create_index::build_index_for_existing_rows(txn, &table, &index, column_indices)?;
        }

        catalog
            .persist_create_index(txn.inner_mut(), &index)
            .map_err(Self::map_catalog_error)?;

        overlay.add_index(IndexFqn::from(&index), index);

        Ok(ExecutionResult::Success)
    }

    fn execute_drop_index_in_txn<'txn>(
        &self,
        catalog: &mut PersistentCatalog<S>,
        txn: &mut impl crate::storage::SqlTxn<'txn, S>,
        overlay: &mut CatalogOverlay,
        index_name: &str,
        if_exists: bool,
    ) -> Result<ExecutionResult>
    where
        S: 'txn,
    {
        if ddl::is_implicit_pk_index(index_name) {
            return Err(ExecutorError::InvalidOperation {
                operation: "DROP INDEX".into(),
                reason: "Cannot drop implicit PRIMARY KEY index directly; use DROP TABLE".into(),
            });
        }

        let index = match catalog.get_index_in_txn(index_name, overlay) {
            Some(index) => index.clone(),
            None => {
                return if if_exists {
                    Ok(ExecutionResult::Success)
                } else {
                    Err(ExecutorError::IndexNotFound(index_name.to_string()))
                };
            }
        };
        if index.catalog_name != "default" || index.namespace_name != "default" {
            return if if_exists {
                Ok(ExecutionResult::Success)
            } else {
                Err(ExecutorError::IndexNotFound(index_name.to_string()))
            };
        }

        if matches!(index.method, Some(crate::ast::ddl::IndexMethod::Hnsw)) {
            crate::executor::hnsw_bridge::HnswBridge::drop_index(txn, &index, if_exists)?;
        } else {
            txn.delete_prefix(&KeyEncoder::index_prefix(index.index_id))?;
        }

        catalog
            .persist_drop_index(txn.inner_mut(), &IndexFqn::from(&index))
            .map_err(Self::map_catalog_error)?;

        overlay.drop_index(&IndexFqn::from(&index));

        Ok(ExecutionResult::Success)
    }
}

pub(crate) fn copy_format(
    path: &str,
    options: &[crate::ast::dml::CopyOption],
) -> Result<bulk::FileFormat> {
    let Some(format) = options
        .iter()
        .find(|option| option.name.eq_ignore_ascii_case("format"))
        .map(|option| option.value.as_str())
    else {
        return Ok(if path.to_ascii_lowercase().ends_with(".parquet") {
            bulk::FileFormat::Parquet
        } else {
            bulk::FileFormat::Csv
        });
    };
    if format.eq_ignore_ascii_case("csv") {
        Ok(bulk::FileFormat::Csv)
    } else if format.eq_ignore_ascii_case("parquet") {
        Ok(bulk::FileFormat::Parquet)
    } else {
        Err(ExecutorError::UnsupportedFormat(format!(
            "COPY FORMAT {format}; supported formats are CSV and PARQUET"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::MemoryCatalog;
    use alopex_core::kv::memory::MemoryKV;

    fn create_executor() -> Executor<MemoryKV, MemoryCatalog> {
        let store = Arc::new(MemoryKV::new());
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        Executor::new(store, catalog)
    }

    #[test]
    fn test_executor_creation() {
        let _executor = create_executor();
        // Executor should be created without panic
    }

    #[test]
    fn create_table_is_supported() {
        let mut executor = create_executor();

        use crate::catalog::{ColumnMetadata, TableMetadata};
        use crate::planner::ResolvedType;

        let table = TableMetadata::new(
            "test",
            vec![ColumnMetadata::new("id", ResolvedType::Integer)],
        );

        let result = executor.execute(LogicalPlan::CreateTable {
            table,
            if_not_exists: false,
            with_options: vec![],
        });
        assert!(matches!(result, Ok(ExecutionResult::Success)));

        let catalog = executor.catalog.read().unwrap();
        assert!(catalog.table_exists("test"));
    }

    #[test]
    fn insert_is_supported() {
        use crate::Span;
        use crate::catalog::{ColumnMetadata, TableMetadata};
        use crate::planner::typed_expr::TypedExprKind;
        use crate::planner::types::ResolvedType;

        let mut executor = create_executor();

        let table = TableMetadata::new("t", vec![ColumnMetadata::new("id", ResolvedType::Integer)])
            .with_primary_key(vec!["id".into()]);

        executor
            .execute(LogicalPlan::CreateTable {
                table,
                if_not_exists: false,
                with_options: vec![],
            })
            .unwrap();

        let result = executor.execute(LogicalPlan::Insert {
            table: "t".into(),
            columns: vec!["id".into()],
            values: vec![vec![crate::planner::typed_expr::TypedExpr {
                kind: TypedExprKind::Literal(crate::ast::expr::Literal::Number("1".into())),
                resolved_type: ResolvedType::Integer,
                span: Span::default(),
            }]],
            conflict: None,
            returning: None,
        });
        assert!(matches!(result, Ok(ExecutionResult::RowsAffected(1))));
    }

    #[test]
    fn system_pragma_and_stats_function_use_the_store() {
        let mut executor = create_executor();
        let catalog = MemoryCatalog::new();

        let pragma = crate::Parser::parse_sql(&crate::AlopexDialect, "PRAGMA cache_size = 8")
            .unwrap()
            .pop()
            .unwrap();
        let plan = crate::Planner::new(&catalog).plan(&pragma).unwrap();
        assert!(matches!(
            executor.execute(plan),
            Ok(ExecutionResult::Success)
        ));

        let select = crate::Parser::parse_sql(&crate::AlopexDialect, "SELECT memory_stats()")
            .unwrap()
            .pop()
            .unwrap();
        let plan = crate::Planner::new(&catalog).plan(&select).unwrap();
        let result = executor.execute(plan).unwrap();
        let ExecutionResult::Query(result) = result else {
            panic!("expected query result");
        };
        assert_eq!(result.columns[0].name, "memory_stats");
        assert!(
            matches!(&result.rows[0][0], crate::SqlValue::Text(text) if text.contains("total_bytes"))
        );
    }
}
