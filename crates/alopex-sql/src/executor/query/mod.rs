use alopex_core::kv::KVStore;
use alopex_core::sql::stream::ByteSized;
use std::collections::{HashMap, HashSet};

use crate::ast::LITERAL_TABLE;
use crate::ast::expr::BinaryOp;
use crate::catalog::{Catalog, StorageType};
use crate::executor::bulk::CopySecurityConfig;
use crate::executor::evaluator::{EvalContext, evaluate};
use crate::executor::memory::{MemoryPolicy, MemoryTracker, map_core_memory_error};
use crate::executor::{ExecutionResult, ExecutorError, QueryResult, QueryRowIterator, Result};
use crate::planner::logical_plan::{LogicalPlan, RecursiveCteLimits, SetOperator};
use crate::planner::typed_expr::{Projection, SortExpr, TypedExprKind};
use crate::storage::{SqlTxn, SqlValue};

use super::{ColumnInfo, Row};

type Pipeline = (
    Box<dyn RowIterator>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
);

#[inline]
fn diagnostic_start() -> Option<std::time::Instant> {
    #[cfg(feature = "tokio")]
    return crate::storage::async_storage::diagnostic_start();
    #[cfg(not(feature = "tokio"))]
    None
}

#[inline]
fn diagnostic_stage(stage: &'static str, started: Option<std::time::Instant>) {
    if started.is_none() {
        return;
    }
    #[cfg(feature = "tokio")]
    crate::storage::async_storage::log_diagnostic_stage(stage, started);
    #[cfg(not(feature = "tokio"))]
    let _ = (stage, started);
}

#[inline]
fn diagnostic_choice(branch: &'static str) {
    #[cfg(feature = "tokio")]
    crate::storage::async_storage::log_diagnostic_choice(branch);
    #[cfg(not(feature = "tokio"))]
    let _ = branch;
}

pub mod aggregate;
mod btree;
pub(crate) use btree::{BtreeAccessStats, BtreeChoice, BtreeTrace};
pub mod columnar_scan;
pub mod iterator;
pub mod join;
mod knn;
mod project;
mod scan;
pub(crate) mod statement_subqueries;
pub mod subquery;
mod subquery_plan;
pub(crate) use subquery_plan::contains_store_function;
pub mod window;

pub use columnar_scan::{ColumnarScanIterator, create_columnar_scan_iterator};
pub use iterator::{
    DistinctOnIterator, FilterIterator, LimitIterator, RowIterator, ScanIterator, SortIterator,
};
pub(crate) use knn::KnnExecutionStats;
pub use knn::explain_knn_path;
pub use project::{project_row_values, projected_columns};
pub use scan::{
    create_fenced_range_scan_iterator, create_scan_iterator, execute_fenced_range_scan,
};

#[derive(Debug)]
enum IndexPredicate {
    Equality(SqlValue),
    Range {
        start: Option<SqlValue>,
        end: Option<SqlValue>,
        start_inclusive: bool,
        end_inclusive: bool,
    },
}

// An index path materializes both row IDs and rows. Above this cost, a table
// scan streams rows and avoids random row lookups for a broad predicate.
const MAX_BTREE_INDEX_CANDIDATES: usize = 1024;
const MAX_BTREE_INDEX_BYTES: u64 = 8 * 1024 * 1024;

fn index_predicate(
    predicate: &crate::planner::typed_expr::TypedExpr,
    table: &crate::catalog::TableMetadata,
) -> Option<(usize, IndexPredicate)> {
    let TypedExprKind::BinaryOp { left, op, right } = &predicate.kind else {
        return None;
    };

    let (column, value, reversed) = match (&left.kind, &right.kind) {
        (
            TypedExprKind::ColumnRef { column_index, .. },
            TypedExprKind::Literal(_) | TypedExprKind::VectorLiteral(_),
        ) if left.resolved_type == right.resolved_type => (
            *column_index,
            evaluate(right, &EvalContext::new(&[])).ok()?,
            false,
        ),
        (
            TypedExprKind::Literal(_) | TypedExprKind::VectorLiteral(_),
            TypedExprKind::ColumnRef { column_index, .. },
        ) if left.resolved_type == right.resolved_type => (
            *column_index,
            evaluate(left, &EvalContext::new(&[])).ok()?,
            true,
        ),
        _ => return None,
    };

    // Index keys encode the stored type. Cross-type SQL comparisons must use
    // the evaluator: converting a boundary can lose precision or change which
    // rows match, even when a numeric cast is accepted by the planner.
    if value.resolved_type() != table.columns.get(column)?.data_type {
        return None;
    }

    // Candidate lookup must preserve the evaluator's comparison semantics.
    // FLOAT/DOUBLE keys distinguish signed zero. TEXT's NUL terminator and
    // BLOB's length prefix do not preserve SQL
    // range order, although their equality lookups are safe with the residual
    // filter below. Keep unsupported encodings and the existing conservative
    // BIGINT fallback on the ordinary scan path.
    match &value {
        SqlValue::Integer(_)
        | SqlValue::Boolean(_)
        | SqlValue::Timestamp(_)
        | SqlValue::Date(_)
        | SqlValue::Time(_) => {}
        SqlValue::Text(_) | SqlValue::Blob(_) if *op == BinaryOp::Eq => {}
        _ => return None,
    }

    let predicate = match (op, reversed) {
        (BinaryOp::Eq, _) => IndexPredicate::Equality(value),
        (BinaryOp::Gt, false) | (BinaryOp::Lt, true) => IndexPredicate::Range {
            start: Some(value),
            end: None,
            start_inclusive: false,
            end_inclusive: false,
        },
        (BinaryOp::GtEq, false) | (BinaryOp::LtEq, true) => IndexPredicate::Range {
            start: Some(value),
            end: None,
            start_inclusive: true,
            end_inclusive: false,
        },
        (BinaryOp::Lt, false) | (BinaryOp::Gt, true) => IndexPredicate::Range {
            start: None,
            end: Some(value),
            start_inclusive: false,
            end_inclusive: false,
        },
        (BinaryOp::LtEq, false) | (BinaryOp::GtEq, true) => IndexPredicate::Range {
            start: None,
            end: Some(value),
            start_inclusive: false,
            end_inclusive: true,
        },
        _ => return None,
    };
    Some((column, predicate))
}

fn execute_index_scan<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    table_meta: &crate::catalog::TableMetadata,
    index: &crate::catalog::IndexMetadata,
    predicate: IndexPredicate,
    memory: Option<&MemoryPolicy>,
) -> Result<btree::IndexScanOutcome> {
    let limits = btree::BtreeLimits::new(memory);
    let byte_limit = limits.max_bytes;
    let max_candidates = limits.max_candidates;
    let row_ids = txn.with_index(
        index.index_id,
        index.unique,
        index.column_indices.clone(),
        |storage| {
            let scan = match &predicate {
                IndexPredicate::Equality(value) if value.is_null() => return Ok(Vec::new()),
                IndexPredicate::Equality(value) => {
                    storage.range_scan(Some(value), Some(value), true, true)?
                }
                IndexPredicate::Range {
                    start,
                    end,
                    start_inclusive,
                    end_inclusive,
                } => storage.range_scan(
                    start.as_ref(),
                    end.as_ref(),
                    *start_inclusive,
                    *end_inclusive,
                )?,
            };
            scan.take(max_candidates + 1).collect()
        },
    )?;
    if row_ids.len() > max_candidates {
        return Ok(btree::IndexScanOutcome::Fallback {
            candidates: row_ids.len(),
            reason: btree::BtreeFallback::CandidateCap,
        });
    }
    let candidates = row_ids.len();
    let mut row_ids = row_ids;
    row_ids.sort_unstable();
    let mut retained_bytes = (row_ids.len() * std::mem::size_of::<u64>()) as u64;
    Ok(txn.with_table(table_meta, |storage| {
        let mut rows = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            if let Some(values) = storage.get(row_id)? {
                retained_bytes = retained_bytes
                    .saturating_add(std::mem::size_of::<Row>() as u64)
                    .saturating_add(values.iter().map(ByteSized::estimated_bytes).sum::<u64>());
                if retained_bytes > byte_limit {
                    return Ok(btree::IndexScanOutcome::Fallback {
                        candidates,
                        reason: btree::BtreeFallback::ByteBudget,
                    });
                }
                rows.push(Row::new(row_id, values));
            }
        }
        Ok(btree::IndexScanOutcome::Rows { rows, candidates })
    })?)
}

fn matching_btree_index<C: Catalog + ?Sized>(
    catalog: &C,
    table: &str,
    column: usize,
) -> Option<crate::catalog::IndexMetadata> {
    catalog
        .get_indexes_for_table(table)
        .into_iter()
        .find(|index| {
            index.column_indices == [column]
                && matches!(
                    index.method,
                    None | Some(crate::ast::ddl::IndexMethod::BTree)
                )
        })
        .cloned()
}

pub(crate) fn selected_btree_indexes<C: Catalog + ?Sized>(
    plan: &LogicalPlan,
    catalog: &C,
    memory: Option<&MemoryPolicy>,
) -> Vec<Option<BtreeChoice>> {
    fn collect<C: Catalog + ?Sized>(
        plan: &LogicalPlan,
        catalog: &C,
        selected: Option<BtreeChoice>,
        has_outer: bool,
        indexes: &mut Vec<Option<BtreeChoice>>,
        memory: Option<&MemoryPolicy>,
    ) {
        if matches!(plan, LogicalPlan::Scan { .. }) {
            let probe_id = indexes.len();
            indexes.push(selected.map(|choice| choice.for_node(probe_id)));
            return;
        }
        // The executor disables indexed filtering when an outer row is present.
        // A lateral right input supplies that row to every descendant operator.
        if let LogicalPlan::LateralJoin { left, right, .. } = plan {
            collect(left, catalog, None, has_outer, indexes, memory);
            collect(right, catalog, None, true, indexes, memory);
            return;
        }
        let selected = if has_outer {
            None
        } else {
            selected_btree_index_name(plan, catalog, memory)
        };
        for child in plan.explain_children() {
            collect(child, catalog, selected.clone(), has_outer, indexes, memory);
        }
    }

    let mut indexes = Vec::new();
    collect(plan, catalog, None, false, &mut indexes, memory);
    indexes
}

fn selected_btree_index_name<C: Catalog + ?Sized>(
    plan: &LogicalPlan,
    catalog: &C,
    memory: Option<&MemoryPolicy>,
) -> Option<BtreeChoice> {
    let LogicalPlan::Filter { input, predicate } = plan else {
        return None;
    };
    let LogicalPlan::Scan { table, .. } = input.as_ref() else {
        return None;
    };
    let table_meta = catalog.get_table(table)?;
    if table_meta.storage_options.storage_type != StorageType::Row {
        return None;
    }
    let (column, _) = index_predicate(predicate, table_meta)?;
    matching_btree_index(catalog, table, column)
        .map(|index| BtreeChoice::new(table, &index.name, predicate, memory))
}

#[derive(Clone)]
struct RecursiveWorkingTable {
    rows: Vec<Vec<SqlValue>>,
    schema: Vec<crate::catalog::ColumnMetadata>,
}

/// Per-query state supplied explicitly to operators that can read a recursive
/// working table. A fresh context is created at each public execution entry.
#[derive(Clone, Default)]
struct QueryExecutionContext {
    recursive_tables: HashMap<String, RecursiveWorkingTable>,
    copy_security: Option<CopySecurityConfig>,
    statement_subqueries:
        Option<std::rc::Rc<std::cell::RefCell<statement_subqueries::StatementSubqueries>>>,
    subquery_ids: HashMap<usize, usize>,
    btree_probe_ids: HashMap<usize, usize>,
}

struct RecursiveCteExecution {
    name: String,
    anchor: LogicalPlan,
    recursive_term: LogicalPlan,
    union_all: bool,
    schema: Vec<crate::catalog::ColumnMetadata>,
    limits: RecursiveCteLimits,
}

impl QueryExecutionContext {
    fn with_btree_plan(mut self, plan: &LogicalPlan) -> Self {
        if btree::tracing() {
            self.btree_probe_ids = btree::scan_addresses(plan)
                .into_iter()
                .enumerate()
                .map(|(id, address)| (address, id))
                .collect();
        }
        self
    }

    fn with_copy_security(mut self, copy_security: Option<CopySecurityConfig>) -> Self {
        self.copy_security = copy_security;
        self
    }

    fn with_recursive_table(
        &self,
        name: String,
        table: RecursiveWorkingTable,
    ) -> QueryExecutionContext {
        let mut next = self.clone();
        next.recursive_tables.insert(name, table);
        next
    }
}

fn plan_contains_recursive_cte(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::RecursiveCte { .. } | LogicalPlan::RecursiveReference { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::DistinctOn { input, .. }
        | LogicalPlan::Limit { input, .. } => plan_contains_recursive_cte(input),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::LateralJoin { left, right, .. }
        | LogicalPlan::SetOperation { left, right, .. } => {
            plan_contains_recursive_cte(left) || plan_contains_recursive_cte(right)
        }
        _ => false,
    }
}

/// Whether the plan holds a LATERAL join or a table function.
///
/// Both are evaluated per outer row through the materializing path, which owns
/// the transaction while it re-executes the correlated side. The streaming
/// pipeline borrows the transaction exclusively and cannot do that, so plans
/// containing either are routed the same way subquery plans are.
fn plan_contains_lateral(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::LateralJoin { .. } | LogicalPlan::TableFunction { .. } => true,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::DistinctOn { input, .. }
        | LogicalPlan::Limit { input, .. } => plan_contains_lateral(input),
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            plan_contains_lateral(left) || plan_contains_lateral(right)
        }
        LogicalPlan::RecursiveCte {
            anchor,
            recursive_term,
            ..
        } => plan_contains_lateral(anchor) || plan_contains_lateral(recursive_term),
        _ => false,
    }
}

/// Execute a SELECT logical plan and return a query result.
///
/// This function uses an iterator-based execution model that processes rows
/// through a pipeline of operators. This approach:
/// - Enables early termination for LIMIT queries
/// - Provides streaming execution after the initial scan
/// - Allows composable query operators
///
/// Note: The Scan stage reads all matching rows into memory, but subsequent
/// operators (Filter, Sort, Limit) process rows through an iterator pipeline.
/// Sort operations additionally require materializing all input rows.
pub fn execute_query<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
) -> Result<ExecutionResult> {
    execute_query_with_policy(txn, catalog, plan, None)
}

pub(crate) fn execute_query_with_knn_stats<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
) -> Result<Option<(ExecutionResult, KnnExecutionStats)>> {
    let Some((pattern, projection, filter)) = knn::extract_knn_context(plan) else {
        return Ok(None);
    };
    knn::execute_knn_query_with_stats(txn, catalog, &pattern, &projection, filter.as_ref())
        .map(Some)
}

pub fn execute_query_with_policy<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
) -> Result<ExecutionResult> {
    let security = txn.read_security().cloned();
    execute_query_with_policy_and_copy_security(txn, catalog, plan, memory, security.as_ref())
}

pub(crate) fn execute_query_with_policy_and_copy_security<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
    copy_security: Option<&CopySecurityConfig>,
) -> Result<ExecutionResult> {
    if let Some((pattern, projection, filter)) = knn::extract_knn_context(&plan) {
        return knn::execute_knn_query(txn, catalog, &pattern, &projection, filter.as_ref());
    }

    let context = QueryExecutionContext::default()
        .with_copy_security(copy_security.cloned())
        .with_btree_plan(&plan);
    let result = execute_query_result_with_context(txn, catalog, plan, None, memory, &context)?;
    Ok(ExecutionResult::Query(result))
}

fn execute_query_result_with_outer_and_policy<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
) -> Result<QueryResult> {
    let context = QueryExecutionContext::default().with_btree_plan(&plan);
    execute_query_result_with_context(txn, catalog, plan, outer, memory, &context)
}

fn execute_query_result_with_context<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
) -> Result<QueryResult> {
    if let LogicalPlan::TableFunction {
        function: crate::planner::TableFunctionKind::ReadParquet,
        schema,
        ..
    } = &plan
    {
        let rows = execute_table_function(txn, catalog, &plan, outer, memory, context, None)?;
        let projection = Projection::All(schema.iter().map(|column| column.name.clone()).collect());
        return project::execute_project(rows, &projection, schema);
    }
    let plan = match plan {
        LogicalPlan::Project {
            input,
            projection: Projection::All(names),
        } if matches!(input.as_ref(), LogicalPlan::TableFunction {
            function: crate::planner::TableFunctionKind::ReadParquet,
            schema,
            ..
        } if names.iter().map(String::as_str).eq(schema.iter().map(|column| column.name.as_str()))) =>
        {
            return execute_query_result_with_context(txn, catalog, *input, outer, memory, context);
        }
        plan => plan,
    };
    let pipeline_started = diagnostic_start();
    let (mut iter, projection, schema) =
        build_iterator_pipeline_with_outer(txn, catalog, plan, memory, outer, context)?;
    diagnostic_stage("query_pipeline_build", pipeline_started);
    let mut rows = Vec::new();
    let iteration_started = diagnostic_start();
    while let Some(result) = iter.next_row() {
        rows.push(result?);
    }
    diagnostic_stage("query_row_iteration", iteration_started);
    drop(iter);
    let projection_started = diagnostic_start();
    let result =
        execute_project_with_subqueries(txn, catalog, rows, &projection, &schema, outer, context);
    diagnostic_stage("query_projection", projection_started);
    result
}

/// Execute a SELECT logical plan and return a streaming query result.
///
/// This function returns a `QueryRowIterator` that yields rows one at a time,
/// enabling true streaming output without materializing all rows upfront.
///
/// # FR-7 Streaming Output
///
/// This function implements the FR-7 requirement for streaming output.
/// Rows are yielded through an iterator interface, and projection is applied
/// on-the-fly as each row is consumed.
///
/// # Note
///
/// KNN queries currently fall back to the non-streaming path as they require
/// specialized handling.
pub fn execute_query_streaming<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
) -> Result<QueryRowIterator<'static>> {
    execute_query_streaming_with_policy(txn, catalog, plan, None)
}

pub fn execute_query_streaming_with_policy<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
) -> Result<QueryRowIterator<'static>> {
    execute_query_streaming_with_policy_and_copy_security(txn, catalog, plan, memory, None)
}

pub(crate) fn execute_query_streaming_with_policy_and_copy_security<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
    copy_security: Option<&CopySecurityConfig>,
) -> Result<QueryRowIterator<'static>> {
    let context = QueryExecutionContext::default()
        .with_copy_security(copy_security.cloned())
        .with_btree_plan(&plan);
    // KNN queries not yet supported for streaming - fall back would need different handling
    if knn::extract_knn_context(&plan).is_some() {
        // For KNN, we materialize and wrap in VecIterator
        let result =
            execute_query_with_policy_and_copy_security(txn, catalog, plan, memory, copy_security)?;
        if let ExecutionResult::Query(qr) = result {
            let (iter, projection, schema) = materialize_query_result(qr);
            return Ok(QueryRowIterator::new(iter, projection, schema));
        }
        return Err(ExecutorError::InvalidOperation {
            operation: "execute_query_streaming".into(),
            reason: "KNN query did not return Query result".into(),
        });
    }

    // Subqueries need transaction access during evaluation, which streaming
    // iterators borrow exclusively. Execute through the materializing path
    // (the same one used by `execute_query`) so results are identical to the
    // non-streaming API instead of failing or silently dropping rows.
    if subquery::plan_contains_subquery(&plan)
        || plan_contains_recursive_cte(&plan)
        || plan_contains_lateral(&plan)
    {
        let result = execute_query_result_with_context(txn, catalog, plan, None, memory, &context)?;
        let (iter, projection, schema) = materialize_query_result(result);
        return Ok(QueryRowIterator::new(iter, projection, schema));
    }

    let (iter, projection, schema) =
        build_iterator_pipeline_with_outer(txn, catalog, plan, memory, None, &context)?;

    Ok(QueryRowIterator::new(iter, projection, schema))
}

/// Convert a materialized `QueryResult` into pipeline outputs.
///
/// The resulting rows are already fully projected, so the returned projection
/// is `Projection::All` over the output column names.
fn materialize_query_result(
    result: QueryResult,
) -> (
    Box<dyn RowIterator>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
) {
    let column_names: Vec<String> = result.columns.iter().map(|c| c.name.clone()).collect();
    let schema: Vec<crate::catalog::ColumnMetadata> = result
        .columns
        .iter()
        .map(|c| crate::catalog::ColumnMetadata::new(&c.name, c.data_type.clone()))
        .collect();
    let rows: Vec<Row> = result
        .rows
        .into_iter()
        .enumerate()
        .map(|(i, values)| Row::new(i as u64, values))
        .collect();
    let iter = iterator::VecIterator::new(rows, schema.clone());
    (Box::new(iter), Projection::All(column_names), schema)
}

fn execute_recursive_cte_result<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    context: &QueryExecutionContext,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    execution: RecursiveCteExecution,
) -> Result<QueryResult> {
    let RecursiveCteExecution {
        name,
        anchor,
        recursive_term,
        union_all,
        schema,
        limits,
    } = execution;
    let anchor_result =
        execute_query_result_with_context(txn, catalog, anchor, outer, memory, context)?;
    let mut accumulated = Vec::new();
    let mut seen = HashSet::new();
    let mut accumulated_bytes = 0u64;
    let mut seen_bytes = 0u64;
    for row in anchor_result.rows {
        let should_accumulate = if union_all {
            true
        } else {
            let key = aggregate::encode_group_key(&row)?;
            let key_bytes = key.len() as u64;
            if seen.insert(key) {
                seen_bytes = seen_bytes.saturating_add(key_bytes);
                true
            } else {
                false
            }
        };
        if should_accumulate {
            accumulated_bytes = accumulated_bytes.saturating_add(estimated_row_bytes(&row));
            accumulated.push(row);
        }
    }
    ensure_recursive_row_limit(&name, accumulated.len(), limits.max_rows)?;

    let mut working = accumulated.clone();
    let mut working_bytes = accumulated_bytes;
    enforce_recursive_memory(
        memory,
        accumulated_bytes
            .saturating_add(working_bytes)
            .saturating_add(seen_bytes),
    )?;
    let mut iterations = 0usize;
    while !working.is_empty() {
        if iterations >= limits.max_iterations {
            return Err(ExecutorError::ResourceExhausted {
                message: format!(
                    "recursive CTE '{name}' reached iteration limit {}",
                    limits.max_iterations
                ),
            });
        }
        iterations += 1;

        // The iteration context owns the delta rows, and RecursiveReference
        // clones them into its iterator. Account for both retained copies at
        // the point where their lifetimes overlap.
        enforce_recursive_memory(
            memory,
            accumulated_bytes
                .saturating_add(working_bytes.saturating_mul(2))
                .saturating_add(seen_bytes),
        )?;

        let iteration_context = context.with_recursive_table(
            name.clone(),
            RecursiveWorkingTable {
                rows: working,
                schema: schema.clone(),
            },
        );
        let cloned_term = recursive_term.clone();
        let iteration_context = iteration_context.for_plan_clone(&recursive_term, &cloned_term);
        let recursive_result = execute_query_result_with_context(
            txn,
            catalog,
            cloned_term,
            outer,
            memory,
            &iteration_context,
        )?;
        let recursive_result_bytes = recursive_result
            .rows
            .iter()
            .map(|row| estimated_row_bytes(row))
            .sum::<u64>();
        // The materialized recursive result and the context's delta rows are
        // both retained until the recursive operator returns. Inner operator
        // buffers enforce the same MemoryPolicy independently; the current
        // policy API has no shared remaining-budget tracker to combine their
        // transient high-water marks with these retained recursive sets.
        enforce_recursive_memory(
            memory,
            accumulated_bytes
                .saturating_add(working_bytes)
                .saturating_add(recursive_result_bytes)
                .saturating_add(seen_bytes),
        )?;
        drop(iteration_context);
        let mut next = Vec::new();
        let mut next_bytes = 0u64;
        for row in recursive_result.rows {
            let should_accumulate = if union_all {
                true
            } else {
                let key = aggregate::encode_group_key(&row)?;
                let key_bytes = key.len() as u64;
                if seen.insert(key) {
                    seen_bytes = seen_bytes.saturating_add(key_bytes);
                    true
                } else {
                    false
                }
            };
            if should_accumulate {
                next_bytes = next_bytes.saturating_add(estimated_row_bytes(&row));
                next.push(row);
            }
        }
        ensure_recursive_row_limit(
            &name,
            accumulated.len().saturating_add(next.len()),
            limits.max_rows,
        )?;
        accumulated.extend(next.iter().cloned());
        accumulated_bytes = accumulated_bytes.saturating_add(next_bytes);
        working_bytes = next_bytes;
        enforce_recursive_memory(
            memory,
            accumulated_bytes
                .saturating_add(working_bytes)
                .saturating_add(seen_bytes),
        )?;
        working = next;
    }

    let columns = schema
        .into_iter()
        .map(|column| ColumnInfo::new(column.name, column.data_type))
        .collect();
    Ok(QueryResult::new(columns, accumulated))
}

fn estimated_row_bytes(row: &[SqlValue]) -> u64 {
    row.iter().map(ByteSized::estimated_bytes).sum()
}

fn enforce_recursive_memory(memory: Option<&MemoryPolicy>, bytes: u64) -> Result<()> {
    let Some(policy) = memory else {
        return Ok(());
    };
    let mut tracker = MemoryTracker::new(policy.clone());
    tracker.add_bytes(bytes).map_err(map_core_memory_error)?;
    if tracker.over_limit() {
        return Err(ExecutorError::ResourceExhausted {
            message: format!(
                "query memory limit exceeded by recursive CTE materialization at {} bytes",
                tracker.used_bytes()
            ),
        });
    }
    Ok(())
}

fn ensure_recursive_row_limit(name: &str, rows: usize, max_rows: usize) -> Result<()> {
    if rows <= max_rows {
        return Ok(());
    }
    Err(ExecutorError::ResourceExhausted {
        message: format!("recursive CTE '{name}' reached row limit {max_rows}"),
    })
}

/// Build a primary-key range path for the precise shape where an index already
/// supplies both the WHERE order and the requested `ORDER BY ... LIMIT` order.
///
/// This path intentionally remains narrow: it accepts a simple lower-bound
/// predicate, one ascending primary-key sort expression, and a plain finite
/// LIMIT. The normal filter is retained after the index scan, so the index
/// supplies candidates and never supplies SQL truth semantics.
fn build_primary_key_ordered_limit<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
) -> Result<Option<Pipeline>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    let LogicalPlan::Limit {
        input,
        limit: Some(limit),
        offset,
        ties: None,
        ..
    } = plan
    else {
        return Ok(None);
    };
    let LogicalPlan::Sort { input, order_by } = input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::Filter { input, predicate } = input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::Scan { table, projection } = input.as_ref() else {
        return Ok(None);
    };
    let Some(table_meta) = catalog.get_table(table) else {
        return Ok(None);
    };
    if table_meta.storage_options.storage_type != StorageType::Row {
        return Ok(None);
    }
    let Some(primary_key) = table_meta
        .primary_key
        .as_ref()
        .filter(|keys| keys.len() == 1)
    else {
        return Ok(None);
    };
    let Some(primary_key_index) = table_meta.get_column_index(&primary_key[0]) else {
        return Ok(None);
    };
    let [sort] = order_by.as_slice() else {
        return Ok(None);
    };
    if !sort.asc
        || sort.nulls_first
        || !matches!(
            &sort.expr.kind,
            TypedExprKind::ColumnRef {
                table: sort_table,
                column_index,
                ..
            } if sort_table == table && *column_index == primary_key_index
        )
    {
        return Ok(None);
    }
    let Some((lower_bound, inclusive)) =
        crate::executor::dml::primary_key_lower_bound(table_meta, predicate)?
    else {
        return Ok(None);
    };
    let Some(max_rows) = limit
        .checked_add(offset.unwrap_or(0))
        .and_then(|count| usize::try_from(count).ok())
    else {
        return Ok(None);
    };
    let Some(rows) = crate::executor::dml::scan_primary_key_from(
        txn,
        catalog,
        table_meta,
        &lower_bound,
        inclusive,
        max_rows,
    )?
    else {
        return Ok(None);
    };
    let schema = table_meta.columns.clone();
    let scan = iterator::VecIterator::new(rows, schema.clone());
    let filter = FilterIterator::new(scan, predicate.clone());
    let iter = LimitIterator::new(filter, Some(*limit), *offset);
    Ok(Some((Box::new(iter), projection.clone(), schema)))
}

fn build_iterator_pipeline_with_outer<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
    outer: Option<&Row>,
    context: &QueryExecutionContext,
) -> Result<(
    Box<dyn RowIterator>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
)> {
    if outer.is_none()
        && let Some(result) = build_fts_limit(txn, catalog, &plan, memory, context)?
    {
        return Ok(result);
    }
    if outer.is_none()
        && (context.statement_subqueries.is_none() || !subquery::plan_contains_subquery(&plan))
        && let Some(result) = build_primary_key_ordered_limit(txn, catalog, &plan)?
    {
        diagnostic_choice("ordered_limit_primary_key");
        return Ok(result);
    }
    match plan {
        LogicalPlan::RecursiveReference { name, schema } => {
            let table = context.recursive_tables.get(&name).ok_or_else(|| {
                ExecutorError::InvalidOperation {
                    operation: "recursive common table expression".into(),
                    reason: format!("working table '{name}' is not active"),
                }
            })?;
            if table.schema.len() != schema.len()
                || table.schema.iter().zip(&schema).any(|(left, right)| {
                    left.name != right.name || left.data_type != right.data_type
                })
            {
                return Err(ExecutorError::InvalidOperation {
                    operation: "recursive common table expression".into(),
                    reason: format!("working table '{name}' schema changed during evaluation"),
                });
            }
            let rows = table
                .rows
                .iter()
                .cloned()
                .enumerate()
                .map(|(index, values)| Row::new(index as u64, values))
                .collect();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            Ok((
                Box::new(iterator::VecIterator::new(rows, schema.clone())),
                projection,
                schema,
            ))
        }
        LogicalPlan::RecursiveCte {
            name,
            anchor,
            recursive_term,
            union_all,
            schema,
            limits,
        } => {
            let result = execute_recursive_cte_result(
                txn,
                catalog,
                context,
                outer,
                memory,
                RecursiveCteExecution {
                    name,
                    anchor: *anchor,
                    recursive_term: *recursive_term,
                    union_all,
                    schema,
                    limits,
                },
            )?;
            Ok(materialize_query_result(result))
        }
        LogicalPlan::Scan { table, projection } => {
            if table == LITERAL_TABLE {
                let schema = Vec::new();
                let rows = vec![Row::new(0, Vec::new())];
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let table_meta = catalog
                .get_table(&table)
                .cloned()
                .ok_or_else(|| ExecutorError::TableNotFound(table.clone()))?;

            if table_meta.storage_options.storage_type == StorageType::Columnar {
                let columnar_scan = columnar_scan::build_columnar_scan(&table_meta, &projection);
                let rows = columnar_scan::execute_columnar_scan(txn, &table_meta, &columnar_scan)?;
                let schema = table_meta.columns.clone();
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }

            // TODO: 現状は Scan で一度全件をメモリに載せてから iterator に渡しています。
            // 将来ストリーミングを徹底する場合は、ScanIterator を活用できるよう
            // トランザクションのライフタイム設計を見直すとよいです。
            let scan_started = diagnostic_start();
            let rows = scan::execute_scan(txn, &table_meta)?;
            diagnostic_stage("query_row_scan", scan_started);
            let schema = table_meta.columns.clone();

            // Wrap in VecIterator for consistent iterator-based processing
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Values { rows, schema } => {
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            let iterator = iterator::ValuesIterator::new(rows, schema.clone(), outer);
            Ok((Box::new(iterator), projection, schema))
        }
        LogicalPlan::Filter { input, predicate } => {
            if let LogicalPlan::Scan { table, .. } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Columnar
            {
                // Columnar filter fusion evaluates the predicate inside the
                // scan, which resolves every column index against the scanned
                // table. A correlated predicate also carries outer-row indexes
                // past that width, and a subquery predicate needs transaction
                // access the scan does not have, so both are evaluated here
                // over a scan widened to the local columns they read
                // (issue #151, D15).
                let evaluated_here = outer.is_some() || subquery::contains_subquery(&predicate);
                // Move boxed subqueries into the returned pipeline so their
                // identities stay valid throughout projection evaluation.
                let LogicalPlan::Scan { projection, .. } = *input else {
                    unreachable!()
                };
                let schema = table_meta.columns.clone();
                let columnar_scan = if evaluated_here {
                    columnar_scan::build_columnar_scan_for_external_filter(
                        table_meta,
                        projection.clone(),
                        &predicate,
                    )
                } else {
                    columnar_scan::build_columnar_scan_for_filter(
                        table_meta,
                        projection.clone(),
                        &predicate,
                    )
                };
                let rows = columnar_scan::execute_columnar_scan(txn, table_meta, &columnar_scan)?;
                if !evaluated_here {
                    let iter = iterator::VecIterator::new(rows, schema.clone());
                    return Ok((Box::new(iter), projection, schema));
                }
                let mut kept = Vec::new();
                for row in rows {
                    let eval_row = combine_outer_for_eval(&row, outer);
                    if let SqlValue::Boolean(true) =
                        subquery::evaluate_expr_with_subqueries_with_context(
                            txn, catalog, &predicate, &eval_row, context,
                        )?
                    {
                        kept.push(row);
                    }
                }
                let iter = iterator::VecIterator::new(kept, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            if outer.is_none()
                && !subquery::contains_subquery(&predicate)
                && let LogicalPlan::Scan {
                    table, projection, ..
                } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Row
                && let Some((column, index_predicate)) = index_predicate(&predicate, table_meta)
                && let Some(index) = matching_btree_index(catalog, table, column)
            {
                let schema = table_meta.columns.clone();
                let outcome = execute_index_scan(txn, table_meta, &index, index_predicate, memory)?;
                let probe_id = context
                    .btree_probe_ids
                    .get(&(input.as_ref() as *const LogicalPlan as usize))
                    .copied();
                btree::record(table, &index.name, &predicate, &outcome, probe_id);
                if let btree::IndexScanOutcome::Rows { rows, .. } = outcome {
                    diagnostic_choice("filter_btree_index");
                    let input_iter = iterator::VecIterator::new(rows, schema.clone());
                    let filter_iter = FilterIterator::new(input_iter, predicate);
                    return Ok((Box::new(filter_iter), projection.clone(), schema));
                }
                diagnostic_choice("filter_btree_fallback");
            }
            if outer.is_none()
                && !subquery::contains_subquery(&predicate)
                && let LogicalPlan::Scan { table, .. } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && let Some(rows) = (crate::executor::dml::lookup_primary_key_equality(
                    txn, catalog, table_meta, &predicate,
                )?)
                .or(crate::executor::dml::lookup_fts_match(
                    txn, catalog, table_meta, &predicate,
                )?)
            {
                let schema = table_meta.columns.clone();
                let iter = iterator::VecIterator::new(rows, schema.clone());
                let LogicalPlan::Scan { projection, .. } = *input else {
                    unreachable!()
                };
                return Ok((
                    Box::new(FilterIterator::new(iter, predicate)),
                    projection,
                    schema,
                ));
            }
            let (mut input_iter, projection, schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            if outer.is_some() || subquery::contains_subquery(&predicate) {
                let mut rows = Vec::new();
                while let Some(result) = input_iter.next_row() {
                    let row = result?;
                    let eval_row = combine_outer_for_eval(&row, outer);
                    if let SqlValue::Boolean(true) =
                        subquery::evaluate_expr_with_subqueries_with_context(
                            txn, catalog, &predicate, &eval_row, context,
                        )?
                    {
                        rows.push(row);
                    }
                }
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let filter_iter = FilterIterator::new(input_iter, predicate);
            Ok((Box::new(filter_iter), projection, schema))
        }
        LogicalPlan::Project { input, projection } => {
            let input_result =
                execute_query_result_with_context(txn, catalog, *input, outer, memory, context)?;
            if let Projection::All(names) = &projection
                && names.iter().map(String::as_str).eq(input_result
                    .columns
                    .iter()
                    .map(|column| column.name.as_str()))
            {
                return Ok(materialize_query_result(input_result));
            }
            let (mut input_iter, _input_projection, schema) =
                materialize_query_result(input_result);
            let mut rows = Vec::new();
            while let Some(result) = input_iter.next_row() {
                rows.push(result?);
            }
            drop(input_iter);
            let projected = execute_project_with_subqueries(
                txn,
                catalog,
                rows,
                &projection,
                &schema,
                outer,
                context,
            )?;
            let output_schema = projected
                .columns
                .iter()
                .map(|col| crate::catalog::ColumnMetadata::new(&col.name, col.data_type.clone()))
                .collect::<Vec<_>>();
            let rows = projected
                .rows
                .into_iter()
                .enumerate()
                .map(|(idx, values)| Row::new(idx as u64, values))
                .collect::<Vec<_>>();
            let output_projection =
                Projection::All(output_schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, output_schema.clone());
            Ok((Box::new(iter), output_projection, output_schema))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            using: _,
        } => {
            let (mut left_iter, _left_projection, left_schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *left, memory, outer, context)?;
            let (mut right_iter, _right_projection, right_schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *right, memory, outer, context)?;
            let mut left_rows = Vec::new();
            while let Some(result) = left_iter.next_row() {
                left_rows.push(result?);
            }
            let mut right_rows = Vec::new();
            while let Some(result) = right_iter.next_row() {
                right_rows.push(result?);
            }
            let left_width = left_schema.len();
            let right_width = right_schema.len();
            let rows = join::execute_join_with_widths(
                left_rows,
                right_rows,
                join_type,
                condition.as_ref(),
                left_width,
                right_width,
            )?;
            let mut schema = left_schema;
            schema.extend(right_schema);
            let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::LateralJoin {
            left,
            right,
            join_type,
            condition,
            right_schema,
        } => {
            let (mut left_iter, _left_projection, left_schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *left, memory, outer, context)?;
            let mut left_rows = Vec::new();
            while let Some(result) = left_iter.next_row() {
                left_rows.push(result?);
            }
            drop(left_iter);
            let rows = execute_lateral_join(
                txn,
                catalog,
                left_rows,
                &right,
                join_type,
                condition.as_ref(),
                right_schema.len(),
                outer,
                memory,
                context,
            )?;
            let mut schema = left_schema;
            schema.extend(right_schema);
            let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((Box::new(iter), projection, schema))
        }
        ref table_function @ LogicalPlan::TableFunction { ref schema, .. } => {
            let rows =
                execute_table_function(txn, catalog, table_function, outer, memory, context, None)?;
            let schema = schema.clone();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Aggregate {
            input,
            group_keys,
            aggregates,
            having,
            projection,
            grouping_sets,
        } => {
            let (input_iter, _projection, input_schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            // A correlated group key, aggregate argument, aggregate FILTER
            // predicate or aggregate-local ORDER BY key addresses the outer
            // row past the input width, so widen the input once (D16). The
            // aggregate output is the group-key/aggregate schema, so no
            // narrowing is needed afterwards.
            let input_iter: Box<dyn RowIterator> = match outer {
                Some(outer_row) => {
                    let rows = widen_rows_with_outer(input_iter, outer_row)?;
                    Box::new(iterator::VecIterator::new(rows, input_schema))
                }
                None => input_iter,
            };
            let mut schema = aggregate::build_aggregate_schema(&group_keys, &aggregates);
            if grouping_sets.is_some() {
                schema.push(crate::catalog::ColumnMetadata::new(
                    crate::planner::GROUPING_ID_COLUMN,
                    crate::planner::ResolvedType::BigInt,
                ));
            }
            // GROUPING SETS runs single-pass on AggregateIterator only
            // (issue #149, D9): spill/streaming and parallel execution are
            // mask-unaware and stay on the grouping_sets == None path.
            if grouping_sets.is_none()
                && let Some(policy) = memory
                && policy.spill_directory().is_some()
            {
                if group_keys.is_empty() {
                    diagnostic_choice("aggregate_streaming_global");
                    let iter = aggregate::StreamingAggregateIterator::new(
                        input_iter,
                        group_keys,
                        aggregates,
                        having,
                        schema.clone(),
                    );
                    return Ok((Box::new(iter), projection, schema));
                }
                diagnostic_choice("aggregate_streaming_grouped");
                let order_by = group_keys
                    .iter()
                    .cloned()
                    .map(|expr| SortExpr {
                        expr,
                        asc: true,
                        nulls_first: false,
                    })
                    .collect::<Vec<_>>();
                let sort_iter =
                    SortIterator::new_with_policy(input_iter, &order_by, Some(policy.clone()))?;
                let iter = aggregate::StreamingAggregateIterator::new(
                    Box::new(sort_iter),
                    group_keys,
                    aggregates,
                    having,
                    schema.clone(),
                );
                return Ok((Box::new(iter), projection, schema));
            }

            let parallelism = std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1);
            if grouping_sets.is_none()
                && !aggregate::should_use_single_for_parallel(parallelism, &aggregates)
            {
                diagnostic_choice("aggregate_parallel");
                let aggregate_started = diagnostic_start();
                let rows = aggregate::execute_parallel_aggregate_rows_with_policy(
                    input_iter,
                    group_keys,
                    aggregates,
                    having,
                    schema.clone(),
                    parallelism,
                    memory.cloned(),
                    1_000_000,
                )?;
                diagnostic_stage("aggregate_parallel_build", aggregate_started);
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }

            diagnostic_choice("aggregate_iterator");

            let mut iter = aggregate::AggregateIterator::new(
                input_iter,
                group_keys,
                aggregates,
                having,
                schema.clone(),
            )
            .with_grouping_sets(grouping_sets);
            if let Some(policy) = memory {
                iter = iter.with_memory_policy(Some(policy.clone()));
            }
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Window { input, windows } => {
            let (input_iter, _projection, input_schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            // A correlated PARTITION BY / ORDER BY key addresses the outer row
            // past the input width (D16). The window iterator appends its
            // results after the whole input row, so the outer values are cut
            // back out of the middle and the declared schema stays
            // `input columns + window columns`.
            if let Some(outer_row) = outer {
                let inner_width = input_schema.len();
                let outer_width = outer_row.len();
                let mut wide_schema = input_schema.clone();
                wide_schema.extend((0..outer_width).map(|index| {
                    crate::catalog::ColumnMetadata::new(
                        format!("__outer_{index}"),
                        crate::planner::ResolvedType::Text,
                    )
                }));
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, wide_schema.clone());
                let window_iter = window::WindowIterator::new(wide_iter, windows, memory)?;
                let mut schema = input_schema;
                schema.extend_from_slice(&window_iter.schema()[wide_schema.len()..]);
                let rows = drain_rows(Box::new(window_iter))?
                    .into_iter()
                    .map(|mut row| {
                        let end = (inner_width + outer_width).min(row.values.len());
                        row.values.drain(inner_width.min(end)..end);
                        row
                    })
                    .collect::<Vec<_>>();
                let projection =
                    Projection::All(schema.iter().map(|column| column.name.clone()).collect());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let iter = window::WindowIterator::new(input_iter, windows, memory)?;
            let schema = iter.schema().to_vec();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::SetOperation {
            left,
            right,
            operator,
            all,
        } => {
            let left_result =
                execute_query_result_with_context(txn, catalog, *left, outer, memory, context)?;
            let right_result =
                execute_query_result_with_context(txn, catalog, *right, outer, memory, context)?;
            let rows = execute_set_operation(operator, all, left_result.rows, right_result.rows)?;
            let schema = left_result
                .columns
                .iter()
                .map(|column| {
                    crate::catalog::ColumnMetadata::new(&column.name, column.data_type.clone())
                })
                .collect::<Vec<_>>();
            let projection = Projection::All(
                left_result
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
            );
            let rows = rows
                .into_iter()
                .enumerate()
                .map(|(index, values)| Row::new(index as u64, values))
                .collect();
            Ok((
                Box::new(iterator::VecIterator::new(rows, schema.clone())),
                projection,
                schema,
            ))
        }
        LogicalPlan::Sort { input, order_by } => {
            let (input_iter, projection, schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            // A correlated sort key addresses the outer row past the input
            // width, so sort over widened rows and narrow the output back to
            // the operator's own width (D16).
            if let Some(outer_row) = outer {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let sort_iter = if let Some(policy) = memory {
                    SortIterator::new_with_policy(wide_iter, &order_by, Some(policy.clone()))?
                } else {
                    SortIterator::new(wide_iter, &order_by)?
                };
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(sort_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let sort_iter = if let Some(policy) = memory {
                SortIterator::new_with_policy(input_iter, &order_by, Some(policy.clone()))?
            } else {
                SortIterator::new(input_iter, &order_by)?
            };
            Ok((Box::new(sort_iter), projection, schema))
        }
        LogicalPlan::DistinctOn {
            input,
            key_count,
            order_by,
        } => {
            let (input_iter, projection, schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            if let Some(outer_row) = outer {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let distinct_iter =
                    DistinctOnIterator::new(wide_iter, &order_by, key_count, memory.cloned())?;
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(distinct_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let distinct_iter =
                DistinctOnIterator::new(input_iter, &order_by, key_count, memory.cloned())?;
            Ok((Box::new(distinct_iter), projection, schema))
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            ties,
            ..
        } => {
            let (input_iter, projection, schema) =
                build_iterator_pipeline_with_outer(txn, catalog, *input, memory, outer, context)?;
            // Only WITH TIES evaluates expressions here, so a plain
            // LIMIT/OFFSET needs no widening even when correlated (D16).
            if let (Some(outer_row), Some(tie_keys)) = (outer, ties.as_ref()) {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let limit_iter =
                    LimitIterator::with_ties(wide_iter, limit, offset, tie_keys.clone());
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(limit_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let limit_iter = match ties {
                Some(tie_keys) => LimitIterator::with_ties(input_iter, limit, offset, tie_keys),
                None => LimitIterator::new(input_iter, limit, offset),
            };
            Ok((Box::new(limit_iter), projection, schema))
        }
        other => Err(ExecutorError::UnsupportedOperation(format!(
            "unsupported query plan: {other:?}"
        ))),
    }
}

/// Build a streaming iterator pipeline from a logical plan (FR-7).
///
/// This version uses `ScanIterator` for row-based tables to enable true
/// streaming without materializing all rows upfront. The returned iterator
/// has lifetime `'a` tied to the transaction borrow.
///
/// # Limitations
///
/// - Columnar storage still materializes rows (uses VecIterator)
/// - Sort operations materialize all input rows
/// - KNN queries are not supported (use `build_iterator_pipeline` instead)
pub fn build_streaming_pipeline<
    'a,
    'txn: 'a,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &'a mut T,
    catalog: &C,
    plan: LogicalPlan,
) -> Result<(
    Box<dyn RowIterator + 'a>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
)> {
    build_streaming_pipeline_with_policy(txn, catalog, plan, None)
}

pub fn build_streaming_pipeline_with_policy<
    'a,
    'txn: 'a,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &'a mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
) -> Result<(
    Box<dyn RowIterator + 'a>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
)> {
    // Subqueries need transaction access during evaluation, which streaming
    // iterators borrow exclusively. Execute through the materializing path
    // (the same one used by `execute_query`) so results are identical to the
    // non-streaming API instead of failing or silently dropping rows
    // (GitHub issues #23 / #24).
    if subquery::plan_contains_subquery(&plan)
        || plan_contains_recursive_cte(&plan)
        || plan_contains_lateral(&plan)
    {
        let result = execute_query_result_with_outer_and_policy(txn, catalog, plan, None, memory)?;
        return Ok(materialize_query_result(result));
    }

    match plan {
        LogicalPlan::SetOperation {
            left,
            right,
            operator,
            all,
        } => build_streaming_set_operation(txn, catalog, *left, *right, operator, all, memory),
        other => build_streaming_pipeline_inner(txn, catalog, other, memory),
    }
}

fn build_streaming_set_operation<
    'a,
    'txn: 'a,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &'a mut T,
    catalog: &C,
    left: LogicalPlan,
    right: LogicalPlan,
    operator: SetOperator,
    all: bool,
    memory: Option<&MemoryPolicy>,
) -> Result<(
    Box<dyn RowIterator + 'a>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
)> {
    let (mut left_iter, left_projection, left_schema) =
        build_streaming_pipeline_with_policy(txn, catalog, left, memory)?;
    let mut left_rows = Vec::new();
    while let Some(result) = left_iter.next_row() {
        left_rows.push(result?);
    }
    drop(left_iter);
    let left_result = project::execute_project(left_rows, &left_projection, &left_schema)?;

    let (mut right_iter, right_projection, right_schema) =
        build_streaming_pipeline_with_policy(txn, catalog, right, memory)?;
    let mut right_rows = Vec::new();
    while let Some(result) = right_iter.next_row() {
        right_rows.push(result?);
    }
    let right_result = project::execute_project(right_rows, &right_projection, &right_schema)?;

    let rows = execute_set_operation(operator, all, left_result.rows, right_result.rows)?;
    let schema = left_result
        .columns
        .iter()
        .map(|column| crate::catalog::ColumnMetadata::new(&column.name, column.data_type.clone()))
        .collect::<Vec<_>>();
    let projection = Projection::All(
        left_result
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
    );
    let rows = rows
        .into_iter()
        .enumerate()
        .map(|(index, values)| Row::new(index as u64, values))
        .collect();
    Ok((
        Box::new(iterator::VecIterator::new(rows, schema.clone())),
        projection,
        schema,
    ))
}

fn execute_set_operation(
    operator: SetOperator,
    all: bool,
    mut left: Vec<Vec<SqlValue>>,
    right: Vec<Vec<SqlValue>>,
) -> Result<Vec<Vec<SqlValue>>> {
    if all {
        match operator {
            SetOperator::Union => {
                left.extend(right);
                return Ok(left);
            }
            SetOperator::Intersect | SetOperator::Except => {
                let mut right_counts = HashMap::<Vec<u8>, usize>::new();
                for row in right {
                    *right_counts
                        .entry(aggregate::encode_group_key(&row)?)
                        .or_default() += 1;
                }
                let mut output = Vec::new();
                for row in left {
                    let key = aggregate::encode_group_key(&row)?;
                    let remaining = right_counts.entry(key).or_default();
                    if *remaining > 0 {
                        *remaining -= 1;
                        if operator == SetOperator::Intersect {
                            output.push(row);
                        }
                    } else if operator == SetOperator::Except {
                        output.push(row);
                    }
                }
                return Ok(output);
            }
        }
    }

    let right_keys = right
        .iter()
        .map(|row| aggregate::encode_group_key(row))
        .collect::<Result<HashSet<_>>>()?;
    let mut seen = HashSet::new();
    let mut output = Vec::new();
    match operator {
        SetOperator::Union => {
            for row in left.into_iter().chain(right) {
                if seen.insert(aggregate::encode_group_key(&row)?) {
                    output.push(row);
                }
            }
        }
        SetOperator::Intersect => {
            for row in left {
                let key = aggregate::encode_group_key(&row)?;
                if right_keys.contains(&key) && seen.insert(key) {
                    output.push(row);
                }
            }
        }
        SetOperator::Except => {
            for row in left {
                let key = aggregate::encode_group_key(&row)?;
                if !right_keys.contains(&key) && seen.insert(key) {
                    output.push(row);
                }
            }
        }
    }
    Ok(output)
}

/// Inner implementation of streaming pipeline builder.
fn build_streaming_pipeline_inner<
    'a,
    'txn: 'a,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &'a mut T,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
) -> Result<(
    Box<dyn RowIterator + 'a>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
)> {
    match plan {
        LogicalPlan::Scan { table, projection } => {
            if table == LITERAL_TABLE {
                let schema = Vec::new();
                let rows = vec![Row::new(0, Vec::new())];
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }
            let table_meta = catalog
                .get_table(&table)
                .cloned()
                .ok_or_else(|| ExecutorError::TableNotFound(table.clone()))?;

            if table_meta.storage_options.storage_type == StorageType::Columnar {
                // Columnar storage: use ColumnarScanIterator for FR-7 streaming
                let columnar_scan = columnar_scan::build_columnar_scan(&table_meta, &projection);
                let schema = table_meta.columns.clone();
                let iter =
                    columnar_scan::create_columnar_scan_iterator(txn, &table_meta, &columnar_scan)?;
                return Ok((Box::new(iter), projection, schema));
            }

            // Row-based storage: use ScanIterator for true streaming (FR-7)
            let schema = table_meta.columns.clone();
            let scan_iter = scan::create_scan_iterator(txn, &table_meta)?;
            Ok((Box::new(scan_iter), projection, schema))
        }
        LogicalPlan::Values { rows, schema } => {
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            let iterator = iterator::ValuesIterator::new(rows, schema.clone(), None);
            Ok((Box::new(iterator), projection, schema))
        }
        LogicalPlan::Filter { input, predicate } => {
            if let LogicalPlan::Scan { table, projection } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Columnar
            {
                // Columnar storage with filter: use ColumnarScanIterator for FR-7 streaming
                let columnar_scan = columnar_scan::build_columnar_scan_for_filter(
                    table_meta,
                    projection.clone(),
                    &predicate,
                );
                let schema = table_meta.columns.clone();
                let iter =
                    columnar_scan::create_columnar_scan_iterator(txn, table_meta, &columnar_scan)?;
                return Ok((Box::new(iter), projection.clone(), schema));
            }
            if !subquery::contains_subquery(&predicate)
                && let LogicalPlan::Scan { table, projection } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && let Some(rows) = (crate::executor::dml::lookup_primary_key_equality(
                    txn, catalog, table_meta, &predicate,
                )?)
                .or(crate::executor::dml::lookup_fts_match(
                    txn, catalog, table_meta, &predicate,
                )?)
            {
                let schema = table_meta.columns.clone();
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((
                    Box::new(FilterIterator::new(iter, predicate)),
                    projection.clone(),
                    schema,
                ));
            }
            let (input_iter, projection, schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let filter_iter = FilterIterator::new(input_iter, predicate);
            Ok((Box::new(filter_iter), projection, schema))
        }
        LogicalPlan::Project { input, projection } => {
            let (mut input_iter, _input_projection, schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let mut rows = Vec::new();
            while let Some(result) = input_iter.next_row() {
                rows.push(result?);
            }
            drop(input_iter);
            let projected = project::execute_project(rows, &projection, &schema)?;
            let output_schema = projected
                .columns
                .iter()
                .map(|col| crate::catalog::ColumnMetadata::new(&col.name, col.data_type.clone()))
                .collect::<Vec<_>>();
            let rows = projected
                .rows
                .into_iter()
                .enumerate()
                .map(|(idx, values)| Row::new(idx as u64, values))
                .collect::<Vec<_>>();
            let output_projection =
                Projection::All(output_schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, output_schema.clone());
            Ok((Box::new(iter), output_projection, output_schema))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            using: _,
        } => {
            let (mut left_iter, _left_projection, left_schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *left, memory)?;
            let mut left_rows = Vec::new();
            while let Some(result) = left_iter.next_row() {
                left_rows.push(result?);
            }
            drop(left_iter);
            let (mut right_iter, _right_projection, right_schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *right, memory)?;
            let mut right_rows = Vec::new();
            while let Some(result) = right_iter.next_row() {
                right_rows.push(result?);
            }
            let rows = join::execute_join_with_widths(
                left_rows,
                right_rows,
                join_type,
                condition.as_ref(),
                left_schema.len(),
                right_schema.len(),
            )?;
            let mut schema = left_schema;
            schema.extend(right_schema);
            let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Aggregate {
            input,
            group_keys,
            aggregates,
            having,
            projection,
            grouping_sets,
        } => {
            let (input_iter, _projection, _schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let mut schema = aggregate::build_aggregate_schema(&group_keys, &aggregates);
            if grouping_sets.is_some() {
                schema.push(crate::catalog::ColumnMetadata::new(
                    crate::planner::GROUPING_ID_COLUMN,
                    crate::planner::ResolvedType::BigInt,
                ));
            }
            // Same single-pass gate as the materialized pipeline (D9).
            if grouping_sets.is_none()
                && let Some(policy) = memory
                && policy.spill_directory().is_some()
            {
                if group_keys.is_empty() {
                    let iter = aggregate::StreamingAggregateIterator::new(
                        input_iter,
                        group_keys,
                        aggregates,
                        having,
                        schema.clone(),
                    );
                    return Ok((Box::new(iter), projection, schema));
                }
                let order_by = group_keys
                    .iter()
                    .cloned()
                    .map(|expr| SortExpr {
                        expr,
                        asc: true,
                        nulls_first: false,
                    })
                    .collect::<Vec<_>>();
                let sort_iter =
                    SortIterator::new_with_policy(input_iter, &order_by, Some(policy.clone()))?;
                let iter = aggregate::StreamingAggregateIterator::new(
                    Box::new(sort_iter),
                    group_keys,
                    aggregates,
                    having,
                    schema.clone(),
                );
                return Ok((Box::new(iter), projection, schema));
            }

            let parallelism = std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1);
            if grouping_sets.is_none()
                && !aggregate::should_use_single_for_parallel(parallelism, &aggregates)
            {
                let rows = aggregate::execute_parallel_aggregate_rows_with_policy(
                    input_iter,
                    group_keys,
                    aggregates,
                    having,
                    schema.clone(),
                    parallelism,
                    memory.cloned(),
                    1_000_000,
                )?;
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema));
            }

            let mut iter = aggregate::AggregateIterator::new(
                input_iter,
                group_keys,
                aggregates,
                having,
                schema.clone(),
            )
            .with_grouping_sets(grouping_sets);
            if let Some(policy) = memory {
                iter = iter.with_memory_policy(Some(policy.clone()));
            }
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Window { input, windows } => {
            let (input_iter, _projection, _schema) =
                build_streaming_pipeline_inner(txn, catalog, *input, memory)?;
            let iter = window::WindowIterator::new(input_iter, windows, memory)?;
            let schema = iter.schema().to_vec();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            Ok((Box::new(iter), projection, schema))
        }
        LogicalPlan::Sort { input, order_by } => {
            let (input_iter, projection, schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let sort_iter = if let Some(policy) = memory {
                SortIterator::new_with_policy(input_iter, &order_by, Some(policy.clone()))?
            } else {
                SortIterator::new(input_iter, &order_by)?
            };
            Ok((Box::new(sort_iter), projection, schema))
        }
        LogicalPlan::DistinctOn {
            input,
            key_count,
            order_by,
        } => {
            let (input_iter, projection, schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let distinct_iter =
                DistinctOnIterator::new(input_iter, &order_by, key_count, memory.cloned())?;
            Ok((Box::new(distinct_iter), projection, schema))
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            ties,
            ..
        } => {
            let (input_iter, projection, schema) =
                build_streaming_pipeline_with_policy(txn, catalog, *input, memory)?;
            let limit_iter = match ties {
                Some(tie_keys) => LimitIterator::with_ties(input_iter, limit, offset, tie_keys),
                None => LimitIterator::new(input_iter, limit, offset),
            };
            Ok((Box::new(limit_iter), projection, schema))
        }
        other => Err(ExecutorError::UnsupportedOperation(format!(
            "unsupported query plan: {other:?}"
        ))),
    }
}

/// Run a LATERAL join by re-executing the correlated right side per left row.
///
/// The right plan is correlated, so it cannot be materialized once and joined:
/// each left row is supplied as the outer row and the right side is executed
/// again. `right_width` comes from the planned right schema so a LEFT join can
/// pad even when the right side produced nothing.
#[allow(clippy::too_many_arguments)]
fn execute_lateral_join<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    left_rows: Vec<Row>,
    right: &LogicalPlan,
    join_type: crate::planner::JoinType,
    condition: Option<&crate::planner::typed_expr::TypedExpr>,
    right_width: usize,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
) -> Result<Vec<Row>> {
    use crate::planner::JoinType;

    let mut rows = Vec::new();
    let mut row_id = 0u64;
    for left_row in left_rows {
        // The correlated side reads the left row through the outer-row
        // convention shared with correlated subqueries.
        let eval_outer = combine_outer_for_eval(&left_row, outer);
        let cloned_right = right.clone();
        let right_context = context.for_plan_clone(right, &cloned_right);
        let right_result = execute_query_result_with_context(
            txn,
            catalog,
            cloned_right,
            Some(&eval_outer),
            memory,
            &right_context,
        )?;
        let mut matched = false;
        for right_values in right_result.rows {
            let mut values = left_row.values.clone();
            values.extend(right_values);
            let combined = Row::new(row_id, values);
            if let Some(condition) = condition {
                let eval_row = combine_outer_for_eval(&combined, outer);
                let keep = subquery::evaluate_expr_with_subqueries_with_context(
                    txn, catalog, condition, &eval_row, context,
                )?;
                if !matches!(keep, SqlValue::Boolean(true)) {
                    continue;
                }
            }
            matched = true;
            rows.push(combined);
            row_id += 1;
        }
        if !matched && matches!(join_type, JoinType::Left) {
            let mut values = left_row.values.clone();
            values.extend(std::iter::repeat_n(SqlValue::Null, right_width));
            rows.push(Row::new(row_id, values));
            row_id += 1;
        }
    }
    Ok(rows)
}

/// Evaluate a FROM-clause table function.
///
/// Arguments are evaluated against the outer row alone: the node has no input
/// of its own, so its expression indexes address the outer row directly.
fn execute_table_function<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
    fts_window: Option<FtsWindow>,
) -> Result<Vec<Row>> {
    use crate::planner::TableFunctionKind;

    let LogicalPlan::TableFunction {
        function,
        args,
        schema,
        parquet_source,
    } = plan
    else {
        unreachable!("table function execution requires a table function plan");
    };
    let function = *function;
    let empty = Row::new(0, Vec::new());
    let eval_row = combine_outer_for_eval(&empty, outer);
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        values.push(subquery::evaluate_expr_with_subqueries_with_context(
            txn, catalog, arg, &eval_row, context,
        )?);
    }

    match function {
        TableFunctionKind::Unnest | TableFunctionKind::UnnestWithOrdinality => {
            let Some(argument) = values.into_iter().next() else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "UNNEST".into(),
                    reason: "UNNEST requires exactly one argument".into(),
                });
            };
            match argument {
                // A NULL argument yields no rows, as it does in PostgreSQL.
                SqlValue::Null => Ok(Vec::new()),
                SqlValue::Vector(elements) => Ok(elements
                    .into_iter()
                    .enumerate()
                    .map(|(index, element)| {
                        let mut values = vec![SqlValue::Float(element)];
                        if function == TableFunctionKind::UnnestWithOrdinality {
                            values.push(SqlValue::BigInt(index as i64 + 1));
                        }
                        Row::new(index as u64, values)
                    })
                    .collect()),
                SqlValue::Array(elements) => Ok(elements
                    .into_iter()
                    .enumerate()
                    .map(|(index, element)| {
                        let mut values = vec![element];
                        if function == TableFunctionKind::UnnestWithOrdinality {
                            values.push(SqlValue::BigInt(index as i64 + 1));
                        }
                        Row::new(index as u64, values)
                    })
                    .collect()),
                other => Err(ExecutorError::InvalidOperation {
                    operation: "UNNEST".into(),
                    reason: format!(
                        "UNNEST requires an ARRAY or VECTOR argument, found {}",
                        other.type_name()
                    ),
                }),
            }
        }
        TableFunctionKind::GenerateSeries => {
            if matches!(values.first(), Some(SqlValue::Timestamp(_)))
                || matches!(values.get(1), Some(SqlValue::Timestamp(_)))
                || matches!(values.get(2), Some(SqlValue::Interval { .. }))
            {
                generate_timestamp_series(&values)
            } else {
                generate_integer_series(&values)
            }
        }
        TableFunctionKind::JsonEach | TableFunctionKind::JsonTree => {
            crate::executor::evaluator::json::table_rows(function.name(), &values).map(|rows| {
                rows.into_iter()
                    .enumerate()
                    .map(|(index, values)| Row::new(index as u64, values))
                    .collect()
            })
        }
        TableFunctionKind::FtsSearch => execute_fts_search(txn, catalog, &values, fts_window),
        TableFunctionKind::ReadParquet => {
            let Some(SqlValue::Text(path)) = values.first() else {
                return Err(ExecutorError::InvalidOperation {
                    operation: "READ_PARQUET".into(),
                    reason: "requires a TEXT path".into(),
                });
            };
            parquet_source
                .as_ref()
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "READ_PARQUET".into(),
                    reason: "planned input is missing".into(),
                })?
                .read(path, schema, context.copy_security.as_ref(), memory)
                .map(|rows| {
                    rows.into_iter()
                        .enumerate()
                        .map(|(index, values)| Row::new(index as u64, values))
                        .collect()
                })
        }
    }
}

const FTS_MAX_ROWS: usize = 100_000;

#[derive(Clone, Copy)]
struct FtsWindow {
    count: usize,
    rank_desc: bool,
}

/// Only a direct Limit -> [Sort(rank DESC)] -> FTS_SEARCH can reduce
/// materialization here. Filters, joins, WITH TIES and other sort keys
/// retain their ordinary relational evaluation.
fn build_fts_limit<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
) -> Result<Option<Pipeline>> {
    let LogicalPlan::Limit {
        input,
        limit: Some(limit),
        offset,
        ties: None,
        ..
    } = plan
    else {
        return Ok(None);
    };
    let count = limit.saturating_add(offset.unwrap_or(0));
    if count > FTS_MAX_ROWS as u64 {
        return Ok(None);
    }
    let (source, order_by) = match input.as_ref() {
        LogicalPlan::Sort { input, order_by } => (input.as_ref(), order_by.as_slice()),
        source => (source, &[][..]),
    };
    let LogicalPlan::TableFunction {
        function: crate::planner::TableFunctionKind::FtsSearch,
        schema,
        ..
    } = source
    else {
        return Ok(None);
    };
    let rank_desc = match order_by {
        [] => false,
        [key]
            if !key.asc
                && matches!(&key.expr.kind, TypedExprKind::ColumnRef { column_index: 2, column, .. } if column == "rank") =>
        {
            true
        }
        _ => return Ok(None),
    };
    let window = FtsWindow {
        count: count as usize,
        rank_desc,
    };
    let rows = execute_table_function(txn, catalog, source, None, memory, context, Some(window))?;
    let input = iterator::VecIterator::new(rows, schema.clone());
    let input: Box<dyn RowIterator> = if rank_desc {
        // Keep the normal sort policy (including memory accounting) for the finalists.
        Box::new(SortIterator::new_with_policy(
            input,
            order_by,
            memory.cloned(),
        )?)
    } else {
        Box::new(input)
    };
    let projection = Projection::All(schema.iter().map(|column| column.name.clone()).collect());
    Ok(Some((
        Box::new(LimitIterator::new(input, Some(*limit), *offset)),
        projection,
        schema.clone(),
    )))
}

fn execute_fts_search<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    values: &[SqlValue],
    window: Option<FtsWindow>,
) -> Result<Vec<Row>> {
    let argument = |index: usize| match values.get(index) {
        Some(SqlValue::Text(value)) => Ok(value.as_str()),
        Some(value) => Err(ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason: format!("expected TEXT, found {}", value.type_name()),
        }),
        None => Err(ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason: "missing argument".into(),
        }),
    };
    let table_name = argument(0)?;
    let column_name = argument(1)?;
    let query_text = argument(2)?;
    let config = if values.len() == 4 {
        argument(3)?
    } else {
        "simple"
    };
    let table = catalog
        .get_table(table_name)
        .cloned()
        .ok_or_else(|| ExecutorError::TableNotFound(table_name.into()))?;
    let column = table
        .get_column_index(column_name)
        .ok_or_else(|| ExecutorError::ColumnNotFound(column_name.into()))?;
    if table.columns[column].data_type != crate::planner::ResolvedType::Text {
        return Err(ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason: "the searched column must be TEXT".into(),
        });
    }
    let primary_key_indices = table
        .primary_key
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|name| {
            table
                .get_column_index(name)
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "FTS_SEARCH".into(),
                    reason: format!("unknown primary key column '{name}'"),
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let index = catalog
        .get_indexes_for_table(table_name)
        .into_iter()
        .find(|index| {
            matches!(index.method, Some(crate::ast::ddl::IndexMethod::Fts))
                && index.column_indices == [column]
                && crate::executor::fts_bridge::config(index).eq_ignore_ascii_case(config)
        });
    if index.is_some_and(|index| {
        index.get_option("fts_format_version") != Some(crate::fts::INDEX_FORMAT_VERSION)
    }) {
        return Err(ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason: "unsupported or missing FTS index format version".into(),
        });
    }
    let query = crate::fts::parse_tsquery(config, query_text).map_err(|reason| {
        ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason,
        }
    })?;

    let candidates = if let Some(index) = index {
        crate::executor::fts_bridge::lookup_query(txn, index, &query)?
    } else {
        None
    };

    let mut output = Vec::new();
    // Rank is a finite, nonnegative fraction. Its IEEE bits sort in numeric
    // order. Reverse row id makes the last tied match the first to evict.
    let mut ranked = std::collections::BTreeMap::new();
    let mut start_row_id = 0u64;
    loop {
        let rows = txn.with_table(&table, |storage| {
            storage
                .range_scan(start_row_id, u64::MAX)?
                .take(2048)
                .collect::<std::result::Result<Vec<_>, _>>()
        })?;
        if rows.is_empty() {
            break;
        }
        for (row_id, row) in rows {
            start_row_id = row_id.saturating_add(1);
            if candidates
                .as_ref()
                .is_some_and(|ids| !ids.contains(&row_id))
            {
                continue;
            }
            let SqlValue::Text(document) = &row[column] else {
                continue;
            };
            let tokens = crate::fts::tokenize(config, document).map_err(|reason| {
                ExecutorError::InvalidOperation {
                    operation: "FTS_SEARCH".into(),
                    reason,
                }
            })?;
            if !crate::fts::matches_query(&tokens, &query) {
                continue;
            }
            let row_id = i64::try_from(row_id).map_err(|_| ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: "row id exceeds BIGINT".into(),
            })?;
            // Validate every match, including a discarded headline that may exceed
            // the document-size limit after highlighting.
            let headline = crate::fts::headline(config, document, &query).map_err(|reason| {
                ExecutorError::InvalidOperation {
                    operation: "FTS_SEARCH".into(),
                    reason,
                }
            })?;
            if window.is_some_and(|w| w.count == 0 || (!w.rank_desc && output.len() == w.count)) {
                continue;
            }
            let score = crate::fts::rank(&tokens, &query);
            let key = (score.to_bits(), std::cmp::Reverse(row_id));
            if let Some(w) = window
                && w.rank_desc
                && ranked.len() == w.count
            {
                if ranked
                    .first_key_value()
                    .is_some_and(|(worst, _)| *worst >= key)
                {
                    continue;
                }
                ranked.pop_first();
            }
            if output.len() == FTS_MAX_ROWS {
                return Err(ExecutorError::InvalidOperation {
                    operation: "FTS_SEARCH".into(),
                    reason: "result exceeds 100000 rows".into(),
                });
            }
            let mut values = vec![
                SqlValue::BigInt(row_id),
                SqlValue::Text(document.clone()),
                SqlValue::Double(score),
                SqlValue::Text(headline),
            ];
            values.extend(primary_key_indices.iter().map(|index| row[*index].clone()));
            let row = Row::new(row_id as u64, values);
            if window.is_some_and(|w| w.rank_desc) {
                ranked.insert(key, row);
            } else {
                output.push(row);
            }
        }
    }
    output.extend(ranked.into_values().rev());
    Ok(output)
}

const MAX_GENERATED_SERIES_ROWS: usize = 100_000;

fn generate_integer_series(values: &[SqlValue]) -> Result<Vec<Row>> {
    if values.iter().any(SqlValue::is_null) {
        return Ok(Vec::new());
    }
    let integer = |index: usize| match values.get(index) {
        Some(SqlValue::Integer(value)) => Ok(i64::from(*value)),
        Some(SqlValue::BigInt(value)) => Ok(*value),
        Some(value) => Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: format!("expected INTEGER, found {}", value.type_name()),
        }),
        None => Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: "missing argument".into(),
        }),
    };
    let start = integer(0)?;
    let stop = integer(1)?;
    let step = if values.len() == 3 { integer(2)? } else { 1 };
    if step == 0 {
        return Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: "step must not be zero".into(),
        });
    }
    if (step > 0 && start > stop) || (step < 0 && start < stop) {
        return Ok(Vec::new());
    }

    let use_bigint = values
        .iter()
        .any(|value| matches!(value, SqlValue::BigInt(_)));
    let mut rows = Vec::new();
    let mut current = start;
    loop {
        if rows.len() == MAX_GENERATED_SERIES_ROWS {
            return Err(ExecutorError::ResourceExhausted {
                message: format!("GENERATE_SERIES is limited to {MAX_GENERATED_SERIES_ROWS} rows"),
            });
        }
        let value = if use_bigint {
            SqlValue::BigInt(current)
        } else {
            SqlValue::Integer(i32::try_from(current).map_err(|_| {
                ExecutorError::Evaluation(crate::executor::EvaluationError::Overflow)
            })?)
        };
        rows.push(Row::new(rows.len() as u64, vec![value]));
        if current == stop {
            break;
        }
        current = current.checked_add(step).ok_or(ExecutorError::Evaluation(
            crate::executor::EvaluationError::Overflow,
        ))?;
        if (step > 0 && current > stop) || (step < 0 && current < stop) {
            break;
        }
    }
    Ok(rows)
}

fn generate_timestamp_series(values: &[SqlValue]) -> Result<Vec<Row>> {
    if values.iter().any(SqlValue::is_null) {
        return Ok(Vec::new());
    }
    let [
        SqlValue::Timestamp(start),
        SqlValue::Timestamp(stop),
        SqlValue::Interval {
            months,
            days,
            micros,
        },
    ] = values
    else {
        return Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: "expected (TIMESTAMP, TIMESTAMP, INTERVAL)".into(),
        });
    };
    if *months == 0 && *days == 0 && *micros == 0 {
        return Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: "step must not be zero".into(),
        });
    }
    if start == stop {
        return Ok(vec![Row::new(0, vec![SqlValue::Timestamp(*start)])]);
    }

    let advance = |value| -> Result<i64> {
        match crate::executor::evaluator::binary_op::add_timestamp_interval(
            value, *months, *days, *micros,
        )? {
            SqlValue::Timestamp(value) => Ok(value),
            _ => unreachable!("timestamp plus interval returns timestamp"),
        }
    };
    let first_next = advance(*start)?;
    let ascending = first_next > *start;
    if first_next == *start {
        return Err(ExecutorError::InvalidOperation {
            operation: "GENERATE_SERIES".into(),
            reason: "step must advance the timestamp".into(),
        });
    }
    if (ascending && start > stop) || (!ascending && start < stop) {
        return Ok(Vec::new());
    }

    let mut rows = Vec::new();
    let mut current = *start;
    loop {
        if rows.len() == MAX_GENERATED_SERIES_ROWS {
            return Err(ExecutorError::ResourceExhausted {
                message: format!("GENERATE_SERIES is limited to {MAX_GENERATED_SERIES_ROWS} rows"),
            });
        }
        rows.push(Row::new(
            rows.len() as u64,
            vec![SqlValue::Timestamp(current)],
        ));
        if current == *stop {
            break;
        }
        let next = advance(current)?;
        if (ascending && next <= current) || (!ascending && next >= current) {
            return Err(ExecutorError::InvalidOperation {
                operation: "GENERATE_SERIES".into(),
                reason: "step must advance consistently".into(),
            });
        }
        if (ascending && next > *stop) || (!ascending && next < *stop) {
            break;
        }
        current = next;
    }
    Ok(rows)
}

/// Evaluate a typed expression against a row, returning SqlValue.
fn eval_expr(expr: &crate::planner::typed_expr::TypedExpr, row: &Row) -> Result<SqlValue> {
    let ctx = EvalContext::new(&row.values);
    crate::executor::evaluator::evaluate(expr, &ctx)
}

fn combine_outer_for_eval(row: &Row, outer: Option<&Row>) -> Row {
    let Some(outer) = outer else {
        return row.clone();
    };
    let mut values = Vec::with_capacity(row.len() + outer.len());
    values.extend(row.values.clone());
    values.extend(outer.values.clone());
    Row::new(row.row_id, values)
}

/// Materialize an operator's input with the outer row appended to every row.
///
/// The planner addresses a correlated reference as `inner_width + outer_index`
/// (the `combine_outer_for_eval` convention shared with correlated
/// subqueries). Operators that build their own `EvalContext` straight from
/// `row.values` — Aggregate (group keys, aggregate arguments, `FILTER`
/// predicates and aggregate-local `ORDER BY`), Sort, DistinctOn and
/// `LIMIT ... WITH TIES` — would otherwise index past the row and fail with an
/// internal `invalid column reference` (issue #151, D16). Widening the input
/// once makes every one of those indexes resolve without teaching each
/// operator about correlation.
fn widen_rows_with_outer(mut input: Box<dyn RowIterator>, outer: &Row) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    while let Some(result) = input.next_row() {
        rows.push(combine_outer_for_eval(&result?, Some(outer)));
    }
    Ok(rows)
}

/// Undo [`widen_rows_with_outer`] on an operator's output rows.
///
/// Row-preserving operators (Sort, DistinctOn, Limit) emit the widened rows
/// themselves, so the trailing outer values are dropped again before the rows
/// leave the operator and the declared schema keeps matching the row width.
fn narrow_rows_from_outer(rows: Vec<Row>, outer_width: usize) -> Vec<Row> {
    rows.into_iter()
        .map(|mut row| {
            let keep = row.values.len().saturating_sub(outer_width);
            row.values.truncate(keep);
            row
        })
        .collect()
}

fn drain_rows(mut input: Box<dyn RowIterator>) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    while let Some(result) = input.next_row() {
        rows.push(result?);
    }
    Ok(rows)
}

fn execute_project_with_subqueries<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    rows: Vec<Row>,
    projection: &Projection,
    schema: &[crate::catalog::ColumnMetadata],
    outer: Option<&Row>,
    context: &QueryExecutionContext,
) -> Result<QueryResult> {
    match projection {
        Projection::All(_) => project::execute_project(rows, projection, schema),
        Projection::Columns(cols)
            if outer.is_some() || cols.iter().any(|c| subquery::contains_subquery(&c.expr)) =>
        {
            let columns: Vec<_> = cols
                .iter()
                .enumerate()
                .map(|(i, c)| column_info_from_projection(c, i))
                .collect();
            let mut projected_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let eval_row = combine_outer_for_eval(&row, outer);
                let mut values = Vec::with_capacity(cols.len());
                for col in cols {
                    values.push(subquery::evaluate_expr_with_subqueries_with_context(
                        txn, catalog, &col.expr, &eval_row, context,
                    )?);
                }
                projected_rows.push(values);
            }
            Ok(QueryResult::new(columns, projected_rows))
        }
        Projection::Columns(_) => project::execute_project(rows, projection, schema),
    }
}

/// Build column info name using alias fallback.
fn column_name_from_projection(
    projected: &crate::planner::typed_expr::ProjectedColumn,
    idx: usize,
) -> String {
    use crate::planner::typed_expr::TypedExprKind;

    projected
        .alias
        .clone()
        .or_else(|| match &projected.expr.kind {
            TypedExprKind::ColumnRef { column, .. } => Some(column.clone()),
            // A USING/NATURAL common column is planned as
            // COALESCE(left, right); it still names the merged column.
            TypedExprKind::FunctionCall { name, args, .. }
                if name == "coalesce" && !args.is_empty() =>
            {
                let first_column = match &args[0].kind {
                    TypedExprKind::ColumnRef { column, .. } => Some(column),
                    _ => None,
                };
                first_column
                    .filter(|column| {
                        args.iter().all(|arg| {
                            matches!(
                                &arg.kind,
                                TypedExprKind::ColumnRef { column: other, .. } if other == *column
                            )
                        })
                    })
                    .cloned()
            }
            _ => None,
        })
        .unwrap_or_else(|| format!("col_{idx}"))
}

/// Build ColumnInfo from projection.
fn column_info_from_projection(
    projected: &crate::planner::typed_expr::ProjectedColumn,
    idx: usize,
) -> ColumnInfo {
    ColumnInfo::new(
        column_name_from_projection(projected, idx),
        projected.expr.resolved_type.clone(),
    )
}

/// Build ColumnInfo for Projection::All using schema.
fn column_infos_from_all(
    schema: &[crate::catalog::ColumnMetadata],
    names: &[String],
) -> Result<Vec<ColumnInfo>> {
    if names.len() == schema.len() {
        return Ok(names
            .iter()
            .zip(schema)
            .map(|(name, column)| ColumnInfo::new(name.clone(), column.data_type.clone()))
            .collect());
    }
    names
        .iter()
        .map(|name| {
            let col = schema
                .iter()
                .find(|c| &c.name == name)
                .ok_or_else(|| ExecutorError::ColumnNotFound(name.clone()))?;
            Ok(ColumnInfo::new(name.clone(), col.data_type.clone()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ColumnMetadata, MemoryCatalog, TableMetadata};
    use crate::dialect::AlopexDialect;
    use crate::executor::bulk::CopySecurityConfig;
    use crate::executor::ddl::create_table::execute_create_table;
    use crate::executor::{ExecutorError, SpillPolicy};
    use crate::parser::Parser;
    use crate::planner::Planner;
    use crate::planner::typed_expr::{ProjectedColumn, TypedExpr};
    use crate::planner::types::ResolvedType;
    use crate::storage::TxnBridge;
    use alopex_core::kv::memory::MemoryKV;
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;
    use tempfile::tempdir;

    fn text_literal_plan(value: &str) -> LogicalPlan {
        LogicalPlan::Project {
            input: Box::new(LogicalPlan::Scan {
                table: LITERAL_TABLE.into(),
                projection: Projection::All(Vec::new()),
            }),
            projection: Projection::Columns(vec![ProjectedColumn::new(TypedExpr::literal(
                crate::ast::expr::Literal::String(value.into()),
                ResolvedType::Text,
                crate::Span::default(),
            ))]),
        }
    }

    fn write_int_parquet(path: &Path) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![7]))],
        )
        .expect("record batch");
        let mut writer =
            ArrowWriter::try_new(File::create(path).expect("parquet file"), schema, None)
                .expect("parquet writer");
        writer.write(&batch).expect("parquet batch");
        writer.close().expect("parquet close");
    }

    fn plan_without_copy_security(catalog: &MemoryCatalog, sql: &str) -> LogicalPlan {
        let statement = Parser::parse_sql(&AlopexDialect, sql)
            .expect("parse unsecured query")
            .into_iter()
            .next()
            .expect("one statement");
        Planner::new(catalog)
            .plan(&statement)
            .expect("unsecured planner accepts the existing parquet path")
    }

    #[test]
    fn subquery_read_parquet_preserves_copy_security() {
        let temp = tempdir().expect("tempdir");
        let allowed_dir = temp.path().join("allowed");
        std::fs::create_dir(&allowed_dir).expect("allowed directory");
        let outside_file = temp.path().join("outside.parquet");
        write_int_parquet(&outside_file);

        let security = CopySecurityConfig {
            allowed_base_dirs: Some(vec![
                allowed_dir.canonicalize().expect("canonical allowed dir"),
            ]),
            allow_symlinks: false,
        };
        let path = outside_file.display();
        let queries = [
            format!("SELECT (SELECT id FROM read_parquet('{path}'))"),
            format!("SELECT 1 = ANY (SELECT id FROM read_parquet('{path}'))"),
            format!("SELECT COALESCE((SELECT id FROM read_parquet('{path}')), 0)"),
            format!("SELECT IFNULL((SELECT id FROM read_parquet('{path}')), 0)"),
            format!("SELECT -(SELECT id FROM read_parquet('{path}'))"),
            format!("SELECT (SELECT id FROM read_parquet('{path}')) IS NULL"),
        ];
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let catalog = MemoryCatalog::new();
        let mut txn = bridge.begin_write().expect("transaction");

        for sql in queries {
            let plan = plan_without_copy_security(&catalog, &sql);
            let error = execute_query_with_policy_and_copy_security(
                &mut txn,
                &catalog,
                plan,
                None,
                Some(&security),
            )
            .expect_err("secured execution must reject the outside parquet path");
            assert!(
                matches!(error, ExecutorError::PathValidationFailed { .. }),
                "secured subquery must reject the outside parquet path, got: {error}"
            );
        }
    }

    #[test]
    fn execute_query_scan_only_returns_rows() {
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let mut catalog = MemoryCatalog::new();
        let table = TableMetadata::new(
            "users",
            vec![
                ColumnMetadata::new("id", ResolvedType::Integer),
                ColumnMetadata::new("name", ResolvedType::Text),
            ],
        );
        let mut ddl_txn = bridge.begin_write().unwrap();
        execute_create_table(&mut ddl_txn, &mut catalog, table.clone(), vec![], false).unwrap();
        ddl_txn.commit().unwrap();

        let mut txn = bridge.begin_write().unwrap();
        crate::executor::dml::execute_insert(
            &mut txn,
            &catalog,
            "users",
            vec!["id".into(), "name".into()],
            vec![vec![
                TypedExpr::literal(
                    crate::ast::expr::Literal::Number("1".into()),
                    ResolvedType::Integer,
                    crate::Span::default(),
                ),
                TypedExpr::literal(
                    crate::ast::expr::Literal::String("alice".into()),
                    ResolvedType::Text,
                    crate::Span::default(),
                ),
            ]],
        )
        .unwrap();

        let result = execute_query(
            &mut txn,
            &catalog,
            LogicalPlan::scan(
                "users".into(),
                Projection::All(vec!["id".into(), "name".into()]),
            ),
        )
        .unwrap();

        match result {
            ExecutionResult::Query(q) => {
                assert_eq!(q.rows.len(), 1);
                assert_eq!(q.columns.len(), 2);
                assert_eq!(
                    q.rows[0],
                    vec![SqlValue::Integer(1), SqlValue::Text("alice".into())]
                );
            }
            other => panic!("unexpected result {other:?}"),
        }
    }

    #[test]
    fn recursive_cte_accounts_for_reference_clone_high_water() {
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let catalog = MemoryCatalog::new();
        let schema = vec![ColumnMetadata::new("value", ResolvedType::Text)];
        let anchor = text_literal_plan(&"x".repeat(32));
        let recursive_term = LogicalPlan::RecursiveReference {
            name: "memory_cycle".into(),
            schema: schema.clone(),
        };
        let plan = LogicalPlan::RecursiveCte {
            name: "memory_cycle".into(),
            anchor: Box::new(anchor),
            recursive_term: Box::new(recursive_term),
            union_all: false,
            schema,
            limits: RecursiveCteLimits::default(),
        };
        let policy = MemoryPolicy::new(Some(115), SpillPolicy::FailFast);
        let mut txn = bridge.begin_write().unwrap();

        let error = execute_query_with_policy(&mut txn, &catalog, plan, Some(&policy))
            .expect_err("the working table and its iterator clone must both be accounted");

        assert!(
            matches!(&error, ExecutorError::ResourceExhausted { message }
                if message.contains("query memory limit exceeded")),
            "expected recursive materialization to honor the query memory limit, got: {error}"
        );
    }

    #[test]
    fn recursive_cte_enforces_accumulated_row_limit() {
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let catalog = MemoryCatalog::new();
        let schema = vec![ColumnMetadata::new("value", ResolvedType::Text)];
        let anchor = LogicalPlan::SetOperation {
            left: Box::new(text_literal_plan("first")),
            right: Box::new(text_literal_plan("second")),
            operator: SetOperator::Union,
            all: true,
        };
        let plan = LogicalPlan::RecursiveCte {
            name: "bounded".into(),
            anchor: Box::new(anchor),
            recursive_term: Box::new(LogicalPlan::RecursiveReference {
                name: "bounded".into(),
                schema: schema.clone(),
            }),
            union_all: true,
            schema,
            limits: RecursiveCteLimits {
                max_iterations: 10,
                max_rows: 1,
            },
        };
        let mut txn = bridge.begin_write().unwrap();

        let error = execute_query(&mut txn, &catalog, plan)
            .expect_err("the accumulated row limit must be checked before iteration");

        assert!(
            matches!(&error, ExecutorError::ResourceExhausted { message }
                if message.contains("recursive CTE 'bounded' reached row limit 1")),
            "expected a named recursive row-limit error, got: {error}"
        );
    }

    #[test]
    fn recursive_cte_accounts_for_result_before_releasing_working_table() {
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let catalog = MemoryCatalog::new();
        let value = "y".repeat(16);
        let schema = vec![ColumnMetadata::new("value", ResolvedType::Text)];
        let reference = LogicalPlan::RecursiveReference {
            name: "result_overlap".into(),
            schema: schema.clone(),
        };
        let two_literals = LogicalPlan::SetOperation {
            left: Box::new(text_literal_plan(&value)),
            right: Box::new(text_literal_plan(&value)),
            operator: SetOperator::Union,
            all: true,
        };
        let recursive_term = LogicalPlan::SetOperation {
            left: Box::new(reference),
            right: Box::new(two_literals),
            operator: SetOperator::Union,
            all: true,
        };
        let plan = LogicalPlan::RecursiveCte {
            name: "result_overlap".into(),
            anchor: Box::new(text_literal_plan(&value)),
            recursive_term: Box::new(recursive_term),
            union_all: false,
            schema,
            limits: RecursiveCteLimits::default(),
        };
        let policy = MemoryPolicy::new(Some(92), SpillPolicy::FailFast);
        let mut txn = bridge.begin_write().unwrap();

        let error = execute_query_with_policy(&mut txn, &catalog, plan, Some(&policy))
            .expect_err("recursive result must be counted before the working table is released");

        assert!(
            matches!(&error, ExecutorError::ResourceExhausted { message }
                if message.contains("query memory limit exceeded")),
            "expected result/working-table overlap to honor the query memory limit, got: {error}"
        );
    }
}
