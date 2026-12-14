use alopex_core::kv::KVStore;
use alopex_core::sql::stream::ByteSized;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::rc::Rc;

use crate::ast::LITERAL_TABLE;
use crate::ast::expr::BinaryOp;
use crate::catalog::{Catalog, StorageType};
use crate::executor::bulk::CopySecurityConfig;
use crate::executor::evaluator::{EvalContext, evaluate};
use crate::executor::memory::{MemoryPolicy, MemoryTracker, map_core_memory_error};
use crate::executor::{ExecutionResult, ExecutorError, QueryResult, QueryRowIterator, Result};
use crate::planner::logical_plan::{
    LogicalPlan, RecursiveCteLimits, SetOperator, WindowExpr, WindowFunction,
};
use crate::planner::typed_expr::{Projection, SortExpr, TypedExpr, TypedExprKind};
use crate::storage::{SqlTxn, SqlValue};

use super::{ColumnInfo, Row};

type Pipeline<'a> = (
    Box<dyn RowIterator + 'a>,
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
mod fts_scan;
pub(crate) use fts_scan::admitted_headline;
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
use fts_scan::{
    BatchedTableScanIterator, FtsIndexMatchIterator, FtsNeededColumns, FtsSearchIterator,
    LateMaterializeIterator, LateMaterializeSource, SharedTxn,
};
pub use iterator::{
    DistinctOnIterator, FilterIterator, LimitIterator, ProjectIterator, RowIterator, ScanIterator,
    SortIterator, TopNIterator,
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

/// Index candidates for `predicate`, one per column, in conjunct order.
///
/// A conjunction of comparisons on the same column (`id >= a AND id < b`) is
/// narrowed to one range; an equality wins over ranges. The caller keeps the full
/// predicate as a residual filter, so a narrowed candidate only has to be a
/// superset of the matching rows.
fn index_predicates(
    predicate: &crate::planner::typed_expr::TypedExpr,
    table: &crate::catalog::TableMetadata,
) -> Vec<(usize, IndexPredicate)> {
    fn conjuncts<'a>(
        expr: &'a crate::planner::typed_expr::TypedExpr,
        out: &mut Vec<&'a crate::planner::typed_expr::TypedExpr>,
    ) {
        if let TypedExprKind::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } = &expr.kind
        {
            conjuncts(left, out);
            conjuncts(right, out);
        } else {
            out.push(expr);
        }
    }
    // Tighter of two lower (or upper) bounds; `None` when they cannot be ordered.
    fn tighter(a: (SqlValue, bool), b: (SqlValue, bool), lower: bool) -> Option<(SqlValue, bool)> {
        match a.0.partial_cmp(&b.0)? {
            std::cmp::Ordering::Equal => Some((a.0, a.1 && b.1)),
            std::cmp::Ordering::Greater => Some(if lower { a } else { b }),
            std::cmp::Ordering::Less => Some(if lower { b } else { a }),
        }
    }
    let mut parts = Vec::new();
    conjuncts(predicate, &mut parts);
    let mut out: Vec<(usize, IndexPredicate)> = Vec::new();
    for part in parts {
        let Some((column, next)) = index_predicate(part, table) else {
            continue;
        };
        let Some(slot) = out.iter_mut().find(|(c, _)| *c == column) else {
            out.push((column, next));
            continue;
        };
        let merged = match (
            std::mem::replace(&mut slot.1, IndexPredicate::Equality(SqlValue::Null)),
            next,
        ) {
            (eq @ IndexPredicate::Equality(_), _) | (_, eq @ IndexPredicate::Equality(_)) => {
                Some(eq)
            }
            (
                IndexPredicate::Range {
                    start: s1,
                    end: e1,
                    start_inclusive: si1,
                    end_inclusive: ei1,
                },
                IndexPredicate::Range {
                    start: s2,
                    end: e2,
                    start_inclusive: si2,
                    end_inclusive: ei2,
                },
            ) => {
                let start = match (s1, s2) {
                    (Some(a), Some(b)) => tighter((a, si1), (b, si2), true).map(Some),
                    (Some(a), None) => Some(Some((a, si1))),
                    (None, Some(b)) => Some(Some((b, si2))),
                    (None, None) => Some(None),
                };
                let end = match (e1, e2) {
                    (Some(a), Some(b)) => tighter((a, ei1), (b, ei2), false).map(Some),
                    (Some(a), None) => Some(Some((a, ei1))),
                    (None, Some(b)) => Some(Some((b, ei2))),
                    (None, None) => Some(None),
                };
                match (start, end) {
                    (Some(start), Some(end)) => Some(IndexPredicate::Range {
                        start_inclusive: start.as_ref().is_some_and(|s| s.1),
                        start: start.map(|s| s.0),
                        end_inclusive: end.as_ref().is_some_and(|e| e.1),
                        end: end.map(|e| e.0),
                    }),
                    _ => None,
                }
            }
        };
        match merged {
            Some(merged) => slot.1 = merged,
            // Bounds that cannot be ordered: drop the column rather than guess.
            None => {
                let column = slot.0;
                out.retain(|(c, _)| *c != column);
            }
        }
    }
    out
}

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
    if let Some(bounds) = handle_bounds(table_meta, index, &predicate) {
        return scan_rows_by_handle(txn, table_meta, bounds, max_candidates, byte_limit);
    }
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

/// Inclusive row-handle bounds for a primary-key predicate on a table whose
/// rows are keyed by that key; `None` keeps the index path. `Some(None)` is
/// an empty range.
fn handle_bounds(
    table_meta: &crate::catalog::TableMetadata,
    index: &crate::catalog::IndexMetadata,
    predicate: &IndexPredicate,
) -> Option<Option<(u64, u64)>> {
    let column = table_meta.int_pk_handle_column()?;
    if index.column_indices != [column] || !crate::executor::ddl::is_implicit_pk_index(&index.name)
    {
        return None;
    }
    let handle = |value: &SqlValue| crate::catalog::int_pk_handle(value);
    match predicate {
        IndexPredicate::Equality(value) if value.is_null() => Some(None),
        IndexPredicate::Equality(value) => handle(value).map(|h| Some((h, h))),
        IndexPredicate::Range {
            start,
            end,
            start_inclusive,
            end_inclusive,
        } => {
            let low = match start {
                None => 0,
                Some(value) if value.is_null() => return Some(None),
                Some(value) => {
                    let h = handle(value)?;
                    if *start_inclusive {
                        h
                    } else {
                        match h.checked_add(1) {
                            Some(h) => h,
                            None => return Some(None),
                        }
                    }
                }
            };
            let high = match end {
                None => u64::MAX,
                Some(value) if value.is_null() => return Some(None),
                Some(value) => {
                    let h = handle(value)?;
                    if *end_inclusive {
                        h
                    } else {
                        match h.checked_sub(1) {
                            Some(h) => h,
                            None => return Some(None),
                        }
                    }
                }
            };
            Some((low <= high).then_some((low, high)))
        }
    }
}

/// Read rows straight from the row keyspace for a primary-key range.
fn scan_rows_by_handle<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    table_meta: &crate::catalog::TableMetadata,
    bounds: Option<(u64, u64)>,
    max_candidates: usize,
    byte_limit: u64,
) -> Result<btree::IndexScanOutcome> {
    let Some((low, high)) = bounds else {
        return Ok(btree::IndexScanOutcome::Rows {
            rows: Vec::new(),
            candidates: 0,
        });
    };
    Ok(txn.with_table(table_meta, |storage| {
        if low == high {
            let rows: Vec<Row> = storage
                .get(low)?
                .map(|values| Row::new(low, values))
                .into_iter()
                .collect();
            let candidates = rows.len();
            return Ok(btree::IndexScanOutcome::Rows { rows, candidates });
        }
        let mut rows = Vec::new();
        let mut retained_bytes = 0u64;
        for entry in storage.range_scan(low, high)? {
            let (row_id, values) = entry?;
            if rows.len() == max_candidates {
                return Ok(btree::IndexScanOutcome::Fallback {
                    candidates: rows.len() + 1,
                    reason: btree::BtreeFallback::CandidateCap,
                });
            }
            retained_bytes = retained_bytes
                .saturating_add(std::mem::size_of::<Row>() as u64)
                .saturating_add(values.iter().map(ByteSized::estimated_bytes).sum::<u64>());
            if retained_bytes > byte_limit {
                return Ok(btree::IndexScanOutcome::Fallback {
                    candidates: rows.len() + 1,
                    reason: btree::BtreeFallback::ByteBudget,
                });
            }
            rows.push(Row::new(row_id, values));
        }
        let candidates = rows.len();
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
    index_predicates(predicate, table_meta)
        .into_iter()
        .find_map(|(column, _)| matching_btree_index(catalog, table, column))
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
        LogicalPlan::LateralJoin { .. } => true,
        LogicalPlan::TableFunction { function, .. } => {
            *function != crate::planner::TableFunctionKind::FtsSearch
        }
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
    let txn_memory = txn.memory_policy().cloned();
    let effective_memory = memory.or(txn_memory.as_ref());
    let security = txn.read_security().cloned();
    execute_query_with_policy_and_copy_security(
        txn,
        catalog,
        plan,
        effective_memory,
        security.as_ref(),
    )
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
        let rows = execute_table_function(txn, catalog, &plan, outer, memory, context)?;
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
    let shared_txn = Rc::new(RefCell::new(txn));
    let (mut iter, projection, schema) = build_iterator_pipeline_with_outer(
        Rc::clone(&shared_txn),
        catalog,
        plan,
        memory,
        outer,
        context,
    )?;
    diagnostic_stage("query_pipeline_build", pipeline_started);
    let mut rows = Vec::new();
    let iteration_started = diagnostic_start();
    while let Some(result) = iter.next_row() {
        rows.push(result?);
    }
    diagnostic_stage("query_row_iteration", iteration_started);
    drop(iter);
    let mut txn_ref = shared_txn.borrow_mut();
    let projection_started = diagnostic_start();
    let result = execute_project_with_subqueries(
        &mut **txn_ref,
        catalog,
        rows,
        &projection,
        &schema,
        outer,
        context,
    );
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

pub(crate) fn execute_query_streaming_borrowed_with_policy_and_copy_security<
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
    copy_security: Option<&CopySecurityConfig>,
) -> Result<QueryRowIterator<'a>> {
    let txn_memory = txn.memory_policy().cloned();
    let effective_memory = memory.or(txn_memory.as_ref());
    let context = QueryExecutionContext::default()
        .with_copy_security(copy_security.cloned())
        .with_btree_plan(&plan);
    if knn::extract_knn_context(&plan).is_some() {
        let result = execute_query_with_policy_and_copy_security(
            txn,
            catalog,
            plan,
            effective_memory,
            copy_security,
        )?;
        if let ExecutionResult::Query(qr) = result {
            let (iter, projection, schema) = materialize_query_result(qr);
            return Ok(QueryRowIterator::new(iter, projection, schema));
        }
        return Err(ExecutorError::InvalidOperation {
            operation: "execute_query_streaming".into(),
            reason: "KNN query did not return Query result".into(),
        });
    }

    if subquery::plan_contains_subquery(&plan)
        || plan_contains_recursive_cte(&plan)
        || plan_contains_lateral(&plan)
    {
        let result = execute_query_result_with_context(
            txn,
            catalog,
            plan,
            None,
            effective_memory,
            &context,
        )?;
        let (iter, projection, schema) = materialize_query_result(result);
        return Ok(QueryRowIterator::new(iter, projection, schema));
    }

    let shared_txn = Rc::new(RefCell::new(txn));
    let (iter, projection, schema) = build_iterator_pipeline_with_outer(
        shared_txn,
        catalog,
        plan,
        effective_memory,
        None,
        &context,
    )?;

    Ok(QueryRowIterator::new(iter, projection, schema))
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
    let mut borrowed = execute_query_streaming_borrowed_with_policy_and_copy_security(
        txn,
        catalog,
        plan,
        memory,
        copy_security,
    )?;
    let schema: Vec<crate::catalog::ColumnMetadata> = borrowed
        .columns()
        .iter()
        .map(|col| crate::catalog::ColumnMetadata::new(&col.name, col.data_type.clone()))
        .collect();
    let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
    let mut rows = Vec::new();
    let mut row_id = 0u64;
    while let Some(values) = borrowed.next_row()? {
        rows.push(Row::new(row_id, values));
        row_id = row_id.saturating_add(1);
    }
    Ok(QueryRowIterator::new(
        Box::new(iterator::VecIterator::new(rows, schema.clone())),
        projection,
        schema,
    ))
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
fn build_primary_key_ordered_limit<'a, 'txn: 'a, S, C, T>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
) -> Result<Option<Pipeline<'a>>>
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

#[derive(Clone, Debug)]
enum PhysicalOrdering {
    None,
    FtsRowIdAsc,
    ByExprs(Vec<SortExpr>),
}

fn to_window_ordering(ordering: &PhysicalOrdering) -> window::WindowInputOrdering {
    match ordering {
        PhysicalOrdering::None => window::WindowInputOrdering::None,
        PhysicalOrdering::FtsRowIdAsc => window::WindowInputOrdering::RowIdAsc,
        PhysicalOrdering::ByExprs(exprs) => window::WindowInputOrdering::ByExprs(exprs.clone()),
    }
}

fn from_window_ordering(ordering: window::WindowInputOrdering) -> PhysicalOrdering {
    match ordering {
        window::WindowInputOrdering::None => PhysicalOrdering::None,
        window::WindowInputOrdering::RowIdAsc => PhysicalOrdering::FtsRowIdAsc,
        window::WindowInputOrdering::ByExprs(exprs) => PhysicalOrdering::ByExprs(exprs),
    }
}

fn typed_expr_same_col(a: &TypedExpr, b: &TypedExpr) -> bool {
    match (&a.kind, &b.kind) {
        (
            TypedExprKind::ColumnRef {
                table: at,
                column: ac,
                column_index: ai,
            },
            TypedExprKind::ColumnRef {
                table: bt,
                column: bc,
                column_index: bi,
            },
        ) => ai == bi && at == bt && ac == bc,
        _ => false,
    }
}

fn satisfies_ordering(ordering: &PhysicalOrdering, required: &[SortExpr]) -> bool {
    if required.is_empty() {
        return true;
    }
    match ordering {
        PhysicalOrdering::None => false,
        PhysicalOrdering::FtsRowIdAsc => {
            required.len() == 1
                && required[0].asc
                && matches!(
                    &required[0].expr.kind,
                    TypedExprKind::ColumnRef {
                        column_index: 0,
                        column,
                        ..
                    } if column == "row_id"
                )
        }
        PhysicalOrdering::ByExprs(phys) => {
            phys.len() >= required.len()
                && required.iter().zip(phys.iter()).all(|(req, p)| {
                    req.asc == p.asc
                        && req.nulls_first == p.nulls_first
                        && typed_expr_same_col(&req.expr, &p.expr)
                })
        }
    }
}

fn projection_contains_subquery(projection: &Projection) -> bool {
    match projection {
        Projection::All(_) => false,
        Projection::Columns(cols) => cols
            .iter()
            .any(|col| subquery::contains_subquery(&col.expr)),
    }
}

fn collect_typed_expr_cols(expr: &TypedExpr, cols: &mut BTreeSet<usize>) {
    match &expr.kind {
        TypedExprKind::Literal(_) | TypedExprKind::VectorLiteral(_) => {}
        TypedExprKind::ColumnRef { column_index, .. } => {
            cols.insert(*column_index);
        }
        TypedExprKind::BinaryOp { left, right, .. } => {
            collect_typed_expr_cols(left, cols);
            collect_typed_expr_cols(right, cols);
        }
        TypedExprKind::UnaryOp { operand, .. } => {
            collect_typed_expr_cols(operand, cols);
        }
        TypedExprKind::Case {
            operand,
            branches,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_typed_expr_cols(op, cols);
            }
            for branch in branches {
                collect_typed_expr_cols(&branch.when, cols);
                collect_typed_expr_cols(&branch.then, cols);
            }
            if let Some(els) = else_expr {
                collect_typed_expr_cols(els, cols);
            }
        }
        TypedExprKind::FunctionCall {
            args,
            filter,
            order_by,
            over,
            ..
        } => {
            for arg in args {
                collect_typed_expr_cols(arg, cols);
            }
            if let Some(f) = filter {
                collect_typed_expr_cols(f, cols);
            }
            for sort in order_by {
                collect_typed_expr_cols(&sort.expr, cols);
            }
            if let Some(spec) = over {
                for expr in &spec.partition_by {
                    collect_typed_expr_cols(expr, cols);
                }
                for sort in &spec.order_by {
                    collect_typed_expr_cols(&sort.expr, cols);
                }
            }
        }
        TypedExprKind::Cast { expr, .. }
        | TypedExprKind::TryCast { expr, .. }
        | TypedExprKind::IsNull { expr, .. } => {
            collect_typed_expr_cols(expr, cols);
        }
        TypedExprKind::Between {
            expr, low, high, ..
        } => {
            collect_typed_expr_cols(expr, cols);
            collect_typed_expr_cols(low, cols);
            collect_typed_expr_cols(high, cols);
        }
        TypedExprKind::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            collect_typed_expr_cols(expr, cols);
            collect_typed_expr_cols(pattern, cols);
            if let Some(esc) = escape {
                collect_typed_expr_cols(esc, cols);
            }
        }
        TypedExprKind::InList { expr, list, .. } => {
            collect_typed_expr_cols(expr, cols);
            for item in list {
                collect_typed_expr_cols(item, cols);
            }
        }
        TypedExprKind::InSubquery { expr, .. } | TypedExprKind::Quantified { expr, .. } => {
            collect_typed_expr_cols(expr, cols);
        }
        TypedExprKind::ScalarSubquery(_) | TypedExprKind::Exists { .. } => {}
    }
}

fn collect_window_cols(window: &WindowExpr, cols: &mut BTreeSet<usize>) {
    for expr in &window.partition_by {
        collect_typed_expr_cols(expr, cols);
    }
    for sort in &window.order_by {
        collect_typed_expr_cols(&sort.expr, cols);
    }
    match &window.function {
        WindowFunction::RowNumber
        | WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::PercentRank
        | WindowFunction::CumeDist => {}
        WindowFunction::Ntile(expr) => collect_typed_expr_cols(expr, cols),
        WindowFunction::Aggregate(agg) => {
            if let Some(arg) = &agg.arg {
                collect_typed_expr_cols(arg, cols);
            }
            for extra in &agg.extra_args {
                collect_typed_expr_cols(extra, cols);
            }
            if let Some(filter) = &agg.filter {
                collect_typed_expr_cols(filter, cols);
            }
            for sort in &agg.order_by {
                collect_typed_expr_cols(&sort.expr, cols);
            }
        }
        WindowFunction::Value(val) => match val {
            crate::planner::logical_plan::ValueWindowFunction::FirstValue(e)
            | crate::planner::logical_plan::ValueWindowFunction::LastValue(e) => {
                collect_typed_expr_cols(e, cols)
            }
            crate::planner::logical_plan::ValueWindowFunction::NthValue { value, nth } => {
                collect_typed_expr_cols(value, cols);
                collect_typed_expr_cols(nth, cols);
            }
        },
        WindowFunction::Lag(off) | WindowFunction::Lead(off) => {
            collect_typed_expr_cols(&off.value, cols);
            if let Some(o) = &off.offset {
                collect_typed_expr_cols(o, cols);
            }
            if let Some(d) = &off.default {
                collect_typed_expr_cols(d, cols);
            }
        }
    }
}

#[derive(Clone, Debug)]
struct LeafPruneHint {
    join_child: bool,
    early_limit: Option<u64>,
    early_mask: Vec<bool>,
    deferred_mask: Vec<bool>,
}

fn collect_projection_cols(
    projection: &Projection,
    leaf_schema: &[crate::catalog::ColumnMetadata],
    cols: &mut BTreeSet<usize>,
) {
    match projection {
        Projection::All(names) => {
            // A full wildcard is positional, including relation column aliases.
            // Public alias names need not occur in the physical leaf schema.
            if names.len() == leaf_schema.len() {
                cols.extend(0..leaf_schema.len());
            } else {
                for name in names {
                    if let Some(pos) = leaf_schema.iter().position(|col| &col.name == name) {
                        cols.insert(pos);
                    }
                }
            }
        }
        Projection::Columns(projected) => {
            for col in projected {
                collect_typed_expr_cols(&col.expr, cols);
            }
        }
    }
}

fn analyze_linear_prune<C: Catalog + ?Sized>(
    plan: &LogicalPlan,
    outer_projection: Option<&Projection>,
    catalog: &C,
) -> Option<LeafPruneHint> {
    if outer_projection.is_some_and(projection_contains_subquery) {
        return None;
    }
    let mut early_cols = BTreeSet::new();
    let mut has_boundary = false;
    let mut early_limit: Option<u64> = None;
    let mut curr = plan;
    loop {
        match curr {
            LogicalPlan::Filter { input, predicate } => {
                if subquery::contains_subquery(predicate) {
                    return None;
                }
                collect_typed_expr_cols(predicate, &mut early_cols);
                curr = input;
            }
            LogicalPlan::Sort { input, order_by } => {
                has_boundary = true;
                for sort in order_by {
                    collect_typed_expr_cols(&sort.expr, &mut early_cols);
                }
                curr = input;
            }
            LogicalPlan::DistinctOn {
                input, order_by, ..
            } => {
                has_boundary = true;
                for sort in order_by {
                    collect_typed_expr_cols(&sort.expr, &mut early_cols);
                }
                curr = input;
            }
            LogicalPlan::Limit {
                input, ties, limit, ..
            } => {
                early_limit = Some(
                    early_limit
                        .unwrap_or(u64::MAX)
                        .min(limit.unwrap_or(u64::MAX)),
                );
                has_boundary = true;
                if let Some(tie_keys) = ties {
                    for sort in tie_keys {
                        collect_typed_expr_cols(&sort.expr, &mut early_cols);
                    }
                }
                curr = input;
            }
            LogicalPlan::Window { input, windows } => {
                has_boundary = true;
                for win in windows {
                    collect_window_cols(win, &mut early_cols);
                }
                curr = input;
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
                join_type,
                ..
            }
            | LogicalPlan::LateralJoin {
                left,
                right,
                condition,
                join_type,
                ..
            } if has_boundary
                && super::read_only_fts_plan(plan)
                && matches!(
                    join_type,
                    crate::planner::JoinType::Inner | crate::planner::JoinType::Left
                ) =>
            {
                let inputs = [left.as_ref(), right.as_ref()];
                let mut schema = Vec::new();
                let mut native = Vec::new();
                for input in inputs {
                    match input {
                        LogicalPlan::Scan { table, projection } => {
                            let meta = catalog.get_table(table)?;
                            if meta.storage_options.storage_type != StorageType::Row
                                || !is_identity_projection(projection, &meta.columns)
                            {
                                return None;
                            }
                            schema.extend(meta.columns.iter().cloned());
                        }
                        LogicalPlan::TableFunction {
                            function: crate::planner::TableFunctionKind::FtsSearch,
                            schema: cols,
                            args,
                            ..
                        } if args.iter().all(|a| !subquery::contains_subquery(a)) => {
                            native.extend([schema.len(), schema.len() + 2]);
                            schema.extend(cols.iter().cloned());
                        }
                        _ => return None,
                    }
                }
                if native.len() != 2 {
                    return None;
                }
                if let Some(expr) = condition {
                    if subquery::contains_subquery(expr) {
                        return None;
                    }
                    collect_typed_expr_cols(expr, &mut early_cols);
                }
                let mut selected = BTreeSet::new();
                collect_projection_cols(outer_projection?, &schema, &mut selected);
                early_cols.extend(native.into_iter().filter(|i| selected.contains(i)));
                return finalize_prune_hint(
                    schema.len(),
                    false,
                    true,
                    None,
                    &early_cols,
                    &selected,
                );
            }
            LogicalPlan::Scan { table, projection } => {
                if table == LITERAL_TABLE {
                    return None;
                }
                let table_meta = catalog.get_table(table)?;
                if table_meta.storage_options.storage_type != StorageType::Row {
                    return None;
                }
                let leaf_schema = &table_meta.columns;
                let target_proj = match outer_projection {
                    Some(outer_proj) => {
                        let scan_is_identity = matches!(
                            projection,
                            Projection::All(names)
                                if names.len() == leaf_schema.len()
                                    && names
                                        .iter()
                                        .zip(leaf_schema.iter())
                                        .all(|(n, c)| n == &c.name)
                        );
                        if !scan_is_identity {
                            return None;
                        }
                        outer_proj
                    }
                    None => {
                        if projection_contains_subquery(projection) {
                            return None;
                        }
                        projection
                    }
                };
                let mut final_cols = BTreeSet::new();
                collect_projection_cols(target_proj, leaf_schema, &mut final_cols);
                return finalize_prune_hint(
                    leaf_schema.len(),
                    false,
                    has_boundary,
                    early_limit,
                    &early_cols,
                    &final_cols,
                );
            }
            LogicalPlan::TableFunction {
                function: crate::planner::TableFunctionKind::FtsSearch,
                args,
                schema,
                ..
            } => {
                if args.iter().any(subquery::contains_subquery) {
                    return None;
                }
                let mut final_cols = BTreeSet::new();
                match outer_projection {
                    Some(outer_proj) => {
                        collect_projection_cols(outer_proj, schema, &mut final_cols)
                    }
                    None => final_cols.extend(0..schema.len()),
                }
                return finalize_prune_hint(
                    schema.len(),
                    true,
                    has_boundary,
                    early_limit,
                    &early_cols,
                    &final_cols,
                );
            }
            _ => return None,
        }
    }
}

/// Prune hint for the input of a global or grouped aggregate.
///
/// An aggregate reads only the columns its group keys and aggregate arguments name, so a
/// row-table scan under it (optionally under WHERE filters) materializes just those plus the
/// filter columns. `COUNT(*)` needs none, which lets the scan skip decoding row values.
/// Anything other than `Filter* -> Scan` keeps the unpruned path.
fn analyze_aggregate_input_prune<C: Catalog + ?Sized>(
    input: &LogicalPlan,
    group_keys: &[TypedExpr],
    aggregates: &[crate::planner::AggregateExpr],
    catalog: &C,
) -> Option<LeafPruneHint> {
    let mut cols = BTreeSet::new();
    for key in group_keys {
        if subquery::contains_subquery(key) {
            return None;
        }
        collect_typed_expr_cols(key, &mut cols);
    }
    for agg in aggregates {
        let exprs = agg
            .arg
            .iter()
            .chain(agg.extra_args.iter())
            .chain(agg.filter.iter())
            .chain(agg.order_by.iter().map(|sort| &sort.expr));
        for expr in exprs {
            if subquery::contains_subquery(expr) {
                return None;
            }
            collect_typed_expr_cols(expr, &mut cols);
        }
    }
    let mut curr = input;
    loop {
        match curr {
            LogicalPlan::Filter { input, predicate } => {
                if subquery::contains_subquery(predicate) {
                    return None;
                }
                collect_typed_expr_cols(predicate, &mut cols);
                curr = input;
            }
            // The aggregate ignores the scan's projection and evaluates its expressions over
            // the full-width table row, so column ordinals here are table ordinals.
            LogicalPlan::Scan { table, .. } => {
                if table == LITERAL_TABLE {
                    return None;
                }
                let table_meta = catalog.get_table(table)?;
                if table_meta.storage_options.storage_type != StorageType::Row {
                    return None;
                }
                let hint = finalize_prune_hint(
                    table_meta.columns.len(),
                    false,
                    false,
                    None,
                    &cols,
                    &BTreeSet::new(),
                )?;
                return (!hint.deferred_mask.iter().any(|&d| d)).then_some(hint);
            }
            _ => return None,
        }
    }
}

fn is_plain_count_star(agg: &crate::planner::AggregateExpr) -> bool {
    agg.function == crate::planner::AggregateFunction::Count
        && agg.arg.is_none()
        && agg.extra_args.is_empty()
        && !agg.distinct
        && agg.filter.is_none()
        && agg.order_by.is_empty()
}

fn finalize_prune_hint(
    leaf_width: usize,
    is_fts: bool,
    has_boundary: bool,
    early_limit: Option<u64>,
    early_cols: &BTreeSet<usize>,
    final_cols: &BTreeSet<usize>,
) -> Option<LeafPruneHint> {
    if leaf_width == 0 {
        return None;
    }
    let mut early_mask = vec![false; leaf_width];
    let mut deferred_mask = vec![false; leaf_width];
    if has_boundary {
        for (i, slot) in early_mask.iter_mut().enumerate() {
            *slot = early_cols.contains(&i);
        }
        for (i, slot) in deferred_mask.iter_mut().enumerate() {
            *slot = final_cols.contains(&i) && !early_mask[i];
        }
        if is_fts {
            // FTS_SEARCH produces `row_id` (0) and `rank` (2) natively with no table fetch.
            if leaf_width > 0 {
                early_mask[0] = final_cols.contains(&0) || early_cols.contains(&0);
                deferred_mask[0] = false;
            }
            if leaf_width > 2 {
                early_mask[2] = final_cols.contains(&2) || early_cols.contains(&2);
                deferred_mask[2] = false;
            }
        }
    } else {
        for (i, slot) in early_mask.iter_mut().enumerate() {
            *slot = early_cols.contains(&i) || final_cols.contains(&i);
        }
    }
    if early_mask.iter().all(|&b| b) && early_limit != Some(0) {
        return None;
    }
    Some(LeafPruneHint {
        join_child: false,
        early_limit,
        early_mask,
        deferred_mask,
    })
}

fn make_table_deferred_source(
    table: &crate::catalog::TableMetadata,
    prune_hint: Option<&LeafPruneHint>,
    memory: Option<&MemoryPolicy>,
) -> Option<LateMaterializeSource> {
    let hint = prune_hint?;
    let deferred_indices: Vec<usize> = hint
        .deferred_mask
        .iter()
        .enumerate()
        .filter_map(|(i, &needed)| needed.then_some(i))
        .collect();
    if deferred_indices.is_empty() {
        return None;
    }
    Some(LateMaterializeSource::Table {
        table: table.clone(),
        deferred_indices,
        budget: crate::executor::memory::CheckedMemoryBudget::new(memory.cloned())
            .with_stage("hydrate"),
    })
}

fn make_fts_deferred_source<'a, 'txn, S, T>(
    fts_iter: &FtsSearchIterator<'a, 'txn, S, T>,
    prune_hint: Option<&LeafPruneHint>,
    memory: Option<&MemoryPolicy>,
) -> Result<Option<LateMaterializeSource>>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    let Some(hint) = prune_hint else {
        return Ok(None);
    };
    let hydrate_document = hint.deferred_mask.get(1).copied().unwrap_or(false);
    let hydrate_headline = hint.deferred_mask.get(3).copied().unwrap_or(false);
    let hydrate_pks: Vec<usize> = hint
        .deferred_mask
        .iter()
        .skip(4)
        .enumerate()
        .filter_map(|(i, &needed)| needed.then_some(i))
        .collect();
    if !hydrate_document && !hydrate_headline && hydrate_pks.is_empty() {
        return Ok(None);
    }
    let mut budget =
        crate::executor::memory::CheckedMemoryBudget::new(memory.cloned()).with_stage("hydrate");
    let headline = if hydrate_headline {
        budget.try_reserve(
            (fts_iter.config().len() + crate::fts::query_heap_bytes(fts_iter.query(), String::len))
                as u64,
        )?;
        Some((fts_iter.config().to_owned(), fts_iter.query().clone()))
    } else {
        None
    };
    Ok(Some(LateMaterializeSource::Fts {
        budget,
        table: fts_iter.table_meta().clone(),
        text_column: fts_iter.text_column(),
        primary_key_indices: fts_iter.primary_key_indices().to_vec(),
        headline,
        hydrate_document,
        hydrate_pks,
    }))
}

fn build_iterator_pipeline_with_outer<'a, 'txn: 'a, S, C, T>(
    txn: SharedTxn<'a, T>,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
    outer: Option<&Row>,
    context: &QueryExecutionContext,
) -> Result<Pipeline<'a>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    if outer.is_none()
        && (context.statement_subqueries.is_none() || !subquery::plan_contains_subquery(&plan))
    {
        let pk_result = {
            let mut txn_ref = txn.borrow_mut();
            build_primary_key_ordered_limit(&mut **txn_ref, catalog, &plan)?
        };
        if let Some(result) = pk_result {
            diagnostic_choice("ordered_limit_primary_key");
            return finalize_fts_projection(result, true, memory);
        }
    }

    let root_prune = if outer.is_none() && !matches!(&plan, LogicalPlan::Project { .. }) {
        analyze_linear_prune(&plan, None, catalog)
    } else {
        None
    };

    let (mut iter, projection, schema, _ordering, deferred_leaf) = build_pipeline_node(
        Rc::clone(&txn),
        catalog,
        plan,
        memory,
        outer,
        context,
        root_prune.as_ref(),
    )?;
    if let Some(source) = deferred_leaf {
        let project_winner = source.admits_winner(txn.borrow().mode());
        iter = Box::new(LateMaterializeIterator::new(iter, txn, source));
        if project_winner
            && matches!(&projection, Projection::Columns(cols) if cols.iter().all(|col| matches!(col.expr.kind, TypedExprKind::ColumnRef { .. })))
        {
            let mut projected = ProjectIterator::with_policy(iter, projection, memory)?;
            projected.project_winner = true;
            let schema = projected.schema().to_vec();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            return Ok((Box::new(projected), projection, schema));
        }
    }
    finalize_fts_projection((iter, projection, schema), outer.is_none(), memory)
}

fn finalize_fts_projection<'a>(
    (iter, projection, schema): Pipeline<'a>,
    uncorrelated: bool,
    memory: Option<&MemoryPolicy>,
) -> Result<Pipeline<'a>> {
    if uncorrelated
        && !projection_contains_subquery(&projection)
        && matches!(&projection,Projection::Columns(cols) if cols.iter().any(|c|iterator::contains_scalar_fts(&c.expr)))
    {
        let projected = ProjectIterator::with_policy(iter, projection, memory)?;
        let schema = projected.schema().to_vec();
        let projection = Projection::All(schema.iter().map(|c| c.name.clone()).collect());
        return Ok((Box::new(projected), projection, schema));
    }
    Ok((iter, projection, schema))
}

fn is_identity_projection(
    projection: &Projection,
    schema: &[crate::catalog::ColumnMetadata],
) -> bool {
    matches!(projection, Projection::All(names) if names.iter().map(String::as_str)
        .eq(schema.iter().map(|column| column.name.as_str())))
}

type PipelineNode<'a> = (
    Box<dyn RowIterator + 'a>,
    Projection,
    Vec<crate::catalog::ColumnMetadata>,
    PhysicalOrdering,
    Option<LateMaterializeSource>,
);

#[allow(clippy::too_many_arguments)]
fn build_pipeline_node<'a, 'txn: 'a, S, C, T>(
    txn: SharedTxn<'a, T>,
    catalog: &C,
    plan: LogicalPlan,
    memory: Option<&MemoryPolicy>,
    outer: Option<&Row>,
    context: &QueryExecutionContext,
    prune_hint: Option<&LeafPruneHint>,
) -> Result<PipelineNode<'a>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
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
                PhysicalOrdering::None,
                None,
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
            let result = {
                let mut txn_ref = txn.borrow_mut();
                execute_recursive_cte_result(
                    &mut **txn_ref,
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
                )?
            };
            let (iter, proj, schema) = materialize_query_result(result);
            Ok((iter, proj, schema, PhysicalOrdering::None, None))
        }
        LogicalPlan::Scan { table, projection } => {
            if table == LITERAL_TABLE {
                let schema = Vec::new();
                let rows = vec![Row::new(0, Vec::new())];
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }
            let table_meta = catalog
                .get_table(&table)
                .cloned()
                .ok_or_else(|| ExecutorError::TableNotFound(table.clone()))?;

            if table_meta.storage_options.storage_type == StorageType::Columnar {
                let columnar_scan = columnar_scan::build_columnar_scan(&table_meta, &projection);
                let schema = table_meta.columns.clone();
                let iter = {
                    let mut txn_ref = txn.borrow_mut();
                    columnar_scan::create_columnar_scan_iterator(
                        &mut **txn_ref,
                        &table_meta,
                        &columnar_scan,
                    )?
                };
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }

            let scan_started = diagnostic_start();
            let schema = table_meta.columns.clone();
            let early_mask = prune_hint.map(|h| h.early_mask.clone());
            let deferred_source = make_table_deferred_source(
                &table_meta,
                prune_hint,
                memory.filter(|_| prune_hint.is_some_and(|hint| hint.join_child)),
            );
            let iter = BatchedTableScanIterator::new(txn, table_meta, early_mask, memory)
                .for_join(prune_hint.is_some_and(|hint| hint.join_child));
            diagnostic_stage("query_row_scan", scan_started);
            Ok((
                Box::new(iter),
                projection,
                schema,
                PhysicalOrdering::None,
                deferred_source,
            ))
        }
        LogicalPlan::Values { rows, schema } => {
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            let iterator = iterator::ValuesIterator::new(rows, schema.clone(), outer);
            Ok((
                Box::new(iterator),
                projection,
                schema,
                PhysicalOrdering::None,
                None,
            ))
        }
        LogicalPlan::Filter { input, predicate } => {
            if let LogicalPlan::Scan { table, .. } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Columnar
            {
                let evaluated_here = outer.is_some() || subquery::contains_subquery(&predicate);
                let LogicalPlan::Scan { projection, .. } = *input else {
                    unreachable!()
                };
                let schema = table_meta.columns.clone();
                if !evaluated_here {
                    let columnar_scan = columnar_scan::build_columnar_scan_for_filter(
                        table_meta,
                        projection.clone(),
                        &predicate,
                    );
                    let iter = {
                        let mut txn_ref = txn.borrow_mut();
                        columnar_scan::create_columnar_scan_iterator(
                            &mut **txn_ref,
                            table_meta,
                            &columnar_scan,
                        )?
                    };
                    return Ok((
                        Box::new(iter),
                        projection,
                        schema,
                        PhysicalOrdering::None,
                        None,
                    ));
                }
                let columnar_scan = columnar_scan::build_columnar_scan_for_external_filter(
                    table_meta,
                    projection.clone(),
                    &predicate,
                );
                let rows = {
                    let mut txn_ref = txn.borrow_mut();
                    columnar_scan::execute_columnar_scan(
                        &mut **txn_ref,
                        table_meta,
                        &columnar_scan,
                    )?
                };
                let mut kept = Vec::new();
                for row in rows {
                    let eval_row = combine_outer_for_eval(&row, outer);
                    let keep = {
                        let mut txn_ref = txn.borrow_mut();
                        subquery::evaluate_expr_with_subqueries_with_context(
                            &mut **txn_ref,
                            catalog,
                            &predicate,
                            &eval_row,
                            context,
                        )?
                    };
                    if let SqlValue::Boolean(true) = keep {
                        kept.push(row);
                    }
                }
                let iter = iterator::VecIterator::new(kept, schema.clone());
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }
            if outer.is_none()
                && !subquery::contains_subquery(&predicate)
                && let LogicalPlan::Scan {
                    table, projection, ..
                } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Row
                && let Some((index, index_predicate)) = index_predicates(&predicate, table_meta)
                    .into_iter()
                    .find_map(|(column, p)| {
                        matching_btree_index(catalog, table, column).map(|index| (index, p))
                    })
            {
                let schema = table_meta.columns.clone();
                let outcome = {
                    let mut txn_ref = txn.borrow_mut();
                    execute_index_scan(&mut **txn_ref, table_meta, &index, index_predicate, memory)?
                };
                let probe_id = context
                    .btree_probe_ids
                    .get(&(input.as_ref() as *const LogicalPlan as usize))
                    .copied();
                btree::record(table, &index.name, &predicate, &outcome, probe_id);
                if let btree::IndexScanOutcome::Rows { rows, .. } = outcome {
                    diagnostic_choice("filter_btree_index");
                    let input_iter = iterator::VecIterator::new(rows, schema.clone());
                    let filter_iter = FilterIterator::with_policy(input_iter, predicate, memory);
                    return Ok((
                        Box::new(filter_iter),
                        projection.clone(),
                        schema,
                        PhysicalOrdering::None,
                        None,
                    ));
                }
                diagnostic_choice("filter_btree_fallback");
            }
            if outer.is_none()
                && !subquery::contains_subquery(&predicate)
                && let LogicalPlan::Scan { table, .. } = input.as_ref()
                && let Some(table_meta) = catalog.get_table(table)
            {
                enum IndexLookupKind {
                    Pk(Vec<Row>),
                    Fts(Box<crate::executor::dml::PreparedFtsMatchLookup>),
                    None,
                }
                let lookup_kind = {
                    let mut txn_ref = txn.borrow_mut();
                    if let Some(rows) = crate::executor::dml::lookup_primary_key_equality(
                        &mut **txn_ref,
                        catalog,
                        table_meta,
                        &predicate,
                    )? {
                        IndexLookupKind::Pk(rows)
                    } else if let Some(fts_plan) = crate::executor::dml::prepare_fts_match_lookup(
                        &mut **txn_ref,
                        catalog,
                        table_meta,
                        &predicate,
                        memory,
                    )? {
                        IndexLookupKind::Fts(Box::new(fts_plan))
                    } else {
                        IndexLookupKind::None
                    }
                };
                match lookup_kind {
                    IndexLookupKind::Pk(rows) => {
                        let schema = table_meta.columns.clone();
                        let iter = iterator::VecIterator::new(rows, schema.clone());
                        let LogicalPlan::Scan { projection, .. } = *input else {
                            unreachable!()
                        };
                        return Ok((
                            Box::new(FilterIterator::with_policy(iter, predicate, memory)),
                            projection,
                            schema,
                            PhysicalOrdering::None,
                            None,
                        ));
                    }
                    IndexLookupKind::Fts(fts_plan) => {
                        let schema = table_meta.columns.clone();
                        let early_mask = prune_hint.map(|h| h.early_mask.clone());
                        let deferred_source =
                            make_table_deferred_source(table_meta, prune_hint, memory);
                        let iter = FtsIndexMatchIterator::new(
                            txn,
                            table_meta.clone(),
                            fts_plan.index,
                            fts_plan.terms,
                            early_mask,
                            fts_plan.budget,
                            predicate,
                        )?;
                        let LogicalPlan::Scan { projection, .. } = *input else {
                            unreachable!()
                        };
                        return Ok((
                            Box::new(iter),
                            projection,
                            schema,
                            PhysicalOrdering::None,
                            deferred_source,
                        ));
                    }
                    IndexLookupKind::None
                        if iterator::contains_scalar_fts(&predicate)
                            && table_meta.storage_options.storage_type == StorageType::Row =>
                    {
                        let schema = table_meta.columns.clone();
                        let mask = prune_hint.map(|h| h.early_mask.clone());
                        let deferred = make_table_deferred_source(table_meta, prune_hint, memory);
                        let iter =
                            BatchedTableScanIterator::new(txn, table_meta.clone(), mask, memory)
                                .with_predicate(predicate);
                        let LogicalPlan::Scan { projection, .. } = *input else {
                            unreachable!()
                        };
                        return Ok((
                            Box::new(iter),
                            projection,
                            schema,
                            PhysicalOrdering::None,
                            deferred,
                        ));
                    }
                    IndexLookupKind::None => {}
                }
            }
            let (input_iter, projection, schema, ordering, deferred_leaf) = build_pipeline_node(
                Rc::clone(&txn),
                catalog,
                *input,
                memory,
                outer,
                context,
                prune_hint,
            )?;
            if outer.is_some() || subquery::contains_subquery(&predicate) {
                let raw_rows = drain_rows(input_iter)?;
                let mut rows = Vec::new();
                for row in raw_rows {
                    let eval_row = combine_outer_for_eval(&row, outer);
                    let keep = {
                        let mut txn_ref = txn.borrow_mut();
                        subquery::evaluate_expr_with_subqueries_with_context(
                            &mut **txn_ref,
                            catalog,
                            &predicate,
                            &eval_row,
                            context,
                        )?
                    };
                    if let SqlValue::Boolean(true) = keep {
                        rows.push(row);
                    }
                }
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema, ordering, deferred_leaf));
            }
            let filter_iter = FilterIterator::with_policy(input_iter, predicate, memory);
            Ok((
                Box::new(filter_iter),
                projection,
                schema,
                ordering,
                deferred_leaf,
            ))
        }
        LogicalPlan::Project { input, projection } => {
            if outer.is_none() && !projection_contains_subquery(&projection) {
                let child_prune = analyze_linear_prune(&input, Some(&projection), catalog);
                let (mut input_iter, in_proj, in_schema, _in_ord, deferred_leaf) =
                    build_pipeline_node(
                        Rc::clone(&txn),
                        catalog,
                        *input,
                        memory,
                        outer,
                        context,
                        child_prune.as_ref(),
                    )?;
                let project_winner = deferred_leaf
                    .as_ref()
                    .is_some_and(|source| source.admits_winner(txn.borrow().mode()));
                if let Some(source) = deferred_leaf {
                    input_iter = Box::new(LateMaterializeIterator::new(
                        input_iter,
                        Rc::clone(&txn),
                        source,
                    ));
                }
                // A leaf can carry a projection that has not run yet. CTEs and
                // derived tables expose its output, including computed columns.
                if !is_identity_projection(&in_proj, &in_schema) {
                    if projection_contains_subquery(&in_proj) {
                        let rows = drain_rows(input_iter)?;
                        let result = execute_project_with_subqueries(
                            &mut **txn.borrow_mut(),
                            catalog,
                            rows,
                            &in_proj,
                            &in_schema,
                            None,
                            context,
                        )?;
                        (input_iter, _, _) = materialize_query_result(result);
                    } else {
                        input_iter =
                            Box::new(ProjectIterator::with_policy(input_iter, in_proj, memory)?);
                    }
                }
                let in_schema = input_iter.schema();
                if is_identity_projection(&projection, in_schema) {
                    let schema = in_schema.to_vec();
                    return Ok((input_iter, projection, schema, PhysicalOrdering::None, None));
                }
                let mut proj_iter = ProjectIterator::with_policy(input_iter, projection, memory)?;
                proj_iter.project_winner = project_winner;
                let out_schema = proj_iter.schema().to_vec();
                let out_proj =
                    Projection::All(out_schema.iter().map(|col| col.name.clone()).collect());
                return Ok((
                    Box::new(proj_iter),
                    out_proj,
                    out_schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }
            let result = execute_query_result_with_context(
                &mut **txn.borrow_mut(),
                catalog,
                *input,
                outer,
                memory,
                context,
            )?;
            let (input_iter, _, schema) = materialize_query_result(result);
            let rows = drain_rows(input_iter)?;
            let projected = {
                let mut txn_ref = txn.borrow_mut();
                execute_project_with_subqueries(
                    &mut **txn_ref,
                    catalog,
                    rows,
                    &projection,
                    &schema,
                    outer,
                    context,
                )?
            };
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
            Ok((
                Box::new(iter),
                output_projection,
                output_schema,
                PhysicalOrdering::None,
                None,
            ))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            using: _,
        } => {
            let mut budget = crate::executor::memory::CheckedMemoryBudget::new(memory.cloned())
                .with_stage("join");
            let input_width = |plan: &LogicalPlan| {
                let (name, width) = match plan {
                    LogicalPlan::Scan { table, .. } => {
                        (table, catalog.get_table(table)?.columns.len())
                    }
                    LogicalPlan::TableFunction { args, schema, .. } => {
                        let TypedExprKind::Literal(crate::ast::expr::Literal::String(name)) =
                            &args.first()?.kind
                        else {
                            return None;
                        };
                        (name, schema.len())
                    }
                    _ => return None,
                };
                crate::executor::fts_bridge::admits_rows(
                    txn.borrow().mode(),
                    &budget,
                    catalog.get_table(name)?,
                )
                .then_some(width)
            };
            let left_hint_width = prune_hint
                .and_then(|_| input_width(&right))
                .and_then(|_| input_width(&left));
            let join_keys = left_hint_width.and_then(|width| {
                condition
                    .as_ref()
                    .and_then(|expr| join::integer_join_keys(expr, width))
            });
            let hints = prune_hint
                .filter(|_| join_keys.is_some())
                .filter(|_| memory.and_then(MemoryPolicy::limit_bytes).is_some())
                .zip(left_hint_width)
                .map(|(hint, w)| {
                    let slice = |r: std::ops::Range<usize>| LeafPruneHint {
                        join_child: true,
                        early_limit: None,
                        early_mask: hint.early_mask[r.clone()].to_vec(),
                        deferred_mask: hint.deferred_mask[r].to_vec(),
                    };
                    (slice(0..w), slice(w..hint.early_mask.len()))
                });
            let (left_iter, _left_projection, left_schema, _, left_source) = build_pipeline_node(
                Rc::clone(&txn),
                catalog,
                *left,
                memory,
                outer,
                context,
                hints.as_ref().map(|h| &h.0),
            )?;
            let mut collect = |mut iter: Box<dyn RowIterator + 'a>| -> Result<Vec<Row>> {
                if hints.is_none() {
                    return drain_rows(iter);
                }
                let mut rows = Vec::new();
                while let Some(row) = iter.next_row() {
                    let row = row?;
                    budget.try_reserve(join::owned_values_bytes(&row))?;
                    join::reserve_slot(&mut rows, &mut budget)?;
                    rows.push(row);
                }
                Ok(rows)
            };
            let left_rows = collect(left_iter)?;
            let (right_iter, _right_projection, right_schema, _, right_source) =
                build_pipeline_node(
                    txn,
                    catalog,
                    *right,
                    memory,
                    outer,
                    context,
                    hints.as_ref().map(|h| &h.1),
                )?;
            let right_rows = collect(right_iter)?;
            let left_width = left_schema.len();
            let right_width = right_schema.len();
            let input_bytes = budget.used_bytes();
            let (rows, source) = if hints.is_some() {
                let (rows, ids) = join::admitted_join(
                    &left_rows,
                    &right_rows,
                    join::AdmittedJoinPlan {
                        keys: join_keys.expect("pruned join requires integer equality"),
                        condition: condition.as_ref(),
                        join_type,
                        left_width,
                        right_width,
                    },
                    &mut budget,
                )?;
                drop(left_rows);
                drop(right_rows);
                budget.release(input_bytes)?;
                let id_bytes = (ids.capacity() * size_of::<(u64, Option<u64>)>()) as u64;
                let mut provenance_budget =
                    crate::executor::memory::CheckedMemoryBudget::new(memory.cloned())
                        .with_stage("join_provenance");
                provenance_budget.try_reserve(id_bytes)?;
                budget.release(id_bytes)?;
                (
                    rows,
                    Some(LateMaterializeSource::Joined {
                        ids,
                        width: left_width,
                        left: left_source.map(Box::new),
                        right: right_source.map(Box::new),
                        budget: provenance_budget,
                    }),
                )
            } else {
                (
                    join::execute_join_with_widths(
                        left_rows,
                        right_rows,
                        join_type,
                        condition.as_ref(),
                        left_width,
                        right_width,
                    )?,
                    None,
                )
            };
            let mut schema = left_schema;
            schema.extend(right_schema);
            let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            let iter: Box<dyn RowIterator> = if source.is_some() {
                Box::new(join::AdmittedJoinRows {
                    input: iter,
                    budget,
                })
            } else {
                Box::new(iter)
            };
            Ok((iter, projection, schema, PhysicalOrdering::None, source))
        }
        LogicalPlan::LateralJoin {
            left,
            right,
            join_type,
            condition,
            right_schema,
        } => {
            if prune_hint.is_some() && memory.and_then(MemoryPolicy::limit_bytes).is_some() {
                return build_pipeline_node(
                    txn,
                    catalog,
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type,
                        condition,
                        using: None,
                    },
                    memory,
                    outer,
                    context,
                    prune_hint,
                );
            }
            let (left_iter, _left_projection, left_schema, _, _) = build_pipeline_node(
                Rc::clone(&txn),
                catalog,
                *left,
                memory,
                outer,
                context,
                None,
            )?;
            let left_rows = drain_rows(left_iter)?;
            let rows = {
                let mut txn_ref = txn.borrow_mut();
                execute_lateral_join(
                    &mut **txn_ref,
                    catalog,
                    left_rows,
                    &right,
                    join_type,
                    condition.as_ref(),
                    right_schema.len(),
                    outer,
                    memory,
                    context,
                )?
            };
            let mut schema = left_schema;
            schema.extend(right_schema);
            let projection = Projection::All(schema.iter().map(|col| col.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((
                Box::new(iter),
                projection,
                schema,
                PhysicalOrdering::None,
                None,
            ))
        }
        ref table_function @ LogicalPlan::TableFunction {
            function,
            ref args,
            ref schema,
            ..
        } => {
            if function == crate::planner::TableFunctionKind::FtsSearch {
                if prune_hint.is_some_and(|hint| hint.early_limit == Some(0)) {
                    let projection =
                        Projection::All(schema.iter().map(|c| c.name.clone()).collect());
                    return Ok((
                        Box::new(iterator::VecIterator::new(Vec::new(), schema.clone())),
                        projection,
                        schema.clone(),
                        PhysicalOrdering::FtsRowIdAsc,
                        None,
                    ));
                }
                let (eval_values, budget) = prepare_fts_args(
                    &mut **txn.borrow_mut(),
                    catalog,
                    args,
                    outer,
                    memory,
                    context,
                )?;
                let needed = prune_hint.map(|hint| FtsNeededColumns {
                    document: hint.early_mask.get(1).copied().unwrap_or(true),
                    rank: hint.early_mask.get(2).copied().unwrap_or(true),
                    headline: hint.early_mask.get(3).copied().unwrap_or(true),
                    primary_keys: hint.early_mask.iter().skip(4).copied().collect(),
                });
                let schema = schema.clone();
                let projection =
                    Projection::All(schema.iter().map(|column| column.name.clone()).collect());
                let mut fts_iter = FtsSearchIterator::new(
                    txn,
                    catalog,
                    eval_values,
                    schema.clone(),
                    needed,
                    budget,
                )?;
                if prune_hint.is_none_or(|hint| hint.early_limit.is_some()) {
                    fts_iter.disable_lookahead();
                }
                let deferred_source = make_fts_deferred_source(&fts_iter, prune_hint, memory)?;
                return Ok((
                    Box::new(fts_iter),
                    projection,
                    schema,
                    PhysicalOrdering::FtsRowIdAsc,
                    deferred_source,
                ));
            }
            let rows = {
                let mut txn_ref = txn.borrow_mut();
                execute_table_function(
                    &mut **txn_ref,
                    catalog,
                    table_function,
                    outer,
                    memory,
                    context,
                )?
            };
            let schema = schema.clone();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            let iter = iterator::VecIterator::new(rows, schema.clone());
            Ok((
                Box::new(iter),
                projection,
                schema,
                PhysicalOrdering::None,
                None,
            ))
        }
        LogicalPlan::Aggregate {
            input,
            group_keys,
            aggregates,
            having,
            projection,
            grouping_sets,
        } => {
            // `SELECT COUNT(*) FROM t` (any number of plain COUNT(*) columns, no WHERE or
            // GROUP BY) is answered from a key-only walk of the table's rows.
            if outer.is_none()
                && grouping_sets.is_none()
                && group_keys.is_empty()
                && having.is_none()
                && !aggregates.is_empty()
                && aggregates.iter().all(is_plain_count_star)
                && let LogicalPlan::Scan { table, .. } = input.as_ref()
                && table != LITERAL_TABLE
                && let Some(table_meta) = catalog.get_table(table)
                && table_meta.storage_options.storage_type == StorageType::Row
            {
                let mut budget = crate::executor::memory::CheckedMemoryBudget::new(memory.cloned())
                    .with_stage("source");
                let counted = {
                    let mut txn_ref = txn.borrow_mut();
                    crate::executor::fts_bridge::count_table_rows(
                        &mut **txn_ref,
                        table_meta.table_id,
                        &mut budget,
                    )?
                };
                if let Some(rows) = counted {
                    diagnostic_choice("aggregate_count_star_keys");
                    let schema = aggregate::build_aggregate_schema(&group_keys, &aggregates);
                    let value = SqlValue::BigInt(i64::try_from(rows).unwrap_or(i64::MAX));
                    let row = Row::new(0, vec![value; aggregates.len()]);
                    return Ok((
                        Box::new(iterator::VecIterator::new(vec![row], schema.clone())),
                        projection,
                        schema,
                        PhysicalOrdering::None,
                        None,
                    ));
                }
            }
            let input_prune = if outer.is_none() {
                analyze_aggregate_input_prune(&input, &group_keys, &aggregates, catalog)
            } else {
                None
            };
            let (input_iter, _projection, input_schema, _, _) = build_pipeline_node(
                txn,
                catalog,
                *input,
                memory,
                outer,
                context,
                input_prune.as_ref(),
            )?;
            let input_iter: Box<dyn RowIterator + 'a> = match outer {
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
            if grouping_sets.is_none() && group_keys.is_empty() {
                diagnostic_choice("aggregate_streaming_global");
                let iter = aggregate::StreamingAggregateIterator::new(
                    input_iter,
                    group_keys,
                    aggregates,
                    having,
                    schema.clone(),
                )
                .with_memory_policy(memory.cloned());
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }
            if grouping_sets.is_none()
                && let Some(policy) = memory
                && policy.spill_directory().is_some()
            {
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
                )
                .with_memory_policy(Some(policy.clone()));
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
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
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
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
            Ok((
                Box::new(iter),
                projection,
                schema,
                PhysicalOrdering::None,
                None,
            ))
        }
        LogicalPlan::Window { input, windows } => {
            let (input_iter, _projection, input_schema, input_ord, deferred_leaf) =
                build_pipeline_node(txn, catalog, *input, memory, outer, context, prune_hint)?;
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
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    deferred_leaf,
                ));
            }
            let iter = window::WindowIterator::new_with_ordering(
                input_iter,
                windows,
                to_window_ordering(&input_ord),
                memory,
            )?;
            let out_ord = from_window_ordering(iter.output_ordering().clone());
            let schema = iter.schema().to_vec();
            let projection =
                Projection::All(schema.iter().map(|column| column.name.clone()).collect());
            Ok((Box::new(iter), projection, schema, out_ord, deferred_leaf))
        }
        LogicalPlan::SetOperation {
            left,
            right,
            operator,
            all,
        } => {
            if outer.is_none()
                && !plan_contains_recursive_cte(&left)
                && !plan_contains_recursive_cte(&right)
            {
                let (left_iter, left_proj, left_schema, _, _) = build_pipeline_node(
                    Rc::clone(&txn),
                    catalog,
                    *left,
                    memory,
                    None,
                    context,
                    None,
                )?;
                let left_rows = drain_rows(left_iter)?;
                let left_result = project::execute_project(left_rows, &left_proj, &left_schema)?;
                let (right_iter, right_proj, right_schema, _, _) =
                    build_pipeline_node(txn, catalog, *right, memory, None, context, None)?;
                let right_rows = drain_rows(right_iter)?;
                let right_result =
                    project::execute_project(right_rows, &right_proj, &right_schema)?;
                let rows =
                    execute_set_operation(operator, all, left_result.rows, right_result.rows)?;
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
                return Ok((
                    Box::new(iterator::VecIterator::new(rows, schema.clone())),
                    projection,
                    schema,
                    PhysicalOrdering::None,
                    None,
                ));
            }
            let (left_result, right_result) = {
                let mut txn_ref = txn.borrow_mut();
                let left_result = execute_query_result_with_context(
                    &mut **txn_ref,
                    catalog,
                    *left,
                    outer,
                    memory,
                    context,
                )?;
                let right_result = execute_query_result_with_context(
                    &mut **txn_ref,
                    catalog,
                    *right,
                    outer,
                    memory,
                    context,
                )?;
                (left_result, right_result)
            };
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
                PhysicalOrdering::None,
                None,
            ))
        }
        LogicalPlan::Sort { input, order_by } => {
            let (input_iter, projection, schema, input_ord, deferred_leaf) =
                build_pipeline_node(txn, catalog, *input, memory, outer, context, prune_hint)?;
            if let Some(outer_row) = outer {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let sort_iter =
                    SortIterator::new_with_policy(wide_iter, &order_by, memory.cloned())?;
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(sort_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::ByExprs(order_by),
                    deferred_leaf,
                ));
            }
            if satisfies_ordering(&input_ord, &order_by) {
                return Ok((input_iter, projection, schema, input_ord, deferred_leaf));
            }
            let sort_iter = SortIterator::new_with_policy(input_iter, &order_by, memory.cloned())?;
            Ok((
                Box::new(sort_iter),
                projection,
                schema,
                PhysicalOrdering::ByExprs(order_by),
                deferred_leaf,
            ))
        }
        LogicalPlan::DistinctOn {
            input,
            key_count,
            order_by,
        } => {
            let (input_iter, projection, schema, _ordering, deferred_leaf) =
                build_pipeline_node(txn, catalog, *input, memory, outer, context, prune_hint)?;
            if let Some(outer_row) = outer {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let distinct_iter =
                    DistinctOnIterator::new(wide_iter, &order_by, key_count, memory.cloned())?;
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(distinct_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((
                    Box::new(iter),
                    projection,
                    schema,
                    PhysicalOrdering::ByExprs(order_by),
                    deferred_leaf,
                ));
            }
            let distinct_iter =
                DistinctOnIterator::new(input_iter, &order_by, key_count, memory.cloned())?;
            Ok((
                Box::new(distinct_iter),
                projection,
                schema,
                PhysicalOrdering::ByExprs(order_by),
                deferred_leaf,
            ))
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            ties,
            ..
        } => {
            if outer.is_none()
                && ties.is_none()
                && let Some(limit_val) = limit
                && let LogicalPlan::Sort {
                    input: sort_input,
                    order_by,
                } = *input
            {
                let (child_iter, projection, schema, child_ord, deferred_leaf) =
                    build_pipeline_node(
                        txn,
                        catalog,
                        *sort_input,
                        memory,
                        outer,
                        context,
                        prune_hint,
                    )?;
                if satisfies_ordering(&child_ord, &order_by) {
                    let limit_iter = LimitIterator::new(child_iter, Some(limit_val), offset);
                    return Ok((
                        Box::new(limit_iter),
                        projection,
                        schema,
                        child_ord,
                        deferred_leaf,
                    ));
                }
                let topn = TopNIterator::new_with_policy(
                    child_iter,
                    &order_by,
                    limit_val,
                    offset.unwrap_or(0),
                    memory.cloned(),
                )?;
                return Ok((
                    Box::new(topn),
                    projection,
                    schema,
                    PhysicalOrdering::ByExprs(order_by),
                    deferred_leaf,
                ));
            }

            let (input_iter, projection, schema, ordering, deferred_leaf) =
                build_pipeline_node(txn, catalog, *input, memory, outer, context, prune_hint)?;
            if let (Some(outer_row), Some(tie_keys)) = (outer, ties.as_ref()) {
                let rows = widen_rows_with_outer(input_iter, outer_row)?;
                let wide_iter = iterator::VecIterator::new(rows, schema.clone());
                let limit_iter = LimitIterator::with_ties_and_policy(
                    wide_iter,
                    limit,
                    offset,
                    tie_keys.clone(),
                    memory.cloned(),
                );
                let rows =
                    narrow_rows_from_outer(drain_rows(Box::new(limit_iter))?, outer_row.len());
                let iter = iterator::VecIterator::new(rows, schema.clone());
                return Ok((Box::new(iter), projection, schema, ordering, deferred_leaf));
            }
            let limit_iter = match ties {
                Some(tie_keys) => LimitIterator::with_ties_and_policy(
                    input_iter,
                    limit,
                    offset,
                    tie_keys,
                    memory.cloned(),
                ),
                None => LimitIterator::new(input_iter, limit, offset),
            };
            Ok((
                Box::new(limit_iter),
                projection,
                schema,
                ordering,
                deferred_leaf,
            ))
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
    let txn_memory = txn.memory_policy().cloned();
    let effective_memory = memory.or(txn_memory.as_ref());
    if subquery::plan_contains_subquery(&plan)
        || plan_contains_recursive_cte(&plan)
        || plan_contains_lateral(&plan)
    {
        let result =
            execute_query_result_with_outer_and_policy(txn, catalog, plan, None, effective_memory)?;
        return Ok(materialize_query_result(result));
    }

    let context = QueryExecutionContext::default().with_btree_plan(&plan);
    let shared_txn = Rc::new(RefCell::new(txn));
    build_iterator_pipeline_with_outer(shared_txn, catalog, plan, effective_memory, None, &context)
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
fn prepare_fts_args<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    args: &[TypedExpr],
    row: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
) -> Result<(Vec<SqlValue>, crate::executor::memory::CheckedMemoryBudget)> {
    let mut budget =
        crate::executor::memory::CheckedMemoryBudget::new(memory.cloned()).with_stage("source");
    budget.try_reserve((args.len() * size_of::<SqlValue>()) as u64)?;
    let mut values = Vec::with_capacity(args.len());
    let empty = Row::new(0, Vec::new());
    let row = row.unwrap_or(&empty);
    for arg in args {
        let value = if subquery::contains_subquery(arg) {
            let value = subquery::evaluate_expr_with_subqueries_with_context(
                txn, catalog, arg, row, context,
            )?;
            budget.try_reserve(value.owned_heap_bytes() as u64)?;
            value
        } else {
            let mut ctx = EvalContext::new(&row.values);
            ctx.source = Some(RefCell::new(&mut budget));
            crate::executor::evaluator::fts::owned_argument(arg, &ctx)?
        };
        values.push(value);
    }
    Ok((values, budget))
}

fn execute_table_function<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    plan: &LogicalPlan,
    outer: Option<&Row>,
    memory: Option<&MemoryPolicy>,
    context: &QueryExecutionContext,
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
    if *function == TableFunctionKind::FtsSearch {
        let (values, budget) = prepare_fts_args(txn, catalog, args, outer, memory, context)?;
        let shared = Rc::new(RefCell::new(txn));
        return drain_rows(Box::new(FtsSearchIterator::new(
            shared,
            catalog,
            values,
            schema.clone(),
            None,
            budget,
        )?));
    }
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
        TableFunctionKind::FtsSearch => unreachable!("FTS uses a budgeted argument vector"),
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
fn widen_rows_with_outer<'a>(
    mut input: Box<dyn RowIterator + 'a>,
    outer: &Row,
) -> Result<Vec<Row>> {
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

fn drain_rows<'a>(mut input: Box<dyn RowIterator + 'a>) -> Result<Vec<Row>> {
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
