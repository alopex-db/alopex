//! Iterator-based query execution pipeline.
//!
//! This module provides an iterator-based execution model for SQL queries,
//! enabling streaming execution and reduced memory usage for large datasets.
//!
//! # Architecture
//!
//! The execution pipeline is built from composable iterators:
//! - [`ScanIterator`]: Reads rows from storage
//! - [`FilterIterator`]: Filters rows based on predicates
//! - [`SortIterator`]: Sorts rows (requires materialization)
//! - [`LimitIterator`]: Applies LIMIT/OFFSET constraints
//!
//! Each iterator implements the [`RowIterator`] trait, allowing them to be
//! composed into a pipeline that processes rows one at a time.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::Arc;

use crate::catalog::{ColumnMetadata, TableMetadata};
use crate::executor::evaluator::EvalContext;
use crate::executor::memory::{
    CheckedMemoryBudget, MemoryPolicy, keys_accounted_bytes, memory_limit_exceeded,
    row_accounted_bytes, sort_entry_bytes,
};
use crate::executor::{ExecutorError, Result, Row};
use crate::planner::typed_expr::{Projection, SortExpr, TypedExpr};
use crate::storage::{RowCodec, SqlValue, TableScanIterator};
use alopex_core::Error as CoreError;
use alopex_core::sql::spill::{
    SpillMergeIterator, spill_io_error as core_spill_io_error, spill_run as core_spill_run,
    write_sorted_spill_run,
};

/// A trait for row-producing iterators in the query execution pipeline.
///
/// This trait abstracts over different types of iterators (scan, filter, sort, etc.)
/// allowing them to be composed into execution pipelines.
pub trait RowIterator {
    /// Advances the iterator and returns the next row, or `None` if exhausted.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying operation fails (e.g., storage errors,
    /// evaluation errors).
    fn next_row(&mut self) -> Option<Result<Row>>;

    /// Returns the schema of rows produced by this iterator.
    fn schema(&self) -> &[ColumnMetadata];
}

// Implement RowIterator for Box<dyn RowIterator> to allow dynamic dispatch.
impl RowIterator for Box<dyn RowIterator + '_> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        (**self).next_row()
    }

    fn schema(&self) -> &[ColumnMetadata] {
        (**self).schema()
    }
}

// ============================================================================
// ScanIterator - Reads rows from storage for true streaming execution
// ============================================================================

/// Iterator that reads rows from table storage.
///
/// This is the leaf node in the iterator tree, providing rows from the
/// underlying storage layer. Used for FR-7 streaming output compliance.
pub struct ScanIterator<'a> {
    inner: TableScanIterator<'a>,
    schema: Vec<ColumnMetadata>,
}

impl<'a> ScanIterator<'a> {
    /// Creates a new scan iterator from a table scan iterator and metadata.
    pub fn new(inner: TableScanIterator<'a>, table_meta: &TableMetadata) -> Self {
        Self {
            inner,
            schema: table_meta.columns.clone(),
        }
    }
}

impl RowIterator for ScanIterator<'_> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        self.inner.next().map(|result| {
            result
                .map(|(row_id, values)| Row::new(row_id, values))
                .map_err(ExecutorError::from)
        })
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// FilterIterator - Filters rows based on a predicate
// ============================================================================

/// Iterator that filters rows based on a predicate expression.
///
/// Only rows where the predicate evaluates to `true` are yielded.
/// Rows where the predicate evaluates to `false` or `NULL` are skipped.
pub struct FilterIterator<I: RowIterator> {
    input: I,
    predicate: TypedExpr,
    scalar_budget: Option<CheckedMemoryBudget>,
}

impl<I: RowIterator> FilterIterator<I> {
    /// Creates a new filter iterator with the given input and predicate.
    pub fn new(input: I, predicate: TypedExpr) -> Self {
        Self::with_policy(input, predicate, None)
    }

    pub(crate) fn with_policy(
        input: I,
        predicate: TypedExpr,
        policy: Option<&MemoryPolicy>,
    ) -> Self {
        let scalar_budget = contains_scalar_fts(&predicate)
            .then(|| CheckedMemoryBudget::new(policy.cloned()).with_stage("filter"));
        Self {
            input,
            predicate,
            scalar_budget,
        }
    }
}

impl<I: RowIterator> RowIterator for FilterIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        loop {
            match self.input.next_row()? {
                Ok(row) => {
                    let mut ctx = EvalContext::new(&row.values);
                    let result = if let Some(budget) = &mut self.scalar_budget {
                        let bytes = size_of::<Row>()
                            + row.values.capacity() * size_of::<SqlValue>()
                            + row
                                .values
                                .iter()
                                .map(SqlValue::owned_heap_bytes)
                                .sum::<usize>();
                        if let Err(err) = budget.try_reserve(bytes as u64) {
                            return Some(Err(err));
                        }
                        ctx.source = Some(std::cell::RefCell::new(budget));
                        let result = crate::executor::evaluator::evaluate(&self.predicate, &ctx);
                        budget.reset();
                        result
                    } else {
                        crate::executor::evaluator::evaluate(&self.predicate, &ctx)
                    };
                    match result {
                        Ok(SqlValue::Boolean(true)) => return Some(Ok(row)),
                        Ok(_) => continue, // false or null - skip this row
                        Err(e) => return Some(Err(e)),
                    }
                }
                Err(e) => return Some(Err(e)),
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        self.input.schema()
    }
}

// ============================================================================
// SortIterator - Sorts rows (materializes all input)
// ============================================================================

/// Iterator that sorts rows according to ORDER BY expressions.
///
/// **Note**: Sorting requires materializing all input rows into memory.
/// This iterator collects all rows from its input, sorts them, and then
/// yields them one at a time.
pub struct SortIterator<I: RowIterator> {
    output: SortOutput,
    /// Schema from input.
    schema: Vec<ColumnMetadata>,
    /// Marker for input iterator type.
    _marker: PhantomData<I>,
}

enum SortOutput {
    InMemory(std::vec::IntoIter<Row>),
    External(ExternalSortState),
}

#[derive(Clone, Debug)]
struct SpillRunMeta {
    path: PathBuf,
    max_entry_bytes: u64,
}

// Own complete runs while construction/merging can still fail. Readers take ownership
// only after every run in a merge batch has been opened successfully.
#[derive(Default)]
struct PendingSortRuns(Vec<SpillRunMeta>);

impl Drop for PendingSortRuns {
    fn drop(&mut self) {
        for meta in &self.0 {
            let _ = std::fs::remove_file(&meta.path);
        }
    }
}

impl<I: RowIterator> SortIterator<I> {
    /// Creates a new sort iterator.
    ///
    /// This constructor immediately materializes all input rows and sorts them.
    ///
    /// # Errors
    ///
    /// Returns an error if reading from input fails or if sort key evaluation fails.
    pub fn new(input: I, order_by: &[SortExpr]) -> Result<Self> {
        Self::new_with_policy(input, order_by, None)
    }

    /// Creates a new sort iterator with an optional memory policy.
    pub fn new_with_policy(
        mut input: I,
        order_by: &[SortExpr],
        policy: Option<MemoryPolicy>,
    ) -> Result<Self> {
        let schema = input.schema().to_vec();
        let mut budget = CheckedMemoryBudget::new(policy.clone()).with_stage("sort");

        if order_by.is_empty() {
            let mut rows = Vec::new();
            while let Some(result) = input.next_row() {
                let row = result?;
                let row_bytes = row_accounted_bytes(&row)?;
                budget.try_reserve(row_bytes)?;
                rows.push(row);
            }
            return Ok(Self {
                output: SortOutput::InMemory(rows.into_iter()),
                schema,
                _marker: PhantomData,
            });
        }

        let mut runs = PendingSortRuns::default();
        let mut keyed: Vec<(Row, Vec<SqlValue>)> = Vec::new();
        let mut run_max_bytes = 0u64;

        while let Some(result) = input.next_row() {
            let row = result?;
            let mut keys = Vec::with_capacity(order_by.len());
            for expr in order_by {
                let ctx = EvalContext::new(&row.values);
                keys.push(crate::executor::evaluator::evaluate(&expr.expr, &ctx)?);
            }
            let entry_bytes = sort_entry_bytes(&row, &keys)?;
            budget.check_single(entry_bytes)?;

            if !budget.fits(entry_bytes)? {
                if budget.allow_spill() && !keyed.is_empty() {
                    let policy_ref = policy.as_ref().expect("allow_spill implies policy");
                    let meta = spill_run(&mut keyed, run_max_bytes, order_by, policy_ref)?;
                    runs.0.push(meta);
                    run_max_bytes = 0;
                    budget.reset();
                } else {
                    budget.try_reserve(entry_bytes)?;
                }
            }
            budget.try_reserve(entry_bytes)?;
            run_max_bytes = run_max_bytes.max(entry_bytes);
            keyed.push((row, keys));
        }

        if runs.0.is_empty() {
            keyed.sort_by(|a, b| compare_key_values(&a.1, &b.1, order_by));
            let sorted: Vec<Row> = keyed.into_iter().map(|(row, _)| row).collect();
            return Ok(Self {
                output: SortOutput::InMemory(sorted.into_iter()),
                schema,
                _marker: PhantomData,
            });
        }

        if !keyed.is_empty() {
            let policy_ref = policy.as_ref().expect("allow_spill implies policy");
            let meta = spill_run(&mut keyed, run_max_bytes, order_by, policy_ref)?;
            runs.0.push(meta);
            budget.reset();
        }

        let external = merge_runs_with_budget(runs, order_by, policy.as_ref())?;

        Ok(Self {
            output: SortOutput::External(external),
            schema,
            _marker: PhantomData,
        })
    }
}

impl<I: RowIterator> RowIterator for SortIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        match &mut self.output {
            SortOutput::InMemory(iter) => iter.next().map(Ok),
            SortOutput::External(state) => state.next_row(),
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

fn spill_run(
    entries: &mut Vec<(Row, Vec<SqlValue>)>,
    max_entry_bytes: u64,
    order_by: &[SortExpr],
    policy: &MemoryPolicy,
) -> Result<SpillRunMeta> {
    let path = core_spill_run(
        entries,
        policy,
        "sort-run",
        |left, right| compare_key_values(left, right, order_by),
        |row| row.row_id,
        |keys| RowCodec::encode(keys),
        |row| RowCodec::encode(&row.values),
    )
    .map_err(map_core_spill_error)?;
    Ok(SpillRunMeta {
        path,
        max_entry_bytes,
    })
}

fn open_spill_merge_iter(
    order_by: Vec<SortExpr>,
    runs: Vec<PathBuf>,
) -> Result<SpillMergeIterator<Row, Vec<SqlValue>>> {
    SpillMergeIterator::new(
        runs,
        move |left, right| compare_key_values(left, right, &order_by),
        |row: &Row| row.row_id,
        decode_spill_values,
        |row_id, bytes| decode_spill_values(bytes).map(|values| Row::new(row_id, values)),
    )
    .map_err(map_core_spill_error)
}

fn merge_runs_with_budget(
    mut runs: PendingSortRuns,
    order_by: &[SortExpr],
    policy: Option<&MemoryPolicy>,
) -> Result<ExternalSortState> {
    let limit = policy.and_then(MemoryPolicy::limit_bytes);

    while runs.0.len() >= 2 {
        let mut total_worst = Some(0u64);
        for meta in &runs.0 {
            total_worst = total_worst.and_then(|acc| acc.checked_add(meta.max_entry_bytes));
        }
        let fits_single_pass = match (limit, total_worst) {
            (None, _) => true,
            (Some(lim), Some(total)) => total <= lim,
            (Some(_), None) => false,
        };
        if fits_single_pass {
            break;
        }

        let Some(lim) = limit else {
            break;
        };
        runs.0.sort_by_key(|meta| meta.max_entry_bytes);
        let two_way_min = runs.0[0]
            .max_entry_bytes
            .checked_add(runs.0[1].max_entry_bytes);
        if two_way_min.is_none_or(|sum| sum > lim) {
            return Err(memory_limit_exceeded(two_way_min.unwrap_or(u64::MAX), lim));
        }

        let policy_ref = policy.ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "sort spill".into(),
            reason: "spill policy missing".into(),
        })?;

        let mut fan_in = 0usize;
        let mut batch_worst = 0u64;
        for meta in &runs.0 {
            if let Some(next_worst) = batch_worst.checked_add(meta.max_entry_bytes)
                && next_worst <= lim
            {
                batch_worst = next_worst;
                fan_in += 1;
            } else {
                break;
            }
        }
        debug_assert!(fan_in >= 2);

        let batch: Vec<SpillRunMeta> = runs.0.drain(..fan_in).collect();
        let batch_max = batch
            .iter()
            .map(|meta| meta.max_entry_bytes)
            .max()
            .unwrap_or(0);
        let batch_paths: Vec<PathBuf> = batch.into_iter().map(|meta| meta.path).collect();
        let mut merge_iter = open_spill_merge_iter(order_by.to_vec(), batch_paths)?;
        let (merged_path, _) = write_sorted_spill_run(
            std::iter::from_fn(move || {
                merge_iter
                    .next_entry()
                    .map(|res| res.map(|e| (e.row, e.keys)))
            }),
            policy_ref,
            "sort-merge",
            |row: &Row| row.row_id,
            |keys| RowCodec::encode(keys),
            |row| RowCodec::encode(&row.values),
        )
        .map_err(map_core_spill_error)?;
        runs.0.push(SpillRunMeta {
            path: merged_path,
            max_entry_bytes: batch_max,
        });
    }

    if let (Some(lim), Some(only)) = (limit, runs.0.first())
        && runs.0.len() == 1
        && only.max_entry_bytes > lim
    {
        return Err(memory_limit_exceeded(only.max_entry_bytes, lim));
    }

    let final_runs = std::mem::take(&mut runs.0)
        .into_iter()
        .map(|meta| meta.path)
        .collect();
    ExternalSortState::new(order_by.to_vec(), final_runs)
}

struct ExternalSortState {
    iter: SpillMergeIterator<Row, Vec<SqlValue>>,
}

impl ExternalSortState {
    fn new(order_by: Vec<SortExpr>, runs: Vec<PathBuf>) -> Result<Self> {
        let iter = open_spill_merge_iter(order_by, runs)?;
        Ok(Self { iter })
    }

    fn next_row(&mut self) -> Option<Result<Row>> {
        self.iter
            .next_item()
            .map(|result| result.map_err(map_core_spill_error))
    }
}

/// Streaming bounded heap Top-N (`ORDER BY ... LIMIT N [OFFSET M]`) with `CheckedMemoryBudget`,
/// replacement non-accumulation, and `SpillToDisk` external-merge fallback.
pub struct TopNIterator<I: RowIterator> {
    output: TopNOutput,
    schema: Vec<ColumnMetadata>,
    _marker: PhantomData<I>,
}

enum TopNOutput {
    InMemory(std::vec::IntoIter<Row>),
    External {
        state: ExternalSortState,
        offset: u64,
        limit: u64,
        skipped: u64,
        yielded: u64,
    },
}

struct TopNHeapItem {
    row: Row,
    keys: Vec<SqlValue>,
    seq: u64,
    bytes: u64,
    order_by: Arc<[SortExpr]>,
}

impl PartialEq for TopNHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.seq == other.seq
    }
}

impl Eq for TopNHeapItem {}

impl PartialOrd for TopNHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopNHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap keeps the worst item (largest in final output order) at the top.
        compare_key_values(&self.keys, &other.keys, &self.order_by)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

impl<I: RowIterator> TopNIterator<I> {
    /// Consume `input` and yield rows matching `ORDER BY` + `LIMIT`/`OFFSET`.
    pub fn new_with_policy(
        mut input: I,
        order_by: &[SortExpr],
        limit: u64,
        offset: u64,
        policy: Option<MemoryPolicy>,
    ) -> Result<Self> {
        let schema = input.schema().to_vec();
        if limit == 0 {
            while let Some(result) = input.next_row() {
                let _ = result?;
            }
            return Ok(Self {
                output: TopNOutput::InMemory(Vec::new().into_iter()),
                schema,
                _marker: PhantomData,
            });
        }

        let target_k = usize::try_from(limit.saturating_add(offset)).unwrap_or(usize::MAX);
        let shared_order: Arc<[SortExpr]> = Arc::from(order_by.to_vec());
        let mut heap: BinaryHeap<TopNHeapItem> = BinaryHeap::with_capacity(target_k.min(4096));
        let mut budget = CheckedMemoryBudget::new(policy.clone()).with_stage("topn");
        let mut runs = PendingSortRuns::default();
        let mut keyed: Vec<(Row, Vec<SqlValue>)> = Vec::new();
        let mut run_max_bytes = 0u64;
        let mut spilling = false;
        let mut seq = 0u64;

        while let Some(result) = input.next_row() {
            let row = result?;
            let mut keys = Vec::with_capacity(order_by.len());
            for expr in order_by {
                let ctx = EvalContext::new(&row.values);
                keys.push(crate::executor::evaluator::evaluate(&expr.expr, &ctx)?);
            }
            let entry_bytes = sort_entry_bytes(&row, &keys)?;

            if !spilling {
                if heap.len() < target_k {
                    budget.check_single(entry_bytes)?;
                    if budget.fits(entry_bytes)? {
                        budget.try_reserve(entry_bytes)?;
                        run_max_bytes = run_max_bytes.max(entry_bytes);
                        heap.push(TopNHeapItem {
                            row,
                            keys,
                            seq,
                            bytes: entry_bytes,
                            order_by: Arc::clone(&shared_order),
                        });
                        seq = seq.saturating_add(1);
                        continue;
                    }
                    if budget.allow_spill() {
                        spilling = true;
                        let policy_ref = policy.as_ref().expect("allow_spill implies policy");
                        for item in heap.drain() {
                            keyed.push((item.row, item.keys));
                        }
                        if !keyed.is_empty() {
                            let meta = spill_run(&mut keyed, run_max_bytes, order_by, policy_ref)?;
                            runs.0.push(meta);
                        }
                        budget.reset();
                        budget.try_reserve(entry_bytes)?;
                        run_max_bytes = entry_bytes;
                        keyed.push((row, keys));
                        seq = seq.saturating_add(1);
                        continue;
                    }
                    budget.try_reserve(entry_bytes)?;
                    unreachable!("over-limit reserve returns Err");
                }

                // Heap is at capacity target_k: only accept if strictly better than worst.
                let replaces_worst = heap.peek().is_some_and(|worst| {
                    compare_key_values(&keys, &worst.keys, order_by) == Ordering::Less
                });
                if !replaces_worst {
                    seq = seq.saturating_add(1);
                    continue;
                }
                budget.check_single(entry_bytes)?;
                let worst_bytes = heap.peek().expect("heap has target_k items").bytes;
                if entry_bytes <= worst_bytes {
                    budget.release(worst_bytes - entry_bytes)?;
                    heap.pop();
                    heap.push(TopNHeapItem {
                        row,
                        keys,
                        seq,
                        bytes: entry_bytes,
                        order_by: Arc::clone(&shared_order),
                    });
                    seq = seq.saturating_add(1);
                    continue;
                }
                let delta = entry_bytes - worst_bytes;
                if budget.fits(delta)? {
                    budget.release(worst_bytes)?;
                    budget.try_reserve(entry_bytes)?;
                    heap.pop();
                    heap.push(TopNHeapItem {
                        row,
                        keys,
                        seq,
                        bytes: entry_bytes,
                        order_by: Arc::clone(&shared_order),
                    });
                    seq = seq.saturating_add(1);
                    continue;
                }
                if budget.allow_spill() {
                    spilling = true;
                    let policy_ref = policy.as_ref().expect("allow_spill implies policy");
                    heap.pop();
                    let mut spill_max = 0u64;
                    for item in heap.drain() {
                        spill_max = spill_max.max(item.bytes);
                        keyed.push((item.row, item.keys));
                    }
                    if !keyed.is_empty() {
                        let meta = spill_run(&mut keyed, spill_max, order_by, policy_ref)?;
                        runs.0.push(meta);
                    }
                    budget.reset();
                    budget.try_reserve(entry_bytes)?;
                    run_max_bytes = entry_bytes;
                    keyed.push((row, keys));
                    seq = seq.saturating_add(1);
                    continue;
                }
                budget.try_reserve(delta)?;
                unreachable!("over-limit delta reserve returns Err");
            }

            // Spill fallback mode once K exceeded the budget.
            budget.check_single(entry_bytes)?;
            if !budget.fits(entry_bytes)? {
                let policy_ref = policy.as_ref().expect("allow_spill implies policy");
                if !keyed.is_empty() {
                    let meta = spill_run(&mut keyed, run_max_bytes, order_by, policy_ref)?;
                    runs.0.push(meta);
                    run_max_bytes = 0;
                    budget.reset();
                }
            }
            budget.try_reserve(entry_bytes)?;
            run_max_bytes = run_max_bytes.max(entry_bytes);
            keyed.push((row, keys));
            seq = seq.saturating_add(1);
        }

        if !spilling {
            let skip = usize::try_from(offset).unwrap_or(usize::MAX);
            let take = usize::try_from(limit).unwrap_or(usize::MAX);
            let rows = heap
                .into_sorted_vec()
                .into_iter()
                .skip(skip)
                .take(take)
                .map(|item| item.row)
                .collect::<Vec<_>>();
            return Ok(Self {
                output: TopNOutput::InMemory(rows.into_iter()),
                schema,
                _marker: PhantomData,
            });
        }

        if !keyed.is_empty() {
            let policy_ref = policy.as_ref().expect("allow_spill implies policy");
            let meta = spill_run(&mut keyed, run_max_bytes, order_by, policy_ref)?;
            runs.0.push(meta);
            budget.reset();
        }
        let state = merge_runs_with_budget(runs, order_by, policy.as_ref())?;
        Ok(Self {
            output: TopNOutput::External {
                state,
                offset,
                limit,
                skipped: 0,
                yielded: 0,
            },
            schema,
            _marker: PhantomData,
        })
    }
}

impl<I: RowIterator> RowIterator for TopNIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        match &mut self.output {
            TopNOutput::InMemory(iter) => iter.next().map(Ok),
            TopNOutput::External {
                state,
                offset,
                limit,
                skipped,
                yielded,
            } => {
                if *yielded >= *limit {
                    return None;
                }
                loop {
                    let row = match state.next_row()? {
                        Ok(row) => row,
                        Err(err) => return Some(Err(err)),
                    };
                    if *skipped < *offset {
                        *skipped += 1;
                        continue;
                    }
                    *yielded += 1;
                    return Some(Ok(row));
                }
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

/// Streaming row projection iterator preserving `row.row_id`.
pub struct ProjectIterator<I: RowIterator> {
    pub(super) project_winner: bool,
    scalar_fts: bool,
    budget: CheckedMemoryBudget,
    input: I,
    projection: Projection,
    input_schema: Vec<ColumnMetadata>,
    output_schema: Vec<ColumnMetadata>,
}

pub(super) fn contains_scalar_fts(expr: &TypedExpr) -> bool {
    use crate::planner::typed_expr::TypedExprKind;
    match &expr.kind {
        TypedExprKind::BinaryOp {
            op: crate::ast::expr::BinaryOp::TsMatch,
            ..
        } => true,
        TypedExprKind::FunctionCall { name, .. }
            if ["ts_rank", "ts_headline"]
                .iter()
                .any(|f| name.eq_ignore_ascii_case(f)) =>
        {
            true
        }
        _ => super::subquery_plan::expr_children(expr)
            .into_iter()
            .any(contains_scalar_fts),
    }
}

impl<I: RowIterator> ProjectIterator<I> {
    /// Creates a streaming projection iterator over `input`.
    pub fn new(input: I, projection: Projection) -> Result<Self> {
        Self::with_policy(input, projection, None)
    }

    pub(crate) fn with_policy(
        input: I,
        projection: Projection,
        policy: Option<&MemoryPolicy>,
    ) -> Result<Self> {
        let input_schema = input.schema().to_vec();
        let columns =
            crate::executor::query::project::projected_columns(&projection, &input_schema)?;
        let output_schema = columns
            .into_iter()
            .map(|col| ColumnMetadata::new(col.name, col.data_type))
            .collect();
        Ok(Self {
            input,
            project_winner: false,
            scalar_fts: matches!(&projection, Projection::Columns(columns) if columns.iter().any(|c| contains_scalar_fts(&c.expr))),
            projection,
            input_schema,
            output_schema,
            budget: CheckedMemoryBudget::new(policy.cloned()).with_stage("projection"),
        })
    }
}

fn column_index(expr: &TypedExpr) -> Option<usize> {
    match expr.kind {
        crate::planner::typed_expr::TypedExprKind::ColumnRef { column_index, .. } => {
            Some(column_index)
        }
        _ => None,
    }
}

impl<I: RowIterator> RowIterator for ProjectIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        let mut row = match self.input.next_row()? {
            Ok(row) => row,
            Err(err) => return Some(Err(err)),
        };
        let row_id = row.row_id;
        if self.project_winner
            && let Projection::Columns(columns) = &self.projection
            && columns
                .iter()
                .all(|column| column_index(&column.expr).is_some_and(|idx| idx < row.values.len()))
        {
            let result = (|| {
                let incoming = size_of::<Row>()
                    + row.values.capacity() * size_of::<SqlValue>()
                    + row
                        .values
                        .iter()
                        .map(SqlValue::owned_heap_bytes)
                        .sum::<usize>();
                self.budget
                    .try_reserve((incoming + columns.len() * size_of::<SqlValue>()) as u64)?;
                let mut output = Vec::with_capacity(columns.len());
                for (position, column) in columns.iter().enumerate() {
                    let idx = column_index(&column.expr).expect("checked column projection");
                    let value = &mut row.values[idx];
                    let needed_again = columns[position + 1..]
                        .iter()
                        .any(|later| column_index(&later.expr) == Some(idx));
                    if needed_again {
                        self.budget.try_reserve(value.owned_heap_bytes() as u64)?;
                        output.push(value.clone());
                    } else {
                        output.push(std::mem::replace(value, SqlValue::Null));
                    }
                }
                Ok(Row::new(row_id, output))
            })();
            drop(row);
            self.budget.reset();
            return Some(result);
        }
        if self.scalar_fts
            && let Projection::Columns(columns) = &self.projection
        {
            let result = (|| {
                let input = size_of::<Row>()
                    + row.values.capacity() * size_of::<SqlValue>()
                    + row
                        .values
                        .iter()
                        .map(SqlValue::owned_heap_bytes)
                        .sum::<usize>();
                self.budget
                    .try_reserve((input + columns.len() * size_of::<SqlValue>()) as u64)?;
                let mut values = Vec::with_capacity(columns.len());
                for column in columns {
                    let mut ctx = EvalContext::new(&row.values);
                    ctx.source = Some(std::cell::RefCell::new(&mut self.budget));
                    let value =
                        crate::executor::evaluator::fts::owned_argument(&column.expr, &ctx)?;
                    values.push(value);
                }
                Ok(Row::new(row_id, values))
            })();
            drop(row);
            self.budget.reset();
            return Some(result);
        }
        match crate::executor::query::project::project_row_values(
            &row,
            &self.projection,
            &self.input_schema,
        ) {
            Ok(values) => Some(Ok(Row::new(row_id, values))),
            Err(err) => Some(Err(err)),
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.output_schema
    }
}

fn decode_spill_values(bytes: &[u8]) -> alopex_core::Result<Vec<SqlValue>> {
    RowCodec::decode(bytes).map_err(|err| CoreError::SpillFailed {
        reason: format!("sort spill: {err}"),
    })
}

fn map_core_spill_error(err: CoreError) -> ExecutorError {
    match err {
        CoreError::SpillFailed { reason } => ExecutorError::InvalidOperation {
            operation: "sort spill".into(),
            reason,
        },
        CoreError::Io(err) => ExecutorError::InvalidOperation {
            operation: "sort spill".into(),
            reason: core_spill_io_error("sort spill", err).to_string(),
        },
        CoreError::MemoryLimitExceeded { limit, requested } => ExecutorError::ResourceExhausted {
            message: format!("query memory limit exceeded: {requested} bytes (limit {limit})"),
        },
        other => ExecutorError::Core(other),
    }
}

pub(super) fn compare_key_values(
    a: &[SqlValue],
    b: &[SqlValue],
    order_by: &[SortExpr],
) -> Ordering {
    for (i, sort_expr) in order_by.iter().enumerate() {
        let left = &a[i];
        let right = &b[i];
        let cmp = compare_single(left, right, sort_expr.asc, sort_expr.nulls_first);
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

/// Compare two SqlValues according to sort direction and NULL ordering.
pub(super) fn compare_single(
    left: &SqlValue,
    right: &SqlValue,
    asc: bool,
    nulls_first: bool,
) -> Ordering {
    match (left, right) {
        (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
        (SqlValue::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, SqlValue::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        _ => match compare_non_null_values(left, right) {
            Ordering::Equal => Ordering::Equal,
            ord if asc => ord,
            ord => ord.reverse(),
        },
    }
}

fn compare_non_null_values(left: &SqlValue, right: &SqlValue) -> Ordering {
    if let Some(ordering) = left.partial_cmp(right) {
        return ordering;
    }
    match (left, right) {
        (SqlValue::Float(left), SqlValue::Float(right)) => compare_f32(*left, *right),
        (SqlValue::Double(left), SqlValue::Double(right)) => compare_f64(*left, *right),
        (SqlValue::Vector(left), SqlValue::Vector(right)) => compare_vectors(left, right),
        // A typed sort expression normally makes this unreachable, but a total
        // type-tag fallback prevents inconsistent inputs from becoming peers.
        _ => left.type_tag().cmp(&right.type_tag()),
    }
}

fn compare_f32(left: f32, right: f32) -> Ordering {
    if left.partial_cmp(&right) == Some(Ordering::Equal) || (left.is_nan() && right.is_nan()) {
        Ordering::Equal
    } else if left.is_nan() {
        Ordering::Greater
    } else if right.is_nan() {
        Ordering::Less
    } else {
        left.partial_cmp(&right)
            .expect("non-NaN f32 values are totally ordered")
    }
}

fn compare_f64(left: f64, right: f64) -> Ordering {
    if left.partial_cmp(&right) == Some(Ordering::Equal) || (left.is_nan() && right.is_nan()) {
        Ordering::Equal
    } else if left.is_nan() {
        Ordering::Greater
    } else if right.is_nan() {
        Ordering::Less
    } else {
        left.partial_cmp(&right)
            .expect("non-NaN f64 values are totally ordered")
    }
}

fn compare_vectors(left: &[f32], right: &[f32]) -> Ordering {
    for (left, right) in left.iter().zip(right) {
        let ordering = compare_f32(*left, *right);
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left.len().cmp(&right.len())
}

// ============================================================================
// DistinctOnIterator - SELECT DISTINCT ON deduplication (issue #150)
// ============================================================================

/// Iterator that implements `SELECT DISTINCT ON (expr, ...)`.
///
/// The input is first sorted by the complete effective sort specification the
/// planner synthesized (ON keys, user ORDER BY tail, and an all-column
/// tie-breaker; see docs/sql-distinct-on.md D2-D4). Sorting reuses
/// [`SortIterator`], so spill runs are merged under the same full comparator
/// and determinism survives external sorting. The iterator then emits only
/// the first row of each group whose leading `key_count` sort keys compare
/// equal; NULL keys compare equal to NULL (D5).
pub struct DistinctOnIterator<I: RowIterator> {
    input: SortIterator<I>,
    key_exprs: Vec<SortExpr>,
    last_keys: Option<Vec<SqlValue>>,
}

impl<I: RowIterator> DistinctOnIterator<I> {
    /// Creates a new DISTINCT ON iterator.
    ///
    /// `order_by` is the complete effective sort specification whose leading
    /// `key_count` entries form the distinctness key.
    ///
    /// # Errors
    ///
    /// Returns an error if sorting the input fails.
    pub fn new(
        input: I,
        order_by: &[SortExpr],
        key_count: usize,
        policy: Option<MemoryPolicy>,
    ) -> Result<Self> {
        debug_assert!((1..=order_by.len()).contains(&key_count));
        let sorted = SortIterator::new_with_policy(input, order_by, policy)?;
        Ok(Self {
            input: sorted,
            key_exprs: order_by[..key_count.min(order_by.len())].to_vec(),
            last_keys: None,
        })
    }
}

impl<I: RowIterator> RowIterator for DistinctOnIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        loop {
            let row = match self.input.next_row()? {
                Ok(row) => row,
                Err(err) => return Some(Err(err)),
            };
            let mut keys = Vec::with_capacity(self.key_exprs.len());
            for sort in &self.key_exprs {
                let ctx = EvalContext::new(&row.values);
                match crate::executor::evaluator::evaluate(&sort.expr, &ctx) {
                    Ok(value) => keys.push(value),
                    Err(err) => return Some(Err(err)),
                }
            }
            let starts_new_group = match &self.last_keys {
                None => true,
                Some(previous) => previous.iter().zip(&keys).any(|(left, right)| {
                    // Direction and NULL placement are irrelevant to key
                    // equality: equal values stay equal under ASC/DESC and
                    // (NULL, NULL) compares Equal (D5).
                    compare_single(left, right, true, false) != Ordering::Equal
                }),
            };
            if starts_new_group {
                self.last_keys = Some(keys);
                return Some(Ok(row));
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        self.input.schema()
    }
}

// ============================================================================
// LimitIterator - Applies LIMIT and OFFSET
// ============================================================================

/// Iterator that applies LIMIT and OFFSET constraints.
///
/// This iterator skips the first `offset` rows and yields at most `limit` rows.
/// It provides early termination - once the limit is reached, no more rows
/// are requested from the input.
///
/// With `tie_keys` (FETCH ... WITH TIES, issue #152) the iterator keeps
/// yielding rows past the limit while their ORDER BY sort key compares equal
/// to the final counted row's key. Rows discarded by OFFSET never revive,
/// even when they are peers of the boundary row.
pub struct LimitIterator<I: RowIterator> {
    input: I,
    limit: Option<u64>,
    offset: u64,
    /// Number of rows skipped so far (for OFFSET).
    skipped: u64,
    /// Number of rows yielded so far (for LIMIT).
    yielded: u64,
    /// Sort keys copied from the Sort node beneath the Limit (WITH TIES).
    tie_keys: Vec<SortExpr>,
    /// Sort-key values of the most recently yielded row (WITH TIES).
    boundary: Option<Vec<SqlValue>>,
    /// Byte size currently charged in `budget` for `boundary`.
    boundary_bytes: u64,
    /// Checked memory budget for WITH TIES boundary key retention.
    budget: CheckedMemoryBudget,
    /// Set once a non-peer row ends the tie scan.
    done: bool,
}

impl<I: RowIterator> LimitIterator<I> {
    /// Creates a new limit iterator with the given LIMIT and OFFSET.
    pub fn new(input: I, limit: Option<u64>, offset: Option<u64>) -> Self {
        Self::with_ties_and_policy(input, limit, offset, Vec::new(), None)
    }

    /// Creates a limit iterator that keeps boundary peers (FETCH ... WITH TIES).
    ///
    /// `tie_keys` must be the sort expressions of the input ordering; an empty
    /// vector degrades to plain LIMIT/OFFSET semantics.
    pub fn with_ties(
        input: I,
        limit: Option<u64>,
        offset: Option<u64>,
        tie_keys: Vec<SortExpr>,
    ) -> Self {
        Self::with_ties_and_policy(input, limit, offset, tie_keys, None)
    }

    /// Creates a limit iterator keeping boundary peers while enforcing `policy`.
    pub fn with_ties_and_policy(
        input: I,
        limit: Option<u64>,
        offset: Option<u64>,
        tie_keys: Vec<SortExpr>,
        policy: Option<MemoryPolicy>,
    ) -> Self {
        Self {
            input,
            limit,
            offset: offset.unwrap_or(0),
            skipped: 0,
            yielded: 0,
            tie_keys,
            boundary: None,
            boundary_bytes: 0,
            budget: CheckedMemoryBudget::new(policy).with_stage("limit_ties"),
            done: false,
        }
    }

    fn clear_boundary(&mut self) {
        self.boundary = None;
        self.boundary_bytes = 0;
        self.budget.reset();
    }

    fn set_boundary(&mut self, keys: Vec<SqlValue>) -> Result<()> {
        let new_bytes = keys_accounted_bytes(&keys)?;
        let prev_bytes = self.boundary_bytes;
        if prev_bytes > 0 {
            self.budget.release(prev_bytes)?;
            self.boundary = None;
            self.boundary_bytes = 0;
        }
        self.budget.try_reserve(new_bytes)?;
        self.boundary_bytes = new_bytes;
        self.boundary = Some(keys);
        Ok(())
    }

    fn row_keys(&self, row: &Row) -> Result<Vec<SqlValue>> {
        let ctx = EvalContext::new(&row.values);
        self.tie_keys
            .iter()
            .map(|sort| crate::executor::evaluator::evaluate(&sort.expr, &ctx))
            .collect()
    }
}

impl<I: RowIterator> RowIterator for LimitIterator<I> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }

        // Check if limit already reached
        if let Some(limit) = self.limit
            && self.yielded >= limit
        {
            if self.tie_keys.is_empty() {
                return None;
            }
            // WITH TIES: keep yielding while the sort key equals the final
            // counted row's key. LIMIT 0 (no boundary) yields nothing.
            let Some(boundary) = self.boundary.clone() else {
                self.done = true;
                self.clear_boundary();
                return None;
            };
            return match self.input.next_row() {
                Some(Ok(row)) => {
                    let keys = match self.row_keys(&row) {
                        Ok(keys) => keys,
                        Err(error) => return Some(Err(error)),
                    };
                    if compare_key_values(&keys, &boundary, &self.tie_keys) == Ordering::Equal {
                        Some(Ok(row))
                    } else {
                        self.done = true;
                        self.clear_boundary();
                        None
                    }
                }
                Some(Err(error)) => Some(Err(error)),
                None => {
                    self.done = true;
                    self.clear_boundary();
                    None
                }
            };
        }

        loop {
            match self.input.next_row()? {
                Ok(row) => {
                    // Skip rows for OFFSET
                    if self.skipped < self.offset {
                        self.skipped += 1;
                        continue;
                    }

                    // Check limit again after skipping
                    if let Some(limit) = self.limit
                        && self.yielded >= limit
                    {
                        return None;
                    }

                    if !self.tie_keys.is_empty() {
                        match self.row_keys(&row).and_then(|keys| self.set_boundary(keys)) {
                            Ok(()) => {}
                            Err(error) => return Some(Err(error)),
                        }
                    }
                    self.yielded += 1;
                    return Some(Ok(row));
                }
                Err(e) => return Some(Err(e)),
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        self.input.schema()
    }
}

// ============================================================================
// VecIterator - Wraps a Vec<Row> for testing and compatibility
// ============================================================================

/// Iterator that wraps a `Vec<Row>` for testing and compatibility.
///
/// This is useful for converting materialized results back into an iterator
/// or for testing iterator-based code with fixed data.
pub struct VecIterator {
    rows: std::vec::IntoIter<Row>,
    schema: Vec<ColumnMetadata>,
}

impl VecIterator {
    /// Creates a new vec iterator from rows and schema.
    pub fn new(rows: Vec<Row>, schema: Vec<ColumnMetadata>) -> Self {
        Self {
            rows: rows.into_iter(),
            schema,
        }
    }
}

impl RowIterator for VecIterator {
    fn next_row(&mut self) -> Option<Result<Row>> {
        self.rows.next().map(Ok)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// ValuesIterator - Lazily evaluates inline VALUES rows
// ============================================================================

/// Streaming iterator for a type-checked VALUES relation.
pub struct ValuesIterator {
    rows: std::vec::IntoIter<Vec<TypedExpr>>,
    schema: Vec<ColumnMetadata>,
    context_values: Vec<SqlValue>,
    next_row_id: u64,
}

impl ValuesIterator {
    /// Creates a VALUES iterator without materializing every evaluated row.
    ///
    /// Correlated VALUES subqueries evaluate column references against a copy
    /// of the current outer row. Top-level VALUES queries use an empty context.
    pub fn new(
        rows: Vec<Vec<TypedExpr>>,
        schema: Vec<ColumnMetadata>,
        outer: Option<&Row>,
    ) -> Self {
        Self {
            rows: rows.into_iter(),
            schema,
            context_values: outer.map(|row| row.values.clone()).unwrap_or_default(),
            next_row_id: 0,
        }
    }
}

impl RowIterator for ValuesIterator {
    fn next_row(&mut self) -> Option<Result<Row>> {
        let expressions = self.rows.next()?;
        let context = EvalContext::new(&self.context_values);
        let values = expressions
            .iter()
            .map(|expression| crate::executor::evaluator::evaluate(expression, &context))
            .collect::<Result<Vec<_>>>();
        let row_id = self.next_row_id;
        self.next_row_id = self.next_row_id.saturating_add(1);
        Some(values.map(|values| Row::new(row_id, values)))
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Span;
    use crate::planner::types::ResolvedType;

    fn sample_schema() -> Vec<ColumnMetadata> {
        vec![
            ColumnMetadata::new("id", ResolvedType::Integer),
            ColumnMetadata::new("name", ResolvedType::Text),
        ]
    }

    fn sample_rows() -> Vec<Row> {
        vec![
            Row::new(
                1,
                vec![SqlValue::Integer(1), SqlValue::Text("alice".into())],
            ),
            Row::new(2, vec![SqlValue::Integer(2), SqlValue::Text("bob".into())]),
            Row::new(
                3,
                vec![SqlValue::Integer(3), SqlValue::Text("carol".into())],
            ),
            Row::new(4, vec![SqlValue::Integer(4), SqlValue::Text("dave".into())]),
            Row::new(5, vec![SqlValue::Integer(5), SqlValue::Text("eve".into())]),
        ]
    }

    #[test]
    fn vec_iterator_returns_all_rows() {
        let rows = sample_rows();
        let expected_len = rows.len();
        let mut iter = VecIterator::new(rows, sample_schema());

        let mut count = 0;
        while let Some(Ok(_)) = iter.next_row() {
            count += 1;
        }
        assert_eq!(count, expected_len);
    }

    #[test]
    fn filter_iterator_filters_rows() {
        use crate::ast::expr::BinaryOp;
        use crate::planner::typed_expr::{TypedExpr, TypedExprKind};

        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        // Filter: id > 2
        let predicate = TypedExpr {
            kind: TypedExprKind::BinaryOp {
                left: Box::new(TypedExpr {
                    kind: TypedExprKind::ColumnRef {
                        table: "test".into(),
                        column: "id".into(),
                        column_index: 0,
                    },
                    resolved_type: ResolvedType::Integer,
                    span: Span::default(),
                }),
                op: BinaryOp::Gt,
                right: Box::new(TypedExpr::literal(
                    crate::ast::expr::Literal::Number("2".into()),
                    ResolvedType::Integer,
                    Span::default(),
                )),
            },
            resolved_type: ResolvedType::Boolean,
            span: Span::default(),
        };

        let mut filter = FilterIterator::new(input, predicate);

        let mut results = Vec::new();
        while let Some(Ok(row)) = filter.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].row_id, 3);
        assert_eq!(results[1].row_id, 4);
        assert_eq!(results[2].row_id, 5);
    }

    #[test]
    fn limit_iterator_limits_rows() {
        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        let mut limit = LimitIterator::new(input, Some(2), None);

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].row_id, 1);
        assert_eq!(results[1].row_id, 2);
    }

    #[test]
    fn limit_iterator_applies_offset() {
        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        let mut limit = LimitIterator::new(input, Some(2), Some(2));

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].row_id, 3);
        assert_eq!(results[1].row_id, 4);
    }

    #[test]
    fn limit_iterator_offset_only() {
        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        let mut limit = LimitIterator::new(input, None, Some(3));

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].row_id, 4);
        assert_eq!(results[1].row_id, 5);
    }

    fn score_sort_key() -> SortExpr {
        use crate::planner::typed_expr::{TypedExpr, TypedExprKind};
        SortExpr {
            expr: TypedExpr {
                kind: TypedExprKind::ColumnRef {
                    table: "test".into(),
                    column: "id".into(),
                    column_index: 0,
                },
                resolved_type: ResolvedType::Integer,
                span: Span::default(),
            },
            asc: true,
            nulls_first: false,
        }
    }

    #[test]
    fn limit_iterator_with_ties_keeps_boundary_peers() {
        // Keys: 10, 20, 20, 20, 30 — limit 2 keeps 10, 20 plus both 20 peers.
        let rows = vec![
            Row::new(1, vec![SqlValue::Integer(10)]),
            Row::new(2, vec![SqlValue::Integer(20)]),
            Row::new(3, vec![SqlValue::Integer(20)]),
            Row::new(4, vec![SqlValue::Integer(20)]),
            Row::new(5, vec![SqlValue::Integer(30)]),
        ];
        let schema = vec![ColumnMetadata::new("id", ResolvedType::Integer)];
        let input = VecIterator::new(rows, schema);
        let mut limit = LimitIterator::with_ties(input, Some(2), None, vec![score_sort_key()]);

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row.row_id);
        }
        assert_eq!(results, vec![1, 2, 3, 4]);
    }

    #[test]
    fn limit_iterator_with_ties_stops_on_the_first_non_peer() {
        let rows = vec![
            Row::new(1, vec![SqlValue::Integer(10)]),
            Row::new(2, vec![SqlValue::Integer(20)]),
            Row::new(3, vec![SqlValue::Integer(30)]),
        ];
        let schema = vec![ColumnMetadata::new("id", ResolvedType::Integer)];
        let input = VecIterator::new(rows, schema);
        let mut limit = LimitIterator::with_ties(input, Some(2), None, vec![score_sort_key()]);

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row.row_id);
        }
        assert_eq!(results, vec![1, 2]);
        // The iterator is fused after the tie scan ends.
        assert!(limit.next_row().is_none());
    }

    #[test]
    fn limit_iterator_with_ties_null_keys_are_peers() {
        let rows = vec![
            Row::new(1, vec![SqlValue::Null]),
            Row::new(2, vec![SqlValue::Null]),
            Row::new(3, vec![SqlValue::Integer(1)]),
        ];
        let schema = vec![ColumnMetadata::new("id", ResolvedType::Integer)];
        let input = VecIterator::new(rows, schema);
        let mut limit = LimitIterator::with_ties(input, Some(1), None, vec![score_sort_key()]);

        let mut results = Vec::new();
        while let Some(Ok(row)) = limit.next_row() {
            results.push(row.row_id);
        }
        assert_eq!(results, vec![1, 2]);
    }

    #[test]
    fn limit_iterator_with_ties_zero_limit_yields_nothing() {
        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);
        let mut limit = LimitIterator::with_ties(input, Some(0), None, vec![score_sort_key()]);
        assert!(limit.next_row().is_none());
    }

    #[test]
    fn sort_iterator_sorts_rows() {
        use crate::planner::typed_expr::{SortExpr, TypedExpr, TypedExprKind};

        let rows = vec![
            Row::new(
                1,
                vec![SqlValue::Integer(3), SqlValue::Text("carol".into())],
            ),
            Row::new(
                2,
                vec![SqlValue::Integer(1), SqlValue::Text("alice".into())],
            ),
            Row::new(3, vec![SqlValue::Integer(2), SqlValue::Text("bob".into())]),
        ];
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        // Sort by id ASC
        let order_by = vec![SortExpr {
            expr: TypedExpr {
                kind: TypedExprKind::ColumnRef {
                    table: "test".into(),
                    column: "id".into(),
                    column_index: 0,
                },
                resolved_type: ResolvedType::Integer,
                span: Span::default(),
            },
            asc: true,
            nulls_first: false,
        }];

        let mut sort = SortIterator::new(input, &order_by).unwrap();

        let mut results = Vec::new();
        while let Some(Ok(row)) = sort.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].values[0], SqlValue::Integer(1));
        assert_eq!(results[1].values[0], SqlValue::Integer(2));
        assert_eq!(results[2].values[0], SqlValue::Integer(3));
    }

    #[test]
    fn sort_iterator_memory_limit_exceeded_returns_resource_exhausted() {
        use crate::executor::memory::SpillPolicy;

        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);
        let policy = MemoryPolicy::new(Some(1), SpillPolicy::FailFast);

        let err = match SortIterator::new_with_policy(input, &[], Some(policy)) {
            Ok(_) => panic!("expected sort iterator memory limit error"),
            Err(err) => err,
        };

        assert!(matches!(err, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn sort_iterator_sorts_descending() {
        use crate::planner::typed_expr::{SortExpr, TypedExpr, TypedExprKind};

        let rows = vec![
            Row::new(
                1,
                vec![SqlValue::Integer(1), SqlValue::Text("alice".into())],
            ),
            Row::new(
                2,
                vec![SqlValue::Integer(3), SqlValue::Text("carol".into())],
            ),
            Row::new(3, vec![SqlValue::Integer(2), SqlValue::Text("bob".into())]),
        ];
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        // Sort by id DESC
        let order_by = vec![SortExpr {
            expr: TypedExpr {
                kind: TypedExprKind::ColumnRef {
                    table: "test".into(),
                    column: "id".into(),
                    column_index: 0,
                },
                resolved_type: ResolvedType::Integer,
                span: Span::default(),
            },
            asc: false,
            nulls_first: false,
        }];

        let mut sort = SortIterator::new(input, &order_by).unwrap();

        let mut results = Vec::new();
        while let Some(Ok(row)) = sort.next_row() {
            results.push(row);
        }

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].values[0], SqlValue::Integer(3));
        assert_eq!(results[1].values[0], SqlValue::Integer(2));
        assert_eq!(results[2].values[0], SqlValue::Integer(1));
    }

    #[test]
    fn composed_pipeline_filter_then_limit() {
        use crate::ast::expr::BinaryOp;
        use crate::planner::typed_expr::{TypedExpr, TypedExprKind};

        let rows = sample_rows();
        let schema = sample_schema();
        let input = VecIterator::new(rows, schema);

        // Filter: id > 1
        let predicate = TypedExpr {
            kind: TypedExprKind::BinaryOp {
                left: Box::new(TypedExpr {
                    kind: TypedExprKind::ColumnRef {
                        table: "test".into(),
                        column: "id".into(),
                        column_index: 0,
                    },
                    resolved_type: ResolvedType::Integer,
                    span: Span::default(),
                }),
                op: BinaryOp::Gt,
                right: Box::new(TypedExpr::literal(
                    crate::ast::expr::Literal::Number("1".into()),
                    ResolvedType::Integer,
                    Span::default(),
                )),
            },
            resolved_type: ResolvedType::Boolean,
            span: Span::default(),
        };

        let filtered = FilterIterator::new(input, predicate);
        let mut limited = LimitIterator::new(filtered, Some(2), None);

        let mut results = Vec::new();
        while let Some(Ok(row)) = limited.next_row() {
            results.push(row);
        }

        // Should get rows 2, 3 (id > 1, then limit 2)
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].row_id, 2);
        assert_eq!(results[1].row_id, 3);
    }
}
