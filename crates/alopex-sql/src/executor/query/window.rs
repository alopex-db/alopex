//! Execution of SQL window functions.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use alopex_core::sql::spill::{
    create_spill_file, ensure_spill_dir, spill_io_error as core_spill_io_error,
};
use alopex_core::sql::stream::ByteSized;

use crate::ast::expr::Literal;
use crate::ast::{WindowFrame, WindowFrameBound, WindowFrameUnits};
use crate::catalog::ColumnMetadata;
use crate::executor::evaluator::{self, EvalContext};
use crate::executor::memory::{
    CheckedMemoryBudget, MemoryPolicy, SpillPolicy, memory_limit_exceeded, row_accounted_bytes,
    values_payload_bytes,
};
use crate::executor::{ExecutorError, Result, Row};
use crate::planner::logical_plan::{
    OffsetWindowFunction, ValueWindowFunction, WindowExpr, WindowFunction,
};
use crate::planner::typed_expr::{SortExpr, TypedExpr, TypedExprKind};
use crate::planner::{AggregateExpr, AggregateFunction};
use crate::storage::{RowCodec, SqlValue};

use super::aggregate::{Accumulator, create_accumulator_for_aggregate};
use super::iterator::{RowIterator, SortIterator, VecIterator, compare_key_values, compare_single};

/// Upper bound on aggregate input visits for one explicit frame expression.
/// This turns the generic O(partition_rows * average_frame_width) evaluator
/// into a deterministic resource failure instead of unbounded CPU work.
const MAX_EXPLICIT_FRAME_VISITS: u64 = 1_000_000;

/// Maximum finite `ROWS` frame bound offset eligible for the in-memory sliding
/// deque path before routing through partition-buffered / spillable evaluation.
const MAX_SLIDING_ROWS_BOUND: u64 = 16_384;

/// Physical input ordering preserved or required across chained window stages.
#[derive(Clone, Debug)]
pub(crate) enum WindowInputOrdering {
    None,
    RowIdAsc,
    ByExprs(Vec<SortExpr>),
}

#[derive(Default)]
struct ExplicitFrameBudget {
    aggregate_visits: u64,
    range_boundary_probes: u64,
}

impl ExplicitFrameBudget {
    fn charge_aggregate_visits(&mut self, visits: u64) -> Result<()> {
        self.aggregate_visits = self
            .aggregate_visits
            .checked_add(visits)
            .ok_or_else(frame_overflow)?;
        if self.aggregate_visits > MAX_EXPLICIT_FRAME_VISITS {
            return Err(ExecutorError::ResourceExhausted {
                message: format!(
                    "explicit window frame requires more than \
                     {MAX_EXPLICIT_FRAME_VISITS} aggregate input visits"
                ),
            });
        }
        Ok(())
    }

    fn charge_range_boundary_probes(&mut self, probes: u64) -> Result<()> {
        self.range_boundary_probes = self
            .range_boundary_probes
            .checked_add(probes)
            .ok_or_else(frame_overflow)?;
        if self.range_boundary_probes > MAX_EXPLICIT_FRAME_VISITS {
            return Err(ExecutorError::ResourceExhausted {
                message: format!(
                    "explicit RANGE frame requires more than \
                     {MAX_EXPLICIT_FRAME_VISITS} boundary probes"
                ),
            });
        }
        Ok(())
    }
}

/// Stage-local observations with a shared admission limit across chained windows.
#[derive(Debug)]
struct WindowBudget {
    shared: Rc<RefCell<CheckedMemoryBudget>>,
    budget: CheckedMemoryBudget,
    policy: Option<MemoryPolicy>,
}

impl WindowBudget {
    fn shared_limit(policy: Option<&MemoryPolicy>) -> Rc<RefCell<CheckedMemoryBudget>> {
        let limit_only =
            policy.map(|policy| MemoryPolicy::new(policy.limit_bytes(), SpillPolicy::FailFast));
        Rc::new(RefCell::new(CheckedMemoryBudget::new(limit_only)))
    }

    #[cfg(test)]
    fn new(policy: Option<&MemoryPolicy>) -> Self {
        Self::with_shared(policy, Self::shared_limit(policy))
    }

    fn with_shared(
        policy: Option<&MemoryPolicy>,
        shared: Rc<RefCell<CheckedMemoryBudget>>,
    ) -> Self {
        Self {
            shared,
            budget: CheckedMemoryBudget::new(policy.cloned()).with_stage("window"),
            policy: policy.cloned(),
        }
    }

    fn spill_directory(&self) -> Option<&Path> {
        self.policy.as_ref().and_then(MemoryPolicy::spill_directory)
    }

    fn check_single(&self, bytes: u64) -> Result<()> {
        self.budget.check_single(bytes)
    }

    fn fits(&self, additional: u64) -> Result<bool> {
        self.shared.borrow().fits(additional)
    }

    fn try_reserve(&mut self, bytes: u64) -> Result<()> {
        self.shared.borrow_mut().try_reserve(bytes)?;
        self.budget.try_reserve(bytes)
    }

    fn release(&mut self, bytes: u64) -> Result<()> {
        self.budget.release(bytes)?;
        self.shared.borrow_mut().release(bytes)
    }

    /// Update one tracked reservation slot cleanly via checked delta reserve/release.
    fn set_reserved(&mut self, slot: &mut u64, new_bytes: u64) -> Result<()> {
        if new_bytes > *slot {
            self.try_reserve(new_bytes - *slot)?;
        } else if new_bytes < *slot {
            self.release(*slot - new_bytes)?;
        }
        *slot = new_bytes;
        Ok(())
    }

    /// Release any remaining bytes held by a slot (used on completion/drop).
    fn release_slot(&mut self, slot: &mut u64) {
        if *slot > 0 {
            let amount = *slot;
            *slot = 0;
            let retained = self.budget.used_bytes();
            let _ = self.release(amount.min(retained));
        }
    }

    #[cfg(test)]
    fn used_bytes(&self) -> u64 {
        self.budget.used_bytes()
    }
}

impl Drop for WindowBudget {
    fn drop(&mut self) {
        let remaining = self.budget.used_bytes();
        if remaining > 0 {
            let _ = self.release(remaining);
        }
    }
}

#[derive(Debug)]
struct WindowMemory {
    shared: Rc<RefCell<WindowBudget>>,
}

impl WindowMemory {
    #[cfg(test)]
    fn new(policy: Option<&MemoryPolicy>) -> Self {
        Self {
            shared: Rc::new(RefCell::new(WindowBudget::new(policy))),
        }
    }

    fn from_shared(shared: Rc<RefCell<WindowBudget>>) -> Self {
        Self { shared }
    }

    fn reserve_bytes(&mut self, bytes: u64) -> Result<()> {
        self.shared.borrow_mut().try_reserve(bytes)
    }

    fn release_bytes(&mut self, bytes: u64) -> Result<()> {
        self.shared.borrow_mut().release(bytes)
    }
}

/// Streaming and spillable window iterator.
///
/// Each `WindowExpr` executes as a chained stage over either already-ordered input
/// or a bounded `SortIterator` (`partition_by ASC`, `order_by`). Row IDs are
/// preserved across every stage so outer `LateMaterializeIterator` hydration
/// remains valid above window operators.
pub struct WindowIterator<'a> {
    stage: Box<dyn RowIterator + 'a>,
    schema: Vec<ColumnMetadata>,
    output_ordering: WindowInputOrdering,
    #[cfg(test)]
    budget: Rc<RefCell<CheckedMemoryBudget>>,
    finished: bool,
}

impl<'a> WindowIterator<'a> {
    pub fn new<I: RowIterator + 'a>(
        input: I,
        windows: Vec<WindowExpr>,
        memory: Option<&MemoryPolicy>,
    ) -> Result<Self> {
        Self::new_with_ordering(input, windows, WindowInputOrdering::None, memory)
    }

    pub(crate) fn new_with_ordering<I: RowIterator + 'a>(
        input: I,
        windows: Vec<WindowExpr>,
        input_ordering: WindowInputOrdering,
        memory: Option<&MemoryPolicy>,
    ) -> Result<Self> {
        let budget = WindowBudget::shared_limit(memory);
        let mut stage: Box<dyn RowIterator + 'a> = Box::new(input);
        let mut schema = stage.schema().to_vec();
        let mut current_ordering = input_ordering;
        let policy_owned = memory.cloned();

        for (index, window) in windows.into_iter().enumerate() {
            validate_window_expr(&window)?;
            let required = required_window_ordering(&window);
            if !satisfies_window_ordering(&current_ordering, &required) {
                let sorted = SortIterator::new_with_policy(stage, &required, policy_owned.clone())?;
                current_ordering = WindowInputOrdering::ByExprs(required);
                stage = Box::new(sorted);
            }

            let out_col_name = format!("__window_{index}");
            let mut next_schema = schema;
            next_schema.push(ColumnMetadata::new(
                out_col_name,
                window.result_type.clone(),
            ));
            schema = next_schema.clone();
            let stage_budget = WindowBudget::with_shared(memory, Rc::clone(&budget));
            stage = build_window_stage(
                stage,
                window,
                next_schema,
                Rc::new(RefCell::new(stage_budget)),
            )?;
        }

        Ok(Self {
            stage,
            schema,
            output_ordering: current_ordering,
            #[cfg(test)]
            budget,
            finished: false,
        })
    }

    pub(crate) fn output_ordering(&self) -> &WindowInputOrdering {
        &self.output_ordering
    }

    #[cfg(test)]
    fn accounted_memory_bytes(&self) -> u64 {
        self.budget.borrow().used_bytes()
    }
}

impl<'a> RowIterator for WindowIterator<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.finished {
            return None;
        }
        match self.stage.next_row() {
            Some(Ok(row)) => Some(Ok(row)),
            Some(Err(err)) => {
                self.finished = true;
                self.stage = Box::new(VecIterator::new(Vec::new(), self.schema.clone()));
                Some(Err(err))
            }
            None => {
                self.finished = true;
                self.stage = Box::new(VecIterator::new(Vec::new(), self.schema.clone()));
                None
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

fn validate_window_expr(window: &WindowExpr) -> Result<()> {
    if let WindowFunction::Aggregate(aggregate) = &window.function
        && (aggregate.filter.is_some() || !aggregate.order_by.is_empty())
    {
        return Err(ExecutorError::InvalidOperation {
            operation: "window aggregate".into(),
            reason: "FILTER and aggregate ORDER BY are not supported in window \
                     aggregate calls"
                .into(),
        });
    }
    Ok(())
}

fn required_window_ordering(window: &WindowExpr) -> Vec<SortExpr> {
    let mut sort_exprs = window
        .partition_by
        .iter()
        .cloned()
        .map(SortExpr::asc)
        .collect::<Vec<_>>();
    sort_exprs.extend(window.order_by.iter().cloned());
    sort_exprs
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

fn satisfies_window_ordering(ordering: &WindowInputOrdering, required: &[SortExpr]) -> bool {
    if required.is_empty() {
        return true;
    }
    match ordering {
        WindowInputOrdering::None => false,
        WindowInputOrdering::RowIdAsc => {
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
        WindowInputOrdering::ByExprs(phys) => {
            phys.len() >= required.len()
                && required.iter().zip(phys.iter()).all(|(req, p)| {
                    req.asc == p.asc
                        && req.nulls_first == p.nulls_first
                        && typed_expr_same_col(&req.expr, &p.expr)
                })
        }
    }
}

fn build_window_stage<'a>(
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
) -> Result<Box<dyn RowIterator + 'a>> {
    match &window.function {
        WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => Ok(
            Box::new(StreamingRankStage::new(input, window, schema, budget)),
        ),
        WindowFunction::Value(ValueWindowFunction::FirstValue(_))
            if is_unbounded_preceding_first_value(&window) =>
        {
            Ok(Box::new(StreamingFirstValueStage::new(
                input, window, schema, budget,
            )))
        }
        // With no window ordering every row of the partition belongs to one
        // peer group. Accumulate simple inputs once and replay the saved rows.
        WindowFunction::Aggregate(agg)
            if window.frame.is_none()
                && window.order_by.is_empty()
                && matches!(
                    agg.function,
                    AggregateFunction::Count | AggregateFunction::Sum
                )
                && !agg.distinct
                && agg.filter.is_none()
                && agg.order_by.is_empty()
                && agg
                    .arg
                    .as_ref()
                    .is_none_or(|arg| matches!(arg.kind, TypedExprKind::ColumnRef { .. })) =>
        {
            Ok(Box::new(StreamingPeerGroupStage::new(
                input, window, schema, budget,
            )))
        }
        WindowFunction::Aggregate(_) if is_streaming_running_rows_frame(&window) => Ok(Box::new(
            StreamingRunningAggStage::new(input, window, schema, budget),
        )),
        WindowFunction::Aggregate(_) | WindowFunction::Value(ValueWindowFunction::LastValue(_))
            if is_peer_group_ordered_frame(&window) =>
        {
            Ok(Box::new(StreamingPeerGroupStage::new(
                input, window, schema, budget,
            )))
        }
        WindowFunction::Lag(offset_fn) | WindowFunction::Lead(offset_fn)
            if constant_non_negative_offset(offset_fn.offset.as_ref()).is_some() =>
        {
            let k = constant_non_negative_offset(offset_fn.offset.as_ref()).expect("checked Some");
            if matches!(&window.function, WindowFunction::Lag(_)) {
                Ok(Box::new(SlidingLagStage::new(
                    input, window, schema, budget, k,
                )))
            } else {
                Ok(Box::new(SlidingLeadStage::new(
                    input, window, schema, budget, k,
                )))
            }
        }
        WindowFunction::Aggregate(_) | WindowFunction::Value(_)
            if sliding_rows_bounds(&window).is_some() =>
        {
            let (keep_behind, lookahead) = sliding_rows_bounds(&window).expect("checked Some");
            Ok(Box::new(SlidingRowsStage::new(
                input,
                window,
                schema,
                budget,
                keep_behind,
                lookahead,
            )))
        }
        _ => Ok(Box::new(PartitionBufferedStage::new(
            input, window, schema, budget,
        ))),
    }
}

fn is_unbounded_preceding_first_value(window: &WindowExpr) -> bool {
    match &window.frame {
        None => true,
        Some(frame) => {
            frame.start_bound == WindowFrameBound::UnboundedPreceding
                && matches!(
                    frame.end_bound,
                    WindowFrameBound::CurrentRow | WindowFrameBound::UnboundedFollowing
                )
        }
    }
}

fn is_streaming_running_rows_frame(window: &WindowExpr) -> bool {
    matches!(
        &window.frame,
        Some(WindowFrame {
            units: WindowFrameUnits::Rows,
            start_bound: WindowFrameBound::UnboundedPreceding,
            end_bound: WindowFrameBound::CurrentRow,
        })
    )
}

fn is_peer_group_ordered_frame(window: &WindowExpr) -> bool {
    !window.order_by.is_empty()
        && match &window.frame {
            None => true,
            Some(frame) => is_default_ordered_frame(frame),
        }
}

fn constant_non_negative_offset(offset: Option<&TypedExpr>) -> Option<u64> {
    match offset {
        None => Some(1),
        Some(expr) => match &expr.kind {
            TypedExprKind::Literal(Literal::Number(s)) => s.parse::<u64>().ok(),
            _ => None,
        },
    }
}

fn sliding_rows_bounds(window: &WindowExpr) -> Option<(usize, usize)> {
    let frame = window.frame.as_ref()?;
    if frame.units != WindowFrameUnits::Rows || is_default_ordered_frame(frame) {
        return None;
    }
    if is_streaming_running_rows_frame(window) {
        return None;
    }
    let keep_behind = match frame.start_bound {
        WindowFrameBound::Preceding(n) if n <= MAX_SLIDING_ROWS_BOUND => usize::try_from(n).ok()?,
        WindowFrameBound::CurrentRow => 0,
        WindowFrameBound::Following(n) if n <= MAX_SLIDING_ROWS_BOUND => {
            let _ = usize::try_from(n).ok()?;
            0
        }
        _ => return None,
    };
    let start_ahead = match frame.start_bound {
        WindowFrameBound::Following(n) if n <= MAX_SLIDING_ROWS_BOUND => usize::try_from(n).ok()?,
        _ => 0,
    };
    let end_ahead = match frame.end_bound {
        WindowFrameBound::Preceding(n) if n <= MAX_SLIDING_ROWS_BOUND => {
            let _ = usize::try_from(n).ok()?;
            0
        }
        WindowFrameBound::CurrentRow => 0,
        WindowFrameBound::Following(n) if n <= MAX_SLIDING_ROWS_BOUND => usize::try_from(n).ok()?,
        _ => return None,
    };
    Some((keep_behind, start_ahead.max(end_ahead)))
}

// ============================================================================
// Spill file primitives (RAII-guarded, InvalidOperation on I/O errors)
// ============================================================================

#[derive(Debug)]
struct SpillFileGuard {
    path: PathBuf,
}

impl Drop for SpillFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn map_window_core_spill_error(err: alopex_core::Error) -> ExecutorError {
    match err {
        alopex_core::Error::MemoryLimitExceeded { limit, requested } => {
            memory_limit_exceeded(requested as u64, limit as u64)
        }
        other => ExecutorError::InvalidOperation {
            operation: "window spill".into(),
            reason: other.to_string(),
        },
    }
}

fn map_window_spill_io_error(operation: &str, err: std::io::Error) -> ExecutorError {
    ExecutorError::InvalidOperation {
        operation: "window spill".into(),
        reason: core_spill_io_error(operation, err).to_string(),
    }
}

struct PartitionSpillWriter {
    data_guard: Rc<SpillFileGuard>,
    data_writer: BufWriter<File>,
    offset_guard: Option<Rc<SpillFileGuard>>,
    offset_writer: Option<BufWriter<File>>,
    byte_offset: u64,
    row_count: usize,
}

impl PartitionSpillWriter {
    fn new(dir: &Path, prefix: &str, with_index: bool) -> Result<Self> {
        ensure_spill_dir(dir).map_err(map_window_core_spill_error)?;
        let (data_path, data_file) =
            create_spill_file(dir, prefix).map_err(map_window_core_spill_error)?;
        let data_guard = Rc::new(SpillFileGuard { path: data_path });
        let (offset_guard, offset_writer) = if with_index {
            let idx_prefix = format!("{prefix}_idx");
            let (idx_path, idx_file) =
                create_spill_file(dir, &idx_prefix).map_err(map_window_core_spill_error)?;
            (
                Some(Rc::new(SpillFileGuard { path: idx_path })),
                Some(BufWriter::new(idx_file)),
            )
        } else {
            (None, None)
        };
        Ok(Self {
            data_guard,
            data_writer: BufWriter::new(data_file),
            offset_guard,
            offset_writer,
            byte_offset: 0,
            row_count: 0,
        })
    }

    fn push_row(&mut self, row: &Row) -> Result<()> {
        let encoded = RowCodec::encode(&row.values);
        let len = u64::try_from(encoded.len()).map_err(|_| window_memory_overflow())?;
        if let Some(idx_writer) = &mut self.offset_writer {
            idx_writer
                .write_all(&self.byte_offset.to_le_bytes())
                .map_err(|e| map_window_spill_io_error("write spill offset", e))?;
        }
        self.data_writer
            .write_all(&row.row_id.to_le_bytes())
            .map_err(|e| map_window_spill_io_error("write spill row_id", e))?;
        self.data_writer
            .write_all(&len.to_le_bytes())
            .map_err(|e| map_window_spill_io_error("write spill len", e))?;
        self.data_writer
            .write_all(&encoded)
            .map_err(|e| map_window_spill_io_error("write spill payload", e))?;
        self.byte_offset = self
            .byte_offset
            .checked_add(16)
            .and_then(|v| v.checked_add(len))
            .ok_or_else(window_memory_overflow)?;
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or_else(window_memory_overflow)?;
        Ok(())
    }

    fn finish(mut self, budget: &RefCell<WindowBudget>) -> Result<SpilledPartition> {
        self.data_writer
            .flush()
            .map_err(|e| map_window_spill_io_error("flush partition spill", e))?;
        if let Some(mut idx_writer) = self.offset_writer {
            idx_writer
                .flush()
                .map_err(|e| map_window_spill_io_error("flush partition spill index", e))?;
        }
        let (sink, (stage, owner)) = {
            let budget = budget.borrow();
            (
                budget
                    .policy
                    .as_ref()
                    .and_then(MemoryPolicy::metrics_sink)
                    .cloned(),
                budget.budget.identity(),
            )
        };
        if let Some(sink) = sink {
            let indexed = self.offset_guard.is_some();
            let index_bytes = if indexed {
                (self.row_count as u64).saturating_mul(8)
            } else {
                0
            };
            sink.record_owned_spill(
                stage,
                owner,
                self.byte_offset.saturating_add(index_bytes),
                1 + u64::from(indexed),
            );
        }
        Ok(SpilledPartition {
            data_guard: self.data_guard,
            offset_guard: self.offset_guard,
            row_count: self.row_count,
        })
    }
}

#[derive(Clone)]
struct SpilledPartition {
    data_guard: Rc<SpillFileGuard>,
    offset_guard: Option<Rc<SpillFileGuard>>,
    row_count: usize,
}

impl SpilledPartition {
    fn row_count(&self) -> usize {
        self.row_count
    }

    fn open_reader(&self) -> Result<SpillPartitionReader> {
        let file = OpenOptions::new()
            .read(true)
            .open(&self.data_guard.path)
            .map_err(|e| map_window_spill_io_error("open partition spill reader", e))?;
        Ok(SpillPartitionReader {
            _guard: Rc::clone(&self.data_guard),
            reader: BufReader::new(file),
            remaining: self.row_count,
        })
    }

    fn open_indexed_reader(&self) -> Result<IndexedSpillReader> {
        let idx_guard =
            self.offset_guard
                .as_ref()
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "window spill".into(),
                    reason: "indexed spill reader requested without offset file".into(),
                })?;
        let data_file = OpenOptions::new()
            .read(true)
            .open(&self.data_guard.path)
            .map_err(|e| map_window_spill_io_error("open indexed data spill", e))?;
        let idx_file = OpenOptions::new()
            .read(true)
            .open(&idx_guard.path)
            .map_err(|e| map_window_spill_io_error("open indexed offset spill", e))?;
        Ok(IndexedSpillReader {
            _data_guard: Rc::clone(&self.data_guard),
            _idx_guard: Rc::clone(idx_guard),
            data_file,
            idx_file,
            row_count: self.row_count,
        })
    }
}

struct SpillPartitionReader {
    _guard: Rc<SpillFileGuard>,
    reader: BufReader<File>,
    remaining: usize,
}

impl SpillPartitionReader {
    fn next_row(&mut self) -> Result<Option<Row>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let row = read_spill_record(&mut self.reader)?.ok_or_else(|| {
            ExecutorError::InvalidOperation {
                operation: "window spill".into(),
                reason: format!(
                    "unexpected EOF with {} partition rows remaining",
                    self.remaining
                ),
            }
        })?;
        self.remaining -= 1;
        Ok(Some(row))
    }
}

struct IndexedSpillReader {
    _data_guard: Rc<SpillFileGuard>,
    _idx_guard: Rc<SpillFileGuard>,
    data_file: File,
    idx_file: File,
    row_count: usize,
}

impl IndexedSpillReader {
    fn row_count(&self) -> usize {
        self.row_count
    }

    fn read_row_at(&mut self, index: usize) -> Result<Row> {
        if index >= self.row_count {
            return Err(ExecutorError::InvalidOperation {
                operation: "window spill".into(),
                reason: format!(
                    "spilled row index {index} out of bounds ({})",
                    self.row_count
                ),
            });
        }
        let idx_pos = u64::try_from(index)
            .ok()
            .and_then(|i| i.checked_mul(8))
            .ok_or_else(window_memory_overflow)?;
        self.idx_file
            .seek(SeekFrom::Start(idx_pos))
            .map_err(|e| map_window_spill_io_error("seek spill index", e))?;
        let mut off_buf = [0u8; 8];
        self.idx_file
            .read_exact(&mut off_buf)
            .map_err(|e| map_window_spill_io_error("read spill offset", e))?;
        let data_offset = u64::from_le_bytes(off_buf);
        self.data_file
            .seek(SeekFrom::Start(data_offset))
            .map_err(|e| map_window_spill_io_error("seek spill data", e))?;
        read_spill_record(&mut self.data_file)?.ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "window spill".into(),
            reason: format!("unexpected EOF reading spilled row {index}"),
        })
    }
}

fn read_spill_record<R: Read>(reader: &mut R) -> Result<Option<Row>> {
    let mut id_buf = [0u8; 8];
    loop {
        match reader.read(&mut id_buf[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(map_window_spill_io_error("read spill row_id", err)),
        }
    }
    reader
        .read_exact(&mut id_buf[1..])
        .map_err(|e| map_window_spill_io_error("read spill row_id", e))?;
    let mut len_buf = [0u8; 8];
    reader
        .read_exact(&mut len_buf)
        .map_err(|e| map_window_spill_io_error("read spill len", e))?;
    let row_id = u64::from_le_bytes(id_buf);
    let len = usize::try_from(u64::from_le_bytes(len_buf)).map_err(|_| window_memory_overflow())?;
    let mut payload = vec![0u8; len];
    reader
        .read_exact(&mut payload)
        .map_err(|e| map_window_spill_io_error("read spill payload", e))?;
    let values = RowCodec::decode(&payload).map_err(|e| ExecutorError::InvalidOperation {
        operation: "window spill".into(),
        reason: format!("decode spilled row: {e}"),
    })?;
    Ok(Some(Row::new(row_id, values)))
}

// ============================================================================
// Spillable partition/peer buffer
// ============================================================================

struct SpillableRowBuffer {
    budget: Rc<RefCell<WindowBudget>>,
    rows: Vec<Row>,
    bytes: u64,
    writer: Option<PartitionSpillWriter>,
    needs_index: bool,
}

impl SpillableRowBuffer {
    fn new(budget: Rc<RefCell<WindowBudget>>, needs_index: bool) -> Self {
        Self {
            budget,
            rows: Vec::new(),
            bytes: 0,
            writer: None,
            needs_index,
        }
    }

    fn is_empty(&self) -> bool {
        match &self.writer {
            Some(writer) => writer.row_count == 0,
            None => self.rows.is_empty(),
        }
    }

    fn push(&mut self, row: Row) -> Result<()> {
        let row_bytes = row_accounted_bytes(&row)?;
        {
            let mut b = self.budget.borrow_mut();
            b.check_single(row_bytes)?;
            if let Some(writer) = &mut self.writer {
                writer.push_row(&row)?;
                return Ok(());
            }
            if b.fits(row_bytes)? {
                b.try_reserve(row_bytes)?;
                self.bytes += row_bytes;
                self.rows.push(row);
                return Ok(());
            }
            let Some(dir) = b.spill_directory().map(Path::to_path_buf) else {
                return b.try_reserve(row_bytes);
            };
            let mut writer = PartitionSpillWriter::new(&dir, "win_part", self.needs_index)?;
            for old in self.rows.drain(..) {
                writer.push_row(&old)?;
            }
            self.rows = Vec::new();
            writer.push_row(&row)?;
            b.release_slot(&mut self.bytes);
            self.writer = Some(writer);
            Ok(())
        }
    }

    /// Spill buffered in-memory rows before stashing an incoming row when `fits(incoming_bytes)`
    /// is false and `SpillToDisk` is enabled.
    fn spill_if_needed(&mut self, incoming_bytes: u64) -> Result<()> {
        if self.writer.is_some() || self.rows.is_empty() {
            return Ok(());
        }
        let mut b = self.budget.borrow_mut();
        if b.fits(incoming_bytes)? {
            return Ok(());
        }
        let Some(dir) = b.spill_directory().map(Path::to_path_buf) else {
            return Ok(());
        };
        let mut writer = PartitionSpillWriter::new(&dir, "win_part", self.needs_index)?;
        for old in self.rows.drain(..) {
            writer.push_row(&old)?;
        }
        self.rows = Vec::new();
        b.release_slot(&mut self.bytes);
        self.writer = Some(writer);
        Ok(())
    }

    fn finish(&mut self) -> Result<FinishedRowBuffer> {
        if let Some(writer) = self.writer.take() {
            let spilled = writer.finish(&self.budget)?;
            Ok(FinishedRowBuffer::Spilled(spilled))
        } else {
            let rows = std::mem::take(&mut self.rows);
            let bytes = self.bytes;
            self.bytes = 0;
            Ok(FinishedRowBuffer::InMemory {
                rows,
                bytes,
                budget: Rc::clone(&self.budget),
            })
        }
    }
}

impl Drop for SpillableRowBuffer {
    fn drop(&mut self) {
        self.rows.clear();
        self.budget.borrow_mut().release_slot(&mut self.bytes);
    }
}

enum FinishedRowBuffer {
    InMemory {
        rows: Vec<Row>,
        bytes: u64,
        budget: Rc<RefCell<WindowBudget>>,
    },
    Spilled(SpilledPartition),
}

// ============================================================================
// Strategy 1: S0 O(1) Streaming (ROW_NUMBER, RANK, DENSE_RANK)
// ============================================================================

struct StreamingRankStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    prev_order_key: Option<Vec<SqlValue>>,
    prev_order_key_bytes: u64,
    position: i64,
    rank: i64,
    dense_rank: i64,
    done: bool,
}

impl<'a> StreamingRankStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
    ) -> Self {
        Self {
            input,
            window,
            schema,
            budget,
            partition_key: None,
            partition_key_bytes: 0,
            prev_order_key: None,
            prev_order_key_bytes: 0,
            position: 0,
            rank: 1,
            dense_rank: 1,
            done: false,
        }
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.prev_order_key = None;
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.prev_order_key_bytes);
    }
}

impl<'a> Drop for StreamingRankStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for StreamingRankStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let mut row = match self.input.next_row() {
            Some(Ok(row)) => row,
            Some(Err(err)) => {
                self.done = true;
                self.cleanup();
                return Some(Err(err));
            }
            None => {
                self.done = true;
                self.cleanup();
                return None;
            }
        };

        let result: Result<Row> = (|| {
            let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
            let pkey_bytes = key_accounted_bytes(&pkey)?;
            self.budget.borrow_mut().try_reserve(pkey_bytes)?;
            let is_new_partition = self
                .partition_key
                .as_ref()
                .is_none_or(|prev| !partition_values_equal(prev, &pkey));

            if is_new_partition {
                self.budget
                    .borrow_mut()
                    .release_slot(&mut self.partition_key_bytes);
                self.partition_key_bytes = pkey_bytes;
                self.budget
                    .borrow_mut()
                    .release_slot(&mut self.prev_order_key_bytes);
                self.partition_key = Some(pkey);
                self.prev_order_key = None;
                self.position = 0;
                self.rank = 1;
                self.dense_rank = 1;
            } else {
                drop(pkey);
                self.budget.borrow_mut().release(pkey_bytes)?;
            }

            self.position += 1;
            let value = match &self.window.function {
                WindowFunction::RowNumber => SqlValue::BigInt(self.position),
                WindowFunction::Rank | WindowFunction::DenseRank => {
                    let okey = order_values(&row, &self.window.order_by)?;
                    let okey_bytes = key_accounted_bytes(&okey)?;
                    self.budget.borrow_mut().try_reserve(okey_bytes)?;
                    if self.position > 1
                        && self.prev_order_key.as_ref().is_some_and(|prev| {
                            compare_key_values(prev, &okey, &self.window.order_by)
                                != Ordering::Equal
                        })
                    {
                        self.rank = self.position;
                        self.dense_rank += 1;
                    }
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.prev_order_key_bytes);
                    self.prev_order_key_bytes = okey_bytes;
                    self.prev_order_key = Some(okey);
                    if matches!(self.window.function, WindowFunction::Rank) {
                        SqlValue::BigInt(self.rank)
                    } else {
                        SqlValue::BigInt(self.dense_rank)
                    }
                }
                _ => unreachable!("non-rank function in StreamingRankStage"),
            };

            row.values.push(value);
            Ok(row)
        })();

        if result.is_err() {
            self.done = true;
            self.cleanup();
        }
        Some(result)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 2: S0 O(1) Streaming FIRST_VALUE
// ============================================================================

struct StreamingFirstValueStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    cached_value: Option<SqlValue>,
    cached_value_bytes: u64,
    done: bool,
}

impl<'a> StreamingFirstValueStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
    ) -> Self {
        Self {
            input,
            window,
            schema,
            budget,
            partition_key: None,
            partition_key_bytes: 0,
            cached_value: None,
            cached_value_bytes: 0,
            done: false,
        }
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.cached_value = None;
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.cached_value_bytes);
    }
}

impl<'a> Drop for StreamingFirstValueStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for StreamingFirstValueStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let mut row = match self.input.next_row() {
            Some(Ok(row)) => row,
            Some(Err(err)) => {
                self.done = true;
                self.cleanup();
                return Some(Err(err));
            }
            None => {
                self.done = true;
                self.cleanup();
                return None;
            }
        };

        let result: Result<Row> = (|| {
            let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
            let is_new = self
                .partition_key
                .as_ref()
                .is_none_or(|prev| !partition_values_equal(prev, &pkey));
            if is_new {
                let pkey_bytes = key_accounted_bytes(&pkey)?;
                self.budget
                    .borrow_mut()
                    .set_reserved(&mut self.partition_key_bytes, pkey_bytes)?;
                self.partition_key = Some(pkey);

                let expr = match &self.window.function {
                    WindowFunction::Value(ValueWindowFunction::FirstValue(e)) => e,
                    _ => unreachable!("non-FirstValue in StreamingFirstValueStage"),
                };
                let val = evaluator::evaluate(expr, &EvalContext::new(&row.values))?;
                let val_bytes = val.estimated_bytes();
                self.budget
                    .borrow_mut()
                    .set_reserved(&mut self.cached_value_bytes, val_bytes)?;
                self.cached_value = Some(val);
            }
            let val = self.cached_value.clone().unwrap_or(SqlValue::Null);
            row.values.push(val);
            Ok(row)
        })();

        if result.is_err() {
            self.done = true;
            self.cleanup();
        }
        Some(result)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 3: S0 O(1) Streaming Running Aggregate (ROWS UNBOUNDED PRECEDING..CURRENT ROW)
// ============================================================================

struct StreamingRunningAggStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    aggregate: AggregateExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    acc: Option<Box<dyn Accumulator>>,
    acc_bytes: u64,
    temp_row_bytes: u64,
    done: bool,
}

impl<'a> StreamingRunningAggStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
    ) -> Self {
        let aggregate = match &window.function {
            WindowFunction::Aggregate(agg) => agg.clone(),
            _ => unreachable!(),
        };
        Self {
            input,
            window,
            aggregate,
            schema,
            budget,
            partition_key: None,
            partition_key_bytes: 0,
            acc: None,
            acc_bytes: 0,
            temp_row_bytes: 0,
            done: false,
        }
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.acc = None;
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.acc_bytes);
        b.release_slot(&mut self.temp_row_bytes);
    }
}

impl<'a> Drop for StreamingRunningAggStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for StreamingRunningAggStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let mut row = match self.input.next_row() {
            Some(Ok(row)) => row,
            Some(Err(err)) => {
                self.done = true;
                self.cleanup();
                return Some(Err(err));
            }
            None => {
                self.done = true;
                self.cleanup();
                return None;
            }
        };

        let result: Result<Row> = (|| {
            let cur_row_bytes = row_accounted_bytes(&row)?;
            self.budget
                .borrow_mut()
                .set_reserved(&mut self.temp_row_bytes, cur_row_bytes)?;

            let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
            let is_new = self
                .partition_key
                .as_ref()
                .is_none_or(|prev| !partition_values_equal(prev, &pkey));
            if is_new {
                let pkey_bytes = key_accounted_bytes(&pkey)?;
                self.budget
                    .borrow_mut()
                    .set_reserved(&mut self.partition_key_bytes, pkey_bytes)?;
                self.partition_key = Some(pkey);
                let new_acc = create_accumulator_for_aggregate(&self.aggregate);
                let init_bytes = new_acc.retained_bytes();
                self.budget
                    .borrow_mut()
                    .set_reserved(&mut self.acc_bytes, init_bytes)?;
                self.acc = Some(new_acc);
            }

            let args = aggregate_values(&self.aggregate, &row)?;
            let arg_temp = values_payload_bytes(&args)?;
            self.budget.borrow_mut().try_reserve(arg_temp)?;
            let update_res = {
                let acc = self.acc.as_mut().expect("accumulator initialized");
                acc.update_values(&args).and_then(|()| {
                    let retained = acc.retained_bytes();
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.acc_bytes, retained)
                })
            };
            let _ = self.budget.borrow_mut().release(arg_temp);
            update_res?;

            let out_val = self
                .acc
                .as_ref()
                .expect("accumulator initialized")
                .finalize()?;
            let out_temp = out_val.estimated_bytes();
            self.budget.borrow_mut().try_reserve(out_temp)?;
            let _ = self.budget.borrow_mut().release(out_temp);
            self.budget
                .borrow_mut()
                .release_slot(&mut self.temp_row_bytes);

            row.values.push(out_val);
            Ok(row)
        })();

        if result.is_err() {
            self.done = true;
            self.cleanup();
        }
        Some(result)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 4: Peer-Group Scoped Streaming + Spillable (RANGE UNBOUNDED PRECEDING..CURRENT ROW)
// ============================================================================

struct StreamingPeerGroupStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    peer_key: Option<Vec<SqlValue>>,
    peer_key_bytes: u64,
    acc: Option<Box<dyn Accumulator>>,
    acc_bytes: u64,
    peer_buffer: SpillableRowBuffer,
    last_peer_row: Option<Row>,
    last_peer_row_bytes: u64,
    stashed_row: Option<Row>,
    stashed_bytes: u64,
    out_stream: Option<PeerOutStream>,
    input_exhausted: bool,
    done: bool,
}

enum PeerOutStream {
    InMemory {
        iter: std::vec::IntoIter<Row>,
        remaining_bytes: u64,
        val: SqlValue,
        val_bytes: u64,
    },
    Spilled {
        reader: SpillPartitionReader,
        val: SqlValue,
        val_bytes: u64,
    },
}

impl<'a> StreamingPeerGroupStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
    ) -> Self {
        Self {
            input,
            window,
            schema,
            budget: Rc::clone(&budget),
            partition_key: None,
            partition_key_bytes: 0,
            peer_key: None,
            peer_key_bytes: 0,
            acc: None,
            acc_bytes: 0,
            peer_buffer: SpillableRowBuffer::new(budget, false),
            last_peer_row: None,
            last_peer_row_bytes: 0,
            stashed_row: None,
            stashed_bytes: 0,
            out_stream: None,
            input_exhausted: false,
            done: false,
        }
    }

    fn reset_partition_acc(&mut self) -> Result<()> {
        if let WindowFunction::Aggregate(agg) = &self.window.function {
            let new_acc = create_accumulator_for_aggregate(agg);
            let bytes = new_acc.retained_bytes();
            self.budget
                .borrow_mut()
                .set_reserved(&mut self.acc_bytes, bytes)?;
            self.acc = Some(new_acc);
        }
        Ok(())
    }

    fn flush_peer_group(&mut self) -> Result<()> {
        let val = match &self.window.function {
            WindowFunction::Aggregate(_) => {
                let acc = self.acc.as_ref().expect("acc initialized");
                acc.finalize()?
            }
            WindowFunction::Value(ValueWindowFunction::LastValue(expr)) => {
                let last = self
                    .last_peer_row
                    .as_ref()
                    .expect("non-empty peer group has last row");
                evaluator::evaluate(expr, &EvalContext::new(&last.values))?
            }
            _ => unreachable!(),
        };
        self.last_peer_row = None;
        self.budget
            .borrow_mut()
            .release_slot(&mut self.last_peer_row_bytes);

        let val_bytes = val.estimated_bytes();
        self.peer_buffer.spill_if_needed(val_bytes)?;
        let finished = self.peer_buffer.finish()?;
        let reservation = self.budget.borrow_mut().try_reserve(val_bytes);
        if let Err(err) = reservation {
            if let FinishedRowBuffer::InMemory {
                mut rows,
                mut bytes,
                budget,
            } = finished
            {
                rows.clear();
                budget.borrow_mut().release_slot(&mut bytes);
            }
            return Err(err);
        }

        match finished {
            FinishedRowBuffer::InMemory { rows, bytes, .. } => {
                self.out_stream = Some(PeerOutStream::InMemory {
                    iter: rows.into_iter(),
                    remaining_bytes: bytes,
                    val,
                    val_bytes,
                });
            }
            FinishedRowBuffer::Spilled(spilled) => {
                let reader = match spilled.open_reader() {
                    Ok(r) => r,
                    Err(err) => {
                        self.budget.borrow_mut().release_slot(&mut { val_bytes });
                        return Err(err);
                    }
                };
                self.out_stream = Some(PeerOutStream::Spilled {
                    reader,
                    val,
                    val_bytes,
                });
            }
        }
        Ok(())
    }

    fn next_from_out_stream(&mut self) -> Result<Option<Row>> {
        let Some(stream) = &mut self.out_stream else {
            return Ok(None);
        };
        match stream {
            PeerOutStream::InMemory {
                iter,
                remaining_bytes,
                val,
                val_bytes,
            } => {
                if let Some(mut row) = iter.next() {
                    let rb = row_accounted_bytes(&row)?;
                    let mut b = self.budget.borrow_mut();
                    let dec = rb.min(*remaining_bytes);
                    *remaining_bytes -= dec;
                    b.release(dec)?;
                    let cloned_val = val.clone();
                    if iter.as_slice().is_empty() {
                        b.release_slot(remaining_bytes);
                        b.release_slot(val_bytes);
                        drop(b);
                        self.out_stream = None;
                    }
                    row.values.push(cloned_val);
                    Ok(Some(row))
                } else {
                    self.budget.borrow_mut().release_slot(remaining_bytes);
                    self.budget.borrow_mut().release_slot(val_bytes);
                    self.out_stream = None;
                    Ok(None)
                }
            }
            PeerOutStream::Spilled {
                reader,
                val,
                val_bytes,
            } => {
                if let Some(mut row) = reader.next_row()? {
                    row.values.push(val.clone());
                    Ok(Some(row))
                } else {
                    self.budget.borrow_mut().release_slot(val_bytes);
                    self.out_stream = None;
                    Ok(None)
                }
            }
        }
    }

    fn push_into_current_peer(&mut self, row: Row) -> Result<()> {
        if let WindowFunction::Aggregate(agg) = &self.window.function {
            let args = aggregate_values(agg, &row)?;
            let temp = values_payload_bytes(&args)?;
            self.budget.borrow_mut().try_reserve(temp)?;
            let res = {
                let acc = self.acc.as_mut().expect("acc initialized");
                acc.update_values(&args).and_then(|()| {
                    let retained = acc.retained_bytes();
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.acc_bytes, retained)
                })
            };
            let _ = self.budget.borrow_mut().release(temp);
            res?;
        } else {
            let rb = row_accounted_bytes(&row)?;
            self.budget
                .borrow_mut()
                .set_reserved(&mut self.last_peer_row_bytes, rb)?;
            self.last_peer_row = Some(row.clone());
        }
        self.peer_buffer.push(row)
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.peer_key = None;
        self.acc = None;
        self.last_peer_row = None;
        self.stashed_row = None;
        if let Some(mut stream) = self.out_stream.take() {
            let mut b = self.budget.borrow_mut();
            match &mut stream {
                PeerOutStream::InMemory {
                    remaining_bytes,
                    val_bytes,
                    ..
                } => {
                    b.release_slot(remaining_bytes);
                    b.release_slot(val_bytes);
                }
                PeerOutStream::Spilled { val_bytes, .. } => {
                    b.release_slot(val_bytes);
                }
            }
        }
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.peer_key_bytes);
        b.release_slot(&mut self.acc_bytes);
        b.release_slot(&mut self.last_peer_row_bytes);
        b.release_slot(&mut self.stashed_bytes);
    }
}

impl<'a> Drop for StreamingPeerGroupStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for StreamingPeerGroupStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let res: Result<Option<Row>> = (|| {
            loop {
                if let Some(row) = self.next_from_out_stream()? {
                    return Ok(Some(row));
                }

                let incoming = if let Some(stashed) = self.stashed_row.take() {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.stashed_bytes);
                    Some(stashed)
                } else if !self.input_exhausted {
                    match self.input.next_row() {
                        Some(r) => Some(r?),
                        None => {
                            self.input_exhausted = true;
                            None
                        }
                    }
                } else {
                    None
                };

                let Some(row) = incoming else {
                    if !self.peer_buffer.is_empty() {
                        self.flush_peer_group()?;
                        continue;
                    }
                    self.cleanup();
                    self.done = true;
                    return Ok(None);
                };

                let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
                let okey = order_values(&row, &self.window.order_by)?;

                let new_partition = self
                    .partition_key
                    .as_ref()
                    .is_none_or(|prev| !partition_values_equal(prev, &pkey));
                let new_peer = new_partition
                    || self.peer_key.as_ref().is_none_or(|prev| {
                        compare_key_values(prev, &okey, &self.window.order_by) != Ordering::Equal
                    });

                if !self.peer_buffer.is_empty() && new_peer {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow().check_single(rb)?;
                    self.peer_buffer.spill_if_needed(rb)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.stashed_bytes, rb)?;
                    self.stashed_row = Some(row);
                    self.flush_peer_group()?;
                    continue;
                }

                if new_partition {
                    let pbytes = key_accounted_bytes(&pkey)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.partition_key_bytes, pbytes)?;
                    self.partition_key = Some(pkey);
                    self.reset_partition_acc()?;
                }
                if new_peer {
                    let obytes = key_accounted_bytes(&okey)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.peer_key_bytes, obytes)?;
                    self.peer_key = Some(okey);
                }

                self.push_into_current_peer(row)?;
            }
        })();

        match res {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => None,
            Err(err) => {
                self.done = true;
                self.cleanup();
                Some(Err(err))
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 5a: Sliding LAG(k) (O(k) deque + SpillFifo fallback under SpillToDisk)
// ============================================================================

struct SlidingLagStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    offset_fn: OffsetWindowFunction,
    k: usize,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    mem_ring: VecDeque<(Row, u64)>,
    mem_ring_bytes: u64,
    spill_fifo: Option<SpillLagFifo>,
    done: bool,
}

struct SpillLagFifo {
    k: usize,
    total_queued: usize,
    head_reader: Option<SpillPartitionReader>,
    tail_writer: PartitionSpillWriter,
    spill_dir: PathBuf,
}

impl SpillLagFifo {
    fn from_ring(
        budget: &RefCell<WindowBudget>,
        dir: &Path,
        k: usize,
        mut mem_ring: VecDeque<(Row, u64)>,
        first_overflow_row: Option<Row>,
    ) -> Result<Self> {
        let mut head_writer = PartitionSpillWriter::new(dir, "win_lag_head", false)?;
        let mut count = 0usize;
        while let Some((r, _)) = mem_ring.pop_front() {
            head_writer.push_row(&r)?;
            count += 1;
        }
        let head_spilled = head_writer.finish(budget)?;
        let head_reader = Some(head_spilled.open_reader()?);
        let mut tail_writer = PartitionSpillWriter::new(dir, "win_lag_tail", false)?;
        if let Some(r) = first_overflow_row {
            tail_writer.push_row(&r)?;
            count += 1;
        }
        Ok(Self {
            k,
            total_queued: count,
            head_reader,
            tail_writer,
            spill_dir: dir.to_path_buf(),
        })
    }

    fn push_and_pop_target(
        &mut self,
        budget: &RefCell<WindowBudget>,
        incoming: &Row,
    ) -> Result<Option<Row>> {
        if self.total_queued < self.k {
            self.tail_writer.push_row(incoming)?;
            self.total_queued += 1;
            return Ok(None);
        }
        let target = loop {
            if let Some(reader) = &mut self.head_reader
                && let Some(row) = reader.next_row()?
            {
                break row;
            }
            self.head_reader = None;
            let old_tail = std::mem::replace(
                &mut self.tail_writer,
                PartitionSpillWriter::new(&self.spill_dir, "win_lag_tail", false)?,
            );
            let spilled = old_tail.finish(budget)?;
            if spilled.row_count() == 0 {
                return Err(ExecutorError::InvalidOperation {
                    operation: "window spill".into(),
                    reason: "LAG spill FIFO empty".into(),
                });
            }
            self.head_reader = Some(spilled.open_reader()?);
        };
        self.tail_writer.push_row(incoming)?;
        Ok(Some(target))
    }
}

impl<'a> SlidingLagStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
        k_u64: u64,
    ) -> Self {
        let offset_fn = match &window.function {
            WindowFunction::Lag(f) => f.clone(),
            _ => unreachable!(),
        };
        let k = usize::try_from(k_u64).unwrap_or(usize::MAX);
        Self {
            input,
            window,
            offset_fn,
            k,
            schema,
            budget,
            partition_key: None,
            partition_key_bytes: 0,
            mem_ring: VecDeque::new(),
            mem_ring_bytes: 0,
            spill_fifo: None,
            done: false,
        }
    }

    fn reset_partition(&mut self) {
        self.mem_ring.clear();
        self.spill_fifo = None;
        self.budget
            .borrow_mut()
            .release_slot(&mut self.mem_ring_bytes);
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.reset_partition();
        self.budget
            .borrow_mut()
            .release_slot(&mut self.partition_key_bytes);
    }
}

impl<'a> Drop for SlidingLagStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for SlidingLagStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let mut row = match self.input.next_row() {
            Some(Ok(row)) => row,
            Some(Err(err)) => {
                self.done = true;
                self.cleanup();
                return Some(Err(err));
            }
            None => {
                self.done = true;
                self.cleanup();
                return None;
            }
        };

        let res: Result<Row> = (|| {
            let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
            let is_new = self
                .partition_key
                .as_ref()
                .is_none_or(|prev| !partition_values_equal(prev, &pkey));
            if is_new {
                let pb = key_accounted_bytes(&pkey)?;
                self.budget
                    .borrow_mut()
                    .set_reserved(&mut self.partition_key_bytes, pb)?;
                self.partition_key = Some(pkey);
                self.reset_partition();
            }

            if self.k == 0 {
                let val =
                    evaluator::evaluate(&self.offset_fn.value, &EvalContext::new(&row.values))?;
                row.values.push(val);
                return Ok(row);
            }

            let target = if let Some(fifo) = &mut self.spill_fifo {
                fifo.push_and_pop_target(&self.budget, &row)?
            } else if self.mem_ring.len() == self.k {
                let (popped, pb) = self.mem_ring.pop_front().expect("non-empty ring");
                let rb = row_accounted_bytes(&row)?;
                self.budget.borrow_mut().check_single(rb)?;
                self.mem_ring_bytes -= pb;
                self.budget.borrow_mut().release(pb)?;
                if self.budget.borrow().fits(rb)? {
                    self.budget.borrow_mut().try_reserve(rb)?;
                    self.mem_ring_bytes += rb;
                    self.mem_ring.push_back((row.clone(), rb));
                } else if let Some(dir) = owned_spill_directory(&self.budget) {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.mem_ring_bytes);
                    let ring = std::mem::take(&mut self.mem_ring);
                    let mut fifo = SpillLagFifo::from_ring(
                        &self.budget,
                        &dir,
                        self.k,
                        ring,
                        Some(row.clone()),
                    )?;
                    fifo.total_queued = self.k;
                    self.spill_fifo = Some(fifo);
                } else {
                    self.budget.borrow_mut().try_reserve(rb)?;
                }
                Some(popped)
            } else {
                let rb = row_accounted_bytes(&row)?;
                self.budget.borrow_mut().check_single(rb)?;
                if self.budget.borrow().fits(rb)? {
                    self.budget.borrow_mut().try_reserve(rb)?;
                    self.mem_ring_bytes += rb;
                    self.mem_ring.push_back((row.clone(), rb));
                } else if let Some(dir) = owned_spill_directory(&self.budget) {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.mem_ring_bytes);
                    let ring = std::mem::take(&mut self.mem_ring);
                    let mut fifo = SpillLagFifo::from_ring(&self.budget, &dir, self.k, ring, None)?;
                    let popped = fifo.push_and_pop_target(&self.budget, &row)?;
                    self.spill_fifo = Some(fifo);
                    debug_assert!(popped.is_none());
                } else {
                    self.budget.borrow_mut().try_reserve(rb)?;
                }
                None
            };

            let val = match target {
                Some(t) => {
                    evaluator::evaluate(&self.offset_fn.value, &EvalContext::new(&t.values))?
                }
                None => self
                    .offset_fn
                    .default
                    .as_ref()
                    .map(|d| evaluator::evaluate(d, &EvalContext::new(&row.values)))
                    .transpose()?
                    .unwrap_or(SqlValue::Null),
            };
            row.values.push(val);
            Ok(row)
        })();

        if res.is_err() {
            self.done = true;
            self.cleanup();
        }
        Some(res)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 5b: Sliding LEAD(k) (O(k) lookahead deque + 2-cursor Spill fallback)
// ============================================================================

struct SlidingLeadStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    offset_fn: OffsetWindowFunction,
    k: usize,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    pending: VecDeque<(Row, u64)>,
    pending_bytes: u64,
    spilling_writer: Option<PartitionSpillWriter>,
    spilled_drain: Option<SpilledLeadDrain>,
    stashed_row: Option<Row>,
    stashed_bytes: u64,
    draining_mem_tail: bool,
    input_exhausted: bool,
    done: bool,
}

struct SpilledLeadDrain {
    curr_reader: SpillPartitionReader,
    lead_reader: Option<SpillPartitionReader>,
}

impl SpilledLeadDrain {
    fn open(spilled: SpilledPartition, k: usize) -> Result<Self> {
        let curr_reader = spilled.open_reader()?;
        let mut lead = spilled.open_reader()?;
        let mut skipped = 0;
        let lead_reader = loop {
            if skipped == k {
                break Some(lead);
            }
            if lead.next_row()?.is_none() {
                break None;
            }
            skipped += 1;
        };
        Ok(Self {
            curr_reader,
            lead_reader,
        })
    }

    fn next_pair(&mut self) -> Result<Option<(Row, Option<Row>)>> {
        let Some(curr) = self.curr_reader.next_row()? else {
            return Ok(None);
        };
        let target = if let Some(lead) = &mut self.lead_reader {
            match lead.next_row()? {
                Some(r) => Some(r),
                None => {
                    self.lead_reader = None;
                    None
                }
            }
        } else {
            None
        };
        Ok(Some((curr, target)))
    }
}

impl<'a> SlidingLeadStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
        k_u64: u64,
    ) -> Self {
        let offset_fn = match &window.function {
            WindowFunction::Lead(f) => f.clone(),
            _ => unreachable!(),
        };
        let k = usize::try_from(k_u64).unwrap_or(usize::MAX);
        Self {
            input,
            window,
            offset_fn,
            k,
            schema,
            budget,
            partition_key: None,
            partition_key_bytes: 0,
            pending: VecDeque::new(),
            pending_bytes: 0,
            spilling_writer: None,
            spilled_drain: None,
            stashed_row: None,
            stashed_bytes: 0,
            draining_mem_tail: false,
            input_exhausted: false,
            done: false,
        }
    }

    fn eval_lead_row(&self, mut row: Row, target: Option<&Row>) -> Result<Row> {
        let val = match target {
            Some(t) => evaluator::evaluate(&self.offset_fn.value, &EvalContext::new(&t.values))?,
            None => self
                .offset_fn
                .default
                .as_ref()
                .map(|d| evaluator::evaluate(d, &EvalContext::new(&row.values)))
                .transpose()?
                .unwrap_or(SqlValue::Null),
        };
        row.values.push(val);
        Ok(row)
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.pending.clear();
        self.spilling_writer = None;
        self.spilled_drain = None;
        self.stashed_row = None;
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.pending_bytes);
        b.release_slot(&mut self.stashed_bytes);
    }
}

impl<'a> Drop for SlidingLeadStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for SlidingLeadStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let res: Result<Option<Row>> = (|| {
            loop {
                if let Some(drain) = &mut self.spilled_drain {
                    if let Some((curr, target)) = drain.next_pair()? {
                        return Ok(Some(self.eval_lead_row(curr, target.as_ref())?));
                    }
                    self.spilled_drain = None;
                }
                if self.draining_mem_tail {
                    if let Some((curr, rb)) = self.pending.pop_front() {
                        self.pending_bytes -= rb;
                        self.budget.borrow_mut().release(rb)?;
                        return Ok(Some(self.eval_lead_row(curr, None)?));
                    }
                    self.draining_mem_tail = false;
                }

                let incoming = if let Some(stashed) = self.stashed_row.take() {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.stashed_bytes);
                    Some(stashed)
                } else if !self.input_exhausted {
                    match self.input.next_row() {
                        Some(r) => Some(r?),
                        None => {
                            self.input_exhausted = true;
                            None
                        }
                    }
                } else {
                    None
                };

                let Some(row) = incoming else {
                    if let Some(writer) = self.spilling_writer.take() {
                        let spilled = writer.finish(&self.budget)?;
                        self.spilled_drain = Some(SpilledLeadDrain::open(spilled, self.k)?);
                        continue;
                    }
                    if !self.pending.is_empty() {
                        self.draining_mem_tail = true;
                        continue;
                    }
                    self.cleanup();
                    self.done = true;
                    return Ok(None);
                };

                let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
                let is_new = self
                    .partition_key
                    .as_ref()
                    .is_none_or(|prev| !partition_values_equal(prev, &pkey));

                if is_new && (self.spilling_writer.is_some() || !self.pending.is_empty()) {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow().check_single(rb)?;
                    if !self.pending.is_empty()
                        && !self.budget.borrow().fits(rb)?
                        && let Some(dir) = owned_spill_directory(&self.budget)
                    {
                        let mut writer = PartitionSpillWriter::new(&dir, "win_lead", false)?;
                        while let Some((p, pb)) = self.pending.pop_front() {
                            writer.push_row(&p)?;
                            self.pending_bytes -= pb;
                            self.budget.borrow_mut().release(pb)?;
                        }
                        self.budget
                            .borrow_mut()
                            .release_slot(&mut self.pending_bytes);
                        self.spilling_writer = Some(writer);
                    }
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.stashed_bytes, rb)?;
                    self.stashed_row = Some(row);
                    if let Some(writer) = self.spilling_writer.take() {
                        let spilled = writer.finish(&self.budget)?;
                        self.spilled_drain = Some(SpilledLeadDrain::open(spilled, self.k)?);
                    } else {
                        self.draining_mem_tail = true;
                    }
                    continue;
                }

                if is_new {
                    let pb = key_accounted_bytes(&pkey)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.partition_key_bytes, pb)?;
                    self.partition_key = Some(pkey);
                }

                if self.k == 0 {
                    let out = self.eval_lead_row(row.clone(), Some(&row))?;
                    return Ok(Some(out));
                }

                if let Some(writer) = &mut self.spilling_writer {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow_mut().check_single(rb)?;
                    writer.push_row(&row)?;
                    continue;
                }

                if self.pending.len() == self.k {
                    let (curr, cb) = self.pending.pop_front().expect("non-empty pending");
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow_mut().check_single(rb)?;
                    self.pending_bytes -= cb;
                    self.budget.borrow_mut().release(cb)?;
                    if self.budget.borrow().fits(rb)? {
                        self.budget.borrow_mut().try_reserve(rb)?;
                        self.pending_bytes += rb;
                        let out = self.eval_lead_row(curr, Some(&row))?;
                        self.pending.push_back((row, rb));
                        return Ok(Some(out));
                    } else if let Some(dir) = owned_spill_directory(&self.budget) {
                        let mut writer = PartitionSpillWriter::new(&dir, "win_lead", false)?;
                        writer.push_row(&curr)?;
                        while let Some((p, pb)) = self.pending.pop_front() {
                            writer.push_row(&p)?;
                            self.pending_bytes -= pb;
                            self.budget.borrow_mut().release(pb)?;
                        }
                        self.budget
                            .borrow_mut()
                            .release_slot(&mut self.pending_bytes);
                        writer.push_row(&row)?;
                        self.spilling_writer = Some(writer);
                        continue;
                    } else {
                        self.budget.borrow_mut().try_reserve(rb)?;
                    }
                } else {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow_mut().check_single(rb)?;
                    if self.budget.borrow().fits(rb)? {
                        self.budget.borrow_mut().try_reserve(rb)?;
                        self.pending_bytes += rb;
                        self.pending.push_back((row, rb));
                    } else if let Some(dir) = owned_spill_directory(&self.budget) {
                        let mut writer = PartitionSpillWriter::new(&dir, "win_lead", false)?;
                        while let Some((p, pb)) = self.pending.pop_front() {
                            writer.push_row(&p)?;
                            self.pending_bytes -= pb;
                            self.budget.borrow_mut().release(pb)?;
                        }
                        self.budget
                            .borrow_mut()
                            .release_slot(&mut self.pending_bytes);
                        writer.push_row(&row)?;
                        self.spilling_writer = Some(writer);
                    } else {
                        self.budget.borrow_mut().try_reserve(rb)?;
                    }
                }
            }
        })();

        match res {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => None,
            Err(err) => {
                self.done = true;
                self.cleanup();
                Some(Err(err))
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 5c: Sliding finite ROWS frame (O(frame_width) deque + spill fallback)
// ============================================================================

struct SlidingRowsStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    frame: WindowFrame,
    keep_behind: usize,
    lookahead: usize,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    frame_budget: ExplicitFrameBudget,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    deque: VecDeque<(usize, Row, u64)>,
    deque_bytes: u64,
    next_input_pos: usize,
    next_emit_pos: usize,
    partition_ended: bool,
    spilling_writer: Option<(PartitionSpillWriter, usize)>,
    spilled_drain: Option<SpilledRowsDrain>,
    stashed_row: Option<Row>,
    stashed_bytes: u64,
    input_exhausted: bool,
    done: bool,
}

struct SpilledRowsDrain {
    reader: IndexedSpillReader,
    base_pos: usize,
    next_pos: usize,
    partition_len: usize,
}

impl<'a> SlidingRowsStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
        keep_behind: usize,
        lookahead: usize,
    ) -> Self {
        let frame = window.frame.clone().expect("sliding rows requires frame");
        Self {
            input,
            window,
            frame,
            keep_behind,
            lookahead,
            schema,
            budget,
            frame_budget: ExplicitFrameBudget::default(),
            partition_key: None,
            partition_key_bytes: 0,
            deque: VecDeque::new(),
            deque_bytes: 0,
            next_input_pos: 0,
            next_emit_pos: 0,
            partition_ended: false,
            spilling_writer: None,
            spilled_drain: None,
            stashed_row: None,
            stashed_bytes: 0,
            input_exhausted: false,
            done: false,
        }
    }

    fn effective_partition_len(&self) -> usize {
        if self.partition_ended {
            self.next_input_pos
        } else {
            // While partition has not ended, lookahead guarantees at least `next_emit_pos + lookahead + 1` rows exist
            // or `partition_ended` was set.
            self.next_input_pos
        }
    }

    fn eval_position_from_deque(&mut self) -> Result<Row> {
        let pos = self.next_emit_pos;
        let plen = self.effective_partition_len();
        let range = rows_frame_range(pos, plen, &self.frame)?;
        let base = self.deque.front().map(|(i, _, _)| *i).unwrap_or(pos);
        let (_, current_row, _) = self
            .deque
            .get(pos - base)
            .expect("emit pos present in deque");

        let val = match &self.window.function {
            WindowFunction::Aggregate(agg) => {
                if let Some(r) = &range {
                    let width = r.end() - r.start() + 1;
                    self.frame_budget.charge_aggregate_visits(
                        u64::try_from(width).map_err(|_| frame_overflow())?,
                    )?;
                }
                let mut acc = create_accumulator_for_aggregate(agg);
                let mut acc_bytes = acc.retained_bytes();
                self.budget.borrow_mut().try_reserve(acc_bytes)?;
                let mut err_res: Result<SqlValue> = Ok(SqlValue::Null);
                if let Some(r) = &range {
                    for idx in r.clone() {
                        let (_, row, _) = self.deque.get(idx - base).expect("frame row in deque");
                        let args = match aggregate_values(agg, row) {
                            Ok(v) => v,
                            Err(e) => {
                                err_res = Err(e);
                                break;
                            }
                        };
                        let temp = match values_payload_bytes(&args) {
                            Ok(b) => b,
                            Err(e) => {
                                err_res = Err(e);
                                break;
                            }
                        };
                        if let Err(e) = self.budget.borrow_mut().try_reserve(temp) {
                            err_res = Err(e);
                            break;
                        }
                        let step = acc.update_values(&args).and_then(|()| {
                            let new_b = acc.retained_bytes();
                            self.budget.borrow_mut().set_reserved(&mut acc_bytes, new_b)
                        });
                        let _ = self.budget.borrow_mut().release(temp);
                        if let Err(e) = step {
                            err_res = Err(e);
                            break;
                        }
                    }
                }
                let res = err_res.and_then(|_| acc.finalize());
                self.budget.borrow_mut().release_slot(&mut acc_bytes);
                res?
            }
            WindowFunction::Value(val_fn) => {
                let target = match val_fn {
                    ValueWindowFunction::FirstValue(_) => range.as_ref().map(|r| *r.start()),
                    ValueWindowFunction::LastValue(_) => range.as_ref().map(|r| *r.end()),
                    ValueWindowFunction::NthValue { nth, .. } => {
                        let nth_val = positive_integer_argument(
                            "NTH_VALUE",
                            evaluator::evaluate(nth, &EvalContext::new(&current_row.values))?,
                        )?;
                        range.as_ref().and_then(|r| {
                            let off = usize::try_from(nth_val.checked_sub(1)?).ok()?;
                            r.start().checked_add(off).filter(|t| t <= r.end())
                        })
                    }
                };
                match target {
                    None => SqlValue::Null,
                    Some(t) => {
                        let expr = match val_fn {
                            ValueWindowFunction::FirstValue(v)
                            | ValueWindowFunction::LastValue(v)
                            | ValueWindowFunction::NthValue { value: v, .. } => v,
                        };
                        let (_, row, _) = self.deque.get(t - base).expect("value row in deque");
                        evaluator::evaluate(expr, &EvalContext::new(&row.values))?
                    }
                }
            }
            _ => unreachable!(),
        };

        let mut out = current_row.clone();
        out.values.push(val);
        self.next_emit_pos += 1;
        let keep_from = self.next_emit_pos.saturating_sub(self.keep_behind);
        while let Some((idx, _, _)) = self.deque.front() {
            if *idx < keep_from {
                let (_, _, rb) = self.deque.pop_front().expect("checked front");
                self.deque_bytes -= rb;
                self.budget.borrow_mut().release(rb)?;
            } else {
                break;
            }
        }
        if self.next_emit_pos == self.next_input_pos && self.partition_ended {
            self.reset_partition();
        }
        Ok(out)
    }

    fn eval_spilled_row(&mut self, drain: &mut SpilledRowsDrain) -> Result<Row> {
        let pos = drain.next_pos;
        let base = drain.base_pos;
        let plen = drain.partition_len;
        let range = rows_frame_range(pos, plen, &self.frame)?;
        let mut current_row = drain.reader.read_row_at(pos - base)?;

        let val = match &self.window.function {
            WindowFunction::Aggregate(agg) => {
                if let Some(r) = &range {
                    let width = r.end() - r.start() + 1;
                    self.frame_budget.charge_aggregate_visits(
                        u64::try_from(width).map_err(|_| frame_overflow())?,
                    )?;
                }
                let mut acc = create_accumulator_for_aggregate(agg);
                let mut acc_bytes = acc.retained_bytes();
                self.budget.borrow_mut().try_reserve(acc_bytes)?;
                let mut err_res: Result<SqlValue> = Ok(SqlValue::Null);
                if let Some(r) = &range {
                    for idx in r.clone() {
                        let row = match drain.reader.read_row_at(idx - base) {
                            Ok(r) => r,
                            Err(e) => {
                                err_res = Err(e);
                                break;
                            }
                        };
                        let args = match aggregate_values(agg, &row) {
                            Ok(v) => v,
                            Err(e) => {
                                err_res = Err(e);
                                break;
                            }
                        };
                        let temp = match values_payload_bytes(&args) {
                            Ok(b) => b,
                            Err(e) => {
                                err_res = Err(e);
                                break;
                            }
                        };
                        if let Err(e) = self.budget.borrow_mut().try_reserve(temp) {
                            err_res = Err(e);
                            break;
                        }
                        let step = acc.update_values(&args).and_then(|()| {
                            let new_b = acc.retained_bytes();
                            self.budget.borrow_mut().set_reserved(&mut acc_bytes, new_b)
                        });
                        let _ = self.budget.borrow_mut().release(temp);
                        if let Err(e) = step {
                            err_res = Err(e);
                            break;
                        }
                    }
                }
                let res = err_res.and_then(|_| acc.finalize());
                self.budget.borrow_mut().release_slot(&mut acc_bytes);
                res?
            }
            WindowFunction::Value(val_fn) => {
                let target = match val_fn {
                    ValueWindowFunction::FirstValue(_) => range.as_ref().map(|r| *r.start()),
                    ValueWindowFunction::LastValue(_) => range.as_ref().map(|r| *r.end()),
                    ValueWindowFunction::NthValue { nth, .. } => {
                        let nth_val = positive_integer_argument(
                            "NTH_VALUE",
                            evaluator::evaluate(nth, &EvalContext::new(&current_row.values))?,
                        )?;
                        range.as_ref().and_then(|r| {
                            let off = usize::try_from(nth_val.checked_sub(1)?).ok()?;
                            r.start().checked_add(off).filter(|t| t <= r.end())
                        })
                    }
                };
                match target {
                    None => SqlValue::Null,
                    Some(t) => {
                        let expr = match val_fn {
                            ValueWindowFunction::FirstValue(v)
                            | ValueWindowFunction::LastValue(v)
                            | ValueWindowFunction::NthValue { value: v, .. } => v,
                        };
                        let row = drain.reader.read_row_at(t - base)?;
                        evaluator::evaluate(expr, &EvalContext::new(&row.values))?
                    }
                }
            }
            _ => unreachable!(),
        };

        current_row.values.push(val);
        drain.next_pos += 1;
        Ok(current_row)
    }

    fn reset_partition(&mut self) {
        self.deque.clear();
        self.budget.borrow_mut().release_slot(&mut self.deque_bytes);
        self.next_input_pos = 0;
        self.next_emit_pos = 0;
        self.partition_ended = false;
        self.spilling_writer = None;
        self.spilled_drain = None;
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.reset_partition();
        self.stashed_row = None;
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.stashed_bytes);
    }
}

impl<'a> Drop for SlidingRowsStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for SlidingRowsStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let res: Result<Option<Row>> = (|| {
            loop {
                if let Some(mut drain) = self.spilled_drain.take() {
                    if drain.next_pos < drain.partition_len {
                        let r = self.eval_spilled_row(&mut drain);
                        self.spilled_drain = Some(drain);
                        return Ok(Some(r?));
                    }
                    self.reset_partition();
                }

                if self.spilling_writer.is_none()
                    && (self.next_emit_pos + self.lookahead < self.next_input_pos
                        || (self.partition_ended && self.next_emit_pos < self.next_input_pos))
                {
                    return Ok(Some(self.eval_position_from_deque()?));
                }

                let incoming = if let Some(stashed) = self.stashed_row.take() {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.stashed_bytes);
                    Some(stashed)
                } else if !self.input_exhausted {
                    match self.input.next_row() {
                        Some(r) => Some(r?),
                        None => {
                            self.input_exhausted = true;
                            None
                        }
                    }
                } else {
                    None
                };

                let Some(row) = incoming else {
                    if let Some((writer, base_pos)) = self.spilling_writer.take() {
                        let spilled = writer.finish(&self.budget)?;
                        let plen = base_pos + spilled.row_count();
                        let reader = spilled.open_indexed_reader()?;
                        self.spilled_drain = Some(SpilledRowsDrain {
                            reader,
                            base_pos,
                            next_pos: self.next_emit_pos,
                            partition_len: plen,
                        });
                        continue;
                    }
                    if self.next_emit_pos < self.next_input_pos {
                        self.partition_ended = true;
                        continue;
                    }
                    self.cleanup();
                    self.done = true;
                    return Ok(None);
                };

                let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
                let is_new = self
                    .partition_key
                    .as_ref()
                    .is_none_or(|prev| !partition_values_equal(prev, &pkey));

                if is_new && (self.next_input_pos > 0 || self.spilling_writer.is_some()) {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow().check_single(rb)?;
                    if self.spilling_writer.is_none()
                        && !self.deque.is_empty()
                        && !self.budget.borrow().fits(rb)?
                        && let Some(dir) = owned_spill_directory(&self.budget)
                    {
                        let base_pos = self
                            .deque
                            .front()
                            .map(|(idx, _, _)| *idx)
                            .unwrap_or(self.next_input_pos);
                        let mut writer = PartitionSpillWriter::new(&dir, "win_rows", true)?;
                        while let Some((_, r, b)) = self.deque.pop_front() {
                            writer.push_row(&r)?;
                            self.deque_bytes -= b;
                            self.budget.borrow_mut().release(b)?;
                        }
                        self.budget.borrow_mut().release_slot(&mut self.deque_bytes);
                        self.spilling_writer = Some((writer, base_pos));
                    }
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.stashed_bytes, rb)?;
                    self.stashed_row = Some(row);
                    if let Some((writer, base_pos)) = self.spilling_writer.take() {
                        let spilled = writer.finish(&self.budget)?;
                        let plen = base_pos + spilled.row_count();
                        let reader = spilled.open_indexed_reader()?;
                        self.spilled_drain = Some(SpilledRowsDrain {
                            reader,
                            base_pos,
                            next_pos: self.next_emit_pos,
                            partition_len: plen,
                        });
                    } else {
                        self.partition_ended = true;
                    }
                    continue;
                }

                if is_new {
                    let pb = key_accounted_bytes(&pkey)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.partition_key_bytes, pb)?;
                    self.partition_key = Some(pkey);
                    self.reset_partition();
                }

                let rb = row_accounted_bytes(&row)?;
                self.budget.borrow_mut().check_single(rb)?;
                if let Some((writer, _)) = &mut self.spilling_writer {
                    writer.push_row(&row)?;
                    self.next_input_pos += 1;
                } else if self.budget.borrow().fits(rb)? {
                    self.budget.borrow_mut().try_reserve(rb)?;
                    self.deque_bytes += rb;
                    let idx = self.next_input_pos;
                    self.next_input_pos += 1;
                    self.deque.push_back((idx, row, rb));
                } else if let Some(dir) = owned_spill_directory(&self.budget) {
                    let base_pos = self
                        .deque
                        .front()
                        .map(|(idx, _, _)| *idx)
                        .unwrap_or(self.next_input_pos);
                    let mut writer = PartitionSpillWriter::new(&dir, "win_rows", true)?;
                    while let Some((_, r, b)) = self.deque.pop_front() {
                        writer.push_row(&r)?;
                        self.deque_bytes -= b;
                        self.budget.borrow_mut().release(b)?;
                    }
                    self.budget.borrow_mut().release_slot(&mut self.deque_bytes);
                    writer.push_row(&row)?;
                    self.next_input_pos += 1;
                    self.spilling_writer = Some((writer, base_pos));
                } else {
                    self.budget.borrow_mut().try_reserve(rb)?;
                }
            }
        })();

        match res {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => None,
            Err(err) => {
                self.done = true;
                self.cleanup();
                Some(Err(err))
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

// ============================================================================
// Strategy 6: Whole-Partition Buffered + Partition-Spillable Fallback
// ============================================================================

struct PartitionBufferedStage<'a> {
    input: Box<dyn RowIterator + 'a>,
    window: WindowExpr,
    schema: Vec<ColumnMetadata>,
    budget: Rc<RefCell<WindowBudget>>,
    frame_budget: ExplicitFrameBudget,
    partition_key: Option<Vec<SqlValue>>,
    partition_key_bytes: u64,
    buffer: SpillableRowBuffer,
    out_stream: Option<PartitionOutStream>,
    stashed_row: Option<Row>,
    stashed_bytes: u64,
    input_exhausted: bool,
    done: bool,
}

enum PartitionOutStream {
    InMemory {
        rows: std::vec::IntoIter<Row>,
        values: std::vec::IntoIter<SqlValue>,
        remaining_bytes: u64,
        budget: Rc<RefCell<WindowBudget>>,
    },
    SpilledConstant {
        reader: SpillPartitionReader,
        val: SqlValue,
        val_bytes: u64,
    },
    SpilledPercentRank {
        reader: SpillPartitionReader,
        order_by: Vec<SortExpr>,
        partition_len: usize,
        position: usize,
        rank: usize,
        prev_key: Option<Vec<SqlValue>>,
        prev_key_bytes: u64,
    },
    SpilledCumeDist {
        partition: SpilledPartition,
        cursor: SpillPartitionReader,
        lookahead: SpillPartitionReader,
        order_by: Vec<SortExpr>,
        partition_len: usize,
        emitted: usize,
        peer_end: usize,
        current_val: Option<SqlValue>,
    },
    SpilledNtile {
        reader: SpillPartitionReader,
        partition_len: usize,
        larger_rows: u64,
        larger_bucket_size: u64,
        smaller_bucket_size: u64,
        larger_bucket_count: u64,
        position: usize,
    },
    SpilledIndexed {
        reader: IndexedSpillReader,
        window: Box<WindowExpr>,
        position: usize,
    },
}

fn is_suffix_count(window: &WindowExpr) -> bool {
    let WindowFunction::Aggregate(agg) = &window.function else {
        return false;
    };
    matches!(agg.function, AggregateFunction::Count)
        && agg.arg.is_none()
        && !agg.distinct
        && agg.extra_args.is_empty()
        && agg.filter.is_none()
        && agg.order_by.is_empty()
        && matches!(
            &window.frame,
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start_bound: WindowFrameBound::CurrentRow,
                end_bound: WindowFrameBound::UnboundedFollowing
            })
        )
}

fn needs_spill_index_for(window: &WindowExpr) -> bool {
    match &window.function {
        WindowFunction::PercentRank | WindowFunction::CumeDist | WindowFunction::Ntile(_) => false,
        WindowFunction::Aggregate(_) if is_whole_partition_window(window) => false,
        WindowFunction::Value(ValueWindowFunction::FirstValue(_))
        | WindowFunction::Value(ValueWindowFunction::LastValue(_))
            if is_whole_partition_window(window) =>
        {
            false
        }
        _ => true,
    }
}

fn is_whole_partition_window(window: &WindowExpr) -> bool {
    match &window.frame {
        None => window.order_by.is_empty(),
        Some(f) => {
            f.start_bound == WindowFrameBound::UnboundedPreceding
                && f.end_bound == WindowFrameBound::UnboundedFollowing
        }
    }
}

impl<'a> PartitionBufferedStage<'a> {
    fn new(
        input: Box<dyn RowIterator + 'a>,
        window: WindowExpr,
        schema: Vec<ColumnMetadata>,
        budget: Rc<RefCell<WindowBudget>>,
    ) -> Self {
        let needs_idx = needs_spill_index_for(&window);
        Self {
            input,
            window,
            schema,
            budget: Rc::clone(&budget),
            frame_budget: ExplicitFrameBudget::default(),
            partition_key: None,
            partition_key_bytes: 0,
            buffer: SpillableRowBuffer::new(budget, needs_idx),
            out_stream: None,
            stashed_row: None,
            stashed_bytes: 0,
            input_exhausted: false,
            done: false,
        }
    }

    fn flush_partition(&mut self) -> Result<()> {
        let finished = self.buffer.finish()?;
        match finished {
            FinishedRowBuffer::InMemory {
                mut rows,
                mut bytes,
                budget,
            } => {
                let values_slots_bytes = u64::try_from(rows.len())
                    .ok()
                    .and_then(|n| n.checked_mul(std::mem::size_of::<SqlValue>() as u64))
                    .ok_or_else(window_memory_overflow)?;
                let row_id_bytes = (rows.len() as u64)
                    .checked_mul(8)
                    .ok_or_else(window_memory_overflow)?;
                let workspace_bytes = values_slots_bytes
                    .checked_add(row_id_bytes)
                    .ok_or_else(window_memory_overflow)?;
                let mut win_mem = WindowMemory::from_shared(Rc::clone(&budget));
                // Eight-byte results live alongside their slots and saved row IDs.
                // CUME_DIST holds one extra value while filling the peer group.
                let result_count = match &self.window.function {
                    WindowFunction::Ntile(_) | WindowFunction::PercentRank => rows.len(),
                    WindowFunction::CumeDist => rows
                        .len()
                        .checked_add(1)
                        .ok_or_else(window_memory_overflow)?,
                    _ if is_suffix_count(&self.window) => rows.len(),
                    _ => 0,
                };
                let completion_bytes = (result_count as u64)
                    .checked_mul(8)
                    .and_then(|bytes| workspace_bytes.checked_add(bytes))
                    .ok_or_else(window_memory_overflow)?;
                if !budget.borrow().fits(completion_bytes)?
                    && let Some(dir) = owned_spill_directory(&budget)
                {
                    let mut writer = PartitionSpillWriter::new(
                        &dir,
                        "win_part",
                        needs_spill_index_for(&self.window),
                    )?;
                    for r in rows.drain(..) {
                        writer.push_row(&r)?;
                    }
                    budget.borrow_mut().release_slot(&mut bytes);
                    let spilled = writer.finish(&self.budget)?;
                    return self.open_spilled_out_stream(spilled);
                }
                if let Err(e) = win_mem.reserve_bytes(workspace_bytes) {
                    rows.clear();
                    budget.borrow_mut().release_slot(&mut bytes);
                    return Err(e);
                }
                // Re-index temporary local row ids 0..N while keeping original row_ids in a separate vector.
                let original_row_ids = rows.iter().map(|r| r.row_id).collect::<Vec<_>>();
                for (idx, r) in rows.iter_mut().enumerate() {
                    r.row_id = idx as u64;
                }
                let mut output = vec![SqlValue::Null; rows.len()];
                let eval_res = evaluate_partition(
                    &self.window,
                    &rows,
                    &mut output,
                    &mut self.frame_budget,
                    &mut win_mem,
                );
                let output_dyn: u64 = output
                    .iter()
                    .try_fold(0u64, |acc, v| acc.checked_add(v.estimated_bytes()))
                    .ok_or_else(window_memory_overflow)?;
                if let Err(e) = eval_res {
                    rows.clear();
                    output.clear();
                    let _ = win_mem.release_bytes(output_dyn + workspace_bytes);
                    budget.borrow_mut().release_slot(&mut bytes);
                    return Err(e);
                }
                for (r, orig_id) in rows.iter_mut().zip(original_row_ids) {
                    r.row_id = orig_id;
                }
                win_mem.release_bytes(row_id_bytes)?;
                let total_bytes = bytes
                    .checked_add(values_slots_bytes)
                    .and_then(|v| v.checked_add(output_dyn))
                    .ok_or_else(window_memory_overflow)?;
                self.out_stream = Some(PartitionOutStream::InMemory {
                    rows: rows.into_iter(),
                    values: output.into_iter(),
                    remaining_bytes: total_bytes,
                    budget,
                });
                Ok(())
            }
            FinishedRowBuffer::Spilled(spilled) => self.open_spilled_out_stream(spilled),
        }
    }

    fn open_spilled_out_stream(&mut self, spilled: SpilledPartition) -> Result<()> {
        let plen = spilled.row_count();
        match &self.window.function {
            WindowFunction::Aggregate(agg) if is_whole_partition_window(&self.window) => {
                let mut reader = spilled.open_reader()?;
                let mut acc = create_accumulator_for_aggregate(agg);
                let mut acc_bytes = acc.retained_bytes();
                self.budget.borrow_mut().try_reserve(acc_bytes)?;
                let mut err_res: Result<()> = Ok(());
                loop {
                    let row = match reader.next_row() {
                        Ok(Some(r)) => r,
                        Ok(None) => break,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    let args = match aggregate_values(agg, &row) {
                        Ok(a) => a,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    let temp = match values_payload_bytes(&args) {
                        Ok(b) => b,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    if let Err(e) = self.budget.borrow_mut().try_reserve(temp) {
                        err_res = Err(e);
                        break;
                    }
                    let step = acc.update_values(&args).and_then(|()| {
                        let new_b = acc.retained_bytes();
                        self.budget.borrow_mut().set_reserved(&mut acc_bytes, new_b)
                    });
                    let _ = self.budget.borrow_mut().release(temp);
                    if let Err(e) = step {
                        err_res = Err(e);
                        break;
                    }
                }
                let final_res = err_res.and_then(|()| acc.finalize());
                self.budget.borrow_mut().release_slot(&mut acc_bytes);
                let val = final_res?;
                let val_bytes = val.estimated_bytes();
                self.budget.borrow_mut().try_reserve(val_bytes)?;
                self.out_stream = Some(PartitionOutStream::SpilledConstant {
                    reader: spilled.open_reader()?,
                    val,
                    val_bytes,
                });
                Ok(())
            }
            WindowFunction::Value(ValueWindowFunction::FirstValue(expr))
                if is_whole_partition_window(&self.window) =>
            {
                let mut rdr = spilled.open_reader()?;
                let first = rdr.next_row()?.ok_or_else(window_memory_overflow)?;
                let val = evaluator::evaluate(expr, &EvalContext::new(&first.values))?;
                let val_bytes = val.estimated_bytes();
                self.budget.borrow_mut().try_reserve(val_bytes)?;
                self.out_stream = Some(PartitionOutStream::SpilledConstant {
                    reader: spilled.open_reader()?,
                    val,
                    val_bytes,
                });
                Ok(())
            }
            WindowFunction::Value(ValueWindowFunction::LastValue(expr))
                if is_whole_partition_window(&self.window) =>
            {
                let mut rdr = spilled.open_reader()?;
                let mut last = None;
                while let Some(r) = rdr.next_row()? {
                    last = Some(r);
                }
                let last = last.ok_or_else(window_memory_overflow)?;
                let val = evaluator::evaluate(expr, &EvalContext::new(&last.values))?;
                let val_bytes = val.estimated_bytes();
                self.budget.borrow_mut().try_reserve(val_bytes)?;
                self.out_stream = Some(PartitionOutStream::SpilledConstant {
                    reader: spilled.open_reader()?,
                    val,
                    val_bytes,
                });
                Ok(())
            }
            WindowFunction::PercentRank => {
                self.out_stream = Some(PartitionOutStream::SpilledPercentRank {
                    reader: spilled.open_reader()?,
                    order_by: self.window.order_by.clone(),
                    partition_len: plen,
                    position: 0,
                    rank: 1,
                    prev_key: None,
                    prev_key_bytes: 0,
                });
                Ok(())
            }
            WindowFunction::CumeDist => {
                let cursor = spilled.open_reader()?;
                let lookahead = spilled.open_reader()?;
                self.out_stream = Some(PartitionOutStream::SpilledCumeDist {
                    partition: spilled,
                    cursor,
                    lookahead,
                    order_by: self.window.order_by.clone(),
                    partition_len: plen,
                    emitted: 0,
                    peer_end: 0,
                    current_val: None,
                });
                Ok(())
            }
            WindowFunction::Ntile(arg) => {
                let mut check_rdr = spilled.open_reader()?;
                let first = check_rdr.next_row()?.ok_or_else(window_memory_overflow)?;
                let buckets = positive_integer_argument(
                    "NTILE",
                    evaluator::evaluate(arg, &EvalContext::new(&first.values))?,
                )?;
                while let Some(r) = check_rdr.next_row()? {
                    let cur = positive_integer_argument(
                        "NTILE",
                        evaluator::evaluate(arg, &EvalContext::new(&r.values))?,
                    )?;
                    if cur != buckets {
                        return Err(ExecutorError::InvalidOperation {
                            operation: "NTILE window function".into(),
                            reason: "argument must be constant within a partition".into(),
                        });
                    }
                }
                let rows_u64 =
                    u64::try_from(plen).map_err(|_| window_argument_overflow("NTILE"))?;
                let larger_bucket_count = rows_u64 % buckets;
                let smaller_bucket_size = rows_u64 / buckets;
                let larger_bucket_size = smaller_bucket_size
                    .checked_add(1)
                    .ok_or_else(|| window_argument_overflow("NTILE"))?;
                let larger_rows = larger_bucket_count
                    .checked_mul(larger_bucket_size)
                    .ok_or_else(|| window_argument_overflow("NTILE"))?;
                self.out_stream = Some(PartitionOutStream::SpilledNtile {
                    reader: spilled.open_reader()?,
                    partition_len: plen,
                    larger_rows,
                    larger_bucket_size,
                    smaller_bucket_size,
                    larger_bucket_count,
                    position: 0,
                });
                Ok(())
            }
            _ => {
                let reader = spilled.open_indexed_reader()?;
                self.out_stream = Some(PartitionOutStream::SpilledIndexed {
                    reader,
                    window: Box::new(self.window.clone()),
                    position: 0,
                });
                Ok(())
            }
        }
    }

    fn next_from_out_stream(&mut self) -> Result<Option<Row>> {
        let Some(mut stream) = self.out_stream.take() else {
            return Ok(None);
        };
        let res: Result<(Option<Row>, bool)> = match &mut stream {
            PartitionOutStream::InMemory {
                rows,
                values,
                remaining_bytes,
                budget,
            } => {
                if let (Some(mut row), Some(val)) = (rows.next(), values.next()) {
                    let dec = row_accounted_bytes(&row)?
                        .checked_add(std::mem::size_of::<SqlValue>() as u64)
                        .and_then(|v| v.checked_add(val.estimated_bytes()))
                        .unwrap_or(*remaining_bytes);
                    row.values.push(val);
                    if rows.as_slice().is_empty() {
                        budget.borrow_mut().release_slot(remaining_bytes);
                        Ok((Some(row), false))
                    } else {
                        let actual_dec = dec.min(*remaining_bytes);
                        *remaining_bytes -= actual_dec;
                        budget.borrow_mut().release(actual_dec)?;
                        Ok((Some(row), true))
                    }
                } else {
                    budget.borrow_mut().release_slot(remaining_bytes);
                    Ok((None, false))
                }
            }
            PartitionOutStream::SpilledConstant {
                reader,
                val,
                val_bytes,
            } => {
                if let Some(mut row) = reader.next_row()? {
                    row.values.push(val.clone());
                    Ok((Some(row), true))
                } else {
                    self.budget.borrow_mut().release_slot(val_bytes);
                    Ok((None, false))
                }
            }
            PartitionOutStream::SpilledPercentRank {
                reader,
                order_by,
                partition_len,
                position,
                rank,
                prev_key,
                prev_key_bytes,
            } => {
                if let Some(mut row) = reader.next_row()? {
                    let key = order_values(&row, order_by)?;
                    if *position > 0
                        && prev_key.as_ref().is_some_and(|p| {
                            compare_key_values(p, &key, order_by) != Ordering::Equal
                        })
                    {
                        *rank = *position + 1;
                    }
                    let kb = key_accounted_bytes(&key)?;
                    self.budget.borrow_mut().set_reserved(prev_key_bytes, kb)?;
                    *prev_key = Some(key);
                    let denom = partition_len.saturating_sub(1) as f64;
                    let val = if denom == 0.0 {
                        0.0
                    } else {
                        rank.saturating_sub(1) as f64 / denom
                    };
                    *position += 1;
                    row.values.push(SqlValue::Double(val));
                    Ok((Some(row), true))
                } else {
                    self.budget.borrow_mut().release_slot(prev_key_bytes);
                    Ok((None, false))
                }
            }
            PartitionOutStream::SpilledCumeDist {
                partition,
                cursor,
                lookahead,
                order_by,
                partition_len,
                emitted,
                peer_end,
                current_val,
            } => match cursor.next_row()? {
                None => Ok((None, false)),
                Some(mut cur) => {
                    if *emitted >= *peer_end {
                        let peer_key = order_values(&cur, order_by)?;
                        if *emitted == 0 {
                            let _ = lookahead.next_row()?;
                            *peer_end = 1;
                        } else {
                            *peer_end = *emitted + 1;
                        }
                        let mut next_look = lookahead.next_row()?;
                        while let Some(cand) = next_look.take() {
                            let cand_key = order_values(&cand, order_by)?;
                            if compare_key_values(&cand_key, &peer_key, order_by) != Ordering::Equal
                            {
                                break;
                            }
                            *peer_end += 1;
                            next_look = lookahead.next_row()?;
                        }
                        let _ = partition;
                        *current_val =
                            Some(SqlValue::Double(*peer_end as f64 / *partition_len as f64));
                    }
                    *emitted += 1;
                    cur.values
                        .push(current_val.clone().unwrap_or(SqlValue::Null));
                    Ok((Some(cur), true))
                }
            },
            PartitionOutStream::SpilledNtile {
                reader,
                partition_len,
                larger_rows,
                larger_bucket_size,
                smaller_bucket_size,
                larger_bucket_count,
                position,
            } => {
                if let Some(mut row) = reader.next_row()? {
                    let pos =
                        u64::try_from(*position).map_err(|_| window_argument_overflow("NTILE"))?;
                    let bucket = if pos < *larger_rows {
                        pos / *larger_bucket_size + 1
                    } else {
                        debug_assert!(*smaller_bucket_size > 0);
                        *larger_bucket_count + (pos - *larger_rows) / *smaller_bucket_size + 1
                    };
                    let bucket =
                        i64::try_from(bucket).map_err(|_| window_argument_overflow("NTILE"))?;
                    *position += 1;
                    let _ = partition_len;
                    row.values.push(SqlValue::BigInt(bucket));
                    Ok((Some(row), true))
                } else {
                    Ok((None, false))
                }
            }
            PartitionOutStream::SpilledIndexed {
                reader,
                window,
                position,
            } => {
                if *position >= reader.row_count() {
                    Ok((None, false))
                } else {
                    let val = eval_spilled_indexed_position(
                        reader,
                        window,
                        *position,
                        &mut self.frame_budget,
                        &self.budget,
                    )?;
                    let mut row = reader.read_row_at(*position)?;
                    *position += 1;
                    row.values.push(val);
                    Ok((Some(row), true))
                }
            }
        };
        let (maybe_row, keep_stream) = res?;
        if keep_stream {
            self.out_stream = Some(stream);
        } else if self.input_exhausted && self.stashed_row.is_none() {
            self.cleanup();
            self.done = true;
        }
        Ok(maybe_row)
    }

    fn cleanup(&mut self) {
        self.partition_key = None;
        self.stashed_row = None;
        if let Some(mut s) = self.out_stream.take() {
            match &mut s {
                PartitionOutStream::InMemory {
                    remaining_bytes,
                    budget,
                    ..
                } => budget.borrow_mut().release_slot(remaining_bytes),
                PartitionOutStream::SpilledConstant { val_bytes, .. } => {
                    self.budget.borrow_mut().release_slot(val_bytes)
                }
                PartitionOutStream::SpilledPercentRank { prev_key_bytes, .. } => {
                    self.budget.borrow_mut().release_slot(prev_key_bytes)
                }
                _ => {}
            }
        }
        let mut b = self.budget.borrow_mut();
        b.release_slot(&mut self.partition_key_bytes);
        b.release_slot(&mut self.stashed_bytes);
    }
}

impl<'a> Drop for PartitionBufferedStage<'a> {
    fn drop(&mut self) {
        self.cleanup();
    }
}

impl<'a> RowIterator for PartitionBufferedStage<'a> {
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.done {
            return None;
        }
        let res: Result<Option<Row>> = (|| {
            loop {
                if let Some(row) = self.next_from_out_stream()? {
                    return Ok(Some(row));
                }

                let incoming = if let Some(stashed) = self.stashed_row.take() {
                    self.budget
                        .borrow_mut()
                        .release_slot(&mut self.stashed_bytes);
                    Some(stashed)
                } else if !self.input_exhausted {
                    match self.input.next_row() {
                        Some(r) => Some(r?),
                        None => {
                            self.input_exhausted = true;
                            None
                        }
                    }
                } else {
                    None
                };

                let Some(row) = incoming else {
                    if !self.buffer.is_empty() {
                        self.flush_partition()?;
                        continue;
                    }
                    self.cleanup();
                    self.done = true;
                    return Ok(None);
                };

                let pkey = evaluate_exprs(&row, &self.window.partition_by)?;
                let is_new = self
                    .partition_key
                    .as_ref()
                    .is_none_or(|prev| !partition_values_equal(prev, &pkey));

                if is_new && !self.buffer.is_empty() {
                    let rb = row_accounted_bytes(&row)?;
                    self.budget.borrow().check_single(rb)?;
                    self.buffer.spill_if_needed(rb)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.stashed_bytes, rb)?;
                    self.stashed_row = Some(row);
                    self.flush_partition()?;
                    continue;
                }

                if is_new {
                    let pb = key_accounted_bytes(&pkey)?;
                    self.budget
                        .borrow_mut()
                        .set_reserved(&mut self.partition_key_bytes, pb)?;
                    self.partition_key = Some(pkey);
                }

                self.buffer.push(row)?;
            }
        })();

        match res {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => None,
            Err(err) => {
                self.done = true;
                self.cleanup();
                Some(Err(err))
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

fn eval_spilled_indexed_position(
    reader: &mut IndexedSpillReader,
    window: &WindowExpr,
    position: usize,
    frame_budget: &mut ExplicitFrameBudget,
    budget: &Rc<RefCell<WindowBudget>>,
) -> Result<SqlValue> {
    let plen = reader.row_count();
    let current_row = reader.read_row_at(position)?;
    match &window.function {
        WindowFunction::Lag(f) => eval_spilled_offset(
            reader,
            f,
            OffsetDirection::Preceding,
            position,
            &current_row,
        ),
        WindowFunction::Lead(f) => eval_spilled_offset(
            reader,
            f,
            OffsetDirection::Following,
            position,
            &current_row,
        ),
        WindowFunction::Value(val_fn) => {
            let range = if let Some(frame) = &window.frame
                && !is_default_ordered_frame(frame)
            {
                match frame.units {
                    WindowFrameUnits::Rows => rows_frame_range(position, plen, frame)?,
                    WindowFrameUnits::Range => {
                        if position == 0 {
                            ensure_range_boundary_budget(plen, frame_budget)?;
                        }
                        range_frame_range_indexed(position, reader, frame, &window.order_by)?
                    }
                }
            } else if window.order_by.is_empty() {
                Some(0..=plen - 1)
            } else {
                let peer = peer_range_indexed(position, reader, &window.order_by)?;
                Some(0..=*peer.end())
            };
            let target = match val_fn {
                ValueWindowFunction::FirstValue(_) => range.as_ref().map(|r| *r.start()),
                ValueWindowFunction::LastValue(_) => range.as_ref().map(|r| *r.end()),
                ValueWindowFunction::NthValue { nth, .. } => {
                    let nth_val = positive_integer_argument(
                        "NTH_VALUE",
                        evaluator::evaluate(nth, &EvalContext::new(&current_row.values))?,
                    )?;
                    range.as_ref().and_then(|r| {
                        let off = usize::try_from(nth_val.checked_sub(1)?).ok()?;
                        r.start().checked_add(off).filter(|t| t <= r.end())
                    })
                }
            };
            match target {
                None => Ok(SqlValue::Null),
                Some(t) => {
                    let expr = match val_fn {
                        ValueWindowFunction::FirstValue(v)
                        | ValueWindowFunction::LastValue(v)
                        | ValueWindowFunction::NthValue { value: v, .. } => v,
                    };
                    let row = reader.read_row_at(t)?;
                    evaluator::evaluate(expr, &EvalContext::new(&row.values))
                }
            }
        }
        WindowFunction::Aggregate(agg) => {
            let frame = window
                .frame
                .as_ref()
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "window spill".into(),
                    reason: "expected explicit frame in indexed aggregate spill".into(),
                })?;
            if position == 0 && frame.units == WindowFrameUnits::Range {
                ensure_range_boundary_budget(plen, frame_budget)?;
            }
            let range = match frame.units {
                WindowFrameUnits::Rows => rows_frame_range(position, plen, frame)?,
                WindowFrameUnits::Range => {
                    range_frame_range_indexed(position, reader, frame, &window.order_by)?
                }
            };
            if let Some(r) = &range {
                let width = r.end() - r.start() + 1;
                frame_budget
                    .charge_aggregate_visits(u64::try_from(width).map_err(|_| frame_overflow())?)?;
            }
            let mut acc = create_accumulator_for_aggregate(agg);
            let mut acc_bytes = acc.retained_bytes();
            budget.borrow_mut().try_reserve(acc_bytes)?;
            let mut err_res: Result<()> = Ok(());
            if let Some(r) = range {
                for idx in r {
                    let row = match reader.read_row_at(idx) {
                        Ok(r) => r,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    let args = match aggregate_values(agg, &row) {
                        Ok(v) => v,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    let temp = match values_payload_bytes(&args) {
                        Ok(b) => b,
                        Err(e) => {
                            err_res = Err(e);
                            break;
                        }
                    };
                    if let Err(e) = budget.borrow_mut().try_reserve(temp) {
                        err_res = Err(e);
                        break;
                    }
                    let step = acc.update_values(&args).and_then(|()| {
                        let retained = acc.retained_bytes();
                        budget.borrow_mut().set_reserved(&mut acc_bytes, retained)
                    });
                    let _ = budget.borrow_mut().release(temp);
                    if let Err(e) = step {
                        err_res = Err(e);
                        break;
                    }
                }
            }
            let val_res = err_res.and_then(|()| acc.finalize());
            budget.borrow_mut().release_slot(&mut acc_bytes);
            val_res
        }
        _ => unreachable!(),
    }
}

fn eval_spilled_offset(
    reader: &mut IndexedSpillReader,
    function: &OffsetWindowFunction,
    direction: OffsetDirection,
    position: usize,
    current_row: &Row,
) -> Result<SqlValue> {
    let ctx = EvalContext::new(&current_row.values);
    match evaluate_offset(function.offset.as_ref(), &ctx)? {
        None => Ok(SqlValue::Null),
        Some(offset) => match addressed_position(position, offset, direction, reader.row_count()) {
            Some(target) => {
                let row = reader.read_row_at(target)?;
                evaluator::evaluate(&function.value, &EvalContext::new(&row.values))
            }
            None => function
                .default
                .as_ref()
                .map(|d| evaluator::evaluate(d, &ctx))
                .transpose()
                .map(|opt| opt.unwrap_or(SqlValue::Null)),
        },
    }
}

fn peer_range_indexed(
    position: usize,
    reader: &mut IndexedSpillReader,
    order_by: &[SortExpr],
) -> Result<RangeInclusive<usize>> {
    let cur = reader.read_row_at(position)?;
    let key = order_values(&cur, order_by)?;
    let mut start = position;
    while start > 0 {
        let cand_row = reader.read_row_at(start - 1)?;
        let cand = order_values(&cand_row, order_by)?;
        if compare_key_values(&cand, &key, order_by) != Ordering::Equal {
            break;
        }
        start -= 1;
    }
    let mut end = position;
    while end + 1 < reader.row_count() {
        let cand_row = reader.read_row_at(end + 1)?;
        let cand = order_values(&cand_row, order_by)?;
        if compare_key_values(&cand, &key, order_by) != Ordering::Equal {
            break;
        }
        end += 1;
    }
    Ok(start..=end)
}

fn range_frame_range_indexed(
    position: usize,
    reader: &mut IndexedSpillReader,
    frame: &WindowFrame,
    order_by: &[SortExpr],
) -> Result<Option<RangeInclusive<usize>>> {
    let sort = order_by
        .first()
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "RANGE window frame".into(),
            reason: "ORDER BY is required".into(),
        })?
        .clone();
    let cur_row = reader.read_row_at(position)?;
    let current = evaluator::evaluate(&sort.expr, &EvalContext::new(&cur_row.values))?;
    let peer = peer_range_indexed(position, reader, order_by)?;
    let start = range_boundary_indexed(&current, frame.start_bound, true, reader, &sort, &peer)?;
    let end = range_boundary_indexed(&current, frame.end_bound, false, reader, &sort, &peer)?;
    Ok(match (start, end) {
        (Some(s), Some(e)) if s <= e => Some(s..=e),
        _ => None,
    })
}

fn range_boundary_indexed(
    current: &SqlValue,
    bound: WindowFrameBound,
    is_start: bool,
    reader: &mut IndexedSpillReader,
    sort: &SortExpr,
    peer: &RangeInclusive<usize>,
) -> Result<Option<usize>> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(Some(0)),
        WindowFrameBound::UnboundedFollowing => Ok(reader.row_count().checked_sub(1)),
        WindowFrameBound::CurrentRow => {
            Ok(Some(if is_start { *peer.start() } else { *peer.end() }))
        }
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_) if current.is_null() => {
            Ok(Some(if is_start { *peer.start() } else { *peer.end() }))
        }
        WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset) => {
            let target = range_target(current, bound, offset, sort.asc)?;
            let mut matched = None;
            for index in 0..reader.row_count() {
                let row = reader.read_row_at(index)?;
                let candidate = evaluator::evaluate(&sort.expr, &EvalContext::new(&row.values))?;
                let Some(ordering) = compare_range_numeric(&candidate, &target)? else {
                    continue;
                };
                let ordering = if sort.asc {
                    ordering
                } else {
                    ordering.reverse()
                };
                if is_start {
                    if ordering != Ordering::Less {
                        return Ok(Some(index));
                    }
                } else if ordering != Ordering::Greater {
                    matched = Some(index);
                } else if matched.is_some() {
                    break;
                }
            }
            Ok(matched)
        }
    }
}

fn key_accounted_bytes(values: &[SqlValue]) -> Result<u64> {
    if values.is_empty() {
        return Ok(0);
    }
    let header = u64::try_from(std::mem::size_of::<Vec<SqlValue>>())
        .map_err(|_| window_memory_overflow())?;
    header
        .checked_add(values_payload_bytes(values)?)
        .ok_or_else(window_memory_overflow)
}

// Release the read guard before spill branches update the budget.
fn owned_spill_directory(budget: &RefCell<WindowBudget>) -> Option<PathBuf> {
    budget.borrow().spill_directory().map(Path::to_path_buf)
}

fn window_memory_overflow() -> ExecutorError {
    ExecutorError::ResourceExhausted {
        message: "window materialization byte estimate overflow".into(),
    }
}

fn partition_values_equal(left: &[SqlValue], right: &[SqlValue]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| compare_single(left, right, true, false) == Ordering::Equal)
}

fn evaluate_exprs(row: &Row, exprs: &[crate::planner::TypedExpr]) -> Result<Vec<SqlValue>> {
    let context = EvalContext::new(&row.values);
    exprs
        .iter()
        .map(|expr| evaluator::evaluate(expr, &context))
        .collect()
}

fn evaluate_partition(
    window: &WindowExpr,
    partition: &[Row],
    output: &mut [SqlValue],
    frame_budget: &mut ExplicitFrameBudget,
    memory: &mut WindowMemory,
) -> Result<()> {
    match &window.function {
        WindowFunction::RowNumber => {
            for (position, row) in partition.iter().enumerate() {
                set_output(output, row, SqlValue::BigInt((position + 1) as i64), memory)?;
            }
        }
        WindowFunction::Rank | WindowFunction::DenseRank => {
            let mut previous_key: Option<Vec<SqlValue>> = None;
            let mut rank = 1_i64;
            let mut dense_rank = 1_i64;
            for (position, row) in partition.iter().enumerate() {
                let key = order_values(row, &window.order_by)?;
                if position > 0
                    && previous_key.as_ref().is_some_and(|previous| {
                        compare_key_values(previous, &key, &window.order_by) != Ordering::Equal
                    })
                {
                    rank = (position + 1) as i64;
                    dense_rank += 1;
                }
                previous_key = Some(key);
                let value = match &window.function {
                    WindowFunction::Rank => rank,
                    WindowFunction::DenseRank => dense_rank,
                    _ => unreachable!(),
                };
                set_output(output, row, SqlValue::BigInt(value), memory)?;
            }
        }
        WindowFunction::PercentRank => {
            evaluate_percent_rank(window, partition, output, memory)?;
        }
        WindowFunction::CumeDist => {
            evaluate_cume_dist(window, partition, output, memory)?;
        }
        WindowFunction::Ntile(argument) => {
            evaluate_ntile(argument, partition, output, memory)?;
        }
        WindowFunction::Aggregate(aggregate) => {
            if aggregate.filter.is_some() || !aggregate.order_by.is_empty() {
                // The planner rejects FILTER / aggregate ORDER BY with OVER
                // (issue #148, D2); this guard keeps the window executor from
                // silently ignoring them if that validation ever regresses.
                return Err(ExecutorError::InvalidOperation {
                    operation: "window aggregate".into(),
                    reason: "FILTER and aggregate ORDER BY are not supported in window \
                             aggregate calls"
                        .into(),
                });
            }
            if let Some(frame) = &window.frame
                && !is_default_ordered_frame(frame)
            {
                evaluate_framed_aggregate(
                    window,
                    aggregate,
                    frame,
                    partition,
                    output,
                    frame_budget,
                    memory,
                )?;
            } else {
                let mut accumulator = create_accumulator_for_aggregate(aggregate);
                let mut accumulator_bytes = accumulator.retained_bytes();
                memory.reserve_bytes(accumulator_bytes)?;
                if window.order_by.is_empty() {
                    for row in partition {
                        update_accumulator(
                            accumulator.as_mut(),
                            aggregate_values(aggregate, row)?,
                            memory,
                            &mut accumulator_bytes,
                        )?;
                    }
                    let value = accumulator.finalize()?;
                    set_repeated_output(output, partition, value, memory)?;
                } else {
                    let mut peer_start = 0;
                    while peer_start < partition.len() {
                        let peer_key = order_values(&partition[peer_start], &window.order_by)?;
                        let mut peer_end = peer_start + 1;
                        while peer_end < partition.len() {
                            let candidate = order_values(&partition[peer_end], &window.order_by)?;
                            if compare_key_values(&candidate, &peer_key, &window.order_by)
                                != Ordering::Equal
                            {
                                break;
                            }
                            peer_end += 1;
                        }

                        for row in &partition[peer_start..peer_end] {
                            update_accumulator(
                                accumulator.as_mut(),
                                aggregate_values(aggregate, row)?,
                                memory,
                                &mut accumulator_bytes,
                            )?;
                        }
                        let value = accumulator.finalize()?;
                        set_repeated_output(
                            output,
                            &partition[peer_start..peer_end],
                            value,
                            memory,
                        )?;
                        peer_start = peer_end;
                    }
                }
                memory.release_bytes(accumulator_bytes)?;
            }
        }
        WindowFunction::Value(function) => {
            evaluate_value_window(window, function, partition, output, frame_budget, memory)?;
        }
        WindowFunction::Lag(function) => evaluate_offset_window(
            function,
            OffsetDirection::Preceding,
            partition,
            output,
            memory,
        )?,
        WindowFunction::Lead(function) => evaluate_offset_window(
            function,
            OffsetDirection::Following,
            partition,
            output,
            memory,
        )?,
    }
    Ok(())
}

fn evaluate_percent_rank(
    window: &WindowExpr,
    partition: &[Row],
    output: &mut [SqlValue],
    memory: &mut WindowMemory,
) -> Result<()> {
    let denominator = partition.len().saturating_sub(1) as f64;
    let mut previous_key: Option<Vec<SqlValue>> = None;
    let mut rank = 1_usize;
    for (position, row) in partition.iter().enumerate() {
        let key = order_values(row, &window.order_by)?;
        if position > 0
            && previous_key.as_ref().is_some_and(|previous| {
                compare_key_values(previous, &key, &window.order_by) != Ordering::Equal
            })
        {
            rank = position + 1;
        }
        previous_key = Some(key);
        let value = if denominator == 0.0 {
            0.0
        } else {
            rank.saturating_sub(1) as f64 / denominator
        };
        set_output(output, row, SqlValue::Double(value), memory)?;
    }
    Ok(())
}

fn evaluate_cume_dist(
    window: &WindowExpr,
    partition: &[Row],
    output: &mut [SqlValue],
    memory: &mut WindowMemory,
) -> Result<()> {
    let denominator = partition.len() as f64;
    let mut peer_start = 0;
    while peer_start < partition.len() {
        let peer_key = order_values(&partition[peer_start], &window.order_by)?;
        let mut peer_end = peer_start + 1;
        while peer_end < partition.len() {
            let candidate = order_values(&partition[peer_end], &window.order_by)?;
            if compare_key_values(&candidate, &peer_key, &window.order_by) != Ordering::Equal {
                break;
            }
            peer_end += 1;
        }
        let value = SqlValue::Double(peer_end as f64 / denominator);
        set_repeated_output(output, &partition[peer_start..peer_end], value, memory)?;
        peer_start = peer_end;
    }
    Ok(())
}

fn evaluate_ntile(
    argument: &crate::planner::TypedExpr,
    partition: &[Row],
    output: &mut [SqlValue],
    memory: &mut WindowMemory,
) -> Result<()> {
    let buckets = partition_constant_positive_integer("NTILE", argument, partition)?;
    let rows = u64::try_from(partition.len()).map_err(|_| window_argument_overflow("NTILE"))?;
    let larger_bucket_count = rows % buckets;
    let smaller_bucket_size = rows / buckets;
    let larger_bucket_size = smaller_bucket_size
        .checked_add(1)
        .ok_or_else(|| window_argument_overflow("NTILE"))?;
    let larger_rows = larger_bucket_count
        .checked_mul(larger_bucket_size)
        .ok_or_else(|| window_argument_overflow("NTILE"))?;

    for (position, row) in partition.iter().enumerate() {
        let position = u64::try_from(position).map_err(|_| window_argument_overflow("NTILE"))?;
        let bucket = if position < larger_rows {
            position / larger_bucket_size + 1
        } else {
            debug_assert!(smaller_bucket_size > 0);
            larger_bucket_count + (position - larger_rows) / smaller_bucket_size + 1
        };
        let bucket = i64::try_from(bucket).map_err(|_| window_argument_overflow("NTILE"))?;
        set_output(output, row, SqlValue::BigInt(bucket), memory)?;
    }
    Ok(())
}

fn partition_constant_positive_integer(
    name: &str,
    argument: &crate::planner::TypedExpr,
    partition: &[Row],
) -> Result<u64> {
    let first = positive_integer_argument(
        name,
        evaluator::evaluate(argument, &EvalContext::new(&partition[0].values))?,
    )?;
    for row in &partition[1..] {
        let current = positive_integer_argument(
            name,
            evaluator::evaluate(argument, &EvalContext::new(&row.values))?,
        )?;
        if current != first {
            return Err(ExecutorError::InvalidOperation {
                operation: format!("{name} window function"),
                reason: "argument must be constant within a partition".into(),
            });
        }
    }
    Ok(first)
}

fn positive_integer_argument(name: &str, value: SqlValue) -> Result<u64> {
    let value = match value {
        SqlValue::Integer(value) => i64::from(value),
        SqlValue::BigInt(value) => value,
        _ => {
            return Err(ExecutorError::InvalidOperation {
                operation: format!("{name} window function"),
                reason: "argument must be a positive INTEGER".into(),
            });
        }
    };
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: format!("{name} window function"),
            reason: "argument must be a positive INTEGER".into(),
        })
}

fn window_argument_overflow(name: &str) -> ExecutorError {
    ExecutorError::InvalidOperation {
        operation: format!("{name} window function"),
        reason: "partition or argument exceeds supported range".into(),
    }
}

fn evaluate_value_window(
    window: &WindowExpr,
    function: &ValueWindowFunction,
    partition: &[Row],
    output: &mut [SqlValue],
    frame_budget: &mut ExplicitFrameBudget,
    memory: &mut WindowMemory,
) -> Result<()> {
    if let Some(frame) = &window.frame
        && !is_default_ordered_frame(frame)
    {
        if frame.units == WindowFrameUnits::Range {
            ensure_range_boundary_budget(partition.len(), frame_budget)?;
        }
        for (position, current_row) in partition.iter().enumerate() {
            let range = match frame.units {
                WindowFrameUnits::Rows => rows_frame_range(position, partition.len(), frame)?,
                WindowFrameUnits::Range => {
                    range_frame_range(position, partition, frame, &window.order_by)?
                }
            };
            let value = value_from_frame(function, current_row, partition, range.as_ref())?;
            set_output(output, current_row, value, memory)?;
        }
        return Ok(());
    }

    if window.order_by.is_empty() {
        let range = 0..=partition.len() - 1;
        for current_row in partition {
            let value = value_from_frame(function, current_row, partition, Some(&range))?;
            set_output(output, current_row, value, memory)?;
        }
        return Ok(());
    }

    let mut peer_start = 0;
    while peer_start < partition.len() {
        let peer_key = order_values(&partition[peer_start], &window.order_by)?;
        let mut peer_end = peer_start + 1;
        while peer_end < partition.len() {
            let candidate = order_values(&partition[peer_end], &window.order_by)?;
            if compare_key_values(&candidate, &peer_key, &window.order_by) != Ordering::Equal {
                break;
            }
            peer_end += 1;
        }
        let range = 0..=peer_end - 1;
        for current_row in &partition[peer_start..peer_end] {
            let value = value_from_frame(function, current_row, partition, Some(&range))?;
            set_output(output, current_row, value, memory)?;
        }
        peer_start = peer_end;
    }
    Ok(())
}

fn value_from_frame(
    function: &ValueWindowFunction,
    current_row: &Row,
    partition: &[Row],
    range: Option<&RangeInclusive<usize>>,
) -> Result<SqlValue> {
    let target = match function {
        ValueWindowFunction::FirstValue(_) => range.map(|range| *range.start()),
        ValueWindowFunction::LastValue(_) => range.map(|range| *range.end()),
        ValueWindowFunction::NthValue { nth, .. } => {
            let nth = positive_integer_argument(
                "NTH_VALUE",
                evaluator::evaluate(nth, &EvalContext::new(&current_row.values))?,
            )?;
            range.and_then(|range| {
                let offset = usize::try_from(nth.checked_sub(1)?).ok()?;
                range
                    .start()
                    .checked_add(offset)
                    .filter(|target| target <= range.end())
            })
        }
    };
    let Some(target) = target else {
        return Ok(SqlValue::Null);
    };
    let value = match function {
        ValueWindowFunction::FirstValue(value)
        | ValueWindowFunction::LastValue(value)
        | ValueWindowFunction::NthValue { value, .. } => value,
    };
    evaluator::evaluate(value, &EvalContext::new(&partition[target].values))
}

fn is_default_ordered_frame(frame: &WindowFrame) -> bool {
    frame.units == WindowFrameUnits::Range
        && frame.start_bound == WindowFrameBound::UnboundedPreceding
        && frame.end_bound == WindowFrameBound::CurrentRow
}

fn evaluate_framed_aggregate(
    window: &WindowExpr,
    aggregate: &crate::planner::AggregateExpr,
    frame: &WindowFrame,
    partition: &[Row],
    output: &mut [SqlValue],
    frame_budget: &mut ExplicitFrameBudget,
    memory: &mut WindowMemory,
) -> Result<()> {
    if is_suffix_count(window) {
        for (position, row) in partition.iter().enumerate() {
            let count = partition.len() - position;
            frame_budget.charge_aggregate_visits(count as u64)?;
            set_output(
                output,
                row,
                SqlValue::BigInt(i64::try_from(count).map_err(|_| frame_overflow())?),
                memory,
            )?;
        }
        return Ok(());
    }
    if frame.units == WindowFrameUnits::Range {
        ensure_range_boundary_budget(partition.len(), frame_budget)?;
    }
    let mut ranges = Vec::with_capacity(partition.len());
    for position in 0..partition.len() {
        let range = match frame.units {
            WindowFrameUnits::Rows => rows_frame_range(position, partition.len(), frame)?,
            WindowFrameUnits::Range => {
                range_frame_range(position, partition, frame, &window.order_by)?
            }
        };
        if let Some(range) = &range {
            let width = range
                .end()
                .checked_sub(*range.start())
                .and_then(|width| width.checked_add(1))
                .ok_or_else(frame_overflow)?;
            frame_budget
                .charge_aggregate_visits(u64::try_from(width).map_err(|_| frame_overflow())?)?;
        }
        ranges.push(range);
    }

    for (current_row, range) in partition.iter().zip(ranges) {
        let mut accumulator = create_accumulator_for_aggregate(aggregate);
        let mut accumulator_bytes = accumulator.retained_bytes();
        memory.reserve_bytes(accumulator_bytes)?;
        if let Some(range) = range {
            for row in &partition[range] {
                update_accumulator(
                    accumulator.as_mut(),
                    aggregate_values(aggregate, row)?,
                    memory,
                    &mut accumulator_bytes,
                )?;
            }
        }
        set_output(output, current_row, accumulator.finalize()?, memory)?;
        memory.release_bytes(accumulator_bytes)?;
    }
    Ok(())
}

fn ensure_range_boundary_budget(
    partition_len: usize,
    budget: &mut ExplicitFrameBudget,
) -> Result<()> {
    let rows = u64::try_from(partition_len).map_err(|_| frame_overflow())?;
    let boundary_probes = rows
        .checked_mul(rows)
        // Each row can scan its peer range plus both finite boundaries.
        .and_then(|probes| probes.checked_mul(3))
        .ok_or_else(frame_overflow)?;
    budget.charge_range_boundary_probes(boundary_probes)
}

fn rows_frame_range(
    position: usize,
    partition_len: usize,
    frame: &WindowFrame,
) -> Result<Option<RangeInclusive<usize>>> {
    let start = rows_start(position, partition_len, frame.start_bound)?;
    let end = rows_end(position, partition_len, frame.end_bound)?;
    Ok(match (start, end) {
        (Some(start), Some(end)) if start <= end => Some(start..=end),
        _ => None,
    })
}

fn rows_start(
    position: usize,
    partition_len: usize,
    bound: WindowFrameBound,
) -> Result<Option<usize>> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(Some(0)),
        WindowFrameBound::Preceding(offset) => {
            let offset = usize::try_from(offset).unwrap_or(usize::MAX);
            Ok(Some(position.saturating_sub(offset)))
        }
        WindowFrameBound::CurrentRow => Ok(Some(position)),
        WindowFrameBound::Following(offset) => checked_following(position, offset, partition_len),
        WindowFrameBound::UnboundedFollowing => Ok(Some(partition_len.saturating_sub(1))),
    }
}

fn rows_end(
    position: usize,
    partition_len: usize,
    bound: WindowFrameBound,
) -> Result<Option<usize>> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(Some(0)),
        WindowFrameBound::Preceding(offset) => {
            let offset = usize::try_from(offset).unwrap_or(usize::MAX);
            Ok(position.checked_sub(offset))
        }
        WindowFrameBound::CurrentRow => Ok(Some(position)),
        WindowFrameBound::Following(offset) => {
            Ok(checked_following(position, offset, partition_len)?
                .or_else(|| partition_len.checked_sub(1)))
        }
        WindowFrameBound::UnboundedFollowing => Ok(partition_len.checked_sub(1)),
    }
}

fn checked_following(position: usize, offset: u64, partition_len: usize) -> Result<Option<usize>> {
    let position = u64::try_from(position).map_err(|_| frame_overflow())?;
    let target = position.checked_add(offset).ok_or_else(frame_overflow)?;
    let target = usize::try_from(target).map_err(|_| frame_overflow())?;
    Ok((target < partition_len).then_some(target))
}

fn range_frame_range(
    position: usize,
    partition: &[Row],
    frame: &WindowFrame,
    order_by: &[SortExpr],
) -> Result<Option<RangeInclusive<usize>>> {
    let sort = order_by
        .first()
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "RANGE window frame".into(),
            reason: "ORDER BY is required".into(),
        })?;
    let current = evaluator::evaluate(&sort.expr, &EvalContext::new(&partition[position].values))?;
    let peer = peer_range(position, partition, order_by)?;
    let start = range_boundary(&current, frame.start_bound, true, partition, sort, &peer)?;
    let end = range_boundary(&current, frame.end_bound, false, partition, sort, &peer)?;
    Ok(match (start, end) {
        (Some(start), Some(end)) if start <= end => Some(start..=end),
        _ => None,
    })
}

fn peer_range(
    position: usize,
    partition: &[Row],
    order_by: &[SortExpr],
) -> Result<RangeInclusive<usize>> {
    let key = order_values(&partition[position], order_by)?;
    let mut start = position;
    while start > 0 {
        let candidate = order_values(&partition[start - 1], order_by)?;
        if compare_key_values(&candidate, &key, order_by) != Ordering::Equal {
            break;
        }
        start -= 1;
    }
    let mut end = position;
    while end + 1 < partition.len() {
        let candidate = order_values(&partition[end + 1], order_by)?;
        if compare_key_values(&candidate, &key, order_by) != Ordering::Equal {
            break;
        }
        end += 1;
    }
    Ok(start..=end)
}

fn range_boundary(
    current: &SqlValue,
    bound: WindowFrameBound,
    is_start: bool,
    partition: &[Row],
    sort: &SortExpr,
    peer: &RangeInclusive<usize>,
) -> Result<Option<usize>> {
    match bound {
        WindowFrameBound::UnboundedPreceding => Ok(Some(0)),
        WindowFrameBound::UnboundedFollowing => Ok(partition.len().checked_sub(1)),
        WindowFrameBound::CurrentRow => {
            Ok(Some(if is_start { *peer.start() } else { *peer.end() }))
        }
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_) if current.is_null() => {
            Ok(Some(if is_start { *peer.start() } else { *peer.end() }))
        }
        WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset) => {
            let target = range_target(current, bound, offset, sort.asc)?;
            let mut matched = None;
            for (index, row) in partition.iter().enumerate() {
                let candidate = evaluator::evaluate(&sort.expr, &EvalContext::new(&row.values))?;
                let Some(ordering) = compare_range_numeric(&candidate, &target)? else {
                    continue;
                };
                let ordering = if sort.asc {
                    ordering
                } else {
                    ordering.reverse()
                };
                if is_start {
                    if ordering != Ordering::Less {
                        return Ok(Some(index));
                    }
                } else if ordering != Ordering::Greater {
                    matched = Some(index);
                } else if matched.is_some() {
                    break;
                }
            }
            Ok(matched)
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum RangeNumeric {
    Integer(i128),
    Float(f64),
}

fn range_numeric(value: &SqlValue) -> Result<Option<RangeNumeric>> {
    Ok(match value {
        SqlValue::Null => None,
        SqlValue::Integer(value) => Some(RangeNumeric::Integer(i128::from(*value))),
        SqlValue::BigInt(value) => Some(RangeNumeric::Integer(i128::from(*value))),
        SqlValue::Float(value) => Some(RangeNumeric::Float(f64::from(*value))),
        SqlValue::Double(value) => Some(RangeNumeric::Float(*value)),
        other => {
            return Err(ExecutorError::InvalidOperation {
                operation: "RANGE window frame".into(),
                reason: format!("ORDER BY value must be numeric, got {}", other.type_name()),
            });
        }
    })
}

fn range_target(
    current: &SqlValue,
    bound: WindowFrameBound,
    offset: u64,
    asc: bool,
) -> Result<RangeNumeric> {
    let value = range_numeric(current)?.ok_or_else(|| ExecutorError::InvalidOperation {
        operation: "RANGE window frame".into(),
        reason: "NULL offset target must use its peer group".into(),
    })?;
    let preceding = matches!(bound, WindowFrameBound::Preceding(_));
    let subtract = preceding == asc;
    match value {
        RangeNumeric::Integer(value) => {
            let offset = i128::from(offset);
            Ok(RangeNumeric::Integer(
                if subtract {
                    value.checked_sub(offset)
                } else {
                    value.checked_add(offset)
                }
                .ok_or_else(frame_overflow)?,
            ))
        }
        RangeNumeric::Float(value) => {
            let target = if subtract {
                value - offset as f64
            } else {
                value + offset as f64
            };
            if target.is_finite() {
                Ok(RangeNumeric::Float(target))
            } else {
                Err(frame_overflow())
            }
        }
    }
}

fn compare_range_numeric(left: &SqlValue, right: &RangeNumeric) -> Result<Option<Ordering>> {
    let Some(left) = range_numeric(left)? else {
        return Ok(None);
    };
    let ordering = match (left, *right) {
        (RangeNumeric::Integer(left), RangeNumeric::Integer(right)) => left.cmp(&right),
        (RangeNumeric::Integer(left), RangeNumeric::Float(right)) => (left as f64)
            .partial_cmp(&right)
            .ok_or_else(frame_overflow)?,
        (RangeNumeric::Float(left), RangeNumeric::Integer(right)) => left
            .partial_cmp(&(right as f64))
            .ok_or_else(frame_overflow)?,
        (RangeNumeric::Float(left), RangeNumeric::Float(right)) => {
            left.partial_cmp(&right).ok_or_else(frame_overflow)?
        }
    };
    Ok(Some(ordering))
}

fn frame_overflow() -> ExecutorError {
    ExecutorError::InvalidOperation {
        operation: "window frame".into(),
        reason: "window frame offset or resource count overflow".into(),
    }
}

#[derive(Debug, Clone, Copy)]
enum OffsetDirection {
    Preceding,
    Following,
}

fn evaluate_offset_window(
    function: &OffsetWindowFunction,
    direction: OffsetDirection,
    partition: &[Row],
    output: &mut [SqlValue],
    memory: &mut WindowMemory,
) -> Result<()> {
    for (position, current_row) in partition.iter().enumerate() {
        let current_context = EvalContext::new(&current_row.values);
        let value = match evaluate_offset(function.offset.as_ref(), &current_context)? {
            None => SqlValue::Null,
            Some(offset) => {
                match addressed_position(position, offset, direction, partition.len()) {
                    Some(target) => evaluator::evaluate(
                        &function.value,
                        &EvalContext::new(&partition[target].values),
                    )?,
                    None => function
                        .default
                        .as_ref()
                        .map(|default| evaluator::evaluate(default, &current_context))
                        .transpose()?
                        .unwrap_or(SqlValue::Null),
                }
            }
        };
        set_output(output, current_row, value, memory)?;
    }
    Ok(())
}

fn evaluate_offset(
    offset: Option<&crate::planner::TypedExpr>,
    context: &EvalContext<'_>,
) -> Result<Option<u64>> {
    let value = offset
        .map(|expr| evaluator::evaluate(expr, context))
        .transpose()?
        .unwrap_or(SqlValue::Integer(1));
    match value {
        SqlValue::Null => Ok(None),
        SqlValue::Integer(value) => non_negative_offset(i64::from(value)).map(Some),
        SqlValue::BigInt(value) => non_negative_offset(value).map(Some),
        other => Err(ExecutorError::InvalidOperation {
            operation: "window offset".into(),
            reason: format!("offset must be INTEGER, got {}", other.type_name()),
        }),
    }
}

fn non_negative_offset(offset: i64) -> Result<u64> {
    u64::try_from(offset).map_err(|_| ExecutorError::InvalidOperation {
        operation: "window offset".into(),
        reason: "offset must be non-negative".into(),
    })
}

fn addressed_position(
    position: usize,
    offset: u64,
    direction: OffsetDirection,
    partition_len: usize,
) -> Option<usize> {
    let position = u64::try_from(position).ok()?;
    let target = match direction {
        OffsetDirection::Preceding => position.checked_sub(offset)?,
        OffsetDirection::Following => position.checked_add(offset)?,
    };
    let target = usize::try_from(target).ok()?;
    (target < partition_len).then_some(target)
}

fn order_values(row: &Row, order_by: &[SortExpr]) -> Result<Vec<SqlValue>> {
    order_by
        .iter()
        .map(|sort| evaluator::evaluate(&sort.expr, &EvalContext::new(&row.values)))
        .collect()
}

fn aggregate_values(aggregate: &crate::planner::AggregateExpr, row: &Row) -> Result<Vec<SqlValue>> {
    aggregate
        .arg
        .iter()
        .chain(&aggregate.extra_args)
        .map(|arg| evaluator::evaluate(arg, &EvalContext::new(&row.values)))
        .collect()
}

fn update_accumulator(
    accumulator: &mut dyn Accumulator,
    values: Vec<SqlValue>,
    memory: &mut WindowMemory,
    accounted_bytes: &mut u64,
) -> Result<()> {
    let temporary_bytes = values.iter().map(ByteSized::estimated_bytes).sum();
    memory.reserve_bytes(temporary_bytes)?;
    accumulator.update_values(&values)?;
    let retained_bytes = accumulator.retained_bytes();
    if retained_bytes > *accounted_bytes {
        memory.reserve_bytes(retained_bytes - *accounted_bytes)?;
    } else if retained_bytes < *accounted_bytes {
        memory.release_bytes(*accounted_bytes - retained_bytes)?;
    }
    *accounted_bytes = retained_bytes;
    memory.release_bytes(temporary_bytes)?;
    Ok(())
}

fn set_repeated_output(
    output: &mut [SqlValue],
    rows: &[Row],
    value: SqlValue,
    memory: &mut WindowMemory,
) -> Result<()> {
    let template_bytes = value.estimated_bytes();
    memory.reserve_bytes(template_bytes)?;
    for row in rows {
        set_output(output, row, value.clone(), memory)?;
    }
    memory.release_bytes(template_bytes)
}

fn set_output(
    output: &mut [SqlValue],
    row: &Row,
    value: SqlValue,
    memory: &mut WindowMemory,
) -> Result<()> {
    let index = usize::try_from(row.row_id).map_err(|_| ExecutorError::InvalidOperation {
        operation: "window function".into(),
        reason: "input row index exceeds usize".into(),
    })?;
    let slot = output
        .get_mut(index)
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "window function".into(),
            reason: format!("input row index {index} is out of bounds"),
        })?;
    memory.reserve_bytes(value.estimated_bytes())?;
    *slot = value;
    Ok(())
}

#[cfg(test)]
mod frame_tests {
    use super::*;
    use crate::Span;
    use crate::planner::aggregate_expr::AggregateExpr;
    use crate::planner::typed_expr::{TypedExpr, TypedExprKind};
    use crate::planner::types::ResolvedType;

    fn row_number_window() -> WindowExpr {
        WindowExpr {
            function: WindowFunction::RowNumber,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            result_type: crate::planner::types::ResolvedType::BigInt,
        }
    }

    #[test]
    fn literal_streaming_window_partition_owner_boundary() {
        use crate::executor::memory::SpillMetricsSink;
        use std::sync::{Arc, Mutex};
        #[derive(Default)]
        struct Sink(Mutex<Vec<(&'static str, u64, u64, u64)>>);
        impl SpillMetricsSink for Sink {
            fn record_spill(&self, _: u64, _: u64) {}
            fn record_memory(&self, s: &'static str, o: u64, u: u64, p: u64) {
                self.0.lock().unwrap().push((s, o, u, p));
            }
        }
        // One partition key: 24-byte Vec header + four-byte integer.
        for limit in [27, 28, 29] {
            let sink = Arc::new(Sink::default());
            let policy =
                MemoryPolicy::new(Some(limit), SpillPolicy::FailFast).with_metrics(sink.clone());
            let budget = Rc::new(RefCell::new(WindowBudget::new(Some(&policy))));
            let mut window = row_number_window();
            window.partition_by = vec![column(0, ResolvedType::Integer)];
            let input = super::super::iterator::VecIterator::new(
                vec![Row::new(0, vec![SqlValue::Integer(1)])],
                vec![],
            );
            let mut stage =
                StreamingRankStage::new(Box::new(input), window, vec![], budget.clone());
            let result = stage.next_row().unwrap();
            if limit == 27 {
                assert!(
                    matches!(result, Err(ExecutorError::ResourceExhausted { message })
                    if message == "query memory limit exceeded: 28 bytes (limit 27)")
                );
                assert!(sink.0.lock().unwrap().is_empty());
            } else {
                assert_eq!(
                    result.unwrap().values,
                    vec![SqlValue::Integer(1), SqlValue::BigInt(1)]
                );
                assert!(stage.next_row().is_none());
                assert_eq!(budget.borrow().used_bytes(), 0);
                let events = sink.0.lock().unwrap();
                let owner = events[0].1;
                assert_eq!(
                    *events,
                    vec![("window", owner, 28, 28), ("window", owner, 0, 28)]
                );
            }
        }
    }

    use crate::executor::memory::SpillMetricsSink;
    use std::sync::{Arc, Mutex};
    #[derive(Default)]
    struct WindowTrace {
        peak: Mutex<Option<(u64, u64)>>,
        spool: Mutex<Vec<(u64, u64, u64)>>,
    }
    impl SpillMetricsSink for WindowTrace {
        fn record_spill(&self, _: u64, _: u64) {}
        fn record_memory(&self, stage: &'static str, owner: u64, _: u64, peak: u64) {
            if stage == "window" {
                *self.peak.lock().unwrap() = Some((owner, peak));
            }
        }
        fn record_owned_spill(&self, stage: &'static str, owner: u64, bytes: u64, files: u64) {
            assert_eq!(stage, "window");
            self.spool.lock().unwrap().push((owner, bytes, files));
        }
    }

    #[test]
    fn ordered_ranks_charge_overlapping_keys_before_emitting_next_peer() {
        let directory = tempfile::tempdir().unwrap();
        for (function, boundary, expected) in [
            (WindowFunction::RowNumber, 56, [1, 2, 3, 1]),
            (WindowFunction::Rank, 84, [1, 1, 3, 1]),
            (WindowFunction::DenseRank, 84, [1, 1, 2, 1]),
        ] {
            // A one-INT tuple is 24 + 4. Partition comparisons overlap two
            // such tuples. Ranking also retains the prior order tuple.
            for policy in [
                SpillPolicy::FailFast,
                SpillPolicy::SpillToDisk {
                    directory: directory.path().into(),
                },
            ] {
                for limit in [boundary - 1, boundary, boundary + 1] {
                    let trace = Arc::new(WindowTrace::default());
                    let policy =
                        MemoryPolicy::new(Some(limit), policy.clone()).with_metrics(trace.clone());
                    let budget = Rc::new(RefCell::new(WindowBudget::new(Some(&policy))));
                    let mut window = row_number_window();
                    window.function = function.clone();
                    window.partition_by = vec![column(0, ResolvedType::Integer)];
                    window.order_by = vec![SortExpr::asc(column(1, ResolvedType::Integer))];
                    let rows = [(1, 1), (1, 1), (1, 2), (2, 1)]
                        .into_iter()
                        .enumerate()
                        .map(|(id, (p, k))| {
                            Row::new(id as u64, vec![SqlValue::Integer(p), SqlValue::Integer(k)])
                        })
                        .collect();
                    let input = super::super::iterator::VecIterator::new(rows, vec![]);
                    let mut stage =
                        StreamingRankStage::new(Box::new(input), window, vec![], budget.clone());
                    for (i, value) in expected.into_iter().enumerate() {
                        let result = stage.next_row().unwrap();
                        if limit < boundary && i == 1 {
                            assert!(
                                matches!(result, Err(ExecutorError::ResourceExhausted {message})
                                if message == format!("query memory limit exceeded: {boundary} bytes (limit {limit})"))
                            );
                            break;
                        }
                        assert_eq!(
                            result.unwrap().values.last(),
                            Some(&SqlValue::BigInt(value))
                        );
                    }
                    assert!(stage.next_row().is_none());
                    if limit >= boundary {
                        assert_eq!(trace.peak.lock().unwrap().unwrap().1, boundary);
                    }
                    assert!(trace.spool.lock().unwrap().is_empty());
                    assert_eq!(budget.borrow().used_bytes(), 0);
                    assert_eq!(directory.path().read_dir().unwrap().count(), 0);
                }
            }
        }
    }

    #[test]
    fn ordered_frame_literal_boundaries() {
        let directory = tempfile::tempdir().unwrap();
        // Each input row is 32 header + 4 INT + TEXT length.
        let fixture: Vec<_> = [1, 2, 3, 4, 5, 6, 7]
            .into_iter()
            .map(|n| {
                Row::new(
                    n,
                    vec![SqlValue::Integer(1), SqlValue::Text("x".repeat(n as usize))],
                )
            })
            .collect();
        let order = vec![SortExpr::asc(column(0, ResolvedType::Integer))];
        let running = Some(rows(
            WindowFrameBound::UnboundedPreceding,
            WindowFrameBound::CurrentRow,
        ));
        let sliding = Some(rows(
            WindowFrameBound::Preceding(2),
            WindowFrameBound::Following(3),
        ));
        for (ordered, frame, agg, boundary, outputs, spool_files) in [
            // At the widest row the running count needs 43 + 8. SUM also retains its BIGINT.
            (
                true,
                running.clone(),
                AggregateExpr::count_star(),
                51,
                vec![1, 2, 3, 4, 5, 6, 7],
                0,
            ),
            (
                true,
                running,
                AggregateExpr::sum(column(0, ResolvedType::Integer)),
                59,
                vec![1, 2, 3, 4, 5, 6, 7],
                0,
            ),
            // The last six overlapping rows have widths 38 through 43.
            (
                true,
                sliding,
                AggregateExpr::count_star(),
                243,
                vec![4, 5, 6, 6, 5, 4, 3],
                2,
            ),
            // Seven peer rows (280), peer key (28), completed COUNT (8).
            (true, None, AggregateExpr::count_star(), 316, vec![7; 7], 1),
            (false, None, AggregateExpr::count_star(), 288, vec![7; 7], 1),
            (
                false,
                None,
                AggregateExpr::sum(column(0, ResolvedType::Integer)),
                296,
                vec![7; 7],
                1,
            ),
            (
                true,
                Some(rows(
                    WindowFrameBound::CurrentRow,
                    WindowFrameBound::UnboundedFollowing,
                )),
                AggregateExpr::count_star(),
                280 + 7 * (8 + size_of::<SqlValue>() as u64 + 8),
                vec![7, 6, 5, 4, 3, 2, 1],
                2,
            ),
        ] {
            let window = WindowExpr {
                function: WindowFunction::Aggregate(agg),
                partition_by: vec![],
                order_by: if ordered { order.clone() } else { vec![] },
                frame,
                result_type: ResolvedType::BigInt,
            };
            for disk in [false, true] {
                for limit in [boundary - 1, boundary, boundary + 1] {
                    let trace = Arc::new(WindowTrace::default());
                    let policy = MemoryPolicy::new(
                        Some(limit),
                        if disk {
                            SpillPolicy::SpillToDisk {
                                directory: directory.path().into(),
                            }
                        } else {
                            SpillPolicy::FailFast
                        },
                    )
                    .with_metrics(trace.clone());
                    let iter = WindowIterator::new_with_ordering(
                        VecIterator::new(fixture.clone(), vec![]),
                        vec![window.clone()],
                        WindowInputOrdering::ByExprs(order.clone()),
                        Some(&policy),
                    )
                    .unwrap();
                    let result = drain_window(iter);
                    let (owner, peak) = trace.peak.lock().unwrap().unwrap();
                    let spills = trace.spool.lock().unwrap();
                    if limit < boundary && (!disk || spool_files == 0) {
                        assert!(
                            matches!(result,Err(ExecutorError::ResourceExhausted {ref message}) if message == &format!("query memory limit exceeded: {boundary} bytes (limit {limit})")),
                            "{result:?}"
                        );
                    } else {
                        let rows = result.unwrap();
                        assert_eq!(
                            rows.iter()
                                .map(|r| r.values.last().unwrap().clone())
                                .collect::<Vec<_>>(),
                            outputs
                                .iter()
                                .copied()
                                .map(SqlValue::BigInt)
                                .collect::<Vec<_>>()
                        );
                        if limit >= boundary {
                            assert_eq!(peak, boundary);
                        }
                    }
                    if disk && limit < boundary && spool_files > 0 {
                        // Indexed sliding spool starts at the second row after eviction;
                        // each row stores 16 framing + 8 INT encoding + 5 TEXT tag/length.
                        let bytes = if is_suffix_count(&window) {
                            7 * (16 + 8 + 5 + 8) + 28
                        } else if spool_files == 2 {
                            6 * (16 + 8 + 5 + 8) + 27
                        } else {
                            7 * (16 + 8 + 5) + 28
                        };
                        assert_eq!(*spills, [(owner, bytes, spool_files)]);
                    } else {
                        assert!(spills.is_empty());
                    }
                    assert_eq!(directory.path().read_dir().unwrap().count(), 0);
                }
            }
        }
    }

    #[test]
    fn first_window_row_respects_physical_order_and_lookahead() {
        use std::cell::Cell;
        struct Counted {
            input: VecIterator,
            reads: Rc<Cell<usize>>,
        }
        impl RowIterator for Counted {
            fn next_row(&mut self) -> Option<Result<Row>> {
                let row = self.input.next_row();
                if row.is_some() {
                    self.reads.set(self.reads.get() + 1);
                }
                row
            }
            fn schema(&self) -> &[ColumnMetadata] {
                self.input.schema()
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let order = vec![SortExpr::asc(column(0, ResolvedType::Integer))];
        let fixtures = [
            (WindowFunction::Rank, None, 1),
            (
                WindowFunction::Aggregate(AggregateExpr::count_star()),
                Some(rows(
                    WindowFrameBound::Preceding(2),
                    WindowFrameBound::Following(3),
                )),
                4,
            ),
            (
                WindowFunction::Aggregate(AggregateExpr::count_star()),
                None,
                5,
            ),
            (WindowFunction::PercentRank, None, 600),
        ];
        for (function, frame, first_reads) in fixtures {
            for guaranteed in [true, false] {
                let reads = Rc::new(Cell::new(0));
                let input = Counted {
                    reads: reads.clone(),
                    input: VecIterator::new(
                        (0..600)
                            .map(|i| Row::new(i, vec![SqlValue::Integer((i / 4) as i32)]))
                            .collect(),
                        vec![],
                    ),
                };
                let window = WindowExpr {
                    function: function.clone(),
                    partition_by: vec![],
                    order_by: order.clone(),
                    frame: frame.clone(),
                    result_type: if matches!(function, WindowFunction::PercentRank) {
                        ResolvedType::Double
                    } else {
                        ResolvedType::BigInt
                    },
                };
                let policy = MemoryPolicy::new(
                    Some(4096),
                    SpillPolicy::SpillToDisk {
                        directory: dir.path().into(),
                    },
                );
                let ordering = if guaranteed {
                    WindowInputOrdering::ByExprs(order.clone())
                } else {
                    WindowInputOrdering::None
                };
                let mut iter =
                    WindowIterator::new_with_ordering(input, vec![window], ordering, Some(&policy))
                        .unwrap();
                assert!(iter.next_row().unwrap().is_ok());
                assert_eq!(reads.get(), if guaranteed { first_reads } else { 600 });
                if !guaranteed && first_reads == 1 {
                    let names: Vec<_> = dir
                        .path()
                        .read_dir()
                        .unwrap()
                        .map(|e| e.unwrap().file_name())
                        .collect();
                    assert!(!names.is_empty());
                    assert!(
                        names
                            .iter()
                            .all(|n| !n.to_string_lossy().starts_with("win_"))
                    );
                }
                drop(iter);
                assert_eq!(dir.path().read_dir().unwrap().count(), 0);
            }
        }
    }

    #[test]
    fn ordered_window_minimum_and_upstream_sort_denials() {
        let dir = tempfile::tempdir().unwrap();
        let order = vec![SortExpr::asc(column(0, ResolvedType::Integer))];
        let fixture = || {
            VecIterator::new(
                (1..=5)
                    .map(|n| Row::new(n, vec![SqlValue::Integer(n as i32)]))
                    .collect(),
                vec![],
            )
        };
        let mut window = row_number_window();
        window.order_by = order.clone();
        window.function = WindowFunction::Ntile(TypedExpr {
            kind: TypedExprKind::Literal(Literal::Number("2".into())),
            resolved_type: ResolvedType::Integer,
            span: Span::default(),
        });
        for limit in [0, 35, 36] {
            let trace = Arc::new(WindowTrace::default());
            let policy = MemoryPolicy::new(
                Some(limit),
                SpillPolicy::SpillToDisk {
                    directory: dir.path().into(),
                },
            )
            .with_metrics(trace.clone());
            let result = WindowIterator::new_with_ordering(
                fixture(),
                vec![window.clone()],
                WindowInputOrdering::ByExprs(order.clone()),
                Some(&policy),
            )
            .and_then(drain_window);
            if limit < 36 {
                assert!(
                    matches!(result,Err(ExecutorError::ResourceExhausted{message}) if message == format!("query memory limit exceeded: 36 bytes (limit {limit})"))
                );
                assert!(trace.spool.lock().unwrap().is_empty());
            } else {
                assert_eq!(result.unwrap().len(), 5);
                let (owner, peak) = trace.peak.lock().unwrap().unwrap();
                assert_eq!(peak, 36);
                assert_eq!(*trace.spool.lock().unwrap(), [(owner, 120, 1)]);
            }
            assert_eq!(dir.path().read_dir().unwrap().count(), 0);
        }
        window.function = WindowFunction::Rank;
        for (guarantee, requested) in [
            (WindowInputOrdering::ByExprs(order.clone()), 56),
            (WindowInputOrdering::None, 64),
        ] {
            let policy = MemoryPolicy::new(Some(55), SpillPolicy::FailFast);
            let result = WindowIterator::new_with_ordering(
                fixture(),
                vec![window.clone()],
                guarantee,
                Some(&policy),
            )
            .and_then(drain_window);
            assert!(
                matches!(result,Err(ExecutorError::ResourceExhausted{message}) if message==format!("query memory limit exceeded: {requested} bytes (limit 55)"))
            );
        }
    }

    fn text_rows() -> Vec<Row> {
        vec![
            Row::new(0, vec![SqlValue::Text("a".repeat(100))]),
            Row::new(1, vec![SqlValue::Text("b".repeat(100))]),
        ]
    }

    fn rows(start_bound: WindowFrameBound, end_bound: WindowFrameBound) -> WindowFrame {
        WindowFrame {
            units: WindowFrameUnits::Rows,
            start_bound,
            end_bound,
        }
    }

    fn column(index: usize, resolved_type: ResolvedType) -> TypedExpr {
        TypedExpr {
            kind: TypedExprKind::ColumnRef {
                table: "test".into(),
                column: format!("column_{index}"),
                column_index: index,
            },
            resolved_type,
            span: Span::default(),
        }
    }

    #[test]
    fn rows_boundaries_clamp_and_empty_without_crossing_a_partition() {
        let frame = rows(
            WindowFrameBound::Preceding(2),
            WindowFrameBound::Following(1),
        );
        assert_eq!(rows_frame_range(0, 3, &frame).unwrap(), Some(0..=1));
        assert_eq!(rows_frame_range(2, 3, &frame).unwrap(), Some(0..=2));

        let empty = rows(
            WindowFrameBound::Following(2),
            WindowFrameBound::Following(1),
        );
        assert_eq!(rows_frame_range(0, 3, &empty).unwrap(), None);
        assert_eq!(rows_frame_range(2, 3, &empty).unwrap(), None);
    }

    #[test]
    fn following_offset_arithmetic_overflow_is_a_controlled_error() {
        let error = rows_frame_range(
            1,
            3,
            &rows(
                WindowFrameBound::Following(u64::MAX),
                WindowFrameBound::UnboundedFollowing,
            ),
        )
        .expect_err("position + offset must not wrap");
        assert!(error.to_string().contains("overflow"));
    }

    #[test]
    fn range_boundary_work_is_rejected_before_quadratic_scanning() {
        let mut budget = ExplicitFrameBudget::default();
        ensure_range_boundary_budget(577, &mut budget)
            .expect("577 rows stay within one million worst-case probes");
        let mut budget = ExplicitFrameBudget::default();
        let error = ensure_range_boundary_budget(578, &mut budget)
            .expect_err("578 rows exceed three times n squared probe budget");
        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn overlapping_window_materializations_are_fail_closed_by_byte_limit() {
        let rows = text_rows();
        let min_row_bytes = row_accounted_bytes(&rows[0]).unwrap();

        // S0 streaming (`ROW_NUMBER() OVER ()`) succeeds even with a tight budget
        // smaller than buffering all partition rows together.
        let s0_policy = MemoryPolicy::new(Some(min_row_bytes + 64), SpillPolicy::FailFast);
        let s0_input = VecIterator::new(
            rows.clone(),
            vec![ColumnMetadata::new(
                "payload",
                crate::planner::types::ResolvedType::Text,
            )],
        );
        let mut s0 =
            WindowIterator::new(s0_input, vec![row_number_window()], Some(&s0_policy)).unwrap();
        let mut s0_out = Vec::new();
        while let Some(r) = s0.next_row() {
            s0_out.push(r.unwrap());
        }
        assert_eq!(s0_out.len(), 2);
        assert_eq!(s0.accounted_memory_bytes(), 0);

        // Partition-buffering window (`PERCENT_RANK() OVER ()`) with FailFast
        // below two-row partition bytes fails closed cleanly.
        let percent_rank = WindowExpr {
            function: WindowFunction::PercentRank,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            result_type: crate::planner::types::ResolvedType::Double,
        };
        let fail_policy = MemoryPolicy::new(Some(min_row_bytes * 2 - 1), SpillPolicy::FailFast);
        let fail_input = VecIterator::new(
            rows.clone(),
            vec![ColumnMetadata::new(
                "payload",
                crate::planner::types::ResolvedType::Text,
            )],
        );
        let mut fail_iter =
            WindowIterator::new(fail_input, vec![percent_rank.clone()], Some(&fail_policy))
                .unwrap();
        let error = loop {
            match fail_iter.next_row() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("partition materialization must fail closed under FailFast"),
            }
        };
        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));

        // Under SpillToDisk with >= single-row limit, the same partition spills
        // cleanly and leaves zero temp files.
        let spill_dir = tempfile::tempdir().unwrap();
        let spill_policy = MemoryPolicy::new(
            Some(min_row_bytes + 64),
            SpillPolicy::SpillToDisk {
                directory: spill_dir.path().to_path_buf(),
            },
        );
        let spill_input = VecIterator::new(
            rows,
            vec![ColumnMetadata::new(
                "payload",
                crate::planner::types::ResolvedType::Text,
            )],
        );
        let mut spill_iter =
            WindowIterator::new(spill_input, vec![percent_rank], Some(&spill_policy)).unwrap();
        let mut spilled_vals = Vec::new();
        while let Some(r) = spill_iter.next_row() {
            spilled_vals.push(r.unwrap().values[1].clone());
        }
        assert_eq!(
            spilled_vals,
            vec![SqlValue::Double(0.0), SqlValue::Double(0.0)]
        );
        assert_eq!(spill_iter.accounted_memory_bytes(), 0);
        assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn window_memory_accounting_is_released_as_output_is_drained() {
        let input = VecIterator::new(
            text_rows(),
            vec![ColumnMetadata::new(
                "payload",
                crate::planner::types::ResolvedType::Text,
            )],
        );
        let percent_rank = WindowExpr {
            function: WindowFunction::PercentRank,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            result_type: crate::planner::types::ResolvedType::Double,
        };
        let policy = MemoryPolicy::new(Some(10_000), SpillPolicy::FailFast);
        let mut window = WindowIterator::new(input, vec![percent_rank], Some(&policy)).unwrap();
        assert_eq!(window.accounted_memory_bytes(), 0);

        window.next_row().unwrap().unwrap();
        let one_row_remaining_bytes = window.accounted_memory_bytes();
        window.next_row().unwrap().unwrap();

        assert!(one_row_remaining_bytes > 0);
        assert_eq!(window.accounted_memory_bytes(), 0);
        assert!(window.next_row().is_none());
    }

    #[test]
    fn explicit_frame_visit_budget_is_shared_across_partitions() {
        let input_rows = (0_u64..2_000)
            .map(|row_id| {
                Row::new(
                    row_id,
                    vec![
                        SqlValue::Integer((row_id / 1_000) as i32),
                        SqlValue::Integer(row_id as i32),
                    ],
                )
            })
            .collect::<Vec<_>>();

        // Running ROWS UNBOUNDED PRECEDING..CURRENT ROW now streams in O(1)
        // without quadratic visits and completes cleanly on 2,000 rows.
        let running_window = WindowExpr {
            function: WindowFunction::Aggregate(AggregateExpr::count_star()),
            partition_by: vec![column(0, ResolvedType::Integer)],
            order_by: Vec::new(),
            frame: Some(rows(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::CurrentRow,
            )),
            result_type: ResolvedType::BigInt,
        };
        let mut running = WindowIterator::new(
            VecIterator::new(
                input_rows.clone(),
                vec![
                    ColumnMetadata::new("partition", ResolvedType::Integer),
                    ColumnMetadata::new("value", ResolvedType::Integer),
                ],
            ),
            vec![running_window],
            None,
        )
        .unwrap();
        let mut running_count = 0usize;
        while let Some(r) = running.next_row() {
            r.unwrap();
            running_count += 1;
        }
        assert_eq!(running_count, 2_000);

        // An explicit sliding multi-row frame still shares ExplicitFrameBudget
        // across partitions and rejects > MAX_EXPLICIT_FRAME_VISITS.
        let sliding_window = WindowExpr {
            function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                1,
                ResolvedType::Integer,
            ))),
            partition_by: vec![column(0, ResolvedType::Integer)],
            order_by: Vec::new(),
            frame: Some(rows(
                WindowFrameBound::Preceding(300),
                WindowFrameBound::Following(300),
            )),
            result_type: ResolvedType::BigInt,
        };
        let mut iter = WindowIterator::new(
            VecIterator::new(
                input_rows,
                vec![
                    ColumnMetadata::new("partition", ResolvedType::Integer),
                    ColumnMetadata::new("value", ResolvedType::Integer),
                ],
            ),
            vec![sliding_window],
            None,
        )
        .unwrap();
        let error = loop {
            match iter.next_row() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("all partitions of one window expression must share the visit cap"),
            }
        };
        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn distinct_frame_retention_shares_the_window_memory_budget() {
        let input_rows = (0_u64..3)
            .map(|row_id| {
                Row::new(
                    row_id,
                    vec![SqlValue::Text(format!("{row_id}-{}", "x".repeat(600)))],
                )
            })
            .collect::<Vec<_>>();
        let single_row = row_accounted_bytes(&input_rows[0]).unwrap();
        let input = VecIterator::new(
            input_rows,
            vec![ColumnMetadata::new("payload", ResolvedType::Text)],
        );
        let window = WindowExpr {
            function: WindowFunction::Aggregate(AggregateExpr::count(
                column(0, ResolvedType::Text),
                true,
            )),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: Some(rows(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::CurrentRow,
            )),
            result_type: ResolvedType::BigInt,
        };
        let policy = MemoryPolicy::new(Some(single_row * 2 + 128), SpillPolicy::FailFast);

        let mut iter = WindowIterator::new(input, vec![window], Some(&policy)).unwrap();
        let error = loop {
            match iter.next_row() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("DISTINCT dedup keys must share the window memory budget"),
            }
        };

        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn min_text_frame_retention_shares_the_window_memory_budget() {
        let input_rows = (0_u64..3)
            .map(|row_id| {
                Row::new(
                    row_id,
                    vec![SqlValue::Text(format!("{row_id}-{}", "x".repeat(600)))],
                )
            })
            .collect::<Vec<_>>();
        let single_row = row_accounted_bytes(&input_rows[0]).unwrap();
        let input = VecIterator::new(
            input_rows,
            vec![ColumnMetadata::new("payload", ResolvedType::Text)],
        );
        let aggregate = AggregateExpr::min(column(0, ResolvedType::Text));
        let window = WindowExpr {
            function: WindowFunction::Aggregate(aggregate),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: Some(rows(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::CurrentRow,
            )),
            result_type: ResolvedType::Text,
        };
        let policy = MemoryPolicy::new(Some(single_row * 2 + 64), SpillPolicy::FailFast);

        let mut iter = WindowIterator::new(input, vec![window], Some(&policy)).unwrap();
        let error = loop {
            match iter.next_row() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("MIN text state must overlap current row and arg temporaries"),
            }
        };

        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn implicit_min_text_temporaries_share_the_window_memory_budget() {
        let input_rows = (0_u64..3)
            .map(|row_id| {
                Row::new(
                    row_id,
                    vec![SqlValue::Text(format!("{row_id}-{}", "x".repeat(600)))],
                )
            })
            .collect::<Vec<_>>();
        let three_rows = input_rows
            .iter()
            .map(|r| row_accounted_bytes(r).unwrap())
            .sum::<u64>();
        let input = VecIterator::new(
            input_rows,
            vec![ColumnMetadata::new("payload", ResolvedType::Text)],
        );
        let aggregate = AggregateExpr::min(column(0, ResolvedType::Text));
        let window = WindowExpr {
            function: WindowFunction::Aggregate(aggregate),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            result_type: ResolvedType::Text,
        };
        // Enough for the 3 partition rows in PartitionBuffered, not enough for
        // retained MIN text + evaluate arg/output temporaries on top.
        let policy = MemoryPolicy::new(Some(three_rows + 256), SpillPolicy::FailFast);

        let mut iter = WindowIterator::new(input, vec![window], Some(&policy)).unwrap();
        let error = loop {
            match iter.next_row() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => break err,
                None => panic!("MIN input and finalize templates must overlap retained state"),
            }
        };

        assert!(matches!(error, ExecutorError::ResourceExhausted { .. }));
    }

    #[test]
    fn signed_zero_partition_values_have_sql_sort_equality() {
        let exprs = vec![column(0, ResolvedType::Double)];
        let negative = Row::new(0, vec![SqlValue::Double(-0.0)]);
        let positive = Row::new(1, vec![SqlValue::Double(0.0)]);

        let negative = evaluate_exprs(&negative, &exprs).unwrap();
        let positive = evaluate_exprs(&positive, &exprs).unwrap();
        assert!(partition_values_equal(&negative, &positive));
    }

    #[test]
    fn signed_zero_range_current_row_values_share_one_peer_group() {
        let partition = vec![
            Row::new(0, vec![SqlValue::Double(-0.0)]),
            Row::new(1, vec![SqlValue::Double(0.0)]),
        ];
        let order_by = vec![SortExpr::asc(column(0, ResolvedType::Double))];

        assert_eq!(peer_range(0, &partition, &order_by).unwrap(), 0..=1);
        assert_eq!(peer_range(1, &partition, &order_by).unwrap(), 0..=1);
    }

    #[test]
    fn signed_zero_partition_wiring_keeps_one_partition() {
        let input = VecIterator::new(
            vec![
                Row::new(0, vec![SqlValue::Double(-0.0)]),
                Row::new(1, vec![SqlValue::Double(0.0)]),
            ],
            vec![ColumnMetadata::new("value", ResolvedType::Double)],
        );
        let window = WindowExpr {
            function: WindowFunction::Aggregate(AggregateExpr::count_star()),
            partition_by: vec![column(0, ResolvedType::Double)],
            order_by: Vec::new(),
            frame: None,
            result_type: ResolvedType::BigInt,
        };
        let mut iterator = WindowIterator::new(input, vec![window], None).unwrap();
        let mut counts = Vec::new();
        while let Some(row) = iterator.next_row() {
            counts.push(row.unwrap().values[1].clone());
        }

        assert_eq!(counts, vec![SqlValue::BigInt(2), SqlValue::BigInt(2)]);
    }

    #[test]
    fn incomparable_values_are_not_arbitrary_peers_or_partitions() {
        let scalar_exprs = [column(0, ResolvedType::Double)];
        assert!(!partition_values_equal(
            &[SqlValue::Double(1.0)],
            &[SqlValue::Double(f64::NAN)]
        ));
        assert!(partition_values_equal(
            &[SqlValue::Double(f64::NAN)],
            &[SqlValue::Double(f64::NAN)]
        ));
        assert!(!partition_values_equal(
            &[SqlValue::Vector(vec![0.0])],
            &[SqlValue::Vector(vec![1.0])]
        ));

        let partition = vec![
            Row::new(0, vec![SqlValue::Double(1.0)]),
            Row::new(1, vec![SqlValue::Double(f64::NAN)]),
            Row::new(2, vec![SqlValue::Double(f64::NAN)]),
        ];
        let order_by = vec![SortExpr::asc(scalar_exprs[0].clone())];
        assert_eq!(peer_range(0, &partition, &order_by).unwrap(), 0..=0);
        assert_eq!(peer_range(1, &partition, &order_by).unwrap(), 1..=2);

        let rank_window = WindowExpr {
            function: WindowFunction::Rank,
            partition_by: Vec::new(),
            order_by,
            frame: None,
            result_type: ResolvedType::BigInt,
        };
        let mut output = vec![SqlValue::Null; partition.len()];
        evaluate_partition(
            &rank_window,
            &partition,
            &mut output,
            &mut ExplicitFrameBudget::default(),
            &mut WindowMemory::new(None),
        )
        .unwrap();
        assert_eq!(
            output,
            vec![
                SqlValue::BigInt(1),
                SqlValue::BigInt(2),
                SqlValue::BigInt(2)
            ]
        );
    }

    fn drain_window(mut iter: WindowIterator<'_>) -> Result<Vec<Row>> {
        let mut out = Vec::new();
        while let Some(row) = iter.next_row() {
            out.push(row?);
        }
        Ok(out)
    }

    #[test]
    fn spill_to_disk_matches_in_memory_and_cleans_all_temp_files() {
        let schema = vec![
            ColumnMetadata::new("k", ResolvedType::Integer),
            ColumnMetadata::new("v", ResolvedType::Integer),
            ColumnMetadata::new("seq", ResolvedType::Integer),
            ColumnMetadata::new("tag", ResolvedType::Text),
        ];
        // Build 10 rows across two partitions with ties on `v` so CumeDist, PercentRank,
        // Ntile, PeerGroup SUM, whole-partition SUM, LAG/LEAD, sliding ROWS, and explicit RANGE
        // all exercise non-trivial boundaries.
        let fixture_rows: Vec<Row> = (0..10u64)
            .map(|i| {
                let p = if i < 6 { 1 } else { 2 };
                let ord = match i {
                    0 | 1 => 10,
                    2 => 20,
                    3..=5 => 30,
                    6 | 7 => 5,
                    _ => 15,
                };
                Row::new(
                    100 + i,
                    vec![
                        SqlValue::Integer(p),
                        SqlValue::Integer(ord),
                        SqlValue::Integer(i as i32),
                        SqlValue::Text(format!("row-{i:02}-{}", "t".repeat(120))),
                    ],
                )
            })
            .collect();
        let single_row_bytes = row_accounted_bytes(&fixture_rows[0]).unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let spill_policy = MemoryPolicy::new(
            Some(single_row_bytes * 3),
            SpillPolicy::SpillToDisk {
                directory: spill_dir.path().to_path_buf(),
            },
        );

        let windows = vec![
            (
                "percent_rank",
                WindowExpr {
                    function: WindowFunction::PercentRank,
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![SortExpr::asc(column(1, ResolvedType::Integer))],
                    frame: None,
                    result_type: ResolvedType::Double,
                },
            ),
            (
                "cume_dist",
                WindowExpr {
                    function: WindowFunction::CumeDist,
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![SortExpr::asc(column(1, ResolvedType::Integer))],
                    frame: None,
                    result_type: ResolvedType::Double,
                },
            ),
            (
                "ntile",
                WindowExpr {
                    function: WindowFunction::Ntile(TypedExpr {
                        kind: TypedExprKind::Literal(Literal::Number("4".into())),
                        resolved_type: ResolvedType::Integer,
                        span: Span::default(),
                    }),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![
                        SortExpr::asc(column(1, ResolvedType::Integer)),
                        SortExpr::asc(column(2, ResolvedType::Integer)),
                    ],
                    frame: None,
                    result_type: ResolvedType::BigInt,
                },
            ),
            (
                "whole_sum",
                WindowExpr {
                    function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                        1,
                        ResolvedType::Integer,
                    ))),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: Vec::new(),
                    frame: None,
                    result_type: ResolvedType::BigInt,
                },
            ),
            (
                "peer_sum",
                WindowExpr {
                    function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                        1,
                        ResolvedType::Integer,
                    ))),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![SortExpr::asc(column(1, ResolvedType::Integer))],
                    frame: None,
                    result_type: ResolvedType::BigInt,
                },
            ),
            (
                "lag",
                WindowExpr {
                    function: WindowFunction::Lag(OffsetWindowFunction {
                        value: column(1, ResolvedType::Integer),
                        offset: Some(TypedExpr {
                            kind: TypedExprKind::Literal(Literal::Number("2".into())),
                            resolved_type: ResolvedType::Integer,
                            span: Span::default(),
                        }),
                        default: Some(TypedExpr {
                            kind: TypedExprKind::Literal(Literal::Number("-1".into())),
                            resolved_type: ResolvedType::Integer,
                            span: Span::default(),
                        }),
                    }),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![
                        SortExpr::asc(column(1, ResolvedType::Integer)),
                        SortExpr::asc(column(2, ResolvedType::Integer)),
                    ],
                    frame: None,
                    result_type: ResolvedType::Integer,
                },
            ),
            (
                "lead",
                WindowExpr {
                    function: WindowFunction::Lead(OffsetWindowFunction {
                        value: column(1, ResolvedType::Integer),
                        offset: Some(TypedExpr {
                            kind: TypedExprKind::Literal(Literal::Number("3".into())),
                            resolved_type: ResolvedType::Integer,
                            span: Span::default(),
                        }),
                        default: None,
                    }),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![
                        SortExpr::asc(column(1, ResolvedType::Integer)),
                        SortExpr::asc(column(2, ResolvedType::Integer)),
                    ],
                    frame: None,
                    result_type: ResolvedType::Integer,
                },
            ),
            (
                "sliding_rows",
                WindowExpr {
                    function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                        1,
                        ResolvedType::Integer,
                    ))),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![
                        SortExpr::asc(column(1, ResolvedType::Integer)),
                        SortExpr::asc(column(2, ResolvedType::Integer)),
                    ],
                    frame: Some(rows(
                        WindowFrameBound::Preceding(1),
                        WindowFrameBound::Following(2),
                    )),
                    result_type: ResolvedType::BigInt,
                },
            ),
            (
                "explicit_range",
                WindowExpr {
                    function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                        1,
                        ResolvedType::Integer,
                    ))),
                    partition_by: vec![column(0, ResolvedType::Integer)],
                    order_by: vec![SortExpr::asc(column(1, ResolvedType::Integer))],
                    frame: Some(WindowFrame {
                        units: WindowFrameUnits::Range,
                        start_bound: WindowFrameBound::Preceding(10),
                        end_bound: WindowFrameBound::CurrentRow,
                    }),
                    result_type: ResolvedType::BigInt,
                },
            ),
        ];

        for (label, window) in windows {
            let mut expected = drain_window(
                WindowIterator::new(
                    VecIterator::new(fixture_rows.clone(), schema.clone()),
                    vec![window.clone()],
                    None,
                )
                .unwrap(),
            )
            .unwrap();
            let spilled_iter = WindowIterator::new(
                VecIterator::new(fixture_rows.clone(), schema.clone()),
                vec![window],
                Some(&spill_policy),
            )
            .unwrap();
            let mut actual = drain_window(spilled_iter).unwrap();
            assert_eq!(
                actual.len(),
                expected.len(),
                "row count mismatch for {label}"
            );
            expected.sort_by_key(|r| r.row_id);
            actual.sort_by_key(|r| r.row_id);
            for (a, e) in actual.iter().zip(expected.iter()) {
                assert_eq!(a.row_id, e.row_id, "row_id must be preserved for {label}");
                assert_eq!(a.values, e.values, "values mismatch for {label}");
            }
            assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);
        }
    }

    #[test]
    fn spill_io_error_returns_invalid_operation_without_leftover_files() {
        let dir = tempfile::tempdir().unwrap();
        let blocking_file = dir.path().join("not-a-directory");
        std::fs::write(&blocking_file, b"occupy path").unwrap();

        let fixture_rows = text_rows();
        let single_row_bytes = row_accounted_bytes(&fixture_rows[0]).unwrap();
        let policy = MemoryPolicy::new(
            Some(single_row_bytes),
            SpillPolicy::SpillToDisk {
                directory: blocking_file.clone(),
            },
        );
        let percent_rank = WindowExpr {
            function: WindowFunction::PercentRank,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
            result_type: ResolvedType::Double,
        };
        let iter = WindowIterator::new(
            VecIterator::new(
                fixture_rows,
                vec![ColumnMetadata::new("payload", ResolvedType::Text)],
            ),
            vec![percent_rank],
            Some(&policy),
        )
        .unwrap();
        let err = drain_window(iter).expect_err("file path spill directory must fail");
        assert!(
            matches!(err, ExecutorError::InvalidOperation { .. }),
            "expected InvalidOperation on spill I/O error, got {err:?}"
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn window_stages_preserve_row_id_and_propagate_ordering() {
        let schema = vec![ColumnMetadata::new("v", ResolvedType::Integer)];
        let fixture_rows = vec![
            Row::new(42, vec![SqlValue::Integer(10)]),
            Row::new(77, vec![SqlValue::Integer(20)]),
        ];
        let w1 = WindowExpr {
            function: WindowFunction::RowNumber,
            partition_by: Vec::new(),
            order_by: vec![SortExpr::asc(column(0, ResolvedType::Integer))],
            frame: None,
            result_type: ResolvedType::BigInt,
        };
        let w2 = WindowExpr {
            function: WindowFunction::Aggregate(AggregateExpr::sum(column(
                0,
                ResolvedType::Integer,
            ))),
            partition_by: Vec::new(),
            order_by: vec![SortExpr::asc(column(0, ResolvedType::Integer))],
            frame: Some(rows(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::CurrentRow,
            )),
            result_type: ResolvedType::BigInt,
        };
        let iter = WindowIterator::new_with_ordering(
            VecIterator::new(fixture_rows, schema),
            vec![w1, w2],
            WindowInputOrdering::None,
            None,
        )
        .unwrap();
        assert!(
            matches!(iter.output_ordering(), WindowInputOrdering::ByExprs(exprs) if exprs.len() == 1)
        );
        let out = drain_window(iter).unwrap();
        assert_eq!(out[0].row_id, 42);
        assert_eq!(out[1].row_id, 77);
        assert_eq!(
            out[1].values,
            vec![
                SqlValue::Integer(20),
                SqlValue::BigInt(2),
                SqlValue::BigInt(30)
            ]
        );
    }
}

#[cfg(test)]
mod spill_eof_regression {
    use super::*;
    #[test]
    fn interrupted_short_reads_and_normal_eof() {
        struct Reader {
            bytes: std::io::Cursor<Vec<u8>>,
            interrupt: bool,
        }
        impl Read for Reader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.interrupt {
                    self.interrupt = false;
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let n = buf.len().min(1);
                self.bytes.read(&mut buf[..n])
            }
        }
        let payload = RowCodec::encode(&[SqlValue::Integer(42)]);
        let mut bytes = 7u64.to_le_bytes().to_vec();
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&payload);
        for interrupt in [false, true] {
            let mut reader = Reader {
                bytes: std::io::Cursor::new(bytes.clone()),
                interrupt,
            };
            let row = read_spill_record(&mut reader).unwrap().unwrap();
            assert_eq!(row.row_id, 7);
            assert_eq!(row.values, vec![SqlValue::Integer(42)]);
            assert!(read_spill_record(&mut reader).unwrap().is_none());
        }
    }
    #[test]
    fn rejects_every_truncated_record_prefix() {
        assert!(read_spill_record(&mut &[][..]).unwrap().is_none());
        for n in 1..16 {
            let bytes = vec![0u8; n];
            assert!(
                read_spill_record(&mut bytes.as_slice()).is_err(),
                "prefix {n}"
            );
        }
        let mut bytes = vec![0u8; 8];
        bytes.extend_from_slice(&4u64.to_le_bytes());
        for n in 0..4 {
            let mut truncated = bytes.clone();
            truncated.extend(vec![0u8; n]);
            assert!(read_spill_record(&mut truncated.as_slice()).is_err());
        }
    }
}
