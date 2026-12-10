use crate::executor::evaluator::EvalContext;
use crate::executor::{ExecutorError, Result, Row};
use crate::planner::logical_plan::JoinType;
use crate::planner::typed_expr::{TypedExpr, TypedExprKind};
use crate::storage::SqlValue;
use alopex_core::sql::join::{
    RowLike, combine_rows as core_combine_rows, hash_join as core_hash_join,
    nested_loop_join as core_nested_loop_join, pad_left as core_pad_left,
    pad_right as core_pad_right,
};

impl RowLike for Row {
    type Value = SqlValue;

    fn values(&self) -> &[Self::Value] {
        &self.values
    }
}

/// Execute JOIN operation.
pub fn execute_join(
    left_rows: Vec<Row>,
    right_rows: Vec<Row>,
    join_type: JoinType,
    condition: Option<&TypedExpr>,
) -> Result<Vec<Row>> {
    let left_width = left_rows.first().map_or(0, Row::len);
    let right_width = right_rows.first().map_or(0, Row::len);
    execute_join_with_widths(
        left_rows,
        right_rows,
        join_type,
        condition,
        left_width,
        right_width,
    )
}

pub(crate) fn execute_join_with_widths(
    left_rows: Vec<Row>,
    right_rows: Vec<Row>,
    join_type: JoinType,
    condition: Option<&TypedExpr>,
    left_width: usize,
    right_width: usize,
) -> Result<Vec<Row>> {
    if matches!(join_type, JoinType::Cross) || condition.is_none() {
        return nested_loop_join_with_widths(
            &left_rows,
            &right_rows,
            condition,
            join_type,
            left_width,
            right_width,
        );
    }

    if let Some((left_key, right_key)) = condition.and_then(|expr| equi_join_keys(expr, left_width))
    {
        return hash_join_with_widths(
            &left_rows,
            &right_rows,
            left_key,
            right_key,
            join_type,
            left_width,
            right_width,
        );
    }

    nested_loop_join_with_widths(
        &left_rows,
        &right_rows,
        condition,
        join_type,
        left_width,
        right_width,
    )
}

/// Nested loop join implementation.
pub fn nested_loop_join(
    left: &[Row],
    right: &[Row],
    condition: &TypedExpr,
    join_type: JoinType,
) -> Result<Vec<Row>> {
    let left_width = left.first().map_or(0, Row::len);
    let right_width = right.first().map_or(0, Row::len);
    nested_loop_join_with_widths(
        left,
        right,
        Some(condition),
        join_type,
        left_width,
        right_width,
    )
}

fn nested_loop_join_with_widths(
    left: &[Row],
    right: &[Row],
    condition: Option<&TypedExpr>,
    join_type: JoinType,
    left_width: usize,
    right_width: usize,
) -> Result<Vec<Row>> {
    let pairs = core_nested_loop_join(
        left,
        right,
        matches!(join_type, JoinType::Left | JoinType::Full),
        matches!(join_type, JoinType::Right | JoinType::Full),
        |left_row, right_row| {
            let joined = core_combine_rows(left_row, right_row, 0, Row::new);
            condition_matches(condition, &joined)
        },
    )?;
    Ok(materialize_join_pairs(pairs, left_width, right_width))
}

/// Hash join implementation for equi-joins.
pub fn hash_join(
    left: &[Row],
    right: &[Row],
    left_key: usize,
    right_key: usize,
    join_type: JoinType,
) -> Result<Vec<Row>> {
    let left_width = left.first().map_or(0, Row::len);
    let right_width = right.first().map_or(0, Row::len);
    hash_join_with_widths(
        left,
        right,
        left_key,
        right_key,
        join_type,
        left_width,
        right_width,
    )
}

fn hash_join_with_widths(
    left: &[Row],
    right: &[Row],
    left_key: usize,
    right_key: usize,
    join_type: JoinType,
    left_width: usize,
    right_width: usize,
) -> Result<Vec<Row>> {
    let pairs = core_hash_join(
        left,
        right,
        matches!(join_type, JoinType::Left | JoinType::Full),
        matches!(join_type, JoinType::Right | JoinType::Full),
        |row| {
            row.get(left_key).map(hash_key).ok_or({
                ExecutorError::Evaluation(crate::executor::EvaluationError::InvalidColumnRef {
                    index: left_key,
                })
            })
        },
        |row| {
            row.get(right_key).map(hash_key).ok_or({
                ExecutorError::Evaluation(crate::executor::EvaluationError::InvalidColumnRef {
                    index: right_key,
                })
            })
        },
    )?;
    Ok(materialize_join_pairs(pairs, left_width, right_width))
}

fn materialize_join_pairs(
    pairs: Vec<(Option<Row>, Option<Row>)>,
    left_width: usize,
    right_width: usize,
) -> Vec<Row> {
    pairs
        .into_iter()
        .enumerate()
        .map(|(row_id, (left, right))| match (left, right) {
            (Some(left), Some(right)) => core_combine_rows(&left, &right, row_id as u64, Row::new),
            (Some(left), None) => core_pad_right(
                &left,
                right_width,
                row_id as u64,
                || SqlValue::Null,
                Row::new,
            ),
            (None, Some(right)) => core_pad_left(
                &right,
                left_width,
                row_id as u64,
                || SqlValue::Null,
                Row::new,
            ),
            (None, None) => unreachable!("core join never emits an empty join pair"),
        })
        .collect()
}

/// Index one integer equality conjunct; the complete predicate still checks every candidate.
pub(super) fn integer_join_keys(expr: &TypedExpr, width: usize) -> Option<(usize, usize)> {
    use crate::{ast::expr::BinaryOp, planner::ResolvedType};
    let TypedExprKind::BinaryOp { op, left, right } = &expr.kind else {
        return None;
    };
    if matches!(op, BinaryOp::And) {
        integer_join_keys(right, width)?;
        return integer_join_keys(left, width);
    }
    if [left, right].iter().all(|e| {
        matches!(
            e.resolved_type,
            ResolvedType::Integer | ResolvedType::BigInt
        )
    }) {
        return equi_join_keys(expr, width);
    }
    None
}

fn integer_key(value: &SqlValue) -> Option<i64> {
    match value {
        SqlValue::Integer(i) => Some(i64::from(*i)),
        SqlValue::BigInt(i) => Some(*i),
        _ => None,
    }
}

pub(super) struct AdmittedJoinRows {
    pub input: super::iterator::VecIterator,
    pub budget: crate::executor::memory::CheckedMemoryBudget,
}

impl super::iterator::RowIterator for AdmittedJoinRows {
    fn next_row(&mut self) -> Option<Result<Row>> {
        self.input.next_row().map(|row| {
            let row = row?;
            self.budget.release(owned_values_bytes(&row))?;
            Ok(row)
        })
    }
    fn schema(&self) -> &[crate::catalog::ColumnMetadata] {
        self.input.schema()
    }
}
pub(super) fn owned_values_bytes(row: &Row) -> u64 {
    (row.values.capacity() * size_of::<SqlValue>()
        + row
            .values
            .iter()
            .map(SqlValue::owned_heap_bytes)
            .sum::<usize>()) as u64
}

fn condition_matches(condition: Option<&TypedExpr>, row: &Row) -> Result<bool> {
    let Some(condition) = condition else {
        return Ok(true);
    };
    let ctx = EvalContext::new(&row.values);
    match crate::executor::evaluator::evaluate(condition, &ctx)? {
        SqlValue::Boolean(true) => Ok(true),
        _ => Ok(false),
    }
}

fn equi_join_keys(condition: &TypedExpr, left_width: usize) -> Option<(usize, usize)> {
    let TypedExprKind::BinaryOp { left, op, right } = &condition.kind else {
        return None;
    };
    if !matches!(op, crate::ast::expr::BinaryOp::Eq) {
        return None;
    }
    let (
        TypedExprKind::ColumnRef {
            column_index: l, ..
        },
        TypedExprKind::ColumnRef {
            column_index: r, ..
        },
    ) = (&left.kind, &right.kind)
    else {
        return None;
    };
    match (*l < left_width, *r < left_width) {
        (true, false) => Some((*l, *r - left_width)),
        (false, true) => Some((*r, *l - left_width)),
        _ => None,
    }
}

/// Build the equality key for a hash join.
///
/// `=` promotes across the numeric types, so the key has to as well: keying on
/// the debug form put `Integer(1)` and `Double(1.0)` in different buckets and
/// the join silently dropped rows that the same predicate matches in a `WHERE`
/// clause. Numeric values therefore share one representation, and integral
/// floating point values render as integers so they land in the same bucket as
/// the equal integer.
fn hash_key(value: &SqlValue) -> String {
    match value {
        SqlValue::Integer(v) => format!("num:{v}"),
        SqlValue::BigInt(v) | SqlValue::Timestamp(v) => format!("num:{v}"),
        SqlValue::Float(v) => numeric_hash_key(f64::from(*v)),
        SqlValue::Double(v) => numeric_hash_key(*v),
        other => format!("{other:?}"),
    }
}

fn numeric_hash_key(value: f64) -> String {
    // An integral float must key as the integer it equals. Values outside the
    // i64 range, and non-integral ones, keep their own representation; no
    // integer compares equal to them.
    if value.is_finite() && value.fract() == 0.0 && value.abs() < 9.223_372_036_854_776e18 {
        format!("num:{}", value as i64)
    } else {
        format!("num:{value}")
    }
}

/// Admit the backing allocation before growing a retained vector. Slots remain
/// owned by the vector after their contents move to a downstream operator.
pub(super) fn reserve_slot<T>(
    rows: &mut Vec<T>,
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
) -> Result<()> {
    if rows.len() == rows.capacity() {
        let growth = rows.capacity().max(1);
        budget.try_reserve((growth * size_of::<T>()) as u64)?;
        rows.reserve_exact(growth);
    }
    Ok(())
}

pub(super) fn admitted_join(
    left_rows: &[Row],
    right_rows: &[Row],
    plan: AdmittedJoinPlan<'_>,
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
) -> Result<AdmittedJoinOutput> {
    let AdmittedJoinPlan {
        keys: (left_key, right_key),
        condition,
        join_type,
        left_width,
        right_width,
    } = plan;
    let index_bytes = std::mem::size_of::<(i64, usize)>() as u64 * right_rows.len() as u64;
    budget.try_reserve(index_bytes)?;
    let mut index = Vec::with_capacity(right_rows.len());
    for (position, row) in right_rows.iter().enumerate() {
        if let Some(key) = integer_key(&row.values[right_key]) {
            index.push((key, position));
        }
    }
    index.sort_unstable();
    let mut rows = Vec::new();
    let mut ids = Vec::new();
    for l in left_rows {
        let start = rows.len();
        let candidates = integer_key(&l.values[left_key]).map_or(&index[0..0], |key| {
            let start = index.partition_point(|(k, _)| *k < key);
            let end = index.partition_point(|(k, _)| *k <= key);
            &index[start..end]
        });
        for &(_, position) in candidates {
            let r = &right_rows[position];
            let bytes = owned_values_bytes(l) + owned_values_bytes(r);
            budget.try_reserve(bytes)?;
            let mut values = Vec::with_capacity(left_width + right_width);
            values.extend_from_slice(&l.values);
            values.extend_from_slice(&r.values);
            let row = Row::new(rows.len() as u64, values);
            if condition_matches(condition, &row)? {
                reserve_slot(&mut ids, budget)?;
                reserve_slot(&mut rows, budget)?;
                ids.push((l.row_id, Some(r.row_id)));
                rows.push(row);
            } else {
                budget.release(bytes)?;
            }
        }
        if start == rows.len() && matches!(join_type, crate::planner::JoinType::Left) {
            budget.try_reserve(
                owned_values_bytes(l) + (right_width * size_of::<SqlValue>()) as u64,
            )?;
            let mut values = Vec::with_capacity(left_width + right_width);
            values.extend_from_slice(&l.values);
            values.resize(left_width + right_width, SqlValue::Null);
            reserve_slot(&mut ids, budget)?;
            reserve_slot(&mut rows, budget)?;
            ids.push((l.row_id, None));
            rows.push(Row::new(rows.len() as u64, values));
        }
    }
    drop(index);
    budget.release(index_bytes)?;
    Ok((rows, ids))
}

pub(super) struct AdmittedJoinPlan<'a> {
    pub(super) keys: (usize, usize),
    pub(super) condition: Option<&'a TypedExpr>,
    pub(super) join_type: JoinType,
    pub(super) left_width: usize,
    pub(super) right_width: usize,
}

type AdmittedJoinOutput = (Vec<Row>, Vec<(u64, Option<u64>)>);
