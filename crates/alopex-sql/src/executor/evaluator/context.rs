use std::cell::{Cell, RefCell};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::executor::{EvaluationError, ExecutorError};
use crate::storage::SqlValue;

thread_local! {
    static STATEMENT_TIMESTAMPS: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
}

/// Scope guard for the timestamp fixed at the start of a SQL statement.
pub(crate) struct StatementTimestampGuard {
    active: bool,
}

/// Fix the current UTC timestamp for the duration of the outermost statement.
///
/// Nested execution shares the existing timestamp, which keeps subexpressions
/// and subqueries within one statement consistent.
pub(crate) fn begin_statement() -> StatementTimestampGuard {
    let active = STATEMENT_TIMESTAMPS.with(|timestamps| {
        let mut timestamps = timestamps.borrow_mut();
        if timestamps.is_empty() {
            timestamps.push(utc_now_micros());
            true
        } else {
            false
        }
    });
    StatementTimestampGuard { active }
}

impl Drop for StatementTimestampGuard {
    fn drop(&mut self) {
        if self.active {
            STATEMENT_TIMESTAMPS.with(|timestamps| {
                timestamps.borrow_mut().pop();
            });
        }
    }
}

pub(crate) fn current_statement_timestamp() -> i64 {
    STATEMENT_TIMESTAMPS.with(|timestamps| {
        timestamps
            .borrow()
            .last()
            .copied()
            .unwrap_or_else(utc_now_micros)
    })
}

fn utc_now_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_micros()).unwrap_or(i64::MAX),
        Err(error) => -i64::try_from(error.duration().as_micros()).unwrap_or(i64::MAX),
    }
}

/// Evaluation context holds a borrowed row for zero-copy access.
pub struct EvalContext<'a> {
    row: &'a [SqlValue],
    pub(crate) source: Option<RefCell<&'a mut crate::executor::memory::CheckedMemoryBudget>>,
    /// Resolved on first use: most rows never evaluate a time function, and reading the
    /// clock for every row context dominated simple scans on threads without a statement guard.
    statement_timestamp: Cell<Option<i64>>,
}

impl<'a> EvalContext<'a> {
    /// Create a new evaluation context for the given row slice.
    pub fn new(row: &'a [SqlValue]) -> Self {
        Self {
            row,
            source: None,
            statement_timestamp: Cell::new(None),
        }
    }

    /// Get a column value by index.
    pub fn get(&self, index: usize) -> Result<&'a SqlValue, ExecutorError> {
        self.row.get(index).ok_or(ExecutorError::Evaluation(
            EvaluationError::InvalidColumnRef { index },
        ))
    }

    /// Return the UTC timestamp fixed at the start of this statement.
    pub(crate) fn statement_timestamp(&self) -> i64 {
        match self.statement_timestamp.get() {
            Some(timestamp) => timestamp,
            None => {
                let timestamp = current_statement_timestamp();
                self.statement_timestamp.set(Some(timestamp));
                timestamp
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_existing_column_returns_value() {
        let row = vec![SqlValue::Integer(1), SqlValue::Text("a".into())];
        let ctx = EvalContext::new(&row);
        assert!(matches!(ctx.get(0), Ok(SqlValue::Integer(1))));
    }

    #[test]
    fn statement_timestamp_is_resolved_once_and_only_on_use() {
        let row = vec![SqlValue::Integer(1)];
        let ctx = EvalContext::new(&row);
        assert!(ctx.statement_timestamp.get().is_none());
        let first = ctx.statement_timestamp();
        assert_eq!(ctx.statement_timestamp.get(), Some(first));
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(ctx.statement_timestamp(), first);
    }

    #[test]
    fn statement_guard_timestamp_is_shared_by_contexts() {
        let row = vec![SqlValue::Integer(1)];
        let _guard = begin_statement();
        let first = EvalContext::new(&row).statement_timestamp();
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(EvalContext::new(&row).statement_timestamp(), first);
    }

    #[test]
    fn get_out_of_range_errors() {
        let row = vec![SqlValue::Integer(1)];
        let ctx = EvalContext::new(&row);
        let err = ctx.get(2).unwrap_err();
        match err {
            ExecutorError::Evaluation(EvaluationError::InvalidColumnRef { index }) => {
                assert_eq!(index, 2)
            }
            other => panic!("unexpected error {other:?}"),
        }
    }
}
