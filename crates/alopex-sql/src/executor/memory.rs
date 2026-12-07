use std::mem::size_of;

use alopex_core::sql::stream::ByteSized;

use crate::executor::{ExecutorError, Result, Row};
use crate::storage::SqlValue;

pub use alopex_core::sql::stream::{
    DEFAULT_SPILL_THRESHOLD_BYTES, MemoryPolicy, MemoryTracker, SpillMetricsSink, SpillPolicy,
};

pub(crate) fn map_core_memory_error(err: alopex_core::Error) -> ExecutorError {
    match err {
        alopex_core::Error::MemoryLimitExceeded { limit, requested } => {
            memory_limit_exceeded(requested as u64, limit as u64)
        }
        other => ExecutorError::Core(other),
    }
}

pub(crate) fn memory_limit_exceeded(requested: u64, limit: u64) -> ExecutorError {
    ExecutorError::ResourceExhausted {
        message: format!("query memory limit exceeded: {requested} bytes (limit {limit})"),
    }
}

pub(crate) fn checked_add_bytes(lhs: u64, rhs: u64, limit: Option<u64>) -> Result<u64> {
    lhs.checked_add(rhs).ok_or_else(|| match limit {
        Some(limit) => memory_limit_exceeded(u64::MAX, limit),
        None => ExecutorError::ResourceExhausted {
            message: "query memory limit exceeded: byte size overflow".into(),
        },
    })
}

pub(crate) fn values_payload_bytes(values: &[SqlValue]) -> Result<u64> {
    let mut total = 0u64;
    for value in values {
        total = checked_add_bytes(total, value.estimated_bytes(), None)?;
    }
    Ok(total)
}

pub(crate) fn row_accounted_bytes(row: &Row) -> Result<u64> {
    let header = size_of::<Row>() as u64;
    let payload = values_payload_bytes(&row.values)?;
    checked_add_bytes(header, payload, None)
}

pub(crate) fn keys_accounted_bytes(keys: &[SqlValue]) -> Result<u64> {
    let header = size_of::<Vec<SqlValue>>() as u64;
    let payload = values_payload_bytes(keys)?;
    checked_add_bytes(header, payload, None)
}

pub(crate) fn sort_entry_bytes(row: &Row, keys: &[SqlValue]) -> Result<u64> {
    checked_add_bytes(row_accounted_bytes(row)?, keys_accounted_bytes(keys)?, None)
}

/// Checked memory budget tracker enforcing `None` (unlimited), `Some(0)` (zero-byte),
/// and exact `limit_bytes` boundaries with checked arithmetic.
#[derive(Clone, Debug)]
pub(crate) struct CheckedMemoryBudget {
    policy: Option<MemoryPolicy>,
    used_bytes: u64,
    observation: alopex_core::sql::stream::MemoryObservation,
}

impl CheckedMemoryBudget {
    pub(crate) fn new(policy: Option<MemoryPolicy>) -> Self {
        Self {
            policy,
            used_bytes: 0,
            observation: alopex_core::sql::stream::MemoryObservation::new("unspecified"),
        }
    }

    pub(crate) fn with_stage(mut self, stage: &'static str) -> Self {
        self.observation = alopex_core::sql::stream::MemoryObservation::new(stage);
        self
    }

    pub(crate) fn identity(&self) -> (&'static str, u64) {
        self.observation.identity()
    }

    fn observe(&mut self) {
        if let Some(policy) = &self.policy {
            self.observation.observe(policy, self.used_bytes);
        }
    }

    pub(crate) fn limit_bytes(&self) -> Option<u64> {
        self.policy.as_ref().and_then(MemoryPolicy::limit_bytes)
    }

    pub(crate) fn allow_spill(&self) -> bool {
        self.policy
            .as_ref()
            .and_then(MemoryPolicy::spill_directory)
            .is_some()
    }

    pub(crate) fn used_bytes(&self) -> u64 {
        self.used_bytes
    }

    pub(crate) fn check_single(&self, bytes: u64) -> Result<()> {
        if let Some(limit) = self.limit_bytes()
            && bytes > limit
        {
            return Err(memory_limit_exceeded(bytes, limit));
        }
        Ok(())
    }

    pub(crate) fn fits(&self, additional: u64) -> Result<bool> {
        let next = checked_add_bytes(self.used_bytes, additional, self.limit_bytes())?;
        Ok(match self.limit_bytes() {
            Some(limit) => next <= limit,
            None => true,
        })
    }

    pub(crate) fn try_reserve(&mut self, additional: u64) -> Result<()> {
        let next = checked_add_bytes(self.used_bytes, additional, self.limit_bytes())?;
        if let Some(limit) = self.limit_bytes()
            && next > limit
        {
            return Err(memory_limit_exceeded(next, limit));
        }
        self.used_bytes = next;
        self.observe();
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: u64) -> Result<()> {
        self.used_bytes =
            self.used_bytes
                .checked_sub(bytes)
                .ok_or_else(|| ExecutorError::InvalidOperation {
                    operation: "memory accounting".into(),
                    reason: format!(
                        "memory budget underflow releasing {bytes} bytes from {}",
                        self.used_bytes
                    ),
                })?;
        self.observe();
        Ok(())
    }

    pub(crate) fn reset(&mut self) {
        self.used_bytes = 0;
        self.observe();
    }
}

impl Drop for CheckedMemoryBudget {
    fn drop(&mut self) {
        if self.used_bytes != 0 && !std::thread::panicking() {
            self.reset();
        }
    }
}

/// Reserve at most `desired_count` fixed-size items, shrinking the count down to 1 before failing.
pub(crate) fn max_fitting_batch_len(
    budget: &CheckedMemoryBudget,
    item_bytes: u64,
    desired_count: usize,
) -> Result<usize> {
    if desired_count == 0 {
        return Ok(0);
    }
    let Some(limit) = budget.limit_bytes() else {
        return Ok(desired_count);
    };
    let remaining = limit
        .checked_sub(budget.used_bytes())
        .ok_or_else(|| memory_limit_exceeded(budget.used_bytes(), limit))?;
    if item_bytes == 0 {
        return Ok(desired_count);
    }
    let fitting = (remaining / item_bytes) as usize;
    if fitting == 0 {
        let requested = checked_add_bytes(budget.used_bytes(), item_bytes, Some(limit))?;
        return Err(memory_limit_exceeded(requested, limit));
    }
    Ok(desired_count.min(fitting))
}

impl ByteSized for SqlValue {
    fn estimated_bytes(&self) -> u64 {
        match self {
            SqlValue::Null => 0,
            SqlValue::Integer(_) => 4,
            SqlValue::BigInt(_) => 8,
            SqlValue::Float(_) => 4,
            SqlValue::Double(_) => 8,
            SqlValue::Text(text) => text.len() as u64,
            SqlValue::Blob(blob) => blob.len() as u64,
            SqlValue::Boolean(_) => 1,
            SqlValue::Timestamp(_) => 8,
            SqlValue::Date(_) => 4,
            SqlValue::Time(_) => 8,
            SqlValue::Interval { .. } => 16,
            SqlValue::Decimal(_) => 17,
            SqlValue::Json(value) => value.as_str().len() as u64,
            SqlValue::Vector(values) => values.len() as u64 * 4,
            SqlValue::Array(values) => values.iter().map(ByteSized::estimated_bytes).sum(),
            SqlValue::Map(values) => values
                .iter()
                .map(|(key, value)| key.estimated_bytes() + value.estimated_bytes())
                .sum(),
            SqlValue::Struct(values) => values
                .iter()
                .map(|(name, value)| name.len() as u64 + value.estimated_bytes())
                .sum(),
        }
    }
}

#[cfg(test)]
mod observation_regression {
    use super::*;
    use std::sync::{Arc, Mutex};
    #[derive(Default)]
    struct Sink(Mutex<Vec<(u64, u64)>>);
    impl SpillMetricsSink for Sink {
        fn record_spill(&self, _: u64, _: u64) {}
        fn record_memory(&self, _: &'static str, _: u64, used: u64, peak: u64) {
            self.0.lock().unwrap().push((used, peak));
        }
    }
    #[test]
    fn cloned_owner_release_and_reset_keep_independent_lifetime_peaks() {
        #[derive(Default)]
        struct Owners(Mutex<Vec<(u64, u64, u64)>>);
        impl SpillMetricsSink for Owners {
            fn record_spill(&self, _: u64, _: u64) {}
            fn record_memory(&self, stage: &'static str, owner: u64, used: u64, peak: u64) {
                assert_eq!(stage, "aggregate");
                self.0.lock().unwrap().push((owner, used, peak));
            }
        }
        let sink = Arc::new(Owners::default());
        let policy = MemoryPolicy::new(Some(9), SpillPolicy::FailFast).with_metrics(sink.clone());
        let mut first = CheckedMemoryBudget::new(Some(policy)).with_stage("aggregate");
        first.try_reserve(8).unwrap();
        let mut cloned = first.clone();
        cloned.release(4).unwrap();
        first.release(8).unwrap();
        first.reset();
        cloned.reset();
        first.try_reserve(1).unwrap();
        let events = sink.0.lock().unwrap();
        let a = events[0].0;
        let b = events[1].0;
        assert_ne!(a, b);
        assert_eq!(events[0], (a, 8, 8));
        assert_eq!(events[1], (b, 4, 4));
        assert_eq!(events[2], (a, 0, 8));
        assert_eq!(events[3], (a, 0, 8));
        assert_eq!(events[4], (b, 0, 4));
        assert_eq!(events[5], (a, 1, 8));
    }

    #[test]
    fn literal_reservation_edges() {
        for stage in ["source", "aggregate", "sort", "topn", "window"] {
            for limit in [7, 8, 9] {
                let sink = Arc::new(Sink::default());
                let p = MemoryPolicy::new(Some(limit), SpillPolicy::FailFast)
                    .with_metrics(sink.clone());
                let mut b = CheckedMemoryBudget::new(Some(p)).with_stage(stage);
                let result = b.try_reserve(8);
                assert_eq!(result.is_ok(), limit >= 8);
                assert_eq!(b.used_bytes(), if limit >= 8 { 8 } else { 0 });
                if limit >= 8 {
                    b.reset();
                    assert_eq!(*sink.0.lock().unwrap(), vec![(8, 8), (0, 8)]);
                } else {
                    assert!(sink.0.lock().unwrap().is_empty());
                }
            }
        }
    }
}
