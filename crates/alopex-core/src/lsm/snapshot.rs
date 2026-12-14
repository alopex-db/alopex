//! Registry of read timestamps still in use, and the compaction watermark derived from it.
//!
//! Ported from mini-lsm's MVCC `Watermark` (`mini-lsm-mvcc/src/mvcc/watermark.rs`): a
//! multiset of active read timestamps whose minimum is the oldest snapshot any reader can
//! still observe. Compaction may discard a version only when no pinned snapshot can see it.
//!
//! Unlike mini-lsm, the read timestamp is allocated *inside* the registry lock. Allocating
//! first and registering afterwards would let a compaction observe a watermark above a
//! timestamp that is about to be pinned and discard the version that reader needs.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::TimestampOracle;

/// Active read timestamps (timestamp -> number of readers pinned at it).
#[derive(Debug, Default)]
pub(crate) struct SnapshotRegistry {
    pinned: Mutex<BTreeMap<u64, usize>>,
}

impl SnapshotRegistry {
    /// Allocate a fresh read timestamp from `oracle` and pin it until the returned guard drops.
    pub(crate) fn pin(self: &Arc<Self>, oracle: &TimestampOracle) -> SnapshotPin {
        let mut pinned = self.pinned.lock().expect("lsm snapshot registry poisoned");
        let timestamp = oracle.next_timestamp();
        *pinned.entry(timestamp).or_insert(0) += 1;
        SnapshotPin {
            registry: Arc::clone(self),
            timestamp,
        }
    }

    /// The oldest timestamp any live snapshot reads at, or the latest issued timestamp when no
    /// snapshot is open (every later snapshot will read above it).
    pub(crate) fn watermark(&self, oracle: &TimestampOracle) -> u64 {
        let pinned = self.pinned.lock().expect("lsm snapshot registry poisoned");
        pinned
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| oracle.current_timestamp())
    }

    /// Number of distinct pinned timestamps (tests and diagnostics).
    #[cfg(test)]
    pub(crate) fn pinned_count(&self) -> usize {
        self.pinned
            .lock()
            .expect("lsm snapshot registry poisoned")
            .values()
            .sum()
    }
}

/// A pinned read timestamp; releases its pin on drop.
#[derive(Debug)]
pub(crate) struct SnapshotPin {
    registry: Arc<SnapshotRegistry>,
    timestamp: u64,
}

impl SnapshotPin {
    /// The pinned read timestamp.
    pub(crate) fn timestamp(&self) -> u64 {
        self.timestamp
    }
}

impl Drop for SnapshotPin {
    fn drop(&mut self) {
        // Never panic in a destructor: a poisoned registry just keeps the (conservative) pin.
        if let Ok(mut pinned) = self.registry.pinned.lock() {
            if let Some(count) = pinned.get_mut(&self.timestamp) {
                *count -= 1;
                if *count == 0 {
                    pinned.remove(&self.timestamp);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_is_oldest_pin_then_latest_issued() {
        let oracle = TimestampOracle::new(10);
        let registry = Arc::new(SnapshotRegistry::default());
        assert_eq!(registry.watermark(&oracle), 9);
        let a = registry.pin(&oracle);
        let b = registry.pin(&oracle);
        assert_eq!((a.timestamp(), b.timestamp()), (10, 11));
        assert_eq!(registry.watermark(&oracle), 10);
        drop(a);
        assert_eq!(registry.watermark(&oracle), 11);
        drop(b);
        assert_eq!(registry.pinned_count(), 0);
        assert_eq!(registry.watermark(&oracle), 11);
    }
}
