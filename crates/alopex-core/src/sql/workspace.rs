//! Pre-admitted owned capacities, not allocator metadata or process RSS.
//! Producers must include nested allocations in their reservation. Clones share
//! an owner; a fresh workspace creates an independent owner. No spill bypass.
use std::sync::{Arc, Mutex};

use super::stream::{MemoryObservation, MemoryPolicy};
use crate::{Error, Result};

#[derive(Debug)]
struct State {
    current: u64,
    peak: u64,
    observation: MemoryObservation,
}

/// Shared lifecycle accounting for a single producer workspace.
#[derive(Clone, Debug)]
pub struct Workspace {
    policy: MemoryPolicy,
    state: Arc<Mutex<State>>,
}
impl Workspace {
    /// Create an independent owner (including when the policy is cloned).
    pub fn new(policy: MemoryPolicy, stage: &'static str) -> Self {
        Self {
            policy,
            state: Arc::new(Mutex::new(State {
                current: 0,
                peak: 0,
                observation: MemoryObservation::new(stage),
            })),
        }
    }
    fn denied(&self, requested: u64) -> Error {
        Error::MemoryLimitExceeded {
            limit: usize::try_from(self.policy.limit_bytes().unwrap_or(u64::MAX))
                .unwrap_or(usize::MAX),
            requested: usize::try_from(requested).unwrap_or(usize::MAX),
        }
    }
    /// Admit bytes before allocating. Zero is allowed under a zero limit.
    pub fn reserve(&self, bytes: u64) -> Result<Lease> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let next = s
            .current
            .checked_add(bytes)
            .ok_or_else(|| self.denied(u64::MAX))?;
        if self.policy.over_limit(next) {
            return Err(self.denied(next));
        }
        s.current = next;
        s.peak = s.peak.max(next);
        // Construct the guard before invoking an observer, which may unwind.
        let lease = Lease {
            workspace: self.clone(),
            bytes,
        };
        drop(s);
        self.observe();
        Ok(lease)
    }
    fn observe(&self) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let current = s.current;
        let event = s.observation.event(current);
        drop(s);
        self.policy.record_memory_event(event);
    }
    /// Current and peak admitted estimated bytes.
    pub fn usage(&self) -> (u64, u64) {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (s.current, s.peak)
    }
    /// Reserve an exact byte buffer before invoking its initializer.
    /// The initializer borrows fixed storage and cannot grow it through this API.
    /// Any additional allocations performed by the initializer need separate leases.
    pub fn buffer(
        &self,
        len: usize,
        initialize: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<OwnedBuffer> {
        let bytes = u64::try_from(len).map_err(|_| self.denied(u64::MAX))?;
        let lease = self.reserve(bytes)?;
        let mut data = vec![0; len].into_boxed_slice();
        initialize(&mut data)?;
        Ok(OwnedBuffer { data, lease })
    }
}

/// Move this guard with its allocation to transfer ownership without releasing.
#[derive(Debug)]
pub struct Lease {
    workspace: Workspace,
    bytes: u64,
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut s = self
            .workspace
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.current -= self.bytes;
        // Drop must not call an arbitrary observer during unwinding.
    }
}

/// Fixed owned bytes; fields drop in storage-before-reservation order.
#[derive(Debug)]
pub struct OwnedBuffer {
    data: Box<[u8]>,
    lease: Lease,
}
impl OwnedBuffer {
    /// Borrow admitted storage.
    pub fn as_slice(&self) -> &[u8] {
        &self.data
    }
    /// Borrow admitted storage mutably, without capacity growth.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.data
    }
    /// Replace storage after admitting old plus new simultaneously.
    /// Failure preserves the original buffer and reservation.
    pub fn resize(&mut self, len: usize) -> Result<()> {
        let replacement = self.lease.workspace.buffer(len, |out| {
            let count = out.len().min(self.data.len());
            out[..count].copy_from_slice(&self.data[..count]);
            Ok(())
        })?;
        *self = replacement;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::stream::SpillPolicy;
    fn workspace(limit: Option<u64>) -> Workspace {
        Workspace::new(MemoryPolicy::new(limit, SpillPolicy::FailFast), "workspace")
    }
    #[test]
    fn observer_runs_outside_workspace_lock() {
        struct Sink(Mutex<std::sync::Weak<Mutex<State>>>);
        impl super::super::stream::SpillMetricsSink for Sink {
            fn record_spill(&self, _: u64, _: u64) {}
            fn record_memory(&self, _: &'static str, _: u64, _: u64, _: u64) {
                let state = self.0.lock().unwrap().upgrade().unwrap();
                assert!(
                    state.try_lock().is_ok(),
                    "observer must be able to inspect workspace"
                );
            }
        }
        let sink = Arc::new(Sink(Mutex::new(std::sync::Weak::new())));
        let w = Workspace::new(
            MemoryPolicy::new(Some(8), SpillPolicy::FailFast).with_metrics(sink.clone()),
            "workspace",
        );
        *sink.0.lock().unwrap() = Arc::downgrade(&w.state);
        let lease = w.reserve(8).unwrap();
        assert_eq!(w.usage(), (8, 8));
        drop(lease);
        assert_eq!(w.usage(), (0, 8));
    }

    #[test]
    fn literal_boundaries() {
        for (limit, success) in [(7, false), (8, true), (9, true)] {
            let w = workspace(Some(limit));
            assert_eq!(w.reserve(8).is_ok(), success);
            assert_eq!(w.usage().0, 0);
        }
        let w = workspace(Some(0));
        assert!(w.reserve(0).is_ok());
        assert!(matches!(
            w.reserve(1),
            Err(Error::MemoryLimitExceeded {
                limit: 0,
                requested: 1
            })
        ));
        assert!(workspace(None).reserve(9).is_ok());
    }
    #[test]
    fn growth_transfer_and_shared_ownership() {
        let w = workspace(Some(24));
        let mut b = w
            .buffer(8, |b| {
                b[0] = 42;
                Ok(())
            })
            .unwrap();
        b.resize(16).unwrap();
        assert_eq!(w.usage(), (16, 24));
        assert_eq!(b.as_slice()[0], 42);
        let transferred = b;
        assert_eq!(w.clone().usage(), (16, 24));
        assert_eq!(workspace(Some(24)).usage(), (0, 0));
        drop(transferred);
        assert_eq!(w.usage(), (0, 24));
    }
    #[test]
    fn nested_denial_failure_and_unwind() {
        let w = workspace(Some(8));
        let outer = w.reserve(4).unwrap();
        {
            let _inner = w.clone().reserve(4).unwrap();
            assert_eq!(w.usage().0, 8);
        }
        assert_eq!(w.usage().0, 4);
        let mut called = false;
        assert!(
            w.buffer(5, |_| {
                called = true;
                Ok(())
            })
            .is_err()
        );
        assert!(!called);
        assert!(w.buffer(4, |_| Err(w.denied(9))).is_err());
        assert_eq!(w.usage().0, 4);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = w.buffer(4, |_| panic!("injected"));
        }));
        assert!(result.is_err());
        assert_eq!(w.usage().0, 4);
        drop(outer);
        assert_eq!(w.usage().0, 0);
    }
    #[test]
    fn overflow_is_denied_without_changing_current() {
        let w = workspace(None);
        let lease = w.reserve(u64::MAX).unwrap();
        assert!(matches!(
            w.reserve(1),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(w.usage().0, u64::MAX);
        drop(lease);
        assert_eq!(w.usage().0, 0);
    }
}
