//! Traits for the Key-Value storage layer.

use crate::error::Result;
use crate::txn::TxnManager;
use crate::types::{Key, TxnId, TxnMode, Value};

/// Runtime statistics exposed by SQL system functions.
#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeStats {
    /// Statistics for the in-memory store.
    Memory(crate::kv::memory::MemoryStats),
    /// Statistics for the LSM store.
    Lsm(crate::lsm::metrics::LsmMetricsSnapshot),
}

#[cfg(feature = "test-hooks")]
pub mod hooks;

/// MemoryKV / LsmKV を 1 つの型として扱うためのラッパー。
pub mod any;
/// Async adapter for sync KV stores (requires `tokio` feature).
#[cfg(feature = "tokio")]
pub mod async_adapter;
/// Async KV traits (requires `async` feature).
#[cfg(feature = "async")]
pub mod async_kv;
/// Atomic local range-change journal capability.
pub mod change_journal;
pub mod memory;
/// Owned session contracts for long-lived local consumers.
pub mod owned;
/// Read-point capability for fenced distributed reads.
pub mod read_at;
pub mod search;
/// Storage mode selection helpers (disk vs memory).
pub mod storage;

/// S3-backed storage (requires `s3` feature).
#[cfg(feature = "s3")]
pub mod s3;

pub use any::AnyKV;
#[cfg(feature = "tokio")]
pub use async_adapter::{AsyncKVStoreAdapter, AsyncKVTransactionAdapter};
#[cfg(feature = "async")]
pub use async_kv::{AsyncKVStore, AsyncKVTransaction};
pub use change_journal::{
    decode_range_change, journal_key, stage_range_change, RangeChangeJournalCapability,
    RangeChangePayload, RangeChangeRecord,
};
pub use owned::{
    visit_batch_by_entry, OwnedKVScan, OwnedKVStore, OwnedKVTransaction, OwnedKVTransactionAdapter,
    OwnedReadLease, OwnedReadOptions, OwnedReadSession, OwnedReadSessionApi, OwnedSessionFactory,
    OwnedTransactionLease, OwnedTransactionSession, OwnedTransactionSessionApi, ScanBatchEnd,
    ScanBatchVisitor,
};
pub use read_at::{ReadAtCapability, ReadAtError, ReadAtPoint, ReadAtResult};
pub use search::{
    KeyPattern, KeySearchCancellation, KeySearchEntry, KeySearchPage, KeySearchRequest,
};

/// One buffered write and its value before the transaction's first mutation.
pub type JournalPendingWrite = (Key, Option<Value>, Option<Value>);

#[cfg(feature = "s3")]
pub use s3::{S3Config, S3KV};

/// Selection for an allocation-free transaction visit.
#[derive(Clone, Copy)]
pub enum VisitSelection<'a> {
    /// One exact key.
    Point(&'a [u8]),
    /// Inclusive start and exclusive end.
    Range(&'a [u8], &'a [u8]),
}

/// Result of a bounded storage visit.
#[derive(Debug)]
pub enum VisitError {
    /// The producer cannot guarantee allocation-free access in this transaction.
    Unsupported,
    /// Transaction or engine failure.
    Storage(crate::error::Error),
    /// The callback reported failure.
    Visitor,
    /// The consumer denied a requested copy before allocating it.
    MemoryDenied,
    /// Producer allocation exceeded the caller's estimated-byte limit.
    AdmissionDenied {
        /// Configured byte ceiling.
        limit: usize,
        /// Estimated live bytes including the denied allocation.
        requested: usize,
    },
}

/// Continue scanning or stop immediately. Errors travel separately.
pub type VisitFlow = std::ops::ControlFlow<()>;
/// Callback under the engine guard. Do not reenter storage from this callback.
pub type EntryVisitor<'a> =
    dyn FnMut(&[u8], Option<&[u8]>) -> std::result::Result<VisitFlow, VisitError> + 'a;

/// Shared estimated-byte account for transaction-owned storage read buffers.
/// Implementations may use interior mutability to share the live total with
/// the visitor. A failed reservation must leave the live total unchanged.
/// Return `Error::MemoryLimitExceeded` to propagate the ceiling and request
/// through `VisitError::AdmissionDenied`. Each successful reserve is paired
/// with a release after the corresponding buffer is dropped.
pub trait ReadAdmission {
    /// Reject a reservation before its allocation.
    fn reserve(&self, bytes: usize) -> crate::error::Result<()>;
    /// Return a previously granted reservation.
    fn release(&self, bytes: usize);
}

/// A transaction for interacting with the key-value store.
///
/// Transactions provide snapshot isolation.
pub trait KVTransaction<'a> {
    /// Returns the transaction's unique ID.
    fn id(&self) -> TxnId;

    /// Returns the transaction's mode (ReadOnly or ReadWrite).
    fn mode(&self) -> TxnMode;

    /// Lend visible entries without allocating producer buffers. A missing point invokes no callback.
    fn visit_entries(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        let _ = (selection, include_value, visitor);
        Err(crate::kv::VisitError::Unsupported)
    }

    /// Visit entries with caller accounting for producer storage.
    fn visit_entries_admitted(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        admission: &dyn crate::kv::ReadAdmission,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        let _ = admission;
        self.visit_entries(selection, include_value, visitor)
    }

    /// Retrieves the value for a given key.
    fn get(&mut self, key: &Key) -> Result<Option<Value>>;

    /// Sets a value for a given key.
    /// This operation is buffered and will be applied on commit.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction is read-only.
    fn put(&mut self, key: Key, value: Value) -> Result<()>;

    /// Deletes a key-value pair.
    /// This operation is buffered and will be applied on commit.
    ///
    /// # Errors
    ///
    /// Returns an error if the transaction is read-only.
    fn delete(&mut self, key: Key) -> Result<()>;

    /// Scans all key-value pairs whose keys start with the given prefix.
    ///
    /// Implementations must respect snapshot isolation: results should reflect
    /// the transaction's start version plus its in-flight writes.
    fn scan_prefix(&mut self, prefix: &[u8])
        -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>>;

    /// Scans key-value pairs in the half-open range [start, end).
    ///
    /// Implementations must respect snapshot isolation: results should reflect
    /// the transaction's start version plus its in-flight writes.
    fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>>;

    /// Open a cursor whose backend state is owned independently from this mutable borrow.
    ///
    /// Long-lived consumers can retain the cursor across refills without retaining a borrow of
    /// the transaction. Backends that cannot provide a snapshot-bound owned cursor may return
    /// `None`; callers can then use the compatibility scan methods.
    fn scan_range_cursor(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<Box<dyn crate::kv::OwnedKVScan + 'a>>> {
        let _ = (start, end);
        Ok(None)
    }

    /// Scans all key-value pairs at or after `start`.
    fn scan_from(&mut self, start: &[u8]) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        let _ = start;
        Err(crate::error::Error::InvalidParameter {
            param: "scan_from".into(),
            reason: "backend does not implement cursor-based scanning".into(),
        })
    }

    /// Searches opaque key bytes in deterministic bytewise order.
    ///
    /// The request bounds both returned entries and inspected candidate keys.
    /// Dropping the transaction cancels any later page; callers resume with the
    /// response cursor. Existing exact, prefix, and range methods are unchanged.
    fn search_keys(&mut self, request: &KeySearchRequest) -> Result<KeySearchPage> {
        self.search_keys_with_cancellation(request, &KeySearchCancellation::default())
    }

    /// Searches key bytes while observing a cooperative cancellation token.
    fn search_keys_with_cancellation(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
    ) -> Result<KeySearchPage> {
        let prepared = search::PreparedKeySearch::new(request)?;
        let mut cursor_start = request.cursor.clone().unwrap_or_default();
        let mut scan = if request.cursor.is_some() {
            cursor_start.push(0);
            if cursor_start.as_slice() < prepared.prefix() {
                cursor_start = prepared.prefix().to_vec();
            }
            self.scan_from(&cursor_start)?
        } else {
            self.scan_prefix(prepared.prefix())?
        };
        prepared.collect(
            || Ok(scan.next().map(|(key, value)| (key, Some(value)))),
            request,
            cancellation,
        )
    }

    /// Returns the transaction's buffered writes together with each key's
    /// value before its first write, when the backend can provide that view.
    /// This lets durable change journals scale with mutations rather than the
    /// complete keyspace. Backends that cannot prove the before-image return
    /// `None` and callers retain their snapshot-based fallback.
    fn journal_pending_writes(&self) -> Option<Vec<JournalPendingWrite>> {
        None
    }

    /// Visit every currently buffered write key without copying values.
    /// Returns false when the backend cannot provide the complete set.
    fn visit_pending_write_keys(&self, _visitor: &mut dyn FnMut(&[u8])) -> bool {
        false
    }

    /// Commits the transaction, applying all buffered writes.
    ///
    /// This method consumes the transaction. On success, all writes become
    /// visible to subsequent transactions. On failure, no changes are applied.
    fn commit_self(self) -> Result<()>;

    /// Rolls back the transaction, discarding all buffered writes.
    ///
    /// This method consumes the transaction. All pending writes are discarded.
    fn rollback_self(self) -> Result<()>;
}

/// The main trait for a key-value storage engine.
///
/// This trait provides the primary entry point for interacting with the database.
pub trait KVStore: Send + Sync {
    /// The transaction type for this store.
    type Transaction<'a>: KVTransaction<'a>
    where
        Self: 'a;

    /// The transaction manager for this store.
    type Manager<'a>: TxnManager<'a, Self::Transaction<'a>>
    where
        Self: 'a;

    /// Returns the transaction manager for this store.
    fn txn_manager(&self) -> Self::Manager<'_>;

    /// A convenience method to begin a new transaction.
    fn begin(&self, mode: TxnMode) -> Result<Self::Transaction<'_>>;

    /// Reports whether this backend can open a retained snapshot at a
    /// caller-provided cluster data epoch.
    ///
    /// A normal `begin(ReadOnly)` snapshot is intentionally not evidence for a
    /// distributed read point: it has only node-local transaction semantics.
    /// Backends must return [`ReadAtCapability::Unavailable`] unless they can
    /// retain and prove the requested epoch, schema, and index cut.
    fn read_at_capability(&self) -> ReadAtCapability {
        ReadAtCapability::unavailable("backend does not prove retained cluster read points")
    }

    /// Opens a read-only snapshot at a previously fenced cluster read point.
    ///
    /// The safe default never substitutes a local transaction for `point`.
    /// A backend that advertises [`ReadAtCapability::Available`] must override
    /// this method and validate retention before returning a transaction.
    fn begin_read_at(&self, point: &ReadAtPoint) -> ReadAtResult<Self::Transaction<'_>> {
        Err(self
            .read_at_capability()
            .unavailable_error(point, "backend did not implement begin_read_at"))
    }

    /// Returns a point-in-time runtime statistics snapshot, when supported.
    fn runtime_stats(&self) -> Option<RuntimeStats> {
        None
    }

    /// Sets the memory limit in bytes, when supported.
    fn set_memory_limit_bytes(&self, _limit: Option<usize>) -> Result<()> {
        Ok(())
    }

    /// Sets the cache capacity in bytes, when supported.
    fn set_cache_capacity_bytes(&self, _capacity: usize) -> Result<()> {
        Ok(())
    }

    /// Clears the cache and returns the number of bytes removed.
    fn clear_cache(&self) -> Result<usize> {
        Ok(0)
    }
}
