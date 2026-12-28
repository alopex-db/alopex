//! Owned key-value session contracts for long-lived local consumers.
//!
//! The legacy [`crate::kv::KVStore`] API intentionally returns transactions borrowed from the
//! store.  Those transactions remain the compatibility API.  Python and asynchronous stream
//! paths need a different boundary: every transaction, cursor, and store reference must be
//! owned without extending a Rust borrow through `unsafe` or a foreign-runtime lifetime.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::error::{Error, Result};
use crate::kv::{
    search, JournalPendingWrite, KVTransaction, KeySearchCancellation, KeySearchPage,
    KeySearchRequest,
};
use crate::txn::{OwnedLeaseOutcome, OwnedReadSessionStatus, OwnedTransactionSessionStatus};
use crate::types::{Key, TxnId, TxnMode, Value};

/// An incremental key/value cursor whose state outlives the method that opened it.
///
/// Implementations must own every snapshot guard and backend reference needed to advance.  A
/// cursor must never borrow an [`OwnedKVTransaction`] through a raw pointer or an extended
/// lifetime.
pub trait OwnedKVScan: Send {
    /// Return one key/value pair, or `None` after normal exhaustion.
    fn next_entry(&mut self) -> Result<Option<(Key, Value)>>;

    /// Return one physical search candidate, including a deleted key.
    fn next_search_entry(&mut self) -> Result<Option<(Key, Option<Value>)>> {
        self.next_entry()
            .map(|entry| entry.map(|(key, value)| (key, Some(value))))
    }

    /// Lend up to `max_entries` consecutive live entries to `visitor` without allocating owned
    /// copies, then report whether the cursor can still produce entries.
    ///
    /// The visitor may stop the batch early by returning [`std::ops::ControlFlow::Break`]. The
    /// entry that made it stop has been consumed. A backend may hold storage guards for the
    /// whole batch, so the visitor must not re-enter storage. The default implementation
    /// advances one owned entry at a time and therefore preserves every backend's `next_entry`
    /// semantics.
    fn visit_batch(
        &mut self,
        max_entries: usize,
        visitor: &mut ScanBatchVisitor<'_>,
    ) -> Result<ScanBatchEnd> {
        visit_batch_by_entry(self, max_entries, visitor)
    }

    /// Release backend cursor resources.  Repeated calls must be harmless.
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Callback lent one live key/value pair by [`OwnedKVScan::visit_batch`].
pub type ScanBatchVisitor<'a> = dyn FnMut(&[u8], &[u8]) -> std::ops::ControlFlow<()> + 'a;

/// Whether a cursor batch reached the end of the scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanBatchEnd {
    /// The cursor may yield more entries.
    More,
    /// The cursor reached its normal end and has released its backend resources.
    Exhausted,
}

/// Reference batch semantics: advance with `next_entry` and lend each owned pair.
pub fn visit_batch_by_entry<S: OwnedKVScan + ?Sized>(
    scan: &mut S,
    max_entries: usize,
    visitor: &mut ScanBatchVisitor<'_>,
) -> Result<ScanBatchEnd> {
    for _ in 0..max_entries {
        let Some((key, value)) = scan.next_entry()? else {
            return Ok(ScanBatchEnd::Exhausted);
        };
        if visitor(&key, &value).is_break() {
            return Ok(ScanBatchEnd::More);
        }
    }
    Ok(ScanBatchEnd::More)
}

/// A transaction that owns its backend state instead of borrowing a [`crate::kv::KVStore`].
///
/// `commit` and `rollback` consume the boxed transaction.  This makes a terminal action
/// unrepeatable even if a caller retains an `OwnedTransactionSession` handle.
pub trait OwnedKVTransaction: Send {
    /// Return this transaction's stable identifier.
    fn id(&self) -> TxnId;

    /// Return whether this transaction permits writes.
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

    /// Read one key at the transaction's snapshot.
    fn get(&mut self, key: &Key) -> Result<Option<Value>>;

    /// Stage one value for commit.
    fn put(&mut self, key: Key, value: Value) -> Result<()>;

    /// Stage one deletion for commit.
    fn delete(&mut self, key: Key) -> Result<()>;

    /// Snapshot staged writes and return a transaction-local savepoint identifier.
    fn create_savepoint(&mut self) -> Result<u64> {
        Err(Error::InvalidParameter {
            param: "savepoint".into(),
            reason: "backend does not support savepoints".into(),
        })
    }

    /// Restore staged writes at `id` and discard every later savepoint.
    fn rollback_to_savepoint(&mut self, id: u64) -> Result<()> {
        let _ = id;
        Err(Error::InvalidParameter {
            param: "savepoint".into(),
            reason: "backend does not support savepoints".into(),
        })
    }

    /// Discard `id` and every savepoint nested after it without changing writes.
    fn release_savepoint(&mut self, id: u64) -> Result<()> {
        let _ = id;
        Err(Error::InvalidParameter {
            param: "savepoint".into(),
            reason: "backend does not support savepoints".into(),
        })
    }

    /// Open an owned prefix cursor at the transaction's snapshot.
    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<Box<dyn OwnedKVScan>>;

    /// Open an owned half-open range cursor at the transaction's snapshot.
    fn scan_range(&mut self, start: &[u8], end: &[u8]) -> Result<Box<dyn OwnedKVScan>>;

    /// Open an owned cursor at or after `start`.
    fn scan_from(&mut self, start: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
        let _ = start;
        Err(Error::InvalidParameter {
            param: "scan_from".into(),
            reason: "backend does not implement cursor-based scanning".into(),
        })
    }

    /// Searches opaque key bytes with the common bounded search contract.
    fn search_keys(&mut self, request: &KeySearchRequest) -> Result<KeySearchPage> {
        self.search_keys_with_cancellation(request, &KeySearchCancellation::default())
    }

    /// Searches key bytes while observing a cooperative cancellation token.
    fn search_keys_with_cancellation(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
    ) -> Result<KeySearchPage> {
        self.search_keys_filtered(request, cancellation, &|_| true)
    }

    /// Apply a caller-owned visibility rule before filling a page. Hidden keys still
    /// consume the physical scan and byte budgets, but never become continuation keys.
    fn search_keys_filtered(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
        include: &dyn Fn(&[u8]) -> bool,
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
        let result =
            prepared.collect_filtered(|| scan.next_search_entry(), request, cancellation, include);
        match (result, scan.close()) {
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            (Ok(page), Ok(())) => Ok(page),
        }
    }

    /// Returns buffered writes with their first visible values when the backend can provide
    /// them. This lets the embedded SQL change journal avoid snapshotting an owned transaction's
    /// complete keyspace.
    fn journal_pending_writes(&self) -> Option<Vec<JournalPendingWrite>> {
        None
    }

    /// Visit every currently buffered write key without copying values.
    /// Returns false when the backend cannot provide the complete set.
    fn visit_pending_write_keys(&self, _visitor: &mut dyn FnMut(&[u8])) -> bool {
        false
    }

    /// Commit once.  The caller cannot use this transaction afterwards.
    fn commit(self: Box<Self>) -> Result<()>;

    /// Roll back once.  The caller cannot use this transaction afterwards.
    fn rollback(self: Box<Self>) -> Result<()>;
}

/// A short-lived [`KVTransaction`] view over an owned transaction.
///
/// This adapter is only for synchronous compatibility operations such as the embedded SQL
/// executor.  It cannot commit or roll back: the [`OwnedTransactionSession`] remains the only
/// owner of the terminal transition.  Public streams must use [`OwnedKVScan`] directly.
///
/// The legacy `KVTransaction` iterator has no error channel for `next`, so a cursor is fully
/// collected before it is exposed through that trait.  It is consequently not a streaming
/// primitive and is never used by public stream paths.
pub struct OwnedKVTransactionAdapter<'a> {
    transaction: &'a mut dyn OwnedKVTransaction,
}

impl<'a> OwnedKVTransactionAdapter<'a> {
    /// Borrow an owned transaction for one synchronous compatibility operation.
    pub fn new(transaction: &'a mut dyn OwnedKVTransaction) -> Self {
        Self { transaction }
    }

    fn collect_cursor(cursor: Box<dyn OwnedKVScan>) -> Result<Vec<(Key, Value)>> {
        let mut cursor = cursor;
        let mut entries = Vec::new();
        while let Some(entry) = cursor.next_entry()? {
            entries.push(entry);
        }
        cursor.close()?;
        Ok(entries)
    }
}

impl<'a> KVTransaction<'a> for OwnedKVTransactionAdapter<'a> {
    fn id(&self) -> TxnId {
        self.transaction.id()
    }

    fn mode(&self) -> TxnMode {
        self.transaction.mode()
    }

    fn visit_entries(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        self.transaction
            .visit_entries(selection, include_value, visitor)
    }

    /// Visit entries with caller accounting for producer storage.
    fn visit_entries_admitted(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        admission: &dyn crate::kv::ReadAdmission,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        self.transaction
            .visit_entries_admitted(selection, include_value, admission, visitor)
    }

    fn get(&mut self, key: &Key) -> Result<Option<Value>> {
        self.transaction.get(key)
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.transaction.put(key, value)
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        self.transaction.delete(key)
    }

    fn scan_prefix(
        &mut self,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        let entries = Self::collect_cursor(self.transaction.scan_prefix(prefix)?)?;
        Ok(Box::new(entries.into_iter()))
    }

    fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        let entries = Self::collect_cursor(self.transaction.scan_range(start, end)?)?;
        Ok(Box::new(entries.into_iter()))
    }

    fn search_keys_with_cancellation(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
    ) -> Result<KeySearchPage> {
        self.transaction
            .search_keys_with_cancellation(request, cancellation)
    }

    fn journal_pending_writes(&self) -> Option<Vec<JournalPendingWrite>> {
        self.transaction.journal_pending_writes()
    }

    fn visit_pending_write_keys(&self, visitor: &mut dyn FnMut(&[u8])) -> bool {
        self.transaction.visit_pending_write_keys(visitor)
    }

    fn commit_self(self) -> Result<()> {
        Err(Error::InvalidParameter {
            param: "owned_transaction_adapter".to_owned(),
            reason: "terminal ownership belongs to OwnedTransactionSession".to_owned(),
        })
    }

    fn rollback_self(self) -> Result<()> {
        Err(Error::InvalidParameter {
            param: "owned_transaction_adapter".to_owned(),
            reason: "terminal ownership belongs to OwnedTransactionSession".to_owned(),
        })
    }
}

/// A store that can create an owned transaction without returning a borrowed facade.
///
/// Backend-specific implementations are introduced separately.  The contract is deliberately
/// distinct from [`crate::kv::KVStore`] so existing borrowed APIs retain their v0.7 behavior.
pub trait OwnedKVStore: Send + Sync + 'static {
    /// Create a session using a backend-specific representation if available.
    fn open_transaction_session(self: Arc<Self>, mode: TxnMode) -> Result<OwnedTransactionSession> {
        self.begin_owned_kv_transaction(mode)
            .map(OwnedTransactionSession::new)
    }

    /// Begin a transaction whose lifetime is independent of the `Arc<Self>` call site.
    fn begin_owned_kv_transaction(
        self: Arc<Self>,
        mode: TxnMode,
    ) -> Result<Box<dyn OwnedKVTransaction>>;
}

/// Options shared by owned read session factories.
///
/// Resource limits and deadlines belong to higher query/DataFrame layers.  Keeping this type
/// explicit makes that later wiring additive without changing the ownership boundary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct OwnedReadOptions {}

/// Factory for owned read and transaction sessions.
pub trait OwnedSessionFactory: OwnedKVStore {
    /// Begin an owned read-only session.
    fn begin_owned_read(self: Arc<Self>, _options: OwnedReadOptions) -> Result<OwnedReadSession> {
        let transaction = self.begin_owned_kv_transaction(TxnMode::ReadOnly)?;
        OwnedReadSession::new(transaction)
    }

    /// Begin an owned transaction session.
    fn begin_owned_transaction(self: Arc<Self>, mode: TxnMode) -> Result<OwnedTransactionSession> {
        self.open_transaction_session(mode)
    }
}

impl<T> OwnedSessionFactory for T where T: OwnedKVStore {}

/// Common operations exposed by an owned read session.
pub trait OwnedReadSessionApi: Send + Sync {
    /// Return the current one-way lifecycle state.
    fn status(&self) -> OwnedReadSessionStatus;

    /// Acquire the only lease that may advance this session's transaction/cursors.
    fn acquire_lease(&self) -> Result<OwnedReadLease>;

    /// Close the session and release its read-only transaction.
    fn close(&self) -> Result<OwnedReadSessionStatus>;
}

/// Common operations exposed by an owned transaction session.
pub trait OwnedTransactionSessionApi: Send + Sync {
    /// Return the current one-way lifecycle state.
    fn status(&self) -> OwnedTransactionSessionStatus;

    /// Acquire the only active stream lease for this transaction.
    fn acquire_lease(&self) -> Result<OwnedTransactionLease>;

    /// Commit once after every active lease has released as committable.
    fn commit(&self) -> Result<OwnedTransactionSessionStatus>;

    /// Roll back once, including the conservative `must abort` path.
    fn rollback(&self) -> Result<OwnedTransactionSessionStatus>;
}

/// A read-only session that owns a transaction until a stream terminal action releases it.
#[derive(Clone)]
pub struct OwnedReadSession {
    inner: Arc<Mutex<OwnedReadInner>>,
}

struct OwnedReadInner {
    transaction: Option<Box<dyn OwnedKVTransaction>>,
    status: OwnedReadSessionStatus,
}

impl Drop for OwnedReadInner {
    fn drop(&mut self) {
        if let Some(transaction) = self.transaction.take() {
            let _ = transaction.rollback();
        }
    }
}

impl OwnedReadSession {
    /// Wrap a backend-owned read-only transaction.
    pub fn new(transaction: Box<dyn OwnedKVTransaction>) -> Result<Self> {
        if transaction.mode() != TxnMode::ReadOnly {
            return Err(Error::InvalidParameter {
                param: "owned_read_session".to_owned(),
                reason: "requires a read-only transaction".to_owned(),
            });
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(OwnedReadInner {
                transaction: Some(transaction),
                status: OwnedReadSessionStatus::Open,
            })),
        })
    }

    /// Return the current lifecycle state.
    pub fn status(&self) -> OwnedReadSessionStatus {
        self.lock().status
    }

    /// Acquire the only lease allowed to advance this read session.
    pub fn acquire_lease(&self) -> Result<OwnedReadLease> {
        let mut inner = self.lock();
        if inner.status != OwnedReadSessionStatus::Open || inner.transaction.is_none() {
            return Err(Error::TxnClosed);
        }
        inner.status = OwnedReadSessionStatus::LeaseActive;
        Ok(OwnedReadLease {
            inner: self.inner.clone(),
            released: false,
        })
    }

    /// Close this session.  Closing is idempotent after any terminal state.
    pub fn close(&self) -> Result<OwnedReadSessionStatus> {
        finish_read_session(&self.inner, OwnedLeaseOutcome::Closed)
    }

    fn lock(&self) -> MutexGuard<'_, OwnedReadInner> {
        self.inner
            .lock()
            .expect("owned read session mutex poisoned")
    }
}

impl OwnedReadSessionApi for OwnedReadSession {
    fn status(&self) -> OwnedReadSessionStatus {
        Self::status(self)
    }

    fn acquire_lease(&self) -> Result<OwnedReadLease> {
        Self::acquire_lease(self)
    }

    fn close(&self) -> Result<OwnedReadSessionStatus> {
        Self::close(self)
    }
}

impl fmt::Debug for OwnedReadSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OwnedReadSession")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

/// The single active owner allowed to advance an [`OwnedReadSession`].
pub struct OwnedReadLease {
    inner: Arc<Mutex<OwnedReadInner>>,
    released: bool,
}

impl OwnedReadLease {
    /// Execute one operation while this lease is active.
    ///
    /// The closure cannot retain a borrowed transaction.  It may instead return an owned cursor
    /// from [`OwnedKVTransaction::scan_prefix`] or [`OwnedKVTransaction::scan_range`].
    pub fn with_transaction<T>(
        &self,
        operation: impl FnOnce(&mut dyn OwnedKVTransaction) -> Result<T>,
    ) -> Result<T> {
        let mut inner = self
            .inner
            .lock()
            .expect("owned read session mutex poisoned");
        if inner.status != OwnedReadSessionStatus::LeaseActive {
            return Err(Error::TxnClosed);
        }
        operation(inner.transaction.as_deref_mut().ok_or(Error::TxnClosed)?)
    }

    /// End the lease and release the read transaction exactly once.
    pub fn finish(mut self, outcome: OwnedLeaseOutcome) -> Result<OwnedReadSessionStatus> {
        let result = finish_read_session(&self.inner, outcome);
        self.released = true;
        result
    }
}

impl Drop for OwnedReadLease {
    fn drop(&mut self) {
        if !self.released {
            let _ = finish_read_session(&self.inner, OwnedLeaseOutcome::Closed);
            self.released = true;
        }
    }
}

fn finish_read_session(
    inner: &Arc<Mutex<OwnedReadInner>>,
    outcome: OwnedLeaseOutcome,
) -> Result<OwnedReadSessionStatus> {
    let (transaction, target) = {
        let mut inner = inner.lock().expect("owned read session mutex poisoned");
        if inner.status.is_terminal() {
            return Ok(inner.status);
        }
        let target = OwnedReadSessionStatus::from(outcome);
        let transaction = inner.transaction.take();
        inner.status = target;
        (transaction, target)
    };

    if let Some(transaction) = transaction {
        if transaction.rollback().is_err() {
            let mut inner = inner.lock().expect("owned read session mutex poisoned");
            inner.status = OwnedReadSessionStatus::Failed;
            return Err(Error::TxnClosed);
        }
    }
    Ok(target)
}

/// A transaction session that serializes stream leases and owns exactly one terminal action.
pub struct OwnedTransactionSession {
    local: Mutex<Option<OwnedTransactionInner>>,
    shared: std::sync::OnceLock<Arc<Mutex<OwnedTransactionInner>>>,
}

impl Clone for OwnedTransactionSession {
    fn clone(&self) -> Self {
        Self {
            local: Mutex::new(None),
            shared: std::sync::OnceLock::from(self.shared().clone()),
        }
    }
}

enum SessionTransaction {
    LsmRead(super::any::OwnedLsmReadTransaction),
    Lsm(super::any::OwnedLsmTransaction),
    Other(Box<dyn OwnedKVTransaction>),
}
impl std::ops::Deref for SessionTransaction {
    type Target = dyn OwnedKVTransaction;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::LsmRead(t) => t,
            Self::Lsm(t) => t,
            Self::Other(t) => &**t,
        }
    }
}
impl std::ops::DerefMut for SessionTransaction {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::LsmRead(t) => t,
            Self::Lsm(t) => t,
            Self::Other(t) => &mut **t,
        }
    }
}
impl SessionTransaction {
    fn rollback(self) -> Result<()> {
        match self {
            Self::LsmRead(t) => t.ensure_no_cursor(),
            Self::Lsm(t) => t.rollback_value(),
            Self::Other(t) => t.rollback(),
        }
    }
    fn commit(self) -> Result<()> {
        match self {
            Self::LsmRead(t) => t.ensure_no_cursor(),
            Self::Lsm(t) => t.commit_value(),
            Self::Other(t) => t.commit(),
        }
    }
}

struct OwnedTransactionInner {
    transaction: Option<SessionTransaction>,
    status: OwnedTransactionSessionStatus,
}

impl Drop for OwnedTransactionInner {
    fn drop(&mut self) {
        if let Some(transaction) = self.transaction.take() {
            let _ = transaction.rollback();
        }
    }
}

impl OwnedTransactionSession {
    /// Wrap one backend-owned transaction.
    pub fn new(transaction: Box<dyn OwnedKVTransaction>) -> Self {
        Self::from_slot(SessionTransaction::Other(transaction))
    }
    pub(super) fn from_lsm_read(transaction: super::any::OwnedLsmReadTransaction) -> Self {
        Self::from_slot(SessionTransaction::LsmRead(transaction))
    }
    pub(super) fn from_lsm(transaction: super::any::OwnedLsmTransaction) -> Self {
        Self::from_slot(SessionTransaction::Lsm(transaction))
    }
    fn from_slot(transaction: SessionTransaction) -> Self {
        Self {
            local: Mutex::new(Some(OwnedTransactionInner {
                transaction: Some(transaction),
                status: OwnedTransactionSessionStatus::Open,
            })),
            shared: std::sync::OnceLock::new(),
        }
    }
    fn shared(&self) -> &Arc<Mutex<OwnedTransactionInner>> {
        self.shared.get_or_init(|| {
            let state = self
                .local
                .lock()
                .expect("owned transaction session mutex poisoned")
                .take()
                .expect("unshared transaction");
            Arc::new(Mutex::new(state))
        })
    }
    fn exclusive(&mut self) -> Option<&mut OwnedTransactionInner> {
        match self.shared.get_mut() {
            Some(shared) => Arc::get_mut(shared).map(|inner| {
                inner
                    .get_mut()
                    .expect("owned transaction session mutex poisoned")
            }),
            None => self
                .local
                .get_mut()
                .expect("owned transaction session mutex poisoned")
                .as_mut(),
        }
    }

    /// Return the current transaction/lease lifecycle state.
    pub fn status(&self) -> OwnedTransactionSessionStatus {
        self.lock().status
    }

    /// Read the exact session state without locking a uniquely owned mutex.
    pub fn status_exclusive(&mut self) -> OwnedTransactionSessionStatus {
        match self.exclusive() {
            Some(inner) => inner.status,
            None => self.status(),
        }
    }

    /// Acquire a single active lease.  A later lease may start only after normal exhaustion.
    pub fn acquire_lease(&self) -> Result<OwnedTransactionLease> {
        let mut inner = self.lock();
        if !inner.status.can_acquire_lease() || inner.transaction.is_none() {
            return Err(Error::TxnClosed);
        }
        inner.status = OwnedTransactionSessionStatus::LeaseActive;
        Ok(OwnedTransactionLease {
            inner: self.shared().clone(),
            released: false,
        })
    }

    /// Run one finite compatibility operation without exposing the active lease.
    ///
    /// This is intentionally distinct from a stream lease: the operation cannot retain a
    /// cursor, and a successful or classified operation error releases the transaction as
    /// committable.  A panic or an abandoned lease remains conservative and marks the session
    /// `MustAbort` through [`OwnedTransactionLease::drop`].
    pub fn with_transaction<T>(
        &self,
        operation: impl FnOnce(&mut dyn OwnedKVTransaction) -> Result<T>,
    ) -> Result<T> {
        let lease = self.acquire_lease()?;
        let result = lease.with_transaction(operation);
        let release = lease.finish(OwnedLeaseOutcome::Exhausted);
        match (result, release) {
            (Ok(value), Ok(_)) => Ok(value),
            (Err(error), Ok(_)) => Err(error),
            (_, Err(error)) => Err(error),
        }
    }

    /// Run a finite operation under an exclusive borrow, without publishing a
    /// shared session. Separate owners still use the normal lease protocol.
    pub fn with_transaction_exclusive<T>(
        &mut self,
        operation: impl FnOnce(&mut dyn OwnedKVTransaction) -> Result<T>,
    ) -> Result<T> {
        let Some(inner) = self.exclusive() else {
            return self.with_transaction(operation);
        };
        if !inner.status.can_acquire_lease() {
            return Err(Error::TxnClosed);
        }
        let transaction = inner.transaction.as_deref_mut().ok_or(Error::TxnClosed)?;
        // A panic leaves this transaction abort-only. While exclusively
        // borrowed its intermediate state cannot be observed by another owner.
        inner.status = OwnedTransactionSessionStatus::MustAbort;
        let result = operation(transaction);
        inner.status = OwnedTransactionSessionStatus::Committable;
        result
    }

    /// Commit this owned transaction once.
    pub fn commit(&self) -> Result<OwnedTransactionSessionStatus> {
        self.finish_transaction(true)
    }

    /// Observe the final transaction after closing all session access, then commit once.
    /// The observation is returned only when the backend commit succeeds.
    pub fn commit_with_observer<T>(
        &self,
        observe: impl FnOnce(&dyn OwnedKVTransaction) -> T,
    ) -> Result<(OwnedTransactionSessionStatus, T)> {
        self.finish_transaction_observed(true, observe)
    }

    /// Roll back this owned transaction once.
    pub fn rollback(&self) -> Result<OwnedTransactionSessionStatus> {
        self.finish_transaction(false)
    }

    /// Roll back without locking when this handle has exclusive ownership.
    pub fn rollback_exclusive(&mut self) -> Result<OwnedTransactionSessionStatus> {
        let Some(inner) = self.exclusive() else {
            return self.rollback();
        };
        if !inner.status.can_rollback() {
            return Err(Error::TxnClosed);
        }
        inner.status = OwnedTransactionSessionStatus::Closed;
        inner
            .transaction
            .take()
            .ok_or(Error::TxnClosed)?
            .rollback()?;
        inner.status = OwnedTransactionSessionStatus::RolledBack;
        Ok(inner.status)
    }

    /// Observe the final transaction after closing session access, then roll back once.
    /// Return the observation only when rollback succeeds.
    pub fn rollback_with_observer<T>(
        &self,
        observe: impl FnOnce(&dyn OwnedKVTransaction) -> T,
    ) -> Result<(OwnedTransactionSessionStatus, T)> {
        self.finish_transaction_observed(false, observe)
    }

    /// Snapshot the transaction's staged writes.
    pub fn create_savepoint(&self) -> Result<u64> {
        self.with_transaction(|transaction| transaction.create_savepoint())
    }

    /// Restore one savepoint and discard its descendants.
    pub fn rollback_to_savepoint(&self, id: u64) -> Result<()> {
        self.with_transaction(|transaction| transaction.rollback_to_savepoint(id))
    }

    /// Release one savepoint and its descendants.
    pub fn release_savepoint(&self, id: u64) -> Result<()> {
        self.with_transaction(|transaction| transaction.release_savepoint(id))
    }

    fn finish_transaction(&self, commit: bool) -> Result<OwnedTransactionSessionStatus> {
        self.finish_transaction_observed(commit, |_| ())
            .map(|(status, ())| status)
    }

    fn finish_transaction_observed<T>(
        &self,
        commit: bool,
        observe: impl FnOnce(&dyn OwnedKVTransaction) -> T,
    ) -> Result<(OwnedTransactionSessionStatus, T)> {
        let transaction = {
            let mut inner = self.lock();
            let allowed = if commit {
                inner.status.can_commit()
            } else {
                inner.status.can_rollback()
            };
            if !allowed {
                return Err(Error::TxnClosed);
            }
            inner.status = OwnedTransactionSessionStatus::Closed;
            inner.transaction.take().ok_or(Error::TxnClosed)?
        };

        let observation = observe(&*transaction);
        let result = if commit {
            transaction.commit()
        } else {
            transaction.rollback()
        };
        let mut inner = self.lock();
        inner.status = if result.is_ok() {
            if commit {
                OwnedTransactionSessionStatus::Committed
            } else {
                OwnedTransactionSessionStatus::RolledBack
            }
        } else {
            OwnedTransactionSessionStatus::Closed
        };
        match result {
            Ok(()) => Ok((inner.status, observation)),
            Err(error) => Err(error),
        }
    }

    fn lock(&self) -> MutexGuard<'_, OwnedTransactionInner> {
        self.shared()
            .lock()
            .expect("owned transaction session mutex poisoned")
    }
}

impl OwnedTransactionSessionApi for OwnedTransactionSession {
    fn status(&self) -> OwnedTransactionSessionStatus {
        Self::status(self)
    }

    fn acquire_lease(&self) -> Result<OwnedTransactionLease> {
        Self::acquire_lease(self)
    }

    fn commit(&self) -> Result<OwnedTransactionSessionStatus> {
        Self::commit(self)
    }

    fn rollback(&self) -> Result<OwnedTransactionSessionStatus> {
        Self::rollback(self)
    }
}

impl fmt::Debug for OwnedTransactionSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OwnedTransactionSession")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

/// The only active owner allowed to advance an [`OwnedTransactionSession`].
pub struct OwnedTransactionLease {
    inner: Arc<Mutex<OwnedTransactionInner>>,
    released: bool,
}

impl OwnedTransactionLease {
    /// Execute one operation while the transaction's stream lease is active.
    pub fn with_transaction<T>(
        &self,
        operation: impl FnOnce(&mut dyn OwnedKVTransaction) -> Result<T>,
    ) -> Result<T> {
        let mut inner = self
            .inner
            .lock()
            .expect("owned transaction session mutex poisoned");
        if inner.status != OwnedTransactionSessionStatus::LeaseActive {
            return Err(Error::TxnClosed);
        }
        operation(inner.transaction.as_deref_mut().ok_or(Error::TxnClosed)?)
    }

    /// Release the active lease and record its effect on later commit/rollback.
    pub fn finish(mut self, outcome: OwnedLeaseOutcome) -> Result<OwnedTransactionSessionStatus> {
        let mut inner = self
            .inner
            .lock()
            .expect("owned transaction session mutex poisoned");
        if inner.status != OwnedTransactionSessionStatus::LeaseActive {
            self.released = true;
            return Err(Error::TxnClosed);
        }
        inner.status = OwnedTransactionSessionStatus::from(outcome);
        self.released = true;
        Ok(inner.status)
    }
}

impl Drop for OwnedTransactionLease {
    fn drop(&mut self) {
        if !self.released {
            let mut inner = self
                .inner
                .lock()
                .expect("owned transaction session mutex poisoned");
            if inner.status == OwnedTransactionSessionStatus::LeaseActive {
                inner.status = OwnedTransactionSessionStatus::MustAbort;
            }
            self.released = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::{
        OwnedKVScan, OwnedKVTransaction, OwnedKVTransactionAdapter, OwnedReadSession,
        OwnedSessionFactory, OwnedTransactionSession,
    };
    use crate::error::Result;
    use crate::kv::{memory::MemoryKV, KVTransaction};
    use crate::txn::{OwnedLeaseOutcome, OwnedReadSessionStatus, OwnedTransactionSessionStatus};
    use crate::types::{Key, TxnId, TxnMode, Value};

    #[derive(Default)]
    struct Calls {
        commits: AtomicUsize,
        rollbacks: AtomicUsize,
    }

    struct TestCursor;

    impl OwnedKVScan for TestCursor {
        fn next_entry(&mut self) -> Result<Option<(Key, Value)>> {
            Ok(None)
        }
    }

    struct TestTransaction {
        calls: Arc<Calls>,
        mode: TxnMode,
    }

    impl TestTransaction {
        fn new(calls: Arc<Calls>, mode: TxnMode) -> Self {
            Self { calls, mode }
        }
    }

    impl OwnedKVTransaction for TestTransaction {
        fn id(&self) -> TxnId {
            TxnId(7)
        }

        fn mode(&self) -> TxnMode {
            self.mode
        }

        fn get(&mut self, _key: &Key) -> Result<Option<Value>> {
            Ok(None)
        }

        fn put(&mut self, _key: Key, _value: Value) -> Result<()> {
            Ok(())
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Ok(())
        }

        fn scan_prefix(&mut self, _prefix: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
            Ok(Box::new(TestCursor))
        }

        fn scan_range(&mut self, _start: &[u8], _end: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
            Ok(Box::new(TestCursor))
        }

        fn scan_from(&mut self, _start: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
            Ok(Box::new(TestCursor))
        }

        fn commit(self: Box<Self>) -> Result<()> {
            self.calls.commits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn rollback(self: Box<Self>) -> Result<()> {
            self.calls.rollbacks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn read_session_releases_its_transaction_once_at_terminal_outcome() {
        let calls = Arc::new(Calls::default());
        let session = OwnedReadSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadOnly,
        )))
        .unwrap();

        let lease = session.acquire_lease().unwrap();
        assert_eq!(session.status(), OwnedReadSessionStatus::LeaseActive);
        assert!(session.acquire_lease().is_err());
        assert_eq!(
            lease.finish(OwnedLeaseOutcome::Exhausted).unwrap(),
            OwnedReadSessionStatus::Exhausted
        );
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 1);
        assert_eq!(session.close().unwrap(), OwnedReadSessionStatus::Exhausted);
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn exclusive_operation_preserves_state_when_promoted_to_a_shared_session() {
        let calls = Arc::new(Calls::default());
        let mut session = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadOnly,
        )));
        assert_eq!(
            session
                .with_transaction_exclusive(|txn| Ok(txn.mode()))
                .unwrap(),
            TxnMode::ReadOnly
        );
        assert!(session.shared.get().is_none());
        let other = session.clone();
        assert_eq!(other.status(), OwnedTransactionSessionStatus::Committable);
        let lease = other.acquire_lease().unwrap();
        assert!(session.with_transaction_exclusive(|_| Ok(())).is_err());
        lease.finish(OwnedLeaseOutcome::Exhausted).unwrap();
        session.rollback_exclusive().unwrap();
        assert_eq!(other.status(), OwnedTransactionSessionStatus::RolledBack);
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn panic_in_an_exclusive_operation_requires_rollback() {
        let calls = Arc::new(Calls::default());
        let mut session = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadWrite,
        )));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: Result<()> = session.with_transaction_exclusive(|_| panic!("test panic"));
        }));
        assert!(panic.is_err());
        assert_eq!(
            session.status_exclusive(),
            OwnedTransactionSessionStatus::MustAbort
        );
        assert!(session.commit().is_err());
        session.rollback_exclusive().unwrap();
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn transaction_session_blocks_commit_while_leased_then_commits_once() {
        let calls = Arc::new(Calls::default());
        let session = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadWrite,
        )));

        let lease = session.acquire_lease().unwrap();
        assert!(session.commit().is_err());
        assert_eq!(
            lease.finish(OwnedLeaseOutcome::Exhausted).unwrap(),
            OwnedTransactionSessionStatus::Committable
        );
        assert_eq!(
            session.commit().unwrap(),
            OwnedTransactionSessionStatus::Committed
        );
        assert_eq!(calls.commits.load(Ordering::SeqCst), 1);
        assert!(session.rollback().is_err());
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn cancelled_or_dropped_lease_requires_a_single_rollback() {
        let calls = Arc::new(Calls::default());
        let session = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadWrite,
        )));

        let lease = session.acquire_lease().unwrap();
        assert_eq!(
            lease.finish(OwnedLeaseOutcome::Cancelled).unwrap(),
            OwnedTransactionSessionStatus::MustAbort
        );
        assert!(session.commit().is_err());
        assert_eq!(
            session.rollback().unwrap(),
            OwnedTransactionSessionStatus::RolledBack
        );
        assert_eq!(calls.rollbacks.load(Ordering::SeqCst), 1);

        let drop_calls = Arc::new(Calls::default());
        let dropped = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            drop_calls.clone(),
            TxnMode::ReadWrite,
        )));
        drop(dropped.acquire_lease().unwrap());
        assert_eq!(dropped.status(), OwnedTransactionSessionStatus::MustAbort);
        drop(dropped);
        assert_eq!(drop_calls.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn compatibility_adapter_never_consumes_the_owned_terminal_transition() {
        let store = Arc::new(MemoryKV::new());
        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();

        session
            .with_transaction(|owned| {
                let mut compatibility = OwnedKVTransactionAdapter::new(owned);
                compatibility.put(b"adapter".to_vec(), b"value".to_vec())?;
                let rows = compatibility.scan_prefix(b"adapter")?.collect::<Vec<_>>();
                assert_eq!(rows, vec![(b"adapter".to_vec(), b"value".to_vec())]);
                assert!(compatibility.commit_self().is_err());
                Ok(())
            })
            .unwrap();

        assert_eq!(session.status(), OwnedTransactionSessionStatus::Committable);
        session.commit().unwrap();

        let read = store.begin_owned_read(Default::default()).unwrap();
        let lease = read.acquire_lease().unwrap();
        let value = lease
            .with_transaction(|transaction| transaction.get(&b"adapter".to_vec()))
            .unwrap();
        assert_eq!(value, Some(b"value".to_vec()));
        lease.finish(OwnedLeaseOutcome::Exhausted).unwrap();
    }

    #[test]
    fn commit_observer_runs_once_after_session_access_closes() {
        let calls = Arc::new(Calls::default());
        let session = OwnedTransactionSession::new(Box::new(TestTransaction::new(
            calls.clone(),
            TxnMode::ReadWrite,
        )));
        let observed = AtomicUsize::new(0);
        let lease = session.acquire_lease().unwrap();
        assert!(matches!(
            session.commit_with_observer(|_| observed.fetch_add(1, Ordering::SeqCst)),
            Err(crate::Error::TxnClosed)
        ));
        assert_eq!(observed.load(Ordering::SeqCst), 0);
        assert_eq!(session.status(), OwnedTransactionSessionStatus::LeaseActive);
        lease.finish(OwnedLeaseOutcome::Exhausted).unwrap();
        let (status, value) = session
            .commit_with_observer(|transaction| {
                observed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(session.status(), OwnedTransactionSessionStatus::Closed);
                assert!(session.with_transaction(|_| Ok(())).is_err());
                assert!(!transaction
                    .visit_pending_write_keys(&mut |_| panic!("default visitor must not visit")));
                7
            })
            .unwrap();
        assert_eq!(
            (status, value),
            (OwnedTransactionSessionStatus::Committed, 7)
        );
        assert!(session
            .commit_with_observer(|_| observed.fetch_add(1, Ordering::SeqCst))
            .is_err());
        assert_eq!(observed.load(Ordering::SeqCst), 1);
        assert_eq!(calls.commits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn rollback_observer_closes_access_and_discards_writes_once() {
        let store = Arc::new(MemoryKV::new());
        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        session
            .with_transaction(|tx| tx.put(b"discard".to_vec(), b"value".to_vec()))
            .unwrap();
        let observed = AtomicUsize::new(0);
        let (status, keys) = session
            .rollback_with_observer(|tx| {
                observed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(session.status(), OwnedTransactionSessionStatus::Closed);
                assert!(session.with_transaction(|_| Ok(())).is_err());
                let mut keys = Vec::new();
                assert!(tx.visit_pending_write_keys(&mut |key| keys.push(key.to_vec())));
                keys
            })
            .unwrap();
        assert_eq!(status, OwnedTransactionSessionStatus::RolledBack);
        assert_eq!(keys, vec![b"discard".to_vec()]);
        assert!(session
            .rollback_with_observer(|_| observed.fetch_add(1, Ordering::SeqCst))
            .is_err());
        assert_eq!(observed.load(Ordering::SeqCst), 1);
        let reader = store.begin_owned_transaction(TxnMode::ReadOnly).unwrap();
        assert_eq!(
            reader
                .with_transaction(|tx| tx.get(&b"discard".to_vec()))
                .unwrap(),
            None
        );
        reader.rollback().unwrap();
    }

    #[test]
    fn commit_observer_backend_failure_keeps_session_closed() {
        let store = Arc::new(MemoryKV::new());
        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        session
            .with_transaction(|transaction| {
                transaction.put(b"conflict".to_vec(), b"loser".to_vec())
            })
            .unwrap();
        let winner = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        winner
            .with_transaction(|transaction| {
                transaction.put(b"conflict".to_vec(), b"winner".to_vec())
            })
            .unwrap();
        winner.commit().unwrap();
        let observed = AtomicUsize::new(0);
        let result = session.commit_with_observer(|transaction| {
            observed.fetch_add(1, Ordering::SeqCst);
            let mut keys = Vec::new();
            assert!(transaction.visit_pending_write_keys(&mut |key| keys.push(key.to_vec())));
            assert_eq!(keys, vec![b"conflict".to_vec()]);
        });
        assert!(matches!(result, Err(crate::Error::TxnConflict)));
        assert_eq!(session.status(), OwnedTransactionSessionStatus::Closed);
        assert!(session.rollback().is_err());
        assert!(session
            .commit_with_observer(|_| observed.fetch_add(1, Ordering::SeqCst))
            .is_err());
        assert_eq!(observed.load(Ordering::SeqCst), 1);
        let reader = store.begin_owned_transaction(TxnMode::ReadOnly).unwrap();
        assert_eq!(
            reader
                .with_transaction(|transaction| transaction.get(&b"conflict".to_vec()))
                .unwrap(),
            Some(b"winner".to_vec())
        );
        reader.rollback().unwrap();
    }
}
