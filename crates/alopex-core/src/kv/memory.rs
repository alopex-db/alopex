//! An in-memory key-value store implementation with Write-Ahead Logging
//! and Optimistic Concurrency Control for Snapshot Isolation.

use crate::error::{Error, Result};
#[cfg(feature = "test-hooks")]
use crate::kv::hooks::{CrashOperation, CrashSimulator, CrashTiming, IoHooks};
use crate::kv::{
    visit_batch_by_entry, KVStore, KVTransaction, OwnedKVScan, OwnedKVStore, OwnedKVTransaction,
    ScanBatchEnd, ScanBatchVisitor,
};
use crate::log::wal::{WalReader, WalRecord, WalWriter};
use crate::storage::flush::write_empty_vector_segment;
use crate::storage::sstable::{SstableReader, SstableWriter};
use crate::txn::TxnManager;
use crate::types::{Key, TxnId, TxnMode, TxnState, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard};
use tracing::warn;

/// メモリ使用量の統計（バイト単位）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MemoryStats {
    /// 全体のメモリ使用量。
    pub total_bytes: usize,
    /// KV データのメモリ使用量。
    pub kv_bytes: usize,
    /// 補助インデックスのメモリ使用量。
    pub index_bytes: usize,
}

/// An in-memory key-value store.
#[derive(Clone)]
pub struct MemoryKV {
    manager: Arc<MemoryTxnManager>,
}

impl MemoryKV {
    /// Creates a new, purely transient in-memory KV store.
    pub fn new() -> Self {
        Self {
            manager: Arc::new(MemoryTxnManager::new(None, None, None)),
        }
    }

    /// Returns current in-memory usage statistics.
    pub fn memory_stats(&self) -> MemoryStats {
        self.manager.memory_stats()
    }

    /// Creates a new in-memory KV store with an optional memory limit.
    pub fn new_with_limit(limit: Option<usize>) -> Self {
        Self {
            manager: Arc::new(MemoryTxnManager::new_with_limit(limit)),
        }
    }

    /// Opens a persistent in-memory KV store from a file path.
    pub fn open(path: &Path) -> Result<Self> {
        let wal_writer = WalWriter::new(path)?;
        let sstable_path = path.with_extension("sst");
        let manager = Arc::new(MemoryTxnManager::new(
            Some(wal_writer),
            Some(path.to_path_buf()),
            Some(sstable_path),
        ));
        manager.recover()?;
        Ok(Self { manager })
    }

    /// Opens a persistent KV store with I/O hooks (test only).
    #[cfg(feature = "test-hooks")]
    pub fn open_with_io_hooks(path: &Path, hooks: Arc<dyn IoHooks>) -> Result<Self> {
        let wal_writer = WalWriter::new(path)?;
        let sstable_path = path.with_extension("sst");
        let manager = Arc::new(MemoryTxnManager::new(
            Some(wal_writer),
            Some(path.to_path_buf()),
            Some(sstable_path),
        ));
        manager.set_io_hooks(Some(hooks));
        manager.recover()?;
        Ok(Self { manager })
    }

    /// Opens a persistent KV store with crash hooks (test only).
    #[cfg(feature = "test-hooks")]
    pub fn open_with_crash_hooks(path: &Path, crash_sim: Arc<CrashSimulator>) -> Result<Self> {
        let wal_writer = WalWriter::new(path)?;
        let sstable_path = path.with_extension("sst");
        let manager = Arc::new(MemoryTxnManager::new(
            Some(wal_writer),
            Some(path.to_path_buf()),
            Some(sstable_path),
        ));
        manager.set_crash_sim(Some(crash_sim));
        manager.recover()?;
        Ok(Self { manager })
    }

    /// Flushes the in-memory data to an SSTable.
    pub fn flush(&self) -> Result<()> {
        self.manager.flush()
    }
}

impl Default for MemoryKV {
    fn default() -> Self {
        Self::new()
    }
}

impl KVStore for MemoryKV {
    type Transaction<'a> = MemoryTransaction<'a>;
    type Manager<'a> = &'a MemoryTxnManager;

    fn txn_manager(&self) -> Self::Manager<'_> {
        &self.manager
    }

    fn begin(&self, mode: TxnMode) -> Result<Self::Transaction<'_>> {
        self.manager.begin_internal(mode)
    }

    fn runtime_stats(&self) -> Option<crate::kv::RuntimeStats> {
        Some(crate::kv::RuntimeStats::Memory(self.memory_stats()))
    }

    fn set_memory_limit_bytes(&self, limit: Option<usize>) -> Result<()> {
        self.manager.set_memory_limit(limit);
        Ok(())
    }
}

impl OwnedKVStore for MemoryKV {
    fn begin_owned_kv_transaction(
        self: Arc<Self>,
        mode: TxnMode,
    ) -> Result<Box<dyn OwnedKVTransaction>> {
        Ok(Box::new(OwnedMemoryTransaction::new(
            self.manager.clone(),
            mode,
        )))
    }
}

#[derive(Clone)]
struct MemoryVersion {
    value: Option<Value>,
    version: u64,
}

#[derive(Clone, Default)]
struct MemoryHistory {
    versions: smallvec::SmallVec<[MemoryVersion; 1]>,
}

#[derive(Clone)]
struct VersionedValue {
    current: MemoryVersion,
    // Only versions selected by an active snapshot are retained, in version order.
    history: Option<Box<MemoryHistory>>,
}

impl VersionedValue {
    fn new(value: Option<Value>, version: u64) -> Self {
        Self {
            current: MemoryVersion { value, version },
            history: None,
        }
    }

    fn history(&self) -> &[MemoryVersion] {
        self.history.as_ref().map_or(&[], |h| h.versions.as_slice())
    }

    fn retain_version(&mut self, version: MemoryVersion) {
        self.history
            .get_or_insert_with(Box::default)
            .versions
            .push(version);
    }

    fn at(&self, version: u64) -> Option<&MemoryVersion> {
        if self.current.version <= version {
            Some(&self.current)
        } else {
            self.history()
                .iter()
                .rev()
                .find(|entry| entry.version <= version)
        }
    }

    fn history_bytes(&self) -> usize {
        self.history()
            .iter()
            .map(|v| 8 + v.value.as_ref().map_or(0, Vec::len))
            .sum()
    }

    // Preserve the existing current key/value accounting, and additionally charge
    // retained version identifiers, historical values, and deletion markers.
    fn memory_bytes(&self, key_len: usize) -> usize {
        let tracked_key = if !self.history().is_empty() || self.current.value.is_none() {
            key_len
        } else {
            0
        };
        key_len
            + self.current.value.as_ref().map_or(8, Vec::len)
            + self.history_bytes()
            + tracked_key
    }
}

#[derive(Default)]
struct MemorySnapshots {
    active: BTreeMap<u64, usize>,
    history_keys: BTreeSet<Key>,
}

impl MemorySnapshots {
    fn needs(&self, version: u64, next: u64) -> bool {
        self.active.range(version..next).next().is_some()
    }

    fn needs_deletion(&self, version: u64) -> bool {
        self.active.range(..version).next().is_some()
    }
}

struct MemorySnapshot {
    state: Arc<MemorySharedState>,
    version: u64,
    generation: u64,
    registered: bool,
}

impl MemorySnapshot {
    fn new(state: Arc<MemorySharedState>) -> Self {
        // Pair the version and registration atomically with respect to commits.
        let data = state.data.read().unwrap();
        let version = state.commit_version.load(Ordering::Acquire);
        let generation = state.generation.load(Ordering::Acquire);
        *state
            .snapshots
            .lock()
            .unwrap()
            .active
            .entry(version)
            .or_default() += 1;
        drop(data);
        Self {
            state,
            version,
            generation,
            registered: true,
        }
    }

    fn is_current(&self) -> bool {
        self.generation == self.state.generation.load(Ordering::Acquire)
    }

    fn unregister(&mut self, snapshots: &mut MemorySnapshots) -> bool {
        if !self.registered {
            return false;
        }
        self.registered = false;
        if !self.is_current() {
            return false; // An administrative reset already released this generation.
        }
        let count = snapshots
            .active
            .get_mut(&self.version)
            .expect("registered snapshot");
        *count -= 1;
        if *count == 0 {
            snapshots.active.remove(&self.version);
        } else {
            return false; // Other transactions still select exactly the same versions.
        }
        true
    }

    fn release_locked(
        &mut self,
        data: &mut BTreeMap<Key, VersionedValue>,
        snapshots: &mut MemorySnapshots,
    ) {
        if !self.unregister(snapshots) || snapshots.history_keys.is_empty() {
            return;
        }
        let mut released = 0;
        // Visit changed keys only; transaction end never copies or scans the DB.
        let keys = std::mem::take(&mut snapshots.history_keys);
        for key in keys {
            let entry = data.get_mut(&key).expect("history key exists");
            let before = entry.memory_bytes(key.len());
            if let Some(history) = &mut entry.history {
                let versions = &mut history.versions;
                let mut retained = 0;
                for index in 0..versions.len() {
                    let next = versions
                        .get(index + 1)
                        .map_or(entry.current.version, |v| v.version);
                    if snapshots.needs(versions[index].version, next) {
                        versions.swap(retained, index);
                        retained += 1;
                    }
                }
                versions.truncate(retained);
                if retained == 0 {
                    entry.history = None;
                }
            }
            if entry.current.value.is_none() && !snapshots.needs_deletion(entry.current.version) {
                debug_assert!(entry.history().is_empty());
                data.remove(&key);
                released += before;
            } else {
                released += before - entry.memory_bytes(key.len());
                if !entry.history().is_empty() || entry.current.value.is_none() {
                    snapshots.history_keys.insert(key);
                }
            }
        }
        self.state
            .current_memory
            .fetch_sub(released, Ordering::Relaxed);
    }
}

impl Drop for MemorySnapshot {
    fn drop(&mut self) {
        if self.registered && self.is_current() {
            let state = self.state.clone();
            {
                let mut snapshots = state.snapshots.lock().unwrap();
                if snapshots.history_keys.is_empty() {
                    self.unregister(&mut snapshots);
                    return;
                }
            }
            let mut data = state.data.write().unwrap();
            let mut snapshots = state.snapshots.lock().unwrap();
            self.release_locked(&mut data, &mut snapshots);
        }
    }
}

/// The underlying shared state for the in-memory store.
struct MemorySharedState {
    /// The main data store, mapping keys to versioned values.
    data: RwLock<BTreeMap<Key, VersionedValue>>,
    // Lock order is always data, then snapshots.
    snapshots: Mutex<MemorySnapshots>,
    /// The next transaction ID to be allocated.
    next_txn_id: AtomicU64,
    /// The current commit version of the database. Incremented on every successful commit.
    commit_version: AtomicU64,
    /// Administrative reset identity; transaction versions can restart at zero.
    generation: AtomicU64,
    /// The WAL writer. If None, the store is transient.
    wal_writer: Option<RwLock<WalWriter>>,
    /// Optional WAL path for replay on reopen.
    wal_path: Option<PathBuf>,
    /// Optional SSTable reader for read-through.
    sstable: RwLock<Option<SstableReader>>,
    /// Optional SSTable path for flush/reopen.
    sstable_path: Option<PathBuf>,
    /// Optional memory upper limit (bytes) for in-memory mode。
    memory_limit: RwLock<Option<usize>>,
    /// Current memory consumption (bytes) tracked across operations。
    current_memory: AtomicUsize,
    /// Safe snapshot gate for owned incremental cursors.  It prevents writers from replacing
    /// the map while a cursor owns its stable read view, without self-referential lock guards.
    owned_snapshot_gate: Arc<OwnedSnapshotGate>,
    #[cfg(feature = "test-hooks")]
    /// Optional I/O hooks for fault injection (test only).
    io_hooks: RwLock<Option<Arc<dyn IoHooks>>>,
    #[cfg(feature = "test-hooks")]
    /// Optional crash simulator for test-only crash points.
    crash_sim: RwLock<Option<Arc<CrashSimulator>>>,
}

#[derive(Default)]
struct OwnedSnapshotGate {
    state: Mutex<OwnedSnapshotGateState>,
    changed: Condvar,
}

#[derive(Default)]
struct OwnedSnapshotGateState {
    readers: usize,
    writer: bool,
    generation: u64,
}

impl OwnedSnapshotGate {
    fn reset(&self) {
        let mut state = self
            .state
            .lock()
            .expect("owned snapshot gate mutex poisoned");
        state.generation += 1;
        state.readers = 0;
        state.writer = false;
        self.changed.notify_all();
    }

    fn acquire_reader(self: &Arc<Self>, generation: u64) -> OwnedSnapshotReader {
        let mut state = self
            .state
            .lock()
            .expect("owned snapshot gate mutex poisoned");
        while state.generation == generation && state.writer {
            state = self
                .changed
                .wait(state)
                .expect("owned snapshot gate mutex poisoned");
        }
        let released = state.generation != generation;
        if !released {
            state.readers = state.readers.saturating_add(1);
        }
        OwnedSnapshotReader {
            gate: self.clone(),
            generation,
            released,
        }
    }

    fn acquire_writer(self: &Arc<Self>, expected_generation: Option<u64>) -> OwnedSnapshotWriter {
        let mut state = self
            .state
            .lock()
            .expect("owned snapshot gate mutex poisoned");
        let generation = expected_generation.unwrap_or(state.generation);
        while state.generation == generation && (state.writer || state.readers != 0) {
            state = self
                .changed
                .wait(state)
                .expect("owned snapshot gate mutex poisoned");
        }
        let released = state.generation != generation;
        if !released {
            state.writer = true;
        }
        OwnedSnapshotWriter {
            gate: self.clone(),
            generation,
            released,
        }
    }
}

struct OwnedSnapshotReader {
    gate: Arc<OwnedSnapshotGate>,
    generation: u64,
    released: bool,
}

impl Drop for OwnedSnapshotReader {
    fn drop(&mut self) {
        if !self.released {
            let mut state = self
                .gate
                .state
                .lock()
                .expect("owned snapshot gate mutex poisoned");
            if state.generation == self.generation {
                state.readers = state.readers.saturating_sub(1);
            }
            self.released = true;
            self.gate.changed.notify_all();
        }
    }
}

struct OwnedSnapshotWriter {
    gate: Arc<OwnedSnapshotGate>,
    generation: u64,
    released: bool,
}

impl Drop for OwnedSnapshotWriter {
    fn drop(&mut self) {
        if !self.released {
            let mut state = self
                .gate
                .state
                .lock()
                .expect("owned snapshot gate mutex poisoned");
            if state.generation == self.generation {
                state.writer = false;
            }
            self.released = true;
            self.gate.changed.notify_all();
        }
    }
}

impl MemorySharedState {
    /// Check whether adding `additional` bytes would exceed the memory limit.
    fn check_memory_limit(&self, additional: usize) -> Result<()> {
        if let Some(limit) = *self.memory_limit.read().unwrap() {
            let current = self.current_memory.load(Ordering::Relaxed);
            let requested = current.saturating_add(additional);
            if requested > limit {
                return Err(Error::MemoryLimitExceeded { limit, requested });
            }
        }
        Ok(())
    }

    /// Return current memory usage statistics.
    fn memory_stats(&self) -> MemoryStats {
        let kv_bytes = self.current_memory.load(Ordering::Relaxed);
        MemoryStats {
            total_bytes: kv_bytes,
            kv_bytes,
            index_bytes: 0,
        }
    }

    /// Recompute tracked memory usage from existing data (used after recovery).
    fn recompute_current_memory(&self) {
        let data = self.data.read().unwrap();
        let mut total = 0usize;
        for (k, v) in data.iter() {
            total = total.saturating_add(v.memory_bytes(k.len()));
        }
        self.current_memory.store(total, Ordering::Relaxed);
    }
}

/// A transaction manager backed by an in-memory map and optional WAL.
pub struct MemoryTxnManager {
    state: Arc<MemorySharedState>,
}

impl MemoryTxnManager {
    fn new_with_params(
        wal_writer: Option<WalWriter>,
        wal_path: Option<PathBuf>,
        sstable_path: Option<PathBuf>,
        memory_limit: Option<usize>,
    ) -> Self {
        Self {
            state: Arc::new(MemorySharedState {
                data: RwLock::new(BTreeMap::new()),
                snapshots: Mutex::new(MemorySnapshots::default()),
                next_txn_id: AtomicU64::new(1),
                commit_version: AtomicU64::new(0),
                generation: AtomicU64::new(0),
                wal_writer: wal_writer.map(RwLock::new),
                wal_path,
                sstable: RwLock::new(None),
                sstable_path,
                memory_limit: RwLock::new(memory_limit),
                current_memory: AtomicUsize::new(0),
                owned_snapshot_gate: Arc::new(OwnedSnapshotGate::default()),
                #[cfg(feature = "test-hooks")]
                io_hooks: RwLock::new(None),
                #[cfg(feature = "test-hooks")]
                crash_sim: RwLock::new(None),
            }),
        }
    }

    fn new(
        wal_writer: Option<WalWriter>,
        wal_path: Option<PathBuf>,
        sstable_path: Option<PathBuf>,
    ) -> Self {
        Self::new_with_params(wal_writer, wal_path, sstable_path, None)
    }

    /// Creates an in-memory manager with an optional memory limit.
    pub fn new_with_limit(limit: Option<usize>) -> Self {
        Self::new_with_params(None, None, None, limit)
    }

    #[cfg(feature = "test-hooks")]
    fn set_io_hooks(&self, hooks: Option<Arc<dyn IoHooks>>) {
        let mut guard = self.state.io_hooks.write().unwrap();
        *guard = hooks;
    }

    #[cfg(feature = "test-hooks")]
    fn set_crash_sim(&self, crash_sim: Option<Arc<CrashSimulator>>) {
        let mut guard = self.state.crash_sim.write().unwrap();
        *guard = crash_sim;
    }

    #[cfg(feature = "test-hooks")]
    fn io_hooks(&self) -> Option<Arc<dyn IoHooks>> {
        self.state.io_hooks.read().unwrap().clone()
    }

    #[cfg(feature = "test-hooks")]
    fn crash_sim(&self) -> Option<Arc<CrashSimulator>> {
        self.state.crash_sim.read().unwrap().clone()
    }

    /// Returns current memory usage statistics.
    pub fn memory_stats(&self) -> MemoryStats {
        self.state.memory_stats()
    }

    /// Update the configured memory limit at runtime.
    pub fn set_memory_limit(&self, limit: Option<usize>) {
        let mut guard = self.state.memory_limit.write().unwrap();
        *guard = limit;
    }

    /// Returns the currently configured memory limit in bytes, if any.
    pub fn memory_limit(&self) -> Option<usize> {
        *self.state.memory_limit.read().unwrap()
    }

    /// Returns a snapshot clone of all key/value pairs.
    pub fn snapshot(&self) -> Vec<(Key, Value)> {
        let data = self.state.data.read().unwrap();
        data.iter()
            .filter_map(|(k, v)| v.current.value.as_ref().map(|v| (k.clone(), v.clone())))
            .collect()
    }

    /// Administratively reset all data and memory accounting.
    /// Existing transactions and owned cursors subsequently return `TxnClosed`.
    /// Use transactional deletes when readers must retain their snapshots.
    pub fn clear_all(&self) {
        let mut data = self.state.data.write().unwrap();
        let mut snapshots = self.state.snapshots.lock().unwrap();
        self.state.generation.fetch_add(1, Ordering::AcqRel);
        data.clear();
        snapshots.active.clear();
        snapshots.history_keys.clear();
        self.state.owned_snapshot_gate.reset();
        self.state.current_memory.store(0, Ordering::Relaxed);
        self.state.commit_version.store(0, Ordering::Relaxed);
    }

    /// Runs compaction if it can fit within the configured memory limit.
    /// Returns Ok(true) when compaction executed, Ok(false) when skipped.
    pub fn compact_with_limit<F>(
        &self,
        input_bytes: usize,
        output_bytes: usize,
        run: F,
    ) -> Result<bool>
    where
        F: FnOnce() -> Result<()>,
    {
        if let Some(limit) = *self.state.memory_limit.read().unwrap() {
            let current = self.state.current_memory.load(Ordering::Relaxed);
            // predicted usage after compaction: current - input + output (clamped at 0)
            let prospective = current
                .saturating_sub(input_bytes)
                .saturating_add(output_bytes);
            if prospective > limit {
                warn!(
                    limit,
                    requested = prospective,
                    "compaction skipped due to memory limit"
                );
                return Ok(false);
            }
        }

        run()?;

        // Update tracked memory to reflect compaction result.
        let current = self.state.current_memory.load(Ordering::Relaxed);
        let new_usage = current
            .saturating_sub(input_bytes)
            .saturating_add(output_bytes);
        self.state
            .current_memory
            .store(new_usage, Ordering::Relaxed);
        Ok(true)
    }

    #[cfg(feature = "test-hooks")]
    fn trigger_crash(&self, operation: CrashOperation, timing: CrashTiming) {
        if let Some(sim) = self.crash_sim() {
            sim.check_crash(operation, timing);
        }
    }

    #[cfg(feature = "test-hooks")]
    fn notify_wal_hooks(&self, data: &[u8], timing: CrashTiming) -> Result<()> {
        match timing {
            CrashTiming::Before => {
                self.trigger_crash(CrashOperation::WalWrite, CrashTiming::Before);
                if let Some(hooks) = self.io_hooks() {
                    hooks.before_wal_write(data).map_err(Error::Io)?;
                    hooks.before_fsync().map_err(Error::Io)?;
                }
                self.trigger_crash(CrashOperation::WalFsync, CrashTiming::Before);
            }
            CrashTiming::During => {
                self.trigger_crash(CrashOperation::WalWrite, CrashTiming::During);
                self.trigger_crash(CrashOperation::WalFsync, CrashTiming::During);
            }
            CrashTiming::After => {
                self.trigger_crash(CrashOperation::WalWrite, CrashTiming::After);
                self.trigger_crash(CrashOperation::WalFsync, CrashTiming::After);
                if let Some(hooks) = self.io_hooks() {
                    hooks.after_wal_write(data).map_err(Error::Io)?;
                    hooks.after_fsync().map_err(Error::Io)?;
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "test-hooks")]
    fn notify_compaction(&self, timing: CrashTiming) {
        self.trigger_crash(CrashOperation::Compaction, timing);
        if let Some(hooks) = self.io_hooks() {
            match timing {
                CrashTiming::Before => hooks.on_compaction_start(),
                CrashTiming::After => hooks.on_compaction_end(),
                CrashTiming::During => {}
            }
        }
    }

    fn append_wal_record(&self, wal: &mut WalWriter, record: &WalRecord) -> Result<()> {
        #[cfg(feature = "test-hooks")]
        {
            let data =
                bincode::serialize(record).map_err(|e| Error::Io(std::io::Error::other(e)))?;
            self.notify_wal_hooks(&data, CrashTiming::Before)?;
            self.notify_wal_hooks(&data, CrashTiming::During)?;
            wal.append(record)?;
            self.notify_wal_hooks(&data, CrashTiming::After)?;
            Ok(())
        }

        #[cfg(not(feature = "test-hooks"))]
        {
            wal.append(record)
        }
    }

    fn write_wal(&self, txn_id: TxnId, writes: &BTreeMap<Key, Option<Value>>) -> Result<()> {
        if let Some(wal_lock) = &self.state.wal_writer {
            let mut wal = wal_lock.write().unwrap();
            self.append_wal_record(&mut wal, &WalRecord::Begin(txn_id))?;
            for (key, value) in writes {
                let record = match value {
                    Some(v) => WalRecord::Put(txn_id, key.clone(), v.clone()),
                    None => WalRecord::Delete(txn_id, key.clone()),
                };
                self.append_wal_record(&mut wal, &record)?;
            }
            self.append_wal_record(&mut wal, &WalRecord::Commit(txn_id))?;
            // Durability point: fsync once at the commit boundary so the whole
            // transaction (Begin..Commit) reaches stable storage together. The
            // commit is only acknowledged after this returns (CORE-5.1).
            wal.sync()?;
        }
        Ok(())
    }

    /// In-memory compaction entrypoint that rebuilds the map while honoring memory limits.
    pub fn compact_in_memory(&self) -> Result<bool> {
        #[cfg(feature = "test-hooks")]
        self.notify_compaction(CrashTiming::Before);

        let snapshot_bytes = {
            let data = self.state.data.read().unwrap();
            let mut bytes = 0usize;
            for (k, v) in data.iter() {
                bytes = bytes.saturating_add(v.memory_bytes(k.len()));
            }
            bytes
        };

        let executed = self.compact_with_limit(snapshot_bytes, snapshot_bytes, || {
            let _snapshot_writer = self.state.owned_snapshot_gate.acquire_writer(None);
            let mut data = self.state.data.write().unwrap();
            let mut rebuilt = BTreeMap::new();
            for (k, v) in data.iter() {
                rebuilt.insert(k.clone(), v.clone());
            }

            #[cfg(feature = "test-hooks")]
            self.notify_compaction(CrashTiming::During);

            *data = rebuilt;
            Ok(())
        })?;

        #[cfg(feature = "test-hooks")]
        self.notify_compaction(CrashTiming::After);

        Ok(executed)
    }

    /// Flushes the current in-memory data to an SSTable file.
    pub fn flush(&self) -> Result<()> {
        let Some(path) = self.state.sstable_path.as_ref() else {
            return Ok(());
        };

        #[cfg(feature = "test-hooks")]
        self.notify_compaction(CrashTiming::Before);

        let data = self.state.data.read().unwrap();
        let mut writer = SstableWriter::create(path)?;
        for (key, entry) in data.iter() {
            let Some(value) = &entry.current.value else {
                continue;
            };
            #[cfg(feature = "test-hooks")]
            {
                let mut record = Vec::with_capacity(key.len() + value.len());
                record.extend_from_slice(key);
                record.extend_from_slice(value);
                self.trigger_crash(CrashOperation::SstWrite, CrashTiming::Before);
                if let Some(hooks) = self.io_hooks() {
                    hooks.before_sst_write(&record).map_err(Error::Io)?;
                }
                self.trigger_crash(CrashOperation::SstWrite, CrashTiming::During);
            }

            writer.append(key, value)?;

            #[cfg(feature = "test-hooks")]
            self.trigger_crash(CrashOperation::SstWrite, CrashTiming::After);
        }
        drop(data);

        #[cfg(feature = "test-hooks")]
        self.trigger_crash(CrashOperation::SstFinalize, CrashTiming::Before);
        let _footer = writer.finish()?;
        #[cfg(feature = "test-hooks")]
        self.trigger_crash(CrashOperation::SstFinalize, CrashTiming::After);
        let reader = SstableReader::open(path)?;
        // Also emit a placeholder vector segment alongside SSTable for future vector recovery.
        let vec_path = path.with_extension("vec");
        write_empty_vector_segment(&vec_path)?;

        let mut slot = self.state.sstable.write().unwrap();
        *slot = Some(reader);

        #[cfg(feature = "test-hooks")]
        self.notify_compaction(CrashTiming::After);
        Ok(())
    }

    /// Replays the WAL to restore the state of the in-memory map.
    fn replay(&self) -> Result<()> {
        let path = match &self.state.wal_path {
            Some(p) => p,
            None => return Ok(()),
        };
        if !path.exists() || std::fs::metadata(path)?.len() == 0 {
            return Ok(());
        }

        let _snapshot_writer = self.state.owned_snapshot_gate.acquire_writer(None);
        let mut data = self.state.data.write().unwrap();
        let mut max_txn_id = 0;
        let mut max_version = self.state.commit_version.load(Ordering::Acquire);
        let reader = WalReader::new(path)?;
        let mut pending_txns: HashMap<TxnId, Vec<(Key, Option<Value>)>> = HashMap::new();

        for record_result in reader {
            match record_result? {
                WalRecord::Begin(txn_id) => {
                    max_txn_id = max_txn_id.max(txn_id.0);
                    pending_txns.entry(txn_id).or_default();
                }
                WalRecord::Put(txn_id, key, value) => {
                    max_txn_id = max_txn_id.max(txn_id.0);
                    pending_txns
                        .entry(txn_id)
                        .or_default()
                        .push((key, Some(value)));
                }
                WalRecord::Delete(txn_id, key) => {
                    max_txn_id = max_txn_id.max(txn_id.0);
                    pending_txns.entry(txn_id).or_default().push((key, None));
                }
                WalRecord::Commit(txn_id) => {
                    if let Some(writes) = pending_txns.remove(&txn_id) {
                        max_version += 1;
                        for (key, value) in writes {
                            if let Some(v) = value {
                                data.insert(key, VersionedValue::new(Some(v), max_version));
                            } else {
                                data.remove(&key);
                            }
                        }
                    }
                }
            }
        }

        self.state
            .next_txn_id
            .store(max_txn_id + 1, Ordering::SeqCst);
        self.state
            .commit_version
            .store(max_version, Ordering::SeqCst);
        Ok(())
    }

    fn load_sstable(&self) -> Result<()> {
        let path = match &self.state.sstable_path {
            Some(p) => p,
            None => return Ok(()),
        };
        if !path.exists() {
            return Ok(());
        }

        let mut reader = match SstableReader::open(path) {
            Ok(reader) => reader,
            // Crash-recovery tolerance: a truncated or corrupt SSTable means the
            // durable segment was torn by a crash and its contents are
            // unrecoverable. Discard the unreadable segment and continue recovery
            // from the WAL — this mirrors `WalReader`'s torn-tail handling. Only
            // corruption signatures are tolerated; genuine I/O faults still
            // propagate so real failures are not masked.
            Err(e @ (Error::InvalidFormat(_) | Error::ChecksumMismatch)) => {
                warn!(
                    path = %path.display(),
                    error = %e,
                    "discarding unreadable SSTable during recovery; replaying WAL only"
                );
                return Ok(());
            }
            Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::UnexpectedEof => {
                warn!(
                    path = %path.display(),
                    "discarding truncated SSTable during recovery; replaying WAL only"
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let mut data = self.state.data.write().unwrap();
        let mut version = self.state.commit_version.load(Ordering::Acquire);

        let keys: Vec<Key> = reader
            .index()
            .iter()
            .map(|entry| entry.key.clone())
            .collect();

        for key in keys {
            if let Some(value) = reader.get(&key)? {
                version += 1;
                data.insert(key, VersionedValue::new(Some(value), version));
            }
        }

        self.state.commit_version.store(version, Ordering::SeqCst);
        let mut slot = self.state.sstable.write().unwrap();
        *slot = Some(reader);
        Ok(())
    }

    /// Loads SSTable then replays WAL to restore state.
    fn recover(&self) -> Result<()> {
        self.load_sstable()?;
        self.replay()?;
        self.state.recompute_current_memory();
        Ok(())
    }

    fn begin_internal(&self, mode: TxnMode) -> Result<MemoryTransaction<'_>> {
        let txn_id = self.state.next_txn_id.fetch_add(1, Ordering::SeqCst);
        let snapshot = MemorySnapshot::new(self.state.clone());
        Ok(MemoryTransaction::new(self, TxnId(txn_id), mode, snapshot))
    }

    fn commit_pending(
        &self,
        id: TxnId,
        start_version: u64,
        writes: &mut BTreeMap<Key, Option<Value>>,
        read_set: &HashMap<Key, u64>,
        snapshot: &mut Option<MemorySnapshot>,
    ) -> Result<()> {
        let generation = snapshot.as_ref().ok_or(Error::TxnClosed)?.generation;
        let _snapshot_writer = self
            .state
            .owned_snapshot_gate
            .acquire_writer(Some(generation));
        let mut data = self.state.data.write().unwrap();
        let mut snapshots = self.state.snapshots.lock().unwrap();
        if !snapshot.as_ref().is_some_and(MemorySnapshot::is_current) {
            return Err(Error::TxnClosed);
        }
        for key in read_set.keys().chain(writes.keys()) {
            if data
                .get(key)
                .is_some_and(|v| v.current.version > start_version)
            {
                return Err(Error::TxnConflict);
            }
        }
        // This transaction is terminal even if persistence fails. It must not
        // retain its own pre-write versions or make an ordinary replacement
        // require enough capacity for two copies of the value.
        if let Some(snapshot) = snapshot.as_mut() {
            snapshot.release_locked(&mut data, &mut snapshots);
        }
        let commit_version = self.state.commit_version.load(Ordering::Acquire) + 1;
        let mut prospective = self.state.current_memory.load(Ordering::Relaxed);
        for (key, value) in writes.iter() {
            let existing = data.get(key);
            if let Some(entry) = existing {
                prospective -= entry.memory_bytes(key.len());
            }
            if value.is_none() && !snapshots.needs_deletion(commit_version) {
                continue;
            }
            let mut size = key.len() + value.as_ref().map_or(8, Vec::len);
            let mut tracks_history = value.is_none();
            if let Some(entry) = existing {
                size += entry.history_bytes();
                tracks_history |= !entry.history().is_empty();
                if snapshots.needs(entry.current.version, commit_version) {
                    size += 8 + entry.current.value.as_ref().map_or(0, Vec::len);
                    tracks_history = true;
                }
            }
            if tracks_history {
                size += key.len(); // The reclamation index owns its own key.
            }
            prospective = prospective.saturating_add(size);
        }
        let current = self.state.current_memory.load(Ordering::Relaxed);
        if prospective > current {
            self.state.check_memory_limit(prospective - current)?;
        }
        self.write_wal(id, writes)?;
        for (key, value) in std::mem::take(writes) {
            let old = data.remove(&key);
            snapshots.history_keys.remove(&key);
            if value.is_none() && !snapshots.needs_deletion(commit_version) {
                continue;
            }
            let mut entry = VersionedValue::new(value, commit_version);
            if let Some(old) = old {
                entry.history = old.history;
                if snapshots.needs(old.current.version, commit_version) {
                    entry.retain_version(old.current);
                }
            }
            if !entry.history().is_empty() || entry.current.value.is_none() {
                snapshots.history_keys.insert(key.clone());
            }
            data.insert(key, entry);
        }
        self.state
            .current_memory
            .store(prospective, Ordering::Relaxed);
        self.state
            .commit_version
            .store(commit_version, Ordering::Release);
        Ok(())
    }
}

impl<'a> TxnManager<'a, MemoryTransaction<'a>> for &'a MemoryTxnManager {
    fn begin(&'a self, mode: TxnMode) -> Result<MemoryTransaction<'a>> {
        self.begin_internal(mode)
    }

    fn commit(&'a self, mut txn: MemoryTransaction<'a>) -> Result<()> {
        txn.ensure_active()?;
        if txn.mode == TxnMode::ReadOnly || txn.writes.is_empty() {
            txn.state = TxnState::Committed;
            return Ok(());
        }

        self.commit_pending(
            txn.id,
            txn.start_version,
            &mut txn.writes,
            &txn.read_set,
            &mut txn.snapshot,
        )?;

        txn.state = TxnState::Committed;
        Ok(())
    }

    fn rollback(&'a self, mut txn: MemoryTransaction<'a>) -> Result<()> {
        txn.ensure_active()?;
        txn.state = TxnState::RolledBack;
        Ok(())
    }
}

/// An in-memory transaction that enforces snapshot isolation.
pub struct MemoryTransaction<'a> {
    manager: &'a MemoryTxnManager,
    id: TxnId,
    mode: TxnMode,
    state: TxnState,
    start_version: u64,
    snapshot: Option<MemorySnapshot>,
    writes: BTreeMap<Key, Option<Value>>,
    journal_before: BTreeMap<Key, Option<Value>>,
    read_set: HashMap<Key, u64>,
}

impl<'a> MemoryTransaction<'a> {
    fn new(
        manager: &'a MemoryTxnManager,
        id: TxnId,
        mode: TxnMode,
        snapshot: MemorySnapshot,
    ) -> Self {
        Self {
            manager,
            id,
            mode,
            state: TxnState::Active,
            start_version: snapshot.version,
            snapshot: Some(snapshot),
            writes: BTreeMap::new(),
            journal_before: BTreeMap::new(),
            read_set: HashMap::new(),
        }
    }

    fn ensure_active(&self) -> Result<()> {
        if self.state != TxnState::Active
            || !self
                .snapshot
                .as_ref()
                .is_some_and(MemorySnapshot::is_current)
        {
            return Err(Error::TxnClosed);
        }
        Ok(())
    }

    fn record_journal_before_write(&mut self, key: &Key) -> Result<()> {
        if !self.journal_before.contains_key(key) {
            let before = self.get(key)?;
            self.journal_before.insert(key.clone(), before);
        }
        Ok(())
    }

    /// トランザクションを消費せずにロールバックする。
    pub(crate) fn rollback_in_place(&mut self) -> Result<()> {
        self.ensure_active()?;
        self.state = TxnState::RolledBack;
        self.snapshot.take();
        Ok(())
    }

    fn scan_range_internal(&mut self, start: &[u8], end: &[u8]) -> Result<MergedScanIter<'_>> {
        let start_vec = start.to_vec();
        let end_vec = end.to_vec();
        let data_guard = self.manager.state.data.read().unwrap();
        self.ensure_active()?;
        let data_ptr: *const BTreeMap<Key, VersionedValue> = &*data_guard;
        let data_iter = unsafe {
            // Safety: data_guard keeps the map alive for the lifetime of the iterator.
            (&*data_ptr).range((Included(start_vec.clone()), Excluded(end_vec.clone())))
        };
        let write_iter = self
            .writes
            .range((Included(start_vec.clone()), Excluded(end_vec.clone())));

        Ok(MergedScanIter::new(
            data_guard,
            data_iter,
            write_iter,
            None,
            Some(end_vec),
            self.start_version,
            self.mode != TxnMode::ReadOnly,
            &mut self.read_set,
        ))
    }

    fn scan_prefix_internal(&mut self, prefix: &[u8]) -> Result<MergedScanIter<'_>> {
        let prefix_vec = prefix.to_vec();
        let data_guard = self.manager.state.data.read().unwrap();
        self.ensure_active()?;
        let data_ptr: *const BTreeMap<Key, VersionedValue> = &*data_guard;
        let data_iter = unsafe {
            // Safety: data_guard keeps the map alive for the lifetime of the iterator.
            (&*data_ptr).range(prefix_vec.clone()..)
        };
        let write_iter = self.writes.range(prefix_vec.clone()..);
        Ok(MergedScanIter::new(
            data_guard,
            data_iter,
            write_iter,
            Some(prefix_vec),
            None,
            self.start_version,
            self.mode != TxnMode::ReadOnly,
            &mut self.read_set,
        ))
    }

    fn scan_from_internal(&mut self, start: &[u8]) -> Result<MergedScanIter<'_>> {
        let start_vec = start.to_vec();
        let data_guard = self.manager.state.data.read().unwrap();
        self.ensure_active()?;
        let data_ptr: *const BTreeMap<Key, VersionedValue> = &*data_guard;
        let data_iter = unsafe {
            // Safety: data_guard keeps the map alive for the lifetime of the iterator.
            (&*data_ptr).range(start_vec.clone()..)
        };
        let write_iter = self.writes.range(start_vec..);
        Ok(MergedScanIter::new(
            data_guard,
            data_iter,
            write_iter,
            None,
            None,
            self.start_version,
            self.mode != TxnMode::ReadOnly,
            &mut self.read_set,
        ))
    }
}

impl<'a> KVTransaction<'a> for MemoryTransaction<'a> {
    fn id(&self) -> TxnId {
        self.id
    }

    fn mode(&self) -> TxnMode {
        self.mode
    }

    fn visit_entries(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        self.ensure_active()
            .map_err(crate::kv::VisitError::Storage)?;
        use crate::kv::{VisitError, VisitFlow, VisitSelection};
        if let VisitSelection::Point(key) = selection {
            if let Some(staged) = self.writes.get(key) {
                return match staged {
                    Some(value) => visitor(key, include_value.then_some(value.as_slice())),
                    None => Ok(VisitFlow::Continue(())),
                };
            }
        }
        if self.mode != TxnMode::ReadOnly {
            // Observing a committed key can grow the retained conflict set.
            return Err(VisitError::Unsupported);
        }
        let data = self.manager.state.data.read().unwrap();
        self.ensure_active().map_err(VisitError::Storage)?;
        let mut visit = |key: &[u8], entry: &VersionedValue| match entry
            .at(self.start_version)
            .and_then(|version| version.value.as_deref())
        {
            Some(value) => visitor(key, include_value.then_some(value)),
            None => Ok(VisitFlow::Continue(())),
        };
        match selection {
            VisitSelection::Point(key) => {
                if let Some(entry) = data.get(key) {
                    return visit(key, entry);
                }
            }
            VisitSelection::Range(start, end) if start < end => {
                for (key, entry) in data.range::<[u8], _>((Included(start), Excluded(end))) {
                    if visit(key, entry)?.is_break() {
                        return Ok(VisitFlow::Break(()));
                    }
                }
            }
            VisitSelection::Range(_, _) => {}
        }
        Ok(VisitFlow::Continue(()))
    }

    fn get(&mut self, key: &Key) -> Result<Option<Value>> {
        self.ensure_active()?;

        if let Some(value) = self.writes.get(key) {
            return Ok(value.clone());
        }

        let data = self.manager.state.data.read().unwrap();
        self.ensure_active()?;
        let visible = data.get(key).and_then(|entry| entry.at(self.start_version));
        if self.mode != TxnMode::ReadOnly {
            self.read_set
                .insert(key.clone(), visible.map_or(0, |v| v.version));
        }
        Ok(visible.and_then(|v| v.value.clone()))
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.ensure_active()?;
        if self.mode == TxnMode::ReadOnly {
            return Err(Error::TxnReadOnly);
        }
        self.record_journal_before_write(&key)?;
        self.writes.insert(key, Some(value));
        Ok(())
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        self.ensure_active()?;
        if self.mode == TxnMode::ReadOnly {
            return Err(Error::TxnReadOnly);
        }
        self.record_journal_before_write(&key)?;
        self.writes.insert(key, None);
        Ok(())
    }

    fn scan_prefix(
        &mut self,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.ensure_active()?;
        let iter = self
            .scan_prefix_internal(prefix)?
            .filter_map(|(k, v)| v.map(|val| (k, val)));
        Ok(Box::new(iter))
    }

    fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.ensure_active()?;
        let iter = self
            .scan_range_internal(start, end)?
            .filter_map(|(k, v)| v.map(|val| (k, val)));
        Ok(Box::new(iter))
    }

    fn scan_from(&mut self, start: &[u8]) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        self.ensure_active()?;
        let iter = self
            .scan_from_internal(start)?
            .filter_map(|(key, value)| value.map(|value| (key, value)));
        Ok(Box::new(iter))
    }

    fn journal_pending_writes(&self) -> Option<Vec<super::JournalPendingWrite>> {
        Some(
            self.writes
                .iter()
                .map(|(key, after)| {
                    (
                        key.clone(),
                        self.journal_before.get(key).cloned().flatten(),
                        after.clone(),
                    )
                })
                .collect(),
        )
    }

    fn visit_pending_write_keys(&self, visitor: &mut dyn FnMut(&[u8])) -> bool {
        for key in self.writes.keys() {
            visitor(key);
        }
        true
    }

    fn commit_self(mut self) -> Result<()> {
        self.ensure_active()?;
        if self.mode == TxnMode::ReadOnly || self.writes.is_empty() {
            self.state = TxnState::Committed;
            return Ok(());
        }

        self.manager.commit_pending(
            self.id,
            self.start_version,
            &mut self.writes,
            &self.read_set,
            &mut self.snapshot,
        )?;

        self.state = TxnState::Committed;
        Ok(())
    }

    fn rollback_self(mut self) -> Result<()> {
        self.ensure_active()?;
        self.state = TxnState::RolledBack;
        Ok(())
    }
}

/// An owned MemoryKV transaction whose manager and mutable snapshot state both outlive callers.
struct OwnedMemoryTransaction {
    manager: Arc<MemoryTxnManager>,
    state: Arc<Mutex<OwnedMemoryTransactionState>>,
}

struct OwnedMemoryTransactionState {
    id: TxnId,
    mode: TxnMode,
    state: TxnState,
    start_version: u64,
    snapshot: Option<MemorySnapshot>,
    writes: BTreeMap<Key, Option<Value>>,
    journal_before: BTreeMap<Key, Option<Value>>,
    read_set: HashMap<Key, u64>,
    next_savepoint_id: u64,
    savepoints: Vec<(u64, BTreeMap<Key, Option<Value>>)>,
    cursor_open: bool,
}

impl OwnedMemoryTransaction {
    fn new(manager: Arc<MemoryTxnManager>, mode: TxnMode) -> Self {
        let id = TxnId(manager.state.next_txn_id.fetch_add(1, Ordering::SeqCst));
        let snapshot = MemorySnapshot::new(manager.state.clone());
        Self {
            manager,
            state: Arc::new(Mutex::new(OwnedMemoryTransactionState {
                id,
                mode,
                state: TxnState::Active,
                start_version: snapshot.version,
                snapshot: Some(snapshot),
                writes: BTreeMap::new(),
                journal_before: BTreeMap::new(),
                read_set: HashMap::new(),
                next_savepoint_id: 1,
                savepoints: Vec::new(),
                cursor_open: false,
            })),
        }
    }

    fn open_cursor(
        &mut self,
        start: Option<Key>,
        prefix: Option<Vec<u8>>,
        end: Option<Key>,
    ) -> Result<Box<dyn OwnedKVScan>> {
        let generation = {
            let state = self
                .state
                .lock()
                .expect("owned memory transaction mutex poisoned");
            Self::ensure_active(&state)?;
            if state.cursor_open {
                return Err(Error::TxnClosed);
            }
            state.snapshot.as_ref().unwrap().generation
        };
        let snapshot = self
            .manager
            .state
            .owned_snapshot_gate
            .acquire_reader(generation);
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        state.cursor_open = true;
        drop(state);
        Ok(Box::new(OwnedMemoryCursor {
            manager: self.manager.clone(),
            transaction: self.state.clone(),
            snapshot: Some(snapshot),
            last_key: None,
            start,
            prefix,
            end,
            ahead: VecDeque::new(),
            ahead_limit: 1,
        }))
    }

    fn ensure_active(state: &OwnedMemoryTransactionState) -> Result<()> {
        if state.state != TxnState::Active
            || !state
                .snapshot
                .as_ref()
                .is_some_and(MemorySnapshot::is_current)
        {
            return Err(Error::TxnClosed);
        }
        Ok(())
    }

    fn ensure_writable(state: &OwnedMemoryTransactionState) -> Result<()> {
        Self::ensure_active(state)?;
        if state.mode == TxnMode::ReadOnly {
            return Err(Error::TxnReadOnly);
        }
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        Ok(())
    }

    fn record_journal_before_write(&mut self, key: &Key) -> Result<()> {
        if self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned")
            .journal_before
            .contains_key(key)
        {
            return Ok(());
        }
        let before = self.get(key)?;
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        state.journal_before.entry(key.clone()).or_insert(before);
        Ok(())
    }
}

impl OwnedKVTransaction for OwnedMemoryTransaction {
    fn id(&self) -> TxnId {
        self.state
            .lock()
            .expect("owned memory transaction mutex poisoned")
            .id
    }

    fn mode(&self) -> TxnMode {
        self.state
            .lock()
            .expect("owned memory transaction mutex poisoned")
            .mode
    }

    fn visit_entries(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        let state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state).map_err(crate::kv::VisitError::Storage)?;
        use crate::kv::{VisitError, VisitFlow, VisitSelection};
        if let VisitSelection::Point(key) = selection {
            if let Some(staged) = state.writes.get(key) {
                return match staged {
                    Some(value) => visitor(key, include_value.then_some(value.as_slice())),
                    None => Ok(VisitFlow::Continue(())),
                };
            }
        }
        if state.mode != TxnMode::ReadOnly {
            // Observing a committed key can grow the retained conflict set.
            return Err(VisitError::Unsupported);
        }
        let data = self.manager.state.data.read().unwrap();
        Self::ensure_active(&state).map_err(VisitError::Storage)?;
        let mut visit = |key: &[u8], entry: &VersionedValue| match entry
            .at(state.start_version)
            .and_then(|version| version.value.as_deref())
        {
            Some(value) => visitor(key, include_value.then_some(value)),
            None => Ok(VisitFlow::Continue(())),
        };
        match selection {
            VisitSelection::Point(key) => {
                if let Some(entry) = data.get(key) {
                    return visit(key, entry);
                }
            }
            VisitSelection::Range(start, end) if start < end => {
                for (key, entry) in data.range::<[u8], _>((Included(start), Excluded(end))) {
                    if visit(key, entry)?.is_break() {
                        return Ok(VisitFlow::Break(()));
                    }
                }
            }
            VisitSelection::Range(_, _) => {}
        }
        Ok(VisitFlow::Continue(()))
    }

    fn get(&mut self, key: &Key) -> Result<Option<Value>> {
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if let Some(value) = state.writes.get(key) {
            return Ok(value.clone());
        }

        let data = self.manager.state.data.read().unwrap();
        Self::ensure_active(&state)?;
        let visible = data
            .get(key)
            .and_then(|entry| entry.at(state.start_version));
        if state.mode != TxnMode::ReadOnly {
            state
                .read_set
                .insert(key.clone(), visible.map_or(0, |v| v.version));
        }
        Ok(visible.and_then(|v| v.value.clone()))
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        {
            let state = self
                .state
                .lock()
                .expect("owned memory transaction mutex poisoned");
            Self::ensure_writable(&state)?;
        }
        self.record_journal_before_write(&key)?;
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_writable(&state)?;
        state.writes.insert(key, Some(value));
        Ok(())
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        {
            let state = self
                .state
                .lock()
                .expect("owned memory transaction mutex poisoned");
            Self::ensure_writable(&state)?;
        }
        self.record_journal_before_write(&key)?;
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_writable(&state)?;
        state.writes.insert(key, None);
        Ok(())
    }

    fn create_savepoint(&mut self) -> Result<u64> {
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        let id = state.next_savepoint_id;
        state.next_savepoint_id = id.checked_add(1).ok_or_else(|| Error::InvalidParameter {
            param: "savepoint".into(),
            reason: "savepoint identifier overflow".into(),
        })?;
        let writes = state.writes.clone();
        state.savepoints.push((id, writes));
        Ok(id)
    }

    fn rollback_to_savepoint(&mut self, id: u64) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        let position = state
            .savepoints
            .iter()
            .rposition(|(candidate, _)| *candidate == id)
            .ok_or_else(|| Error::InvalidParameter {
                param: "savepoint".into(),
                reason: "unknown savepoint identifier".into(),
            })?;
        state.writes = state.savepoints[position].1.clone();
        state.savepoints.truncate(position + 1);
        Ok(())
    }

    fn release_savepoint(&mut self, id: u64) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        let position = state
            .savepoints
            .iter()
            .rposition(|(candidate, _)| *candidate == id)
            .ok_or_else(|| Error::InvalidParameter {
                param: "savepoint".into(),
                reason: "unknown savepoint identifier".into(),
            })?;
        state.savepoints.truncate(position);
        Ok(())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
        // Start at the prefix itself.  An owned cursor advances over the backing map rather
        // than a borrowed `BTreeMap::range` guard; starting at keyspace origin would see an
        // unrelated earlier key (for example persisted catalog metadata), classify it as out
        // of scope, and incorrectly report an empty prefix scan.
        self.open_cursor(Some(prefix.to_vec()), Some(prefix.to_vec()), None)
    }

    fn scan_range(&mut self, start: &[u8], end: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
        self.open_cursor(Some(start.to_vec()), None, Some(end.to_vec()))
    }

    fn scan_from(&mut self, start: &[u8]) -> Result<Box<dyn OwnedKVScan>> {
        self.open_cursor(Some(start.to_vec()), None, None)
    }

    fn journal_pending_writes(&self) -> Option<Vec<crate::kv::JournalPendingWrite>> {
        let state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Some(
            state
                .writes
                .iter()
                .map(|(key, after)| {
                    (
                        key.clone(),
                        state.journal_before.get(key).cloned().flatten(),
                        after.clone(),
                    )
                })
                .collect(),
        )
    }

    fn visit_pending_write_keys(&self, visitor: &mut dyn FnMut(&[u8])) -> bool {
        let state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        for key in state.writes.keys() {
            visitor(key);
        }
        true
    }

    fn commit(self: Box<Self>) -> Result<()> {
        let (id, mode, start_version, mut writes, read_set, mut snapshot) = {
            let mut state = self
                .state
                .lock()
                .expect("owned memory transaction mutex poisoned");
            Self::ensure_active(&state)?;
            if state.cursor_open {
                return Err(Error::TxnClosed);
            }
            state.state = TxnState::Committed;
            (
                state.id,
                state.mode,
                state.start_version,
                std::mem::take(&mut state.writes),
                std::mem::take(&mut state.read_set),
                state.snapshot.take(),
            )
        };
        if mode == TxnMode::ReadOnly || writes.is_empty() {
            return Ok(());
        }

        self.manager
            .commit_pending(id, start_version, &mut writes, &read_set, &mut snapshot)
    }

    fn rollback(self: Box<Self>) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .expect("owned memory transaction mutex poisoned");
        Self::ensure_active(&state)?;
        if state.cursor_open {
            return Err(Error::TxnClosed);
        }
        state.writes.clear();
        state.journal_before.clear();
        state.state = TxnState::RolledBack;
        let snapshot = state.snapshot.take();
        drop(state);
        drop(snapshot);
        Ok(())
    }
}

struct OwnedMemoryCursor {
    manager: Arc<MemoryTxnManager>,
    transaction: Arc<Mutex<OwnedMemoryTransactionState>>,
    snapshot: Option<OwnedSnapshotReader>,
    last_key: Option<Key>,
    start: Option<Key>,
    prefix: Option<Vec<u8>>,
    end: Option<Key>,
    /// Entries read ahead for read-only transactions, which cannot gain writes.
    ahead: VecDeque<(Key, Option<Value>)>,
    ahead_limit: usize,
}

/// Upper bounds for one read-ahead refill while the data lock is held.
const CURSOR_AHEAD_ENTRIES: usize = 256;
const CURSOR_AHEAD_BYTES: usize = 64 * 1024;

impl OwnedMemoryCursor {
    /// Copy the next snapshot-visible entries with one map seek.
    ///
    /// The batch starts at one entry and doubles, so short scans do not pay for
    /// entries they never consume.
    fn refill(&mut self, start_version: u64, generation: u64) -> Result<()> {
        let data = self.manager.state.data.read().unwrap();
        if generation != self.manager.state.generation.load(Ordering::Acquire) {
            return Err(Error::TxnClosed);
        }
        let lower = match (&self.last_key, &self.start) {
            (Some(last_key), _) => Excluded(last_key),
            (None, Some(start)) => Included(start),
            (None, None) => Unbounded,
        };
        let mut bytes = 0;
        for (key, entry) in data.range::<Key, _>((lower, Unbounded)) {
            if !self.key_is_in_scope(key) {
                break;
            }
            let value = entry.at(start_version).and_then(|v| v.value.clone());
            bytes += key.len() + value.as_ref().map_or(0, |value| value.len());
            self.ahead.push_back((key.clone(), value));
            if self.ahead.len() >= self.ahead_limit || bytes >= CURSOR_AHEAD_BYTES {
                break;
            }
        }
        if let Some((key, _)) = self.ahead.back() {
            self.last_key = Some(key.clone());
        }
        self.ahead_limit = (self.ahead_limit * 2).min(CURSOR_AHEAD_ENTRIES);
        Ok(())
    }

    fn key_is_in_scope(&self, key: &Key) -> bool {
        self.prefix
            .as_ref()
            .is_none_or(|prefix| key.starts_with(prefix))
            && self.end.as_ref().is_none_or(|end| key < end)
    }

    fn data_candidate(
        &self,
        start_version: u64,
        generation: u64,
    ) -> Result<Option<(Key, Option<Value>, u64)>> {
        let data = self.manager.state.data.read().unwrap();
        if generation != self.manager.state.generation.load(Ordering::Acquire) {
            return Err(Error::TxnClosed);
        }
        let entry = match &self.last_key {
            Some(last_key) => data.range::<Key, _>((Excluded(last_key), Unbounded)).next(),
            None => match &self.start {
                Some(start) => data.range::<Key, _>((Included(start), Unbounded)).next(),
                None => data.iter().next(),
            },
        };
        let Some((key, entry)) = entry else {
            return Ok(None);
        };
        let visible = entry.at(start_version);
        Ok(self.key_is_in_scope(key).then(|| {
            (
                key.clone(),
                visible.and_then(|v| v.value.clone()),
                visible.map_or(entry.current.version, |v| v.version),
            )
        }))
    }

    fn write_candidate(
        &self,
        writes: &BTreeMap<Key, Option<Value>>,
    ) -> Option<(Key, Option<Value>)> {
        if writes.is_empty() {
            return None;
        }
        let entry = match &self.last_key {
            Some(last_key) => writes
                .range::<Key, _>((Excluded(last_key), Unbounded))
                .next(),
            None => match &self.start {
                Some(start) => writes.range::<Key, _>((Included(start), Unbounded)).next(),
                None => writes.iter().next(),
            },
        }?;
        self.key_is_in_scope(entry.0)
            .then(|| (entry.0.clone(), entry.1.clone()))
    }

    fn record_read(&self, key: &Key, version: u64) -> Result<()> {
        let mut transaction = self
            .transaction
            .lock()
            .expect("owned memory transaction mutex poisoned");
        OwnedMemoryTransaction::ensure_active(&transaction)?;
        if !transaction.cursor_open {
            return Err(Error::TxnClosed);
        }
        // Invisible post-snapshot candidates consume scan work, not the read set.
        if version > transaction.start_version {
            return Ok(());
        }
        if transaction.mode != TxnMode::ReadOnly {
            transaction.read_set.insert(key.clone(), version);
        }
        Ok(())
    }

    fn finish(&mut self) {
        self.snapshot.take();
        self.ahead = VecDeque::new();
        let mut transaction = self
            .transaction
            .lock()
            .expect("owned memory transaction mutex poisoned");
        transaction.cursor_open = false;
    }
}

impl OwnedKVScan for OwnedMemoryCursor {
    fn next_entry(&mut self) -> Result<Option<(Key, Value)>> {
        loop {
            let Some((key, value)) = self.next_search_entry()? else {
                return Ok(None);
            };
            if let Some(value) = value {
                return Ok(Some((key, value)));
            }
        }
    }

    fn next_search_entry(&mut self) -> Result<Option<(Key, Option<Value>)>> {
        if self.snapshot.is_none() {
            return Ok(None);
        }
        let (read_only, start_version, generation, write) = {
            let transaction = self
                .transaction
                .lock()
                .expect("owned memory transaction mutex poisoned");
            OwnedMemoryTransaction::ensure_active(&transaction)?;
            let read_only = transaction.mode == TxnMode::ReadOnly;
            if read_only && !transaction.cursor_open {
                return Err(Error::TxnClosed);
            }
            (
                read_only,
                transaction.start_version,
                transaction.snapshot.as_ref().unwrap().generation,
                self.write_candidate(&transaction.writes),
            )
        };
        if read_only {
            if generation != self.manager.state.generation.load(Ordering::Acquire) {
                return Err(Error::TxnClosed);
            }
            if self.ahead.is_empty() {
                self.refill(start_version, generation)?;
            }
            let next = self.ahead.pop_front();
            if next.is_none() {
                self.finish();
            }
            return Ok(next);
        }
        let data = self.data_candidate(start_version, generation)?;
        let next = match (data, write) {
            (Some((data_key, data_value, data_version)), Some((write_key, write_value))) => {
                if data_key == write_key {
                    self.record_read(&data_key, data_version)?;
                    (data_key, write_value)
                } else if data_key < write_key {
                    self.record_read(&data_key, data_version)?;
                    (data_key, data_value)
                } else {
                    (write_key, write_value)
                }
            }
            (Some((data_key, data_value, data_version)), None) => {
                self.record_read(&data_key, data_version)?;
                (data_key, data_value)
            }
            (None, Some((write_key, write_value))) => (write_key, write_value),
            (None, None) => {
                self.finish();
                return Ok(None);
            }
        };
        self.last_key = Some(next.0.clone());
        Ok(Some(next))
    }

    fn visit_batch(
        &mut self,
        max_entries: usize,
        visitor: &mut ScanBatchVisitor<'_>,
    ) -> Result<ScanBatchEnd> {
        if self.snapshot.is_none() {
            return Ok(ScanBatchEnd::Exhausted);
        }
        let (start_version, generation, mode, has_writes) = {
            let transaction = self
                .transaction
                .lock()
                .expect("owned memory transaction mutex poisoned");
            OwnedMemoryTransaction::ensure_active(&transaction)?;
            (
                transaction.start_version,
                transaction.snapshot.as_ref().unwrap().generation,
                transaction.mode,
                !transaction.writes.is_empty(),
            )
        };
        // Pending writes interleave with the snapshot by key; keep their per-entry merge.
        if has_writes {
            return visit_batch_by_entry(self, max_entries, visitor);
        }

        // Read-only scans record nothing, so the batch never copies a key for them.
        let track_reads = mode != TxnMode::ReadOnly;
        let mut reads: Vec<(Key, u64)> = Vec::new();
        let mut visited = 0usize;
        let mut exhausted = false;
        {
            let data = self.manager.state.data.read().unwrap();
            if generation != self.manager.state.generation.load(Ordering::Acquire) {
                return Err(Error::TxnClosed);
            }
            let lower = match (&self.last_key, &self.start) {
                (Some(last_key), _) => Excluded(last_key),
                (None, Some(start)) => Included(start),
                (None, None) => Unbounded,
            };
            let mut last_examined: Option<&Key> = None;
            let mut entries = data.range::<Key, _>((lower, Unbounded));
            loop {
                let Some((key, entry)) = entries.next() else {
                    exhausted = true;
                    break;
                };
                if !self.key_is_in_scope(key) {
                    exhausted = true;
                    break;
                }
                last_examined = Some(key);
                let visible = entry.at(start_version);
                if track_reads {
                    // Invisible post-snapshot candidates consume scan work, not the read set.
                    let version = visible.map_or(entry.current.version, |v| v.version);
                    if version <= start_version {
                        reads.push((key.clone(), version));
                    }
                }
                let Some(value) = visible.and_then(|v| v.value.as_ref()) else {
                    continue;
                };
                visited += 1;
                if visitor(key, value).is_break() || visited >= max_entries {
                    break;
                }
            }
            if let Some(key) = last_examined {
                self.last_key = Some(key.clone());
            }
        }

        if !reads.is_empty() {
            let mut transaction = self
                .transaction
                .lock()
                .expect("owned memory transaction mutex poisoned");
            OwnedMemoryTransaction::ensure_active(&transaction)?;
            if !transaction.cursor_open {
                return Err(Error::TxnClosed);
            }
            transaction.read_set.extend(reads);
        }
        if exhausted {
            self.finish();
            return Ok(ScanBatchEnd::Exhausted);
        }
        Ok(ScanBatchEnd::More)
    }

    fn close(&mut self) -> Result<()> {
        self.finish();
        Ok(())
    }
}

impl Drop for OwnedMemoryCursor {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Lazy merge iterator that overlays in-flight writes onto a snapshot guard.
struct MergedScanIter<'a> {
    _data_guard: RwLockReadGuard<'a, BTreeMap<Key, VersionedValue>>,
    data_iter: std::collections::btree_map::Range<'a, Key, VersionedValue>,
    write_iter: std::collections::btree_map::Range<'a, Key, Option<Value>>,
    data_peek: Option<(Key, (Value, u64))>,
    write_peek: Option<(Key, Option<Value>)>,
    prefix: Option<Vec<u8>>,
    end: Option<Key>,
    start_version: u64,
    track_reads: bool,
    read_set: &'a mut HashMap<Key, u64>,
}

impl<'a> MergedScanIter<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        data_guard: std::sync::RwLockReadGuard<'a, BTreeMap<Key, VersionedValue>>,
        data_iter: std::collections::btree_map::Range<'a, Key, VersionedValue>,
        write_iter: std::collections::btree_map::Range<'a, Key, Option<Value>>,
        prefix: Option<Vec<u8>>,
        end: Option<Key>,
        start_version: u64,
        track_reads: bool,
        read_set: &'a mut HashMap<Key, u64>,
    ) -> Self {
        let mut iter = Self {
            _data_guard: data_guard,
            data_iter,
            write_iter,
            data_peek: None,
            write_peek: None,
            prefix,
            end,
            start_version,
            track_reads,
            read_set,
        };
        iter.advance_data();
        iter.advance_write();
        iter
    }

    fn advance_data(&mut self) {
        self.data_peek = None;
        for (k, entry) in self.data_iter.by_ref() {
            if let Some(end) = &self.end {
                if k >= end {
                    return;
                }
            }
            if let Some(prefix) = &self.prefix {
                if !k.starts_with(prefix) {
                    return;
                }
            }
            let Some(visible) = entry.at(self.start_version) else {
                continue;
            };
            let Some(value) = &visible.value else {
                continue;
            };
            // Only visible, in-bounds entries need an owned output buffer.
            self.data_peek = Some((k.clone(), (value.clone(), visible.version)));
            return;
        }
    }

    fn advance_write(&mut self) {
        self.write_peek = None;
        if let Some((k, v)) = self.write_iter.next() {
            if let Some(end) = &self.end {
                if k >= end {
                    return;
                }
            }
            if let Some(prefix) = &self.prefix {
                if !k.starts_with(prefix) {
                    return;
                }
            }
            self.write_peek = Some((k.clone(), v.clone()));
        }
    }

    fn record_read(&mut self, key: &Key, version: u64) {
        if self.track_reads {
            self.read_set.insert(key.clone(), version);
        }
    }
}

impl<'a> Iterator for MergedScanIter<'a> {
    type Item = (Key, Option<Value>);

    fn next(&mut self) -> Option<Self::Item> {
        // Compare borrowed keys; move the selected peek into the result.
        let data_key = self.data_peek.as_ref().map(|(k, _)| k);
        let write_key = self.write_peek.as_ref().map(|(k, _)| k);

        match (data_key, write_key) {
            (Some(dk), Some(wk)) => {
                if dk == wk {
                    let (k, (_, ver)) = self.data_peek.take().unwrap();
                    let (_, write_val) = self.write_peek.take().unwrap();
                    self.record_read(&k, ver);
                    self.advance_data();
                    self.advance_write();
                    Some((k, write_val))
                } else if dk < wk {
                    let (k, (v, ver)) = self.data_peek.take().unwrap();
                    self.record_read(&k, ver);
                    self.advance_data();
                    Some((k, Some(v)))
                } else {
                    let (k, write_val) = self.write_peek.take().unwrap();
                    self.advance_write();
                    Some((k, write_val))
                }
            }
            (Some(_), None) => {
                let (k, (v, ver)) = self.data_peek.take().unwrap();
                self.record_read(&k, ver);
                self.advance_data();
                Some((k, Some(v)))
            }
            (None, Some(_)) => {
                let (k, write_val) = self.write_peek.take().unwrap();
                self.advance_write();
                Some((k, write_val))
            }
            (None, None) => None,
        }
    }
}

impl<'a> Drop for MemoryTransaction<'a> {
    fn drop(&mut self) {
        if self.state == TxnState::Active {
            self.state = TxnState::RolledBack;
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::{KVTransaction, TxnManager};
    use tempfile::tempdir;
    use tracing::Level;

    fn key(s: &str) -> Key {
        s.as_bytes().to_vec()
    }

    fn value(s: &str) -> Value {
        s.as_bytes().to_vec()
    }

    #[test]
    fn read_only_cursor_read_ahead_preserves_order_across_batches() {
        use crate::kv::OwnedSessionFactory;

        let store = Arc::new(MemoryKV::new());
        let row = |index: usize| key(&format!("row:{index:05}"));
        let commit = |puts: Vec<usize>, deletes: Vec<usize>, text: &str| {
            let writer = store
                .clone()
                .begin_owned_transaction(TxnMode::ReadWrite)
                .unwrap();
            writer
                .with_transaction(|transaction| {
                    for index in &puts {
                        transaction.put(row(*index), value(text))?;
                    }
                    for index in &deletes {
                        transaction.delete(row(*index))?;
                    }
                    Ok(())
                })
                .unwrap();
            writer.commit().unwrap();
        };
        // More rows than one full read-ahead batch, with a tombstone inside it.
        commit((0..1_000).collect(), Vec::new(), "old");
        commit(Vec::new(), vec![3], "old");

        let reader = store.clone().begin_owned_read(Default::default()).unwrap();
        let lease = reader.acquire_lease().unwrap();
        let mut cursor = lease
            .with_transaction(|transaction| transaction.scan_prefix(b"row:"))
            .unwrap();
        let mut seen = vec![cursor.next_entry().unwrap().unwrap()];
        while let Some(entry) = cursor.next_entry().unwrap() {
            seen.push(entry);
        }
        assert_eq!(cursor.next_entry().unwrap(), None);

        let expected: Vec<_> = (0..1_000)
            .filter(|index| *index != 3)
            .map(|index| (row(index), value("old")))
            .collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn reset_gate_old_writer_does_not_wait_on_new_readers() {
        let gate = Arc::new(OwnedSnapshotGate::default());
        gate.reset();
        let reader = gate.acquire_reader(1);
        let old_gate = gate.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _writer = old_gate.acquire_writer(Some(0));
            sender.send(()).unwrap();
        });
        let result = receiver.recv_timeout(std::time::Duration::from_secs(5));
        drop(reader);
        worker.join().unwrap();
        assert!(
            result.is_ok(),
            "old writer waited for a new generation reader"
        );
    }

    #[test]
    fn reset_gate_old_reader_does_not_wait_on_new_writer() {
        let gate = Arc::new(OwnedSnapshotGate::default());
        gate.reset();
        let writer = gate.acquire_writer(Some(1));
        let old_gate = gate.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _reader = old_gate.acquire_reader(0);
            sender.send(()).unwrap();
        });
        let result = receiver.recv_timeout(std::time::Duration::from_secs(5));
        drop(writer);
        worker.join().unwrap();
        assert!(
            result.is_ok(),
            "old reader waited for a new generation writer"
        );
    }

    fn committed_value_after_reopen(wal_path: &Path, key: Key) -> Option<Value> {
        let reopened = MemoryKV::open(wal_path).unwrap();
        let manager = reopened.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        txn.get(&key).unwrap()
    }

    fn write_flush_and_corrupt_sstable<F>(corrupt: F) -> (tempfile::TempDir, PathBuf)
    where
        F: FnOnce(&Path),
    {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        {
            let store = MemoryKV::open(&wal_path).unwrap();
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            txn.put(key("k1"), value("v1")).unwrap();
            manager.commit(txn).unwrap();
            store.flush().unwrap();
        }

        corrupt(&wal_path.with_extension("sst"));
        (dir, wal_path)
    }

    #[cfg(feature = "test-hooks")]
    struct FailsBeforeFsync;

    #[cfg(feature = "test-hooks")]
    impl IoHooks for FailsBeforeFsync {
        fn before_fsync(&self) -> std::io::Result<()> {
            Err(std::io::Error::other("injected WAL fsync failure"))
        }
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn commit_self_wal_fsync_failure_does_not_ack_or_apply() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let store = MemoryKV::open_with_io_hooks(&wal_path, Arc::new(FailsBeforeFsync)).unwrap();
        let manager = store.txn_manager();

        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.put(key("not-acked"), value("value")).unwrap();
        let result = txn.commit_self();
        assert!(matches!(result, Err(Error::Io(_))));

        let mut read_txn = manager.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(read_txn.get(&key("not-acked")).unwrap(), None);
    }

    #[test]
    fn test_put_and_get_transient() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.put(key("hello"), value("world")).unwrap();
        let val = txn.get(&key("hello")).unwrap();
        assert_eq!(val, Some(value("world")));
        manager.commit(txn).unwrap();

        let mut txn2 = manager.begin(TxnMode::ReadOnly).unwrap();
        let val2 = txn2.get(&key("hello")).unwrap();
        assert_eq!(val2, Some(value("world")));
    }

    #[test]
    fn test_occ_conflict() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut t1 = manager.begin(TxnMode::ReadWrite).unwrap();
        t1.get(&key("k1")).unwrap();

        let mut t2 = manager.begin(TxnMode::ReadWrite).unwrap();
        t2.put(key("k1"), value("v2")).unwrap();
        assert!(manager.commit(t2).is_ok());

        t1.put(key("k1"), value("v1")).unwrap();
        let result = manager.commit(t1);
        assert!(matches!(result, Err(Error::TxnConflict)));
    }

    #[test]
    fn test_blind_write_conflict() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut t1 = manager.begin(TxnMode::ReadWrite).unwrap();
        t1.put(key("k1"), value("v1")).unwrap();

        let mut t2 = manager.begin(TxnMode::ReadWrite).unwrap();
        t2.put(key("k1"), value("v2")).unwrap();
        assert!(manager.commit(t2).is_ok());

        let result = manager.commit(t1);
        assert!(matches!(result, Err(Error::TxnConflict)));
    }

    #[test]
    fn test_read_only_write_fails() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        assert!(matches!(
            txn.put(key("k1"), value("v1")),
            Err(Error::TxnReadOnly)
        ));
        assert!(matches!(txn.delete(key("k1")), Err(Error::TxnReadOnly)));
    }

    #[test]
    fn test_txn_closed_error() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let txn = manager.begin(TxnMode::ReadWrite).unwrap();
        manager.commit(txn).unwrap();

        // This is tricky to test because commit takes ownership.
        // We can test by creating a new txn and manually setting its state.
        let mut closed_txn = manager.begin(TxnMode::ReadWrite).unwrap();
        closed_txn.state = TxnState::Committed;
        assert!(matches!(closed_txn.get(&key("k1")), Err(Error::TxnClosed)));
        assert!(matches!(
            closed_txn.put(key("k1"), value("v1")),
            Err(Error::TxnClosed)
        ));
    }

    #[test]
    fn test_get_not_found() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        let res = txn.get(&key("non-existent"));
        assert!(res.is_ok());
        assert!(res.unwrap().is_none());
    }

    #[test]
    fn flush_and_reopen_reads_from_sstable() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        {
            let store = MemoryKV::open(&wal_path).unwrap();
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            txn.put(key("k1"), value("v1")).unwrap();
            manager.commit(txn).unwrap();
            store.flush().unwrap();
        }

        let reopened = MemoryKV::open(&wal_path).unwrap();
        let manager = reopened.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(txn.get(&key("k1")).unwrap(), Some(value("v1")));
    }

    #[test]
    fn corrupt_sstable_header_is_discarded_and_wal_recovers() {
        let (_dir, wal_path) = write_flush_and_corrupt_sstable(|sst_path| {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(sst_path)
                .unwrap();
            use std::io::{Seek, Write};
            file.seek(std::io::SeekFrom::Start(0)).unwrap();
            file.write_all(b"BAD!").unwrap();
            file.sync_all().unwrap();
        });
        let err = SstableReader::open(&wal_path.with_extension("sst")).unwrap_err();
        assert!(matches!(err, Error::InvalidFormat(_)));

        assert_eq!(
            committed_value_after_reopen(&wal_path, key("k1")),
            Some(value("v1"))
        );
    }

    #[test]
    fn corrupt_sstable_payload_checksum_is_discarded_and_wal_recovers() {
        let (_dir, wal_path) = write_flush_and_corrupt_sstable(|sst_path| {
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(sst_path)
                .unwrap();
            use std::io::{Read, Seek, Write};
            file.seek(std::io::SeekFrom::Start(16 + 8 + key("k1").len() as u64))
                .unwrap();
            let mut byte = [0u8; 1];
            file.read_exact(&mut byte).unwrap();
            file.seek(std::io::SeekFrom::Current(-1)).unwrap();
            file.write_all(&[byte[0] ^ 0xFF]).unwrap();
            file.sync_all().unwrap();
        });
        let err = SstableReader::open(&wal_path.with_extension("sst")).unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch));

        assert_eq!(
            committed_value_after_reopen(&wal_path, key("k1")),
            Some(value("v1"))
        );
    }

    #[test]
    fn truncated_sstable_is_discarded_and_wal_recovers() {
        let (_dir, wal_path) = write_flush_and_corrupt_sstable(|sst_path| {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(sst_path)
                .unwrap();
            file.set_len(16).unwrap();
            file.sync_all().unwrap();
        });
        let err = SstableReader::open(&wal_path.with_extension("sst")).unwrap_err();
        assert!(matches!(err, Error::InvalidFormat(_)));

        assert_eq!(
            committed_value_after_reopen(&wal_path, key("k1")),
            Some(value("v1"))
        );
    }

    #[test]
    fn wal_recovers_committed_tombstone_on_reopen() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        {
            let store = MemoryKV::open(&wal_path).unwrap();
            let manager = store.txn_manager();
            let mut put_txn = manager.begin(TxnMode::ReadWrite).unwrap();
            put_txn.put(key("deleted"), value("value")).unwrap();
            manager.commit(put_txn).unwrap();

            let mut delete_txn = manager.begin(TxnMode::ReadWrite).unwrap();
            delete_txn.delete(key("deleted")).unwrap();
            manager.commit(delete_txn).unwrap();
        }

        assert_eq!(
            committed_value_after_reopen(&wal_path, key("deleted")),
            None
        );
    }

    #[test]
    fn wal_overlays_sstable_on_reopen() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        {
            let store = MemoryKV::open(&wal_path).unwrap();
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            txn.put(key("k1"), value("v1")).unwrap();
            manager.commit(txn).unwrap();
            store.flush().unwrap();

            let mut txn2 = manager.begin(TxnMode::ReadWrite).unwrap();
            txn2.put(key("k1"), value("v2")).unwrap();
            manager.commit(txn2).unwrap();
        }

        let reopened = MemoryKV::open(&wal_path).unwrap();
        let manager = reopened.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(txn.get(&key("k1")).unwrap(), Some(value("v2")));
    }

    #[test]
    fn scan_prefix_merges_snapshot_and_writes() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(key("p:1"), value("old1")).unwrap();
        seed.put(key("p:2"), value("old2")).unwrap();
        seed.put(key("q:1"), value("other")).unwrap();
        manager.commit(seed).unwrap();

        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.put(key("p:1"), value("new1")).unwrap();
        txn.delete(key("p:2")).unwrap();
        txn.put(key("p:3"), value("new3")).unwrap();

        let results: Vec<_> = txn.scan_prefix(b"p:").unwrap().collect();
        assert_eq!(
            results,
            vec![(key("p:1"), value("new1")), (key("p:3"), value("new3"))]
        );
    }

    #[test]
    fn visit_stops_at_first_snapshot_key_and_recovers_after_denial() {
        use crate::kv::{VisitError, VisitFlow, VisitSelection};
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(vec![0, 0], vec![7; 65536]).unwrap();
        for i in 1u16..4096 {
            seed.put(i.to_be_bytes().to_vec(), vec![1]).unwrap();
        }
        manager.commit(seed).unwrap();
        let mut reader = manager.begin(TxnMode::ReadOnly).unwrap();
        let mut writer = manager.begin(TxnMode::ReadWrite).unwrap();
        writer.put(vec![0, 0], vec![9]).unwrap();
        let point = VisitSelection::Point(&[0, 0]);
        let flow = writer
            .visit_entries(point, true, &mut |_, v| {
                assert_eq!(v, Some(&[9][..]));
                Ok(VisitFlow::Break(()))
            })
            .unwrap();
        assert_eq!(flow, VisitFlow::Break(()));
        manager.commit(writer).unwrap();
        let mut count = 0;
        let flow = reader
            .visit_entries(VisitSelection::Range(&[], &[255]), false, &mut |k, v| {
                assert_eq!(k, &[0, 0]);
                assert!(v.is_none());
                count += 1;
                Ok(VisitFlow::Break(()))
            })
            .unwrap();
        assert!(flow.is_break());
        assert_eq!(count, 1);
        assert!(matches!(
            reader.visit_entries(point, true, &mut |_, v| {
                assert_eq!(v.unwrap().len(), 65536);
                Err(VisitError::MemoryDenied)
            }),
            Err(VisitError::MemoryDenied)
        ));
        assert_eq!(reader.get(&vec![0, 0]).unwrap().unwrap()[0], 7);
    }

    #[test]
    fn scan_range_skips_newer_versions() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(key("b"), value("v1")).unwrap();
        manager.commit(seed).unwrap();

        let mut txn1 = manager.begin(TxnMode::ReadWrite).unwrap();

        let mut txn2 = manager.begin(TxnMode::ReadWrite).unwrap();
        txn2.put(key("ba"), value("v2")).unwrap();
        manager.commit(txn2).unwrap();

        let results: Vec<_> = txn1.scan_range(b"b", b"c").unwrap().collect();
        assert_eq!(results, vec![(key("b"), value("v1"))]);
    }

    #[test]
    fn scan_range_records_reads_for_conflict_detection() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(key("k1"), value("v1")).unwrap();
        manager.commit(seed).unwrap();

        let mut t1 = manager.begin(TxnMode::ReadWrite).unwrap();
        let results: Vec<_> = t1.scan_range(b"k0", b"kz").unwrap().collect();
        assert_eq!(results, vec![(key("k1"), value("v1"))]);
        t1.put(key("k_new"), value("v_new")).unwrap();

        let mut t2 = manager.begin(TxnMode::ReadWrite).unwrap();
        t2.put(key("k1"), value("v2")).unwrap();
        manager.commit(t2).unwrap();

        let result = manager.commit(t1);
        assert!(matches!(result, Err(Error::TxnConflict)));
    }

    #[test]
    fn read_only_reads_do_not_track_write_conflicts() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(key("k1"), value("v1")).unwrap();
        manager.commit(seed).unwrap();

        let mut reader = manager.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(reader.get(&key("k1")).unwrap(), Some(value("v1")));
        assert_eq!(
            reader.scan_range(b"k0", b"kz").unwrap().collect::<Vec<_>>(),
            vec![(key("k1"), value("v1"))]
        );
        assert!(reader.read_set.is_empty());
    }

    fn check_scan_overlay_model(
        seed_entries: Vec<(u8, u8)>,
        later_entries: Vec<(u8, Option<u8>)>,
        pending: Vec<(u8, Option<u8>)>,
        read_only: bool,
    ) {
        let encode = |n: u8| vec![n / 8, n % 8];
        let seed: BTreeMap<_, _> = seed_entries.into_iter().collect();
        let later: BTreeMap<_, _> = later_entries.into_iter().collect();
        let pending: BTreeMap<_, _> = pending.into_iter().collect();
        let store = MemoryKV::new();
        let manager = store.txn_manager();
        let mut writer = manager.begin(TxnMode::ReadWrite).unwrap();
        for (&k, &v) in &seed {
            writer.put(encode(k), vec![v]).unwrap();
        }
        manager.commit(writer).unwrap();
        let mode = if read_only {
            TxnMode::ReadOnly
        } else {
            TxnMode::ReadWrite
        };
        let mut txn = manager.begin(mode).unwrap();
        let snapshot = txn.start_version;
        let mut writer = manager.begin(TxnMode::ReadWrite).unwrap();
        for (&k, &v) in &later {
            if let Some(v) = v {
                writer.put(encode(k), vec![v]).unwrap();
            } else {
                writer.delete(encode(k)).unwrap();
            }
        }
        manager.commit(writer).unwrap();

        // Later overwrites and deletions cannot change this reader's snapshot.
        // Compute the oracle only from its initial contents and pending writes.
        let visible: BTreeMap<_, _> = seed.iter().map(|(&k, &v)| (encode(k), vec![v])).collect();
        let mut expected = visible.clone();
        if !read_only {
            for (&k, &v) in &pending {
                if let Some(v) = v {
                    txn.put(encode(k), vec![v]).unwrap();
                    expected.insert(encode(k), vec![v]);
                } else {
                    txn.delete(encode(k)).unwrap();
                    expected.remove(&encode(k));
                }
            }
        }
        for scan in 0..3 {
            // Exclude put/delete journal reads: assert what the scan records.
            txn.read_set.clear();
            let selected = |key: &[u8]| match scan {
                0 => key.starts_with(&[1]),
                1 => key >= [0, 3].as_slice() && key < [1, 4].as_slice(),
                _ => key >= [0, 5].as_slice(),
            };
            let actual: Vec<_> = match scan {
                0 => txn.scan_prefix(&[1]).unwrap().collect(),
                1 => txn.scan_range(&[0, 3], &[1, 4]).unwrap().collect(),
                _ => txn.scan_from(&[0, 5]).unwrap().collect(),
            };
            let wanted: Vec<_> = expected
                .iter()
                .filter(|(k, _)| selected(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(actual, wanted, "scan={scan}, read_only={read_only}");
            let reads: HashMap<_, _> = if read_only {
                HashMap::new()
            } else {
                visible
                    .keys()
                    .filter(|k| selected(k))
                    .map(|k| (k.clone(), snapshot))
                    .collect()
            };
            assert_eq!(txn.read_set, reads, "scan={scan}");
        }
    }

    #[test]
    fn scan_overlay_model_covers_bounds_versions_and_tombstones() {
        for read_only in [false, true] {
            check_scan_overlay_model(
                (0..24).map(|k| (k, k + 10)).collect(),
                vec![(4, Some(99)), (10, None), (23, Some(101)), (25, Some(9))],
                vec![
                    (0, None),
                    (3, None),
                    (5, Some(42)),
                    (9, None),
                    (10, Some(7)),
                    (24, Some(8)),
                ],
                read_only,
            );
            check_scan_overlay_model(vec![], vec![], vec![(8, Some(1)), (9, None)], read_only);
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(24))]
        #[test]
        fn scan_overlay_matches_small_reference_model(
            seed in proptest::collection::vec((0u8..24, 0u8..16), 0..16),
            later in proptest::collection::vec((0u8..24, proptest::option::of(0u8..16)), 0..8),
            pending in proptest::collection::vec((0u8..24, proptest::option::of(0u8..16)), 0..12),
            read_only in proptest::bool::ANY,
        ) {
            check_scan_overlay_model(seed, later, pending, read_only);
        }
    }

    #[test]
    fn owned_memory_transaction_merges_incremental_cursor_and_commits_once() {
        use crate::kv::OwnedSessionFactory;

        let store = Arc::new(MemoryKV::new());
        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        let lease = session.acquire_lease().unwrap();
        lease
            .with_transaction(|transaction| {
                transaction.put(key("p:1"), value("one"))?;
                transaction.put(key("p:2"), value("two"))?;
                transaction.put(key("q:1"), value("other"))?;
                Ok(())
            })
            .unwrap();
        let mut cursor = lease
            .with_transaction(|transaction| transaction.scan_prefix(b"p:"))
            .unwrap();
        assert_eq!(
            cursor.next_entry().unwrap(),
            Some((key("p:1"), value("one")))
        );
        assert_eq!(
            cursor.next_entry().unwrap(),
            Some((key("p:2"), value("two")))
        );
        assert_eq!(cursor.next_entry().unwrap(), None);
        cursor.close().unwrap();
        drop(cursor);
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
        session.commit().unwrap();

        let read = store
            .clone()
            .begin_owned_read(crate::kv::OwnedReadOptions::default())
            .unwrap();
        let lease = read.acquire_lease().unwrap();
        assert_eq!(
            lease
                .with_transaction(|transaction| transaction.get(&key("p:2")))
                .unwrap(),
            Some(value("two"))
        );
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();

        let range = store
            .clone()
            .begin_owned_read(crate::kv::OwnedReadOptions::default())
            .unwrap();
        let lease = range.acquire_lease().unwrap();
        let mut cursor = lease
            .with_transaction(|transaction| transaction.scan_range(b"p:1", b"q:"))
            .unwrap();
        assert_eq!(
            cursor.next_entry().unwrap(),
            Some((key("p:1"), value("one")))
        );
        assert_eq!(
            cursor.next_entry().unwrap(),
            Some((key("p:2"), value("two")))
        );
        assert_eq!(cursor.next_entry().unwrap(), None);
        drop(cursor);
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
    }

    #[test]
    fn owned_memory_transaction_exposes_journal_before_images() {
        use crate::kv::{OwnedKVTransactionAdapter, OwnedSessionFactory};

        let store = Arc::new(MemoryKV::new());
        let manager = store.txn_manager();
        let mut seed = manager.begin(TxnMode::ReadWrite).unwrap();
        seed.put(key("existing"), value("before")).unwrap();
        manager.commit(seed).unwrap();

        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        let lease = session.acquire_lease().unwrap();
        lease
            .with_transaction(|transaction| {
                let mut transaction = OwnedKVTransactionAdapter::new(transaction);
                transaction.put(key("new"), value("after"))?;
                transaction.delete(key("existing"))?;

                assert_eq!(
                    transaction.journal_pending_writes(),
                    Some(vec![
                        (key("existing"), Some(value("before")), None),
                        (key("new"), None, Some(value("after"))),
                    ])
                );
                Ok(())
            })
            .unwrap();
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
        session.rollback().unwrap();
    }

    #[test]
    fn owned_prefix_cursor_skips_keys_before_its_prefix() {
        use crate::kv::OwnedSessionFactory;

        let store = Arc::new(MemoryKV::new());
        let writer = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        let writer_lease = writer.acquire_lease().unwrap();
        writer_lease
            .with_transaction(|transaction| {
                transaction.put(key("catalog:before"), value("metadata"))?;
                transaction.put(key("row:1"), value("one"))?;
                Ok(())
            })
            .unwrap();
        writer_lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
        writer.commit().unwrap();

        let reader = store.clone().begin_owned_read(Default::default()).unwrap();
        let reader_lease = reader.acquire_lease().unwrap();
        let mut cursor = reader_lease
            .with_transaction(|transaction| transaction.scan_prefix(b"row:"))
            .unwrap();
        assert_eq!(
            cursor.next_entry().unwrap(),
            Some((key("row:1"), value("one")))
        );
        assert_eq!(cursor.next_entry().unwrap(), None);
        cursor.close().unwrap();
        drop(cursor);
        reader_lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
    }

    /// Drain a cursor with `next_entry`, the reference semantics for every batch.
    fn drain_by_entry(cursor: &mut dyn OwnedKVScan) -> Vec<(Key, Value)> {
        let mut out = Vec::new();
        while let Some(entry) = cursor.next_entry().unwrap() {
            out.push(entry);
        }
        out
    }

    /// Drain a cursor with `visit_batch`, optionally stopping each batch after `stop_after`
    /// visited entries to exercise resume-after-break.
    fn drain_by_batch(
        cursor: &mut dyn OwnedKVScan,
        batch: usize,
        stop_after: Option<usize>,
    ) -> Vec<(Key, Value)> {
        let mut out = Vec::new();
        loop {
            let mut seen = 0usize;
            let end = cursor
                .visit_batch(batch, &mut |k, v| {
                    out.push((k.to_vec(), v.to_vec()));
                    seen += 1;
                    if stop_after.is_some_and(|limit| seen >= limit) {
                        std::ops::ControlFlow::Break(())
                    } else {
                        std::ops::ControlFlow::Continue(())
                    }
                })
                .unwrap();
            if end == ScanBatchEnd::Exhausted {
                return out;
            }
        }
    }

    #[test]
    fn owned_memory_visit_batch_matches_next_entry_across_versions_and_modes() {
        use crate::kv::OwnedSessionFactory;

        let store = Arc::new(MemoryKV::new());
        let commit = |ops: &[(&str, Option<&str>)]| {
            let writer = store
                .clone()
                .begin_owned_transaction(TxnMode::ReadWrite)
                .unwrap();
            let lease = writer.acquire_lease().unwrap();
            lease
                .with_transaction(|transaction| {
                    for (k, v) in ops {
                        match v {
                            Some(v) => transaction.put(key(k), value(v))?,
                            None => transaction.delete(key(k))?,
                        }
                    }
                    Ok(())
                })
                .unwrap();
            lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            writer.commit().unwrap();
        };
        let mut seed: Vec<(String, Option<String>)> = (0..40)
            .map(|i| (format!("p:{i:03}"), Some(format!("v{i}"))))
            .collect();
        seed.push(("o:before".into(), Some("outside".into())));
        seed.push(("q:after".into(), Some("outside".into())));
        let seed_ops: Vec<(&str, Option<&str>)> = seed
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_deref()))
            .collect();
        commit(&seed_ops);
        // A snapshot taken now must keep seeing the seeded values after later commits.
        let old = store.clone().begin_owned_read(Default::default()).unwrap();
        commit(&[
            ("p:003", None),
            ("p:010", Some("changed")),
            ("p:041", Some("late")),
            ("p:000", None),
            ("p:039", None),
        ]);
        commit(&[("p:003", Some("again")), ("p:020", None)]);

        let scan_all = |session: &crate::kv::OwnedReadSession,
                        mode: Option<(usize, Option<usize>)>| {
            let lease = session.acquire_lease().unwrap();
            let mut cursor = lease
                .with_transaction(|transaction| transaction.scan_prefix(b"p:"))
                .unwrap();
            let out = match mode {
                None => drain_by_entry(cursor.as_mut()),
                Some((batch, stop)) => drain_by_batch(cursor.as_mut(), batch, stop),
            };
            // Exhaustion is idempotent for both drains.
            assert_eq!(cursor.next_entry().unwrap(), None);
            drop(cursor);
            lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            out
        };

        let current = store.clone().begin_owned_read(Default::default()).unwrap();
        let expected_current = scan_all(&current, None);
        assert!(expected_current.len() > 30);
        for (batch, stop) in [
            (1, None),
            (2, None),
            (7, None),
            (1000, None),
            (1000, Some(1)),
            (5, Some(3)),
        ] {
            let fresh = store.clone().begin_owned_read(Default::default()).unwrap();
            assert_eq!(
                scan_all(&fresh, Some((batch, stop))),
                expected_current,
                "current snapshot, batch {batch}, stop {stop:?}"
            );
        }
        // The pre-commit snapshot must not see later versions through either path.
        let old_entries = {
            let lease = old.acquire_lease().unwrap();
            let mut cursor = lease
                .with_transaction(|transaction| transaction.scan_prefix(b"p:"))
                .unwrap();
            let out = drain_by_batch(cursor.as_mut(), 6, None);
            drop(cursor);
            lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            out
        };
        assert_eq!(old_entries.len(), 40);
        assert_eq!(old_entries[3], (key("p:003"), value("v3")));
        assert_ne!(old_entries, expected_current);
    }

    #[test]
    fn owned_memory_visit_batch_tracks_reads_and_merges_pending_writes() {
        use crate::kv::OwnedSessionFactory;

        for (batched, pending) in [(false, true), (true, true), (false, false), (true, false)] {
            let store = Arc::new(MemoryKV::new());
            let seed = store
                .clone()
                .begin_owned_transaction(TxnMode::ReadWrite)
                .unwrap();
            let lease = seed.acquire_lease().unwrap();
            lease
                .with_transaction(|transaction| {
                    for i in 0..8 {
                        transaction.put(key(&format!("p:{i}")), value("seed"))?;
                    }
                    Ok(())
                })
                .unwrap();
            lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            seed.commit().unwrap();

            // A read-write scan with a pending write must interleave it by key.
            let reader = store
                .clone()
                .begin_owned_transaction(TxnMode::ReadWrite)
                .unwrap();
            let lease = reader.acquire_lease().unwrap();
            if pending {
                lease
                    .with_transaction(|transaction| {
                        transaction.put(key("p:3x"), value("pending"))?;
                        transaction.delete(key("p:5"))
                    })
                    .unwrap();
            }
            let mut cursor = lease
                .with_transaction(|transaction| transaction.scan_prefix(b"p:"))
                .unwrap();
            let entries = if batched {
                drain_by_batch(cursor.as_mut(), 3, None)
            } else {
                drain_by_entry(cursor.as_mut())
            };
            let keys: Vec<_> = entries.iter().map(|(k, _)| k.clone()).collect();
            let expected: &[&str] = if pending {
                &["p:0", "p:1", "p:2", "p:3", "p:3x", "p:4", "p:6", "p:7"]
            } else {
                &["p:0", "p:1", "p:2", "p:3", "p:4", "p:5", "p:6", "p:7"]
            };
            assert_eq!(keys, expected.iter().map(|k| key(k)).collect::<Vec<_>>());
            drop(cursor);
            if !pending {
                // A commit needs a write to be validated against the scan's read set.
                lease
                    .with_transaction(|transaction| transaction.put(key("z:1"), value("w")))
                    .unwrap();
            }
            lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            // The scan's read set must make a later conflicting commit fail the same way.
            let other = store
                .clone()
                .begin_owned_transaction(TxnMode::ReadWrite)
                .unwrap();
            let other_lease = other.acquire_lease().unwrap();
            other_lease
                .with_transaction(|transaction| transaction.put(key("p:1"), value("changed")))
                .unwrap();
            other_lease
                .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
                .unwrap();
            other.commit().unwrap();
            assert!(
                reader.commit().is_err(),
                "read set of a scan must conflict (batched: {batched}, pending: {pending})"
            );
        }
    }

    #[test]
    fn any_kv_memory_dispatches_to_owned_memory_session_without_borrowed_transaction() {
        use crate::kv::{AnyKV, OwnedSessionFactory};

        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let session = store
            .clone()
            .begin_owned_transaction(TxnMode::ReadWrite)
            .unwrap();
        let lease = session.acquire_lease().unwrap();
        lease
            .with_transaction(|transaction| transaction.put(key("owned"), value("value")))
            .unwrap();
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
        session.commit().unwrap();

        let read = store
            .clone()
            .begin_owned_read(crate::kv::OwnedReadOptions::default())
            .unwrap();
        let lease = read.acquire_lease().unwrap();
        assert_eq!(
            lease
                .with_transaction(|transaction| transaction.get(&key("owned")))
                .unwrap(),
            Some(value("value"))
        );
        lease
            .finish(crate::txn::OwnedLeaseOutcome::Exhausted)
            .unwrap();
    }

    #[test]
    fn memory_stats_tracks_put_and_delete() {
        let store = MemoryKV::new();
        let manager = store.txn_manager();

        let stats = manager.memory_stats();
        assert_eq!(stats.total_bytes, 0);
        assert_eq!(stats.kv_bytes, 0);
        assert_eq!(stats.index_bytes, 0);

        // Insert a value and commit.
        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.put(key("a"), value("1234")).unwrap(); // key=1, value=4 => 5 bytes
        manager.commit(txn).unwrap();

        let stats = manager.memory_stats();
        assert_eq!(stats.total_bytes, 5);
        assert_eq!(stats.kv_bytes, 5);
        assert_eq!(stats.index_bytes, 0);

        // Delete and ensure usage returns to zero.
        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.delete(key("a")).unwrap();
        manager.commit(txn).unwrap();

        let stats = manager.memory_stats();
        assert_eq!(stats.total_bytes, 0);
        assert_eq!(stats.kv_bytes, 0);
    }

    #[test]
    fn memory_limit_error_does_not_break_reads() {
        let store = MemoryKV::new_with_limit(Some(10));
        let manager = store.txn_manager();

        // First insert within limit: key(2) + value(4) = 6.
        let mut txn = manager.begin_internal(TxnMode::ReadWrite).unwrap();
        txn.put(key("k1"), value("vvvv")).unwrap();
        manager.commit(txn).unwrap();

        // Next insert would exceed limit: key(2) + value(6) + existing(6) -> 14 > 10.
        let mut txn2 = manager.begin_internal(TxnMode::ReadWrite).unwrap();
        txn2.put(key("k2"), value("vvvvvv")).unwrap();
        let result = manager.commit(txn2);
        assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));

        // Read still works and existing data intact.
        let mut read_txn = manager.begin_internal(TxnMode::ReadOnly).unwrap();
        let got = read_txn.get(&key("k1")).unwrap();
        assert_eq!(got, Some(value("vvvv")));

        // Memory usage stays at the previous successful commit.
        let stats = manager.memory_stats();
        assert_eq!(stats.total_bytes, 6);
    }

    struct VecWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for VecWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let mut guard = self.0.lock().unwrap();
            guard.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn compaction_skips_when_over_limit_and_logs_warning() {
        let store = MemoryKV::new_with_limit(Some(12));
        let manager = store.txn_manager();

        // Populate data to track current memory: key(2)+val(6)=8 bytes.
        let mut txn = manager.begin_internal(TxnMode::ReadWrite).unwrap();
        txn.put(key("k1"), value("123456")).unwrap();
        manager.commit(txn).unwrap();

        // Prepare log capture.
        let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_writer = {
            let buf = buffer.clone();
            move || VecWriter(buf.clone())
        };
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(Level::WARN)
            .with_writer(make_writer)
            .without_time()
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        // input=2 (assume one entry), output=10 => projected 8-2+10=16 > 12 -> skip.
        let ran = manager.compact_with_limit(2, 10, || Ok(())).unwrap();
        assert!(!ran);

        // Memory usage unchanged.
        assert_eq!(manager.memory_stats().total_bytes, 8);

        // Verify warning was logged.
        let log = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        assert!(
            log.contains("compaction skipped due to memory limit"),
            "expected warning log, got: {}",
            log
        );
    }
}
