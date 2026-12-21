//! MemTable implementation for the LSM-tree storage engine.
//!
//! This module provides an in-memory, ordered map with MVCC-style versioning. Each write inserts a
//! new version identified by `(timestamp, sequence)`. Reads at a given `read_timestamp` return the
//! latest version whose timestamp is `<= read_timestamp`.
//!
//! Internally, versions are stored in a single `BTreeMap`, ordered by the complete user key
//! followed by descending timestamp and sequence. Keeping these fields separate prevents
//! binary user keys (including NUL extensions) from interleaving with version metadata.
//! This representation is memory-only; WAL and SSTable formats are unchanged.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::ops::Bound;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use crate::types::{Key, Value};

/// MemTable entry (one MVCC version).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemTableEntry {
    /// Value bytes; `None` indicates a tombstone (delete marker).
    pub value: Option<Value>,
    /// MVCC timestamp.
    pub timestamp: u64,
    /// Sequence number for tie-breaking within the same timestamp.
    pub sequence: u64,
}

/// MemTable configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemTableConfig {
    /// Flush threshold in bytes (default: 64MB).
    pub flush_threshold: usize,
    /// Maximum immutable MemTable count (default: 4).
    pub max_immutable_count: usize,
}

impl Default for MemTableConfig {
    fn default() -> Self {
        Self {
            flush_threshold: 64 * 1024 * 1024,
            max_immutable_count: 4,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InternalKey {
    user_key: Key,
    timestamp: Reverse<u64>,
    sequence: Reverse<u64>,
}

// Borrow the composite ordering for seeks without copying the user key.
type SeekParts<'a> = (&'a [u8], Reverse<u64>, Reverse<u64>);
trait SeekKey {
    fn parts(&self) -> SeekParts<'_>;
}
impl SeekKey for InternalKey {
    fn parts(&self) -> SeekParts<'_> {
        (&self.user_key, self.timestamp, self.sequence)
    }
}
impl SeekKey for SeekParts<'_> {
    fn parts(&self) -> SeekParts<'_> {
        *self
    }
}
impl PartialEq for dyn SeekKey + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for dyn SeekKey + '_ {}
impl PartialOrd for dyn SeekKey + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for dyn SeekKey + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.parts().cmp(&other.parts())
    }
}
impl<'a> std::borrow::Borrow<dyn SeekKey + 'a> for InternalKey {
    fn borrow(&self) -> &(dyn SeekKey + 'a) {
        self
    }
}

impl MemTable {
    pub(super) fn first_visible(
        &self,
        imm: &std::collections::VecDeque<Arc<ImmutableMemTable>>,
        selection: crate::kv::VisitSelection<'_>,
        ts: u64,
        mut visit: impl FnMut(&[u8], &MemTableEntry) -> Result<(), crate::kv::VisitError>,
    ) -> Result<(), crate::kv::VisitError> {
        self.visit_versions(imm, selection, ts, |key, entry| {
            visit(key, entry)?;
            Ok(crate::kv::VisitFlow::Break(()))
        })
        .map(|_| ())
    }

    pub(super) fn visit_visible(
        &self,
        imm: &std::collections::VecDeque<Arc<ImmutableMemTable>>,
        selection: crate::kv::VisitSelection<'_>,
        ts: u64,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        self.visit_versions(imm, selection, ts, |key, entry| {
            match entry.value.as_deref() {
                Some(v) => visitor(key, include_value.then_some(v)),
                None => Ok(crate::kv::VisitFlow::Continue(())),
            }
        })
    }

    fn visit_versions(
        &self,
        imm: &std::collections::VecDeque<Arc<ImmutableMemTable>>,
        selection: crate::kv::VisitSelection<'_>,
        ts: u64,
        mut visit: impl FnMut(
            &[u8],
            &MemTableEntry,
        ) -> Result<crate::kv::VisitFlow, crate::kv::VisitError>,
    ) -> Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        use crate::kv::{VisitFlow, VisitSelection};
        if imm.is_empty() {
            if let VisitSelection::Range(start, end) = selection {
                return self.visit_active_range(start, end, ts, visit);
            }
        }
        let active = self.data.read().expect("memtable lock poisoned");
        let start = match selection {
            VisitSelection::Point(k) | VisitSelection::Range(k, _) => k,
        };
        let mut after: Option<&[u8]> = None;
        loop {
            let mut best: Option<(&[u8], &MemTableEntry)> = None;
            for table in std::iter::once(&*active).chain(imm.iter().rev().map(|t| &*t.data)) {
                let parts = match after {
                    Some(k) => (k, Reverse(0), Reverse(0)),
                    None => (start, Reverse(ts), Reverse(u64::MAX)),
                };
                let bound = if after.is_some() {
                    Excluded(&parts as &dyn SeekKey)
                } else {
                    Included(&parts as &dyn SeekKey)
                };
                for (key, entry) in table.range::<dyn SeekKey, _>((bound, Unbounded)) {
                    let k = key.user_key.as_slice();
                    if match selection {
                        VisitSelection::Point(target) => k != target,
                        VisitSelection::Range(_, end) => k >= end,
                    } {
                        break;
                    }
                    if entry.timestamp > ts {
                        continue;
                    }
                    if best.is_none_or(|(b, e)| {
                        k < b
                            || (k == b
                                && (entry.timestamp, entry.sequence) > (e.timestamp, e.sequence))
                    }) {
                        best = Some((k, entry));
                    }
                    break;
                }
            }
            let Some((key, entry)) = best else {
                break;
            };
            if visit(key, entry)?.is_break() {
                return Ok(VisitFlow::Break(()));
            }
            if matches!(selection, VisitSelection::Point(_)) {
                break;
            }
            after = Some(key);
        }
        Ok(VisitFlow::Continue(()))
    }

    /// One forward walk of the active memtable.
    ///
    /// Versions are newest-first. A timestamp above the snapshot is skipped
    /// without consuming the user key, and the first visible version, including
    /// a tombstone, hides every older version of that key.
    fn visit_active_range(
        &self,
        start: &[u8],
        end: &[u8],
        ts: u64,
        mut visit: impl FnMut(
            &[u8],
            &MemTableEntry,
        ) -> Result<crate::kv::VisitFlow, crate::kv::VisitError>,
    ) -> Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        use crate::kv::VisitFlow;
        if start >= end {
            return Ok(VisitFlow::Continue(()));
        }
        let data = self.data.read().expect("memtable lock poisoned");
        let mut previous = Vec::new();
        let mut have_previous = false;
        for (key, entry) in data.range((
            Included(internal_key_prefix(start)),
            Excluded(internal_key_prefix(end)),
        )) {
            let user_key = decode_user_key(key);
            if have_previous && previous.as_slice() == user_key {
                continue;
            }
            if entry.timestamp > ts {
                continue;
            }
            previous.clear();
            previous.extend_from_slice(user_key);
            have_previous = true;
            if visit(user_key, entry)?.is_break() {
                return Ok(VisitFlow::Break(()));
            }
        }
        Ok(VisitFlow::Continue(()))
    }
}

fn internal_key_prefix(user_key: &[u8]) -> InternalKey {
    internal_key(user_key, u64::MAX, u64::MAX)
}

fn internal_key(user_key: &[u8], timestamp: u64, sequence: u64) -> InternalKey {
    InternalKey {
        user_key: user_key.to_vec(),
        timestamp: Reverse(timestamp),
        sequence: Reverse(sequence),
    }
}

fn decode_user_key(internal_key: &InternalKey) -> &[u8] {
    &internal_key.user_key
}

fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    if prefix.is_empty() {
        return None;
    }
    let mut out = prefix.to_vec();
    for i in (0..out.len()).rev() {
        if out[i] != 0xFF {
            out[i] = out[i].wrapping_add(1);
            out.truncate(i + 1);
            return Some(out);
        }
    }
    None
}

fn update_min(atom: &AtomicU64, v: u64) {
    let mut cur = atom.load(Ordering::Relaxed);
    while v < cur {
        match atom.compare_exchange_weak(cur, v, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(next) => cur = next,
        }
    }
}

fn update_max(atom: &AtomicU64, v: u64) {
    let mut cur = atom.load(Ordering::Relaxed);
    while v > cur {
        match atom.compare_exchange_weak(cur, v, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(next) => cur = next,
        }
    }
}

/// In-memory, ordered map for LSM writes (MVCC).
#[derive(Debug)]
pub struct MemTable {
    /// Data store mapping internal composite keys to a versioned entry.
    data: RwLock<BTreeMap<InternalKey, MemTableEntry>>,
    /// Current memory usage (approx bytes).
    memory_usage: AtomicUsize,
    /// Minimum MVCC timestamp observed.
    min_timestamp: AtomicU64,
    /// Maximum MVCC timestamp observed.
    max_timestamp: AtomicU64,
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

impl MemTable {
    /// Create an empty MemTable.
    pub fn new() -> Self {
        Self {
            data: RwLock::new(BTreeMap::new()),
            memory_usage: AtomicUsize::new(0),
            min_timestamp: AtomicU64::new(u64::MAX),
            max_timestamp: AtomicU64::new(0),
        }
    }

    /// Current approximate memory usage in bytes.
    ///
    /// This is best-effort accounting intended for coarse thresholds (e.g. flush triggers).
    pub fn memory_usage_bytes(&self) -> usize {
        self.memory_usage.load(Ordering::Relaxed)
    }

    /// Stored MVCC versions, used for bounded private recovery accounting.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn version_count(&self) -> usize {
        self.data.read().expect("memtable lock poisoned").len()
    }

    /// Minimum timestamp inserted so far.
    pub fn min_timestamp(&self) -> Option<u64> {
        let v = self.min_timestamp.load(Ordering::Relaxed);
        if v == u64::MAX {
            None
        } else {
            Some(v)
        }
    }

    /// Maximum timestamp inserted so far.
    pub fn max_timestamp(&self) -> Option<u64> {
        let v = self.max_timestamp.load(Ordering::Relaxed);
        if self.memory_usage_bytes() == 0 {
            None
        } else {
            Some(v)
        }
    }

    fn insert_entry(&self, user_key: &[u8], entry: MemTableEntry) {
        let timestamp = entry.timestamp;
        let ikey = internal_key(user_key, timestamp, entry.sequence);
        let value_len = entry.value.as_ref().map(|v| v.len()).unwrap_or(0);
        let approx_bytes = user_key.len().saturating_add(16).saturating_add(value_len);

        let mut data = self.data.write().expect("memtable lock poisoned");
        if let Some(old) = data.insert(ikey, entry) {
            let old_value_len = old.value.as_ref().map(|v| v.len()).unwrap_or(0);
            let old_key_len = user_key.len().saturating_add(16);
            let old_bytes = old_key_len.saturating_add(old_value_len);
            self.memory_usage
                .fetch_sub(old_bytes.min(self.memory_usage_bytes()), Ordering::Relaxed);
        }
        self.memory_usage.fetch_add(approx_bytes, Ordering::Relaxed);
        drop(data);

        update_min(&self.min_timestamp, timestamp);
        update_max(&self.max_timestamp, timestamp);
    }

    /// Insert a Put (value may be empty).
    pub fn put(&self, key: Key, value: Value, timestamp: u64, sequence: u64) {
        self.insert_entry(
            &key,
            MemTableEntry {
                value: Some(value),
                timestamp,
                sequence,
            },
        );
    }

    /// Insert a Delete tombstone.
    pub fn delete(&self, key: Key, timestamp: u64, sequence: u64) {
        self.insert_entry(
            &key,
            MemTableEntry {
                value: None,
                timestamp,
                sequence,
            },
        );
    }

    /// Get the latest visible entry for `key` at `read_timestamp`.
    pub fn get(&self, key: &[u8], read_timestamp: u64) -> Option<MemTableEntry> {
        let start = internal_key(key, read_timestamp, u64::MAX);
        let end = internal_key(key, 0, 0);

        let data = self.data.read().expect("memtable lock poisoned");
        let range = data.range((Included(start), Included(end)));
        for (k, entry) in range {
            if decode_user_key(k) != key {
                break;
            }
            if entry.timestamp <= read_timestamp {
                return Some(entry.clone());
            }
        }
        None
    }

    fn collect_scan(
        &self,
        start: Bound<InternalKey>,
        end: Bound<InternalKey>,
        read_timestamp: u64,
    ) -> Vec<(Key, MemTableEntry)> {
        let data = self.data.read().expect("memtable lock poisoned");
        let mut out = Vec::new();
        let mut last_user_key: Option<Vec<u8>> = None;

        for (k, entry) in data.range((start, end)) {
            let user_key = decode_user_key(k);
            if last_user_key.as_deref() == Some(user_key) {
                continue;
            }
            if entry.timestamp > read_timestamp {
                // Newer than the read snapshot; keep scanning within the same user key group.
                // Because versions are sorted newest-first, we can't set last_user_key yet.
                continue;
            }
            last_user_key = Some(user_key.to_vec());
            out.push((user_key.to_vec(), entry.clone()));
        }
        out
    }

    /// Scan keys with the given prefix, returning at most one visible version per user key.
    pub fn scan_prefix(&self, prefix: &[u8], read_timestamp: u64) -> Vec<(Key, MemTableEntry)> {
        // Use internal key space boundary to avoid accidentally starting in the middle of the
        // version trailer region for a user key.
        let start = Included(internal_key_prefix(prefix));
        let end = next_prefix(prefix)
            .map(|key| Excluded(internal_key_prefix(&key)))
            .unwrap_or(Unbounded);
        self.collect_scan(start, end, read_timestamp)
    }

    /// Scan keys in `[start, end)`, returning at most one visible version per user key.
    pub fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Vec<(Key, MemTableEntry)> {
        self.collect_scan(
            Included(internal_key_prefix(start)),
            Excluded(internal_key_prefix(end)),
            read_timestamp,
        )
    }

    /// Return the first visible key strictly after `after` within an owned cursor bound.
    ///
    /// Unlike [`Self::scan_prefix`] and [`Self::scan_range`], this reads only until one
    /// visible user key is found.  Long-lived owned LSM cursors use it to avoid turning the
    /// whole MemTable result into a `Vec` before yielding their first row.
    pub fn next_visible_after(
        &self,
        after: Option<&[u8]>,
        start: &[u8],
        end: Option<&[u8]>,
        prefix: Option<&[u8]>,
        read_timestamp: u64,
    ) -> Option<(Key, MemTableEntry)> {
        let anchor = internal_key_prefix(after.unwrap_or(start));
        let data = self.data.read().expect("memtable lock poisoned");
        for (internal_key, entry) in data.range((Included(anchor), Unbounded)) {
            let user_key = decode_user_key(internal_key);
            if after.is_some_and(|last| user_key <= last) || user_key < start {
                continue;
            }
            if end.is_some_and(|range_end| user_key >= range_end) {
                return None;
            }
            if let Some(prefix) = prefix {
                if !user_key.starts_with(prefix) {
                    // The ordered map has reached the first key beyond this prefix.
                    return None;
                }
            }
            if entry.timestamp <= read_timestamp {
                return Some((user_key.to_vec(), entry.clone()));
            }
        }
        None
    }

    /// Collect up to `limit` visible live entries strictly after `after` in one ordered walk.
    ///
    /// This is the batched form of [`Self::next_visible_after`]: one lock acquisition and one
    /// seek serve many rows, so long read-only cursors do not re-seek the ordered map per key.
    /// Tombstoned keys are consumed without being returned.  The returned key is the last user
    /// key examined (live or deleted); callers resume strictly after it.  `None` means the
    /// range is exhausted.
    pub fn visible_batch_after(
        &self,
        after: Option<&[u8]>,
        start: &[u8],
        end: Option<&[u8]>,
        read_timestamp: u64,
        limit: usize,
        out: &mut Vec<(Key, Value)>,
    ) -> Option<Key> {
        let anchor = internal_key_prefix(after.unwrap_or(start));
        let data = self.data.read().expect("memtable lock poisoned");
        let mut resume: Option<Key> = None;
        let mut examined: Option<&[u8]> = after;
        for (internal_key, entry) in data.range((Included(anchor), Unbounded)) {
            let user_key = decode_user_key(internal_key);
            if examined.is_some_and(|last| user_key <= last) || user_key < start {
                continue;
            }
            if end.is_some_and(|range_end| user_key >= range_end) {
                break;
            }
            if entry.timestamp > read_timestamp {
                continue;
            }
            // First version visible at `read_timestamp` is the newest one for this key; older
            // versions of the same key are skipped by the `examined` comparison above.
            examined = Some(user_key);
            if let Some(value) = &entry.value {
                if out.len() >= limit {
                    break;
                }
                out.push((user_key.to_vec(), value.clone()));
            }
            resume = Some(user_key.to_vec());
        }
        resume
    }

    /// Convert this MemTable into an immutable snapshot.
    pub fn freeze(self) -> ImmutableMemTable {
        let min_timestamp = self.min_timestamp();
        let max_timestamp = self.max_timestamp();
        let memory_usage = self.memory_usage.load(Ordering::Relaxed);
        let data = self.data.into_inner().expect("memtable lock poisoned");
        ImmutableMemTable {
            data: Arc::new(data),
            memory_usage,
            min_timestamp,
            max_timestamp,
        }
    }
}

/// Read-only MemTable snapshot.
#[derive(Debug, Clone)]
pub struct ImmutableMemTable {
    data: Arc<BTreeMap<InternalKey, MemTableEntry>>,
    memory_usage: usize,
    min_timestamp: Option<u64>,
    max_timestamp: Option<u64>,
}

/// ImmutableMemTable のキャッシュ管理。
///
/// - `max_immutable_count` を超えないように、追加時にエビクションを行う。
/// - フラッシュ中（`flushing == true`）の MemTable はエビクトしない。
///
/// 注: この構造体はスレッドセーフではないため、呼び出し側で外側のロック（例: `RwLock`）を行うこと。
#[derive(Debug)]
pub struct ImmutableMemTableCache {
    max_immutable_count: usize,
    next_id: u64,
    entries: VecDeque<ImmutableMemTableCacheEntry>,
}

/// `ImmutableMemTableCache` 内で ImmutableMemTable を識別するための ID。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ImmutableMemTableId(u64);

#[derive(Debug)]
struct ImmutableMemTableCacheEntry {
    id: ImmutableMemTableId,
    table: Arc<ImmutableMemTable>,
    flushing: bool,
}

/// `try_push` の結果。
#[derive(Debug)]
pub struct ImmutableMemTablePushOutcome {
    /// 追加されたテーブルの ID。
    pub id: ImmutableMemTableId,
    /// エビクトされたテーブル（0 件以上）。
    pub evicted: Vec<ImmutableMemTableEvicted>,
}

/// エビクトされた ImmutableMemTable。
#[derive(Debug)]
pub struct ImmutableMemTableEvicted {
    /// エビクトされたテーブルの ID。
    pub id: ImmutableMemTableId,
    /// エビクトされたテーブル。
    pub table: Arc<ImmutableMemTable>,
}

impl ImmutableMemTableCache {
    /// 新しいキャッシュを作成する。
    pub fn new(max_immutable_count: usize) -> Self {
        Self {
            max_immutable_count,
            next_id: 1,
            entries: VecDeque::new(),
        }
    }

    /// 保持している immutable MemTable 数。
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// 空かどうか。
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// `max_immutable_count` を返す。
    pub fn max_immutable_count(&self) -> usize {
        self.max_immutable_count
    }

    /// immutable MemTable を追加する。
    ///
    /// `max_immutable_count` に達している場合は、エビクションできる候補を選び、空きが作れた場合のみ追加する。
    /// フラッシュ中の候補しかない場合は `None` を返して追加しない。
    pub fn try_push(
        &mut self,
        table: Arc<ImmutableMemTable>,
    ) -> Option<ImmutableMemTablePushOutcome> {
        if self.max_immutable_count == 0 {
            return None;
        }

        let mut evicted = Vec::new();
        while self.entries.len() >= self.max_immutable_count {
            let victim_index = self.select_eviction_candidate_index()?;
            let victim = self
                .entries
                .remove(victim_index)
                .expect("candidate index is in range");
            evicted.push(ImmutableMemTableEvicted {
                id: victim.id,
                table: victim.table,
            });
        }

        let id = ImmutableMemTableId(self.next_id);
        self.next_id = self.next_id.wrapping_add(1).max(1);
        self.entries.push_back(ImmutableMemTableCacheEntry {
            id,
            table,
            flushing: false,
        });
        Some(ImmutableMemTablePushOutcome { id, evicted })
    }

    /// ID で immutable MemTable を取得する（保持していれば）。
    pub fn get(&self, id: ImmutableMemTableId) -> Option<Arc<ImmutableMemTable>> {
        self.entries
            .iter()
            .find(|e| e.id == id)
            .map(|e| Arc::clone(&e.table))
    }

    /// フラッシュ中フラグを設定する（見つからなければ `false`）。
    pub fn set_flushing(&mut self, id: ImmutableMemTableId, flushing: bool) -> bool {
        let Some(entry) = self.entries.iter_mut().find(|e| e.id == id) else {
            return false;
        };
        entry.flushing = flushing;
        true
    }

    /// ID 指定でキャッシュから取り除く（見つからなければ `None`）。
    pub fn remove(&mut self, id: ImmutableMemTableId) -> Option<Arc<ImmutableMemTable>> {
        let index = self.entries.iter().position(|e| e.id == id)?;
        let entry = self.entries.remove(index)?;
        Some(entry.table)
    }

    fn select_eviction_candidate_index(&self) -> Option<usize> {
        // 優先度:
        // 1) flushing ではないこと（必須）
        // 2) max_timestamp が小さい（古い）ものを優先
        // 3) 同一なら memory_usage が大きいものを優先（よりメモリを回収）
        // 4) 最後に ID が小さい（古い生成順）もの
        let mut best: Option<(usize, u64, usize, u64)> = None;
        for (idx, entry) in self.entries.iter().enumerate() {
            if entry.flushing {
                continue;
            }
            let ts = entry.table.max_timestamp().unwrap_or(0);
            let mem = entry.table.memory_usage_bytes();
            let id = entry.id.0;

            let key = (idx, ts, mem, id);
            best = match best {
                None => Some(key),
                Some((best_idx, best_ts, best_mem, best_id)) => {
                    let better = (ts < best_ts)
                        || (ts == best_ts && mem > best_mem)
                        || (ts == best_ts && mem == best_mem && id < best_id);
                    if better {
                        Some((idx, ts, mem, id))
                    } else {
                        Some((best_idx, best_ts, best_mem, best_id))
                    }
                }
            };
        }
        best.map(|(idx, _, _, _)| idx)
    }
}

impl ImmutableMemTable {
    /// Persist every MVCC version, including tombstones, in SSTable order.
    /// Snapshot reads may still need versions older than the newest value.
    pub(crate) fn all_versions(&self) -> impl Iterator<Item = (Key, MemTableEntry)> + '_ {
        self.data
            .iter()
            .map(|(key, entry)| (key.user_key.clone(), entry.clone()))
    }

    /// Current approximate memory usage in bytes.
    ///
    /// This is best-effort accounting intended for coarse thresholds (e.g. flush triggers).
    pub fn memory_usage_bytes(&self) -> usize {
        self.memory_usage
    }

    /// Minimum timestamp observed in this snapshot (if any).
    pub fn min_timestamp(&self) -> Option<u64> {
        self.min_timestamp
    }

    /// Maximum timestamp observed in this snapshot (if any).
    pub fn max_timestamp(&self) -> Option<u64> {
        self.max_timestamp
    }

    /// Get the latest visible entry for `key` at `read_timestamp`.
    pub fn get(&self, key: &[u8], read_timestamp: u64) -> Option<MemTableEntry> {
        let start = internal_key(key, read_timestamp, u64::MAX);
        let end = internal_key(key, 0, 0);

        let range = self.data.range((Included(start), Included(end)));
        for (k, entry) in range {
            if decode_user_key(k) != key {
                break;
            }
            if entry.timestamp <= read_timestamp {
                return Some(entry.clone());
            }
        }
        None
    }

    fn collect_scan(
        &self,
        start: Bound<InternalKey>,
        end: Bound<InternalKey>,
        read_timestamp: u64,
    ) -> Vec<(Key, MemTableEntry)> {
        let mut out = Vec::new();
        let mut last_user_key: Option<Vec<u8>> = None;
        for (k, entry) in self.data.range((start, end)) {
            let user_key = decode_user_key(k);
            if last_user_key.as_deref() == Some(user_key) {
                continue;
            }
            if entry.timestamp > read_timestamp {
                continue;
            }
            last_user_key = Some(user_key.to_vec());
            out.push((user_key.to_vec(), entry.clone()));
        }
        out
    }

    /// Scan keys with the given prefix, returning at most one visible version per user key.
    pub fn scan_prefix(&self, prefix: &[u8], read_timestamp: u64) -> Vec<(Key, MemTableEntry)> {
        let start = Included(internal_key_prefix(prefix));
        let end = next_prefix(prefix)
            .map(|key| Excluded(internal_key_prefix(&key)))
            .unwrap_or(Unbounded);
        self.collect_scan(start, end, read_timestamp)
    }

    /// Scan keys in `[start, end)`, returning at most one visible version per user key.
    pub fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Vec<(Key, MemTableEntry)> {
        self.collect_scan(
            Included(internal_key_prefix(start)),
            Excluded(internal_key_prefix(end)),
            read_timestamp,
        )
    }

    /// Return the first visible key strictly after `after` within an owned cursor bound.
    ///
    /// This is the immutable counterpart of [`MemTable::next_visible_after`].  It deliberately
    /// does not allocate a result collection: an owned cursor asks again only after consuming
    /// the previously returned key.
    pub fn next_visible_after(
        &self,
        after: Option<&[u8]>,
        start: &[u8],
        end: Option<&[u8]>,
        prefix: Option<&[u8]>,
        read_timestamp: u64,
    ) -> Option<(Key, MemTableEntry)> {
        let anchor = internal_key_prefix(after.unwrap_or(start));
        for (internal_key, entry) in self.data.range((Included(anchor), Unbounded)) {
            let user_key = decode_user_key(internal_key);
            if after.is_some_and(|last| user_key <= last) || user_key < start {
                continue;
            }
            if end.is_some_and(|range_end| user_key >= range_end) {
                return None;
            }
            if let Some(prefix) = prefix {
                if !user_key.starts_with(prefix) {
                    return None;
                }
            }
            if entry.timestamp <= read_timestamp {
                return Some((user_key.to_vec(), entry.clone()));
            }
        }
        None
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    #[test]
    fn bounded_visit_merges_versions_and_stops_at_first_visible_key() {
        use crate::kv::{VisitError, VisitFlow, VisitSelection};
        let old = MemTable::new();
        for id in 0..4096u32 {
            old.put(
                id.to_be_bytes().to_vec(),
                vec![7; if id == 1 { 4096 } else { 1 }],
                1,
                1,
            );
        }
        let imm = VecDeque::from([Arc::new(old.freeze())]);
        let active = MemTable::new();
        active.delete(0u32.to_be_bytes().to_vec(), 2, 1);
        active.put(1u32.to_be_bytes().to_vec(), vec![9], 3, 1);
        let start = 0u32.to_be_bytes();
        let end = 4096u32.to_be_bytes();
        let range = VisitSelection::Range(&start, &end);
        let mut calls = 0;
        assert!(active
            .visit_visible(&imm, range, 2, false, &mut |k, v| {
                calls += 1;
                assert_eq!(k, &1u32.to_be_bytes());
                assert_eq!(v, None);
                Ok(VisitFlow::Break(()))
            })
            .unwrap()
            .is_break());
        assert_eq!(calls, 1);
        let one = 1u32.to_be_bytes();
        let point = VisitSelection::Point(&one);
        assert!(matches!(
            active.visit_visible(&imm, point, 2, true, &mut |_, v| {
                assert_eq!(v.unwrap().len(), 4096);
                Err(VisitError::MemoryDenied)
            }),
            Err(VisitError::MemoryDenied)
        ));
        assert!(active
            .visit_visible(&imm, point, 3, true, &mut |_, v| {
                assert_eq!(v, Some(&[9][..]));
                Ok(VisitFlow::Break(()))
            })
            .unwrap()
            .is_break());
    }

    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn binary_prefix_versions_match_reference(
            prefix in proptest::collection::vec(any::<u8>(), 0..16),
            timestamp in prop_oneof![Just(0), Just(u64::MAX - 1), 0u64..u64::MAX],
        ) {
            let mem = MemTable::new();
            let mut history = BTreeMap::<Key, Vec<MemTableEntry>>::new();
            for suffix in [b"".as_slice(), b"\0", b"\0\0", b"\x80", b"\xff"] {
                let mut key = prefix.clone();
                key.extend_from_slice(suffix);
                for (ts, seq, value) in [
                    (timestamp, 0, Some(b"old".to_vec())),
                    (timestamp + 1, 0, Some(b"new".to_vec())),
                    (timestamp + 1, u64::MAX, if suffix == b"\x80" { None } else { Some(b"winner".to_vec()) }),
                ] {
                    match &value {
                        Some(value) => mem.put(key.clone(), value.clone(), ts, seq),
                        None => mem.delete(key.clone(), ts, seq),
                    }
                    history.entry(key.clone()).or_default().push(MemTableEntry {
                        value, timestamp: ts, sequence: seq,
                    });
                }
            }
            let mut end = prefix.clone();
            end.extend_from_slice(b"\xff\0");
            macro_rules! verify {
                ($table:expr) => {
                    for read_ts in [0, timestamp, timestamp + 1, u64::MAX] {
                        let expected: Vec<_> = history.iter().filter_map(|(key, versions)| {
                            versions.iter().filter(|v| v.timestamp <= read_ts)
                                .max_by_key(|v| (v.timestamp, v.sequence))
                                .map(|v| (key.clone(), v.clone()))
                        }).collect();
                        for (key, versions) in &history {
                            let visible = versions.iter().filter(|v| v.timestamp <= read_ts)
                                .max_by_key(|v| (v.timestamp, v.sequence)).cloned();
                            prop_assert_eq!($table.get(key, read_ts), visible);
                        }
                        prop_assert_eq!($table.scan_prefix(&prefix, read_ts), expected.clone());
                        prop_assert_eq!($table.scan_range(&prefix, &end, read_ts), expected.clone());
                        let mut after: Option<Key> = None;
                        for row in &expected {
                            let found = $table.next_visible_after(after.as_deref(), &prefix, Some(&end), Some(&prefix), read_ts);
                            prop_assert_eq!(found, Some(row.clone()));
                            after = Some(row.0.clone());
                        }
                        prop_assert_eq!($table.next_visible_after(after.as_deref(), &prefix, Some(&end), Some(&prefix), read_ts), None);
                    }
                };
            }
            verify!(mem);
            let frozen = mem.freeze();
            verify!(frozen);
        }
    }

    #[test]
    fn get_obeys_read_timestamp_and_sequence() {
        let mem = MemTable::new();
        mem.put(b"k".to_vec(), b"v1".to_vec(), 10, 1);
        mem.put(b"k".to_vec(), b"v2".to_vec(), 20, 1);
        mem.put(b"k".to_vec(), b"v2b".to_vec(), 20, 2);

        assert_eq!(mem.get(b"k", 9), None);
        assert_eq!(mem.get(b"k", 10).unwrap().value.unwrap(), b"v1".to_vec());
        assert_eq!(mem.get(b"k", 20).unwrap().value.unwrap(), b"v2b".to_vec());
        assert_eq!(mem.get(b"k", 999).unwrap().value.unwrap(), b"v2b".to_vec());
    }

    #[test]
    fn tombstone_is_visible() {
        let mem = MemTable::new();
        mem.put(b"k".to_vec(), b"v".to_vec(), 10, 1);
        mem.delete(b"k".to_vec(), 20, 1);

        let e = mem.get(b"k", 20).unwrap();
        assert_eq!(e.value, None);
    }

    #[test]
    fn empty_immutable_range_visit_matches_prefix_scan() {
        let mem = MemTable::new();
        mem.put(b"p:a".to_vec(), b"old".to_vec(), 10, 1);
        mem.put(b"p:a".to_vec(), b"new".to_vec(), 30, 1);
        mem.put(b"p:b".to_vec(), b"b".to_vec(), 15, 1);
        mem.put(b"p:c".to_vec(), b"hidden".to_vec(), 5, 1);
        mem.delete(b"p:c".to_vec(), 12, 1);
        mem.put(b"p:d".to_vec(), b"future".to_vec(), 40, 1);
        mem.put(b"q:z".to_vec(), b"no".to_vec(), 10, 1);

        let imm = std::collections::VecDeque::new();
        let end = next_prefix(b"p:").expect("prefix successor");
        for read_ts in [11_u64, 20, 30, 40] {
            let scanned: Vec<_> = mem
                .scan_prefix(b"p:", read_ts)
                .into_iter()
                .filter_map(|(key, entry)| entry.value.map(|value| (key, value)))
                .collect();
            let mut visited = Vec::new();
            let flow = mem
                .visit_visible(
                    &imm,
                    crate::kv::VisitSelection::Range(b"p:", &end),
                    read_ts,
                    true,
                    &mut |key, value| {
                        visited.push((
                            key.to_vec(),
                            value.expect("tombstones stay hidden").to_vec(),
                        ));
                        Ok(crate::kv::VisitFlow::Continue(()))
                    },
                )
                .expect("range visit");
            assert!(flow.is_continue());
            assert_eq!(visited, scanned, "read_ts {read_ts}");
        }
    }

    #[test]
    fn range_visit_with_immutable_keeps_the_newer_visible_version() {
        let older = MemTable::new();
        older.put(b"p:a".to_vec(), b"old".to_vec(), 10, 1);
        let mut imm = std::collections::VecDeque::new();
        imm.push_back(std::sync::Arc::new(older.freeze()));
        let active = MemTable::new();
        active.put(b"p:a".to_vec(), b"new".to_vec(), 20, 1);
        active.put(b"p:b".to_vec(), b"b".to_vec(), 15, 1);
        let end = next_prefix(b"p:").expect("prefix successor");

        let mut at_12 = Vec::new();
        let older_flow = active
            .visit_visible(
                &imm,
                crate::kv::VisitSelection::Range(b"p:", &end),
                12,
                true,
                &mut |key, value| {
                    at_12.push((key.to_vec(), value.expect("value").to_vec()));
                    Ok(crate::kv::VisitFlow::Continue(()))
                },
            )
            .expect("older snapshot");
        assert!(older_flow.is_continue());
        assert_eq!(at_12, vec![(b"p:a".to_vec(), b"old".to_vec())]);

        let mut at_20 = Vec::new();
        let newer_flow = active
            .visit_visible(
                &imm,
                crate::kv::VisitSelection::Range(b"p:", &end),
                20,
                true,
                &mut |key, value| {
                    at_20.push((key.to_vec(), value.expect("value").to_vec()));
                    Ok(crate::kv::VisitFlow::Continue(()))
                },
            )
            .expect("newer snapshot");
        assert!(newer_flow.is_continue());
        assert_eq!(
            at_20,
            vec![
                (b"p:a".to_vec(), b"new".to_vec()),
                (b"p:b".to_vec(), b"b".to_vec())
            ]
        );
    }

    #[test]
    fn scan_prefix_returns_latest_visible_per_key() {
        let mem = MemTable::new();
        mem.put(b"p:a".to_vec(), b"v1".to_vec(), 10, 1);
        mem.put(b"p:a".to_vec(), b"v2".to_vec(), 20, 1);
        mem.put(b"p:b".to_vec(), b"x".to_vec(), 15, 1);
        mem.delete(b"p:c".to_vec(), 12, 1);
        mem.put(b"q:z".to_vec(), b"no".to_vec(), 99, 1);

        let got = mem.scan_prefix(b"p:", 20);
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].0, b"p:a".to_vec());
        assert_eq!(got[0].1.value.as_deref(), Some(b"v2".as_slice()));
        assert_eq!(got[1].0, b"p:b".to_vec());
        assert_eq!(got[2].0, b"p:c".to_vec());
        assert!(got[2].1.value.is_none());
    }

    #[test]
    fn scan_range_is_end_exclusive_and_obeys_read_timestamp() {
        let mem = MemTable::new();
        mem.put(b"a".to_vec(), b"1".to_vec(), 10, 1);
        mem.put(b"b".to_vec(), b"2_old".to_vec(), 10, 1);
        mem.put(b"b".to_vec(), b"2_new".to_vec(), 20, 1);
        mem.delete(b"c".to_vec(), 12, 1);
        mem.put(b"d".to_vec(), b"4".to_vec(), 40, 1);

        // [b, d) => b と c のみ（d は end で除外）
        let got = mem.scan_range(b"b", b"d", 15);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].0, b"b".to_vec());
        // ts=20 は見えないため古い版が返る
        assert_eq!(got[0].1.value.as_deref(), Some(b"2_old".as_slice()));
        assert_eq!(got[1].0, b"c".to_vec());
        // tombstone は返る（value == None）
        assert!(got[1].1.value.is_none());
    }

    #[test]
    fn freeze_produces_read_only_snapshot() {
        let mem = MemTable::new();
        mem.put(b"k".to_vec(), b"v".to_vec(), 10, 1);
        let imm = mem.freeze();
        assert_eq!(imm.get(b"k", 10).unwrap().value.unwrap(), b"v".to_vec());
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod cache {
    use super::*;

    fn frozen_with_ts(ts: u64, mem: usize) -> Arc<ImmutableMemTable> {
        let memtable = MemTable::new();
        memtable.put(b"k".to_vec(), vec![0u8; mem], ts, 1);
        Arc::new(memtable.freeze())
    }

    #[test]
    fn evicts_oldest_non_flushing_when_full() {
        let mut cache = ImmutableMemTableCache::new(2);

        let a = cache.try_push(frozen_with_ts(10, 10)).unwrap().id;
        let _b = cache.try_push(frozen_with_ts(20, 10)).unwrap().id;
        let outcome = cache.try_push(frozen_with_ts(30, 10)).unwrap();

        assert_eq!(cache.len(), 2);
        assert_eq!(outcome.evicted.len(), 1);
        assert_eq!(outcome.evicted[0].id, a);
        assert!(cache.get(a).is_none());
    }

    #[test]
    fn does_not_evict_flushing_entries() {
        let mut cache = ImmutableMemTableCache::new(2);

        let a = cache.try_push(frozen_with_ts(10, 10)).unwrap().id;
        let b = cache.try_push(frozen_with_ts(20, 10)).unwrap().id;
        assert!(cache.set_flushing(a, true));
        assert!(cache.set_flushing(b, true));

        // どちらも flushing のため、追加できない（max を超えることはしない）
        assert!(cache.try_push(frozen_with_ts(30, 10)).is_none());
        assert_eq!(cache.len(), 2);
        assert!(cache.get(a).is_some());
        assert!(cache.get(b).is_some());
    }

    #[test]
    fn eviction_prefers_older_then_larger_memory() {
        let mut cache = ImmutableMemTableCache::new(2);

        // 同一 timestamp の場合はメモリが大きい方が先にエビクトされる。
        let a = cache.try_push(frozen_with_ts(10, 5)).unwrap().id;
        let b = cache.try_push(frozen_with_ts(10, 50)).unwrap().id;
        let outcome = cache.try_push(frozen_with_ts(11, 5)).unwrap();

        assert_eq!(outcome.evicted.len(), 1);
        assert_eq!(outcome.evicted[0].id, b);
        assert!(cache.get(a).is_some());
        assert!(cache.get(b).is_none());
    }
}
