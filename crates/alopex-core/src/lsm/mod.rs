//! ディスク永続化向けの LSM-Tree 実装。
//!
//! このモジュールは「単一 `.alopex` ファイル」方針の Disk モード向けに、WAL / MemTable /
//! SSTable / Compaction を統合する `LsmKV` の土台を提供する。
//!
//! 仕様: `docs-internal/specs/lsm-tree-file-mode-spec.md`

pub mod buffer_pool;
pub mod checkpoint;
#[cfg(not(target_arch = "wasm32"))]
mod compact;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod compaction_tests;
pub mod container;
pub mod free_space;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod journal_tests;
mod lock;
pub mod memtable;
pub mod metrics;
#[cfg(not(target_arch = "wasm32"))]
pub mod overflow;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod publication_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod read_path_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod scan_tests;
mod snapshot;
pub mod sstable;
pub mod wal;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod wal_capacity_tests;

#[cfg(feature = "test-utils")]
use std::cell::Cell;
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::compaction::leveled::{KeyRange, LeveledCompactionConfig, SSTableMeta};
use crate::error::{Error, Result};
use crate::kv::{
    KVStore, KVTransaction, KeySearchCancellation, KeySearchPage, KeySearchRequest, OwnedKVScan,
};
use crate::lsm::buffer_pool::{BufferPool, BufferPoolConfig};
use crate::lsm::checkpoint::{load_checkpoint_meta, save_checkpoint_meta, CheckpointMeta};
pub use crate::lsm::container::{ConvergePolicy, ConvergeResult};
pub use crate::lsm::lock::{is_lock_file, LOCK_FILE_NAME};
use crate::lsm::memtable::{ImmutableMemTable, MemTable, MemTableConfig, MemTableEntry};
use crate::lsm::metrics::{LsmMetrics, LsmMetricsSnapshot};
pub(crate) use crate::lsm::snapshot::SnapshotPin;
use crate::lsm::sstable::{
    SSTableConfig, SSTableCursor, SSTableEntry, SSTableReader, SSTableWriter,
};
use crate::lsm::wal::{
    detect_wal_format_version, SyncMode, WalBatchOp, WalConfig, WalEntry, WalEntryPayload,
    WalOpType, WalReader, WalWriter, WAL_FORMAT_VERSION,
};
use crate::storage::format::WriteThrottleConfig;
use crate::txn::TxnManager;
use crate::types::{Key, TxnId, TxnMode, Value};
use tracing::{info, warn};

/// スレッドアクセスモード。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadMode {
    /// マルチスレッド同時アクセス（デフォルト）。
    MultiThread,
    /// シングルスレッド専有アクセス（ロックオーバーヘッド最小）。
    SingleThread,
}

/// Logical bytes of the live WAL write set. Before-images, savepoint copies and allocator overhead
/// are separate; the payload count excludes the single 16-byte stream header.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteSetUsage {
    #[cfg(not(target_arch = "wasm32"))]
    encoded: u64,
    #[cfg(not(target_arch = "wasm32"))]
    replay: usize,
}

/// LSM-Tree の設定。
#[derive(Debug, Clone)]
pub struct LsmKVConfig {
    /// WAL 設定。
    pub wal: WalConfig,
    /// チェックポイント設定。
    pub checkpoint: CheckpointConfig,
    /// MemTable 設定。
    pub memtable: MemTableConfig,
    /// SSTable 設定。
    pub sstable: SSTableConfig,
    /// Compaction 設定。
    pub compaction: LeveledCompactionConfig,
    /// バッファプール設定。
    pub buffer_pool: BufferPoolConfig,
    /// スレッドモード。
    pub thread_mode: ThreadMode,
    /// 書き込みスロットリング設定。
    pub write_throttle: WriteThrottleConfig,
    /// 単一 `.alopex` ファイルへの収束ポリシー。
    ///
    /// 既定の [`ConvergePolicy::SidecarOnly`] は `X.alopex.d` サイドカーだけを対象に
    /// するため、素のディレクトリ運用（`alopex-server` を含む）の挙動は変わらない。
    pub converge: ConvergePolicy,
    /// ハンドル解放時にサイドカー作業ディレクトリを削除するか。
    pub prune_sidecar_on_drop: bool,
}

/// チェックポイント設定。
#[derive(Debug, Clone)]
pub struct CheckpointConfig {
    /// WAL サイズ閾値（バイト）。
    pub wal_size_threshold: u64,
    /// 最小チェックポイント間隔（ms）。
    pub min_interval_ms: u64,
    /// 自動チェックポイントを有効にするか。
    pub auto_checkpoint: bool,
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self {
            wal_size_threshold: 64 * 1024 * 1024,
            min_interval_ms: 60_000,
            auto_checkpoint: true,
        }
    }
}

impl Default for LsmKVConfig {
    fn default() -> Self {
        let wal = WalConfig {
            sync_mode: SyncMode::BatchSync {
                max_batch_size: 1024,
                max_wait_ms: 10,
            },
            ..WalConfig::default()
        };

        // 仕様書のデフォルトは LZ4 だが、機能フラグ未指定でもコンパイルできるように分岐する。
        #[cfg(feature = "compression-lz4")]
        let sstable = SSTableConfig {
            compression: crate::lsm::sstable::CompressionType::Lz4,
            ..SSTableConfig::default()
        };
        #[cfg(not(feature = "compression-lz4"))]
        let sstable = SSTableConfig::default();

        Self {
            wal,
            checkpoint: CheckpointConfig::default(),
            memtable: MemTableConfig::default(),
            sstable,
            compaction: LeveledCompactionConfig::default(),
            buffer_pool: BufferPoolConfig::default(),
            thread_mode: ThreadMode::MultiThread,
            write_throttle: WriteThrottleConfig::default(),
            converge: ConvergePolicy::default(),
            prune_sidecar_on_drop: true,
        }
    }
}

/// WAL リカバリの診断結果。
#[derive(Debug, Clone)]
pub struct RecoveryResult {
    /// リカバリで適用したエントリ数。
    pub entries_recovered: usize,
    /// 最後に適用した LSN。
    pub last_lsn: u64,
    /// 非致命的な警告メッセージ。
    pub warnings: Vec<String>,
    /// リカバリ停止理由（ある場合）。
    pub stop_reason: Option<String>,
    /// チェックポイント LSN（利用時のみ）。
    pub checkpoint_lsn: Option<u64>,
}

/// 収束が O(N) コストとして目に見えるサイズの閾値（1 GiB）。
#[cfg(not(target_arch = "wasm32"))]
const CONVERGE_WARN_BYTES: u64 = 1024 * 1024 * 1024;

/// 同時に開いたままにする SSTable リーダーの上限（ファイルディスクリプタ保護）。
const SSTABLE_READER_CACHE_LIMIT: usize = 256;

#[cfg(feature = "test-utils")]
thread_local! {
    static TEST_SSTABLE_OPEN_COUNT: Cell<usize> = const { Cell::new(0) };
}

#[cfg(feature = "test-utils")]
fn record_test_sstable_open() {
    TEST_SSTABLE_OPEN_COUNT.with(|count| count.set(count.get().saturating_add(1)));
}

/// Table ids are internal sequential integers, so a multiplicative hash spreads them well and
/// avoids running SipHash on every read that looks up a table's reader.
#[derive(Default, Clone, Copy)]
struct TableIdHasher(u64);

impl std::hash::Hasher for TableIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(*b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

type TableIdBuildHasher = std::hash::BuildHasherDefault<TableIdHasher>;

/// Cache of opened SSTable readers, keyed by file id.
///
/// [`SSTableReader::open`] re-reads the whole file to verify its CRC32, so
/// opening one per point lookup makes a single `get` cost the total size of every
/// live SSTable. Tables are immutable once written and file ids are never reused,
/// so a cached reader can never go stale; the only bound needed is on open file
/// descriptors.
#[derive(Default)]
struct SSTableReaderCache {
    readers: Mutex<ReaderSlots>,
    /// Table ids whose whole-file CRC passed in this process. Tables are immutable and ids only
    /// grow, so this survives reader-cache eviction (one u64 per table).
    verified: Mutex<HashSet<u64, TableIdBuildHasher>>,
}

/// Open readers with a use stamp. When full, the least recently used reader is closed, so a
/// store with more tables than the limit keeps its hot tables open instead of dropping all.
#[derive(Default)]
struct ReaderSlots {
    map: HashMap<u64, (Arc<Mutex<SSTableReader>>, u64), TableIdBuildHasher>,
    clock: u64,
}

impl ReaderSlots {
    fn touch(&mut self, file_id: u64) -> Option<Arc<Mutex<SSTableReader>>> {
        self.clock += 1;
        let clock = self.clock;
        self.map.get_mut(&file_id).map(|(reader, used)| {
            *used = clock;
            Arc::clone(reader)
        })
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn clear(&mut self) {
        self.map.clear();
    }
}

impl SSTableReaderCache {
    fn get_or_open(
        &self,
        file_id: u64,
        location: impl FnOnce() -> sstable::TableLocation,
    ) -> Result<Arc<Mutex<SSTableReader>>> {
        if let Some(reader) = self
            .readers
            .lock()
            .expect("lsm sstable reader cache poisoned")
            .touch(file_id)
        {
            return Ok(reader);
        }

        #[cfg(feature = "test-utils")]
        record_test_sstable_open();
        // A table evicted from the cache was already fully checksummed; reopening it only
        // re-runs the structural checks (block CRCs are still checked on every read).
        let verified = self.is_verified(file_id);
        let opened = Arc::new(Mutex::new(SSTableReader::open_at(&location(), !verified)?));
        self.insert(file_id, opened)
    }

    /// Keep an already-validated reader (for example one opened while loading levels) so the
    /// first lookup does not re-read and re-checksum the whole file.
    fn insert(
        &self,
        file_id: u64,
        opened: Arc<Mutex<SSTableReader>>,
    ) -> Result<Arc<Mutex<SSTableReader>>> {
        let mut cache = self
            .readers
            .lock()
            .expect("lsm sstable reader cache poisoned");
        if let Some(existing) = cache.touch(file_id) {
            return Ok(existing);
        }
        if cache.map.len() >= SSTABLE_READER_CACHE_LIMIT {
            if let Some(&coldest) = cache
                .map
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(id, _)| id)
            {
                cache.map.remove(&coldest);
            }
        }
        let clock = cache.clock;
        cache.map.insert(file_id, (Arc::clone(&opened), clock));
        drop(cache);
        self.mark_verified(file_id);
        Ok(opened)
    }

    /// Drop a retired table's reader and verification mark.
    #[cfg(not(target_arch = "wasm32"))]
    fn forget(&self, file_id: u64) {
        self.readers
            .lock()
            .expect("lsm sstable reader cache poisoned")
            .map
            .remove(&file_id);
        self.verified
            .lock()
            .expect("lsm sstable verified set poisoned")
            .remove(&file_id);
    }

    /// The cached reader for a table, without opening one.
    fn cached(&self, file_id: u64) -> Option<Arc<Mutex<SSTableReader>>> {
        self.readers
            .lock()
            .expect("lsm sstable reader cache poisoned")
            .touch(file_id)
    }

    fn is_verified(&self, file_id: u64) -> bool {
        self.verified
            .lock()
            .expect("lsm sstable verified set poisoned")
            .contains(&file_id)
    }

    fn mark_verified(&self, file_id: u64) {
        self.verified
            .lock()
            .expect("lsm sstable verified set poisoned")
            .insert(file_id);
    }
}

impl std::fmt::Debug for SSTableReaderCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let open_readers = self.readers.lock().map(|cache| cache.len()).unwrap_or(0);
        f.debug_struct("SSTableReaderCache")
            .field("open_readers", &open_readers)
            .finish()
    }
}

/// チェックポイント実行結果。
#[derive(Debug, Clone)]
pub struct CheckpointResult {
    /// Checkpoint LSN captured during the run.
    pub checkpoint_lsn: u64,
    /// WAL bytes reclaimed by advancing the start offset.
    pub wal_bytes_reclaimed: u64,
    /// Total checkpoint duration in milliseconds.
    pub duration_ms: u64,
}

/// タイムスタンプ生成器（単調増加）。
#[derive(Debug)]
pub struct TimestampOracle {
    next: AtomicU64,
}

impl TimestampOracle {
    /// 新しいオラクルを作成する。
    pub fn new(start: u64) -> Self {
        Self {
            next: AtomicU64::new(start),
        }
    }

    /// 新しいタイムスタンプを発行する。
    pub fn next_timestamp(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Latest issued timestamp without incrementing.
    pub fn current_timestamp(&self) -> u64 {
        self.next.load(Ordering::Relaxed).saturating_sub(1)
    }
}

/// LSM 用トランザクションマネージャ（詳細はタスク 3.3 で実装）。
#[derive(Debug)]
pub struct LsmTxnManager {
    next_txn_id: AtomicU64,
}

impl Default for LsmTxnManager {
    fn default() -> Self {
        Self {
            next_txn_id: AtomicU64::new(1),
        }
    }
}

#[derive(Debug, Clone, Copy)]
/// `LsmKV` に紐づくトランザクションマネージャの参照。
pub struct LsmTxnManagerRef<'a> {
    store: &'a LsmKV,
}

impl<'a> LsmTxnManagerRef<'a> {
    fn allocate_txn_id(&self) -> TxnId {
        TxnId(
            self.store
                .txn_manager
                .next_txn_id
                .fetch_add(1, Ordering::Relaxed),
        )
    }
}

/// Bounds shared by an owned LSM cursor and its per-SSTable cursors.
///
/// The type contains only key boundaries, not a materialized result set.  Its `end` is exclusive
/// when present; an all-`0xff` prefix has no finite lexical successor and therefore no end.
#[derive(Debug, Clone)]
pub(crate) struct OwnedLsmScanBounds {
    start: Key,
    end: Option<Key>,
    prefix: Option<Key>,
}

impl OwnedLsmScanBounds {
    /// Construct a prefix bound.
    pub(crate) fn prefix(prefix: Key) -> Self {
        let end = lexical_prefix_end(&prefix);
        Self {
            start: prefix.clone(),
            end,
            prefix: Some(prefix),
        }
    }

    /// Construct a half-open range bound.
    pub(crate) fn range(start: Key, end: Key) -> Self {
        Self {
            start,
            end: Some(end),
            prefix: None,
        }
    }

    /// Construct an unbounded range at or after `start`.
    pub(crate) fn from(start: Key) -> Self {
        Self {
            start,
            end: None,
            prefix: None,
        }
    }

    /// Inclusive start key.
    pub(crate) fn start(&self) -> &Key {
        &self.start
    }

    /// Exclusive end key, when the range has a finite end.
    pub(crate) fn end(&self) -> Option<&Key> {
        self.end.as_ref()
    }

    /// Optional prefix constraint.
    pub(crate) fn prefix_constraint(&self) -> Option<&Key> {
        self.prefix.as_ref()
    }

    /// Whether `key` belongs to this cursor's result domain.
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice()
            && self.end.as_ref().is_none_or(|end| key < end.as_slice())
            && self
                .prefix
                .as_ref()
                .is_none_or(|prefix| key.starts_with(prefix))
    }
}

fn lexical_prefix_end(prefix: &[u8]) -> Option<Key> {
    if prefix.is_empty() {
        return None;
    }
    let mut end = prefix.to_vec();
    for index in (0..end.len()).rev() {
        if end[index] != u8::MAX {
            end[index] = end[index].saturating_add(1);
            end.truncate(index + 1);
            return Some(end);
        }
    }
    None
}

/// Reader/writer gate that keeps an owned cursor's LSM source layout stable.
///
/// It is deliberately not an `RwLockReadGuard`: cursors own this small guard without borrowing
/// the store, while legacy and owned writers wait before replacing/flushing source structures.
#[derive(Debug, Default)]
struct OwnedLsmSnapshotGate {
    state: Mutex<OwnedLsmSnapshotGateState>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct OwnedLsmSnapshotGateState {
    readers: usize,
    writer: bool,
}

impl OwnedLsmSnapshotGate {
    fn acquire_reader(self: &Arc<Self>) -> OwnedLsmSnapshotReader {
        let mut state = self.state.lock().expect("lsm snapshot gate mutex poisoned");
        while state.writer {
            state = self
                .changed
                .wait(state)
                .expect("lsm snapshot gate mutex poisoned");
        }
        state.readers = state.readers.saturating_add(1);
        OwnedLsmSnapshotReader {
            gate: self.clone(),
            released: false,
        }
    }

    fn acquire_writer(self: &Arc<Self>) -> OwnedLsmSnapshotWriter {
        let mut state = self.state.lock().expect("lsm snapshot gate mutex poisoned");
        while state.writer || state.readers != 0 {
            state = self
                .changed
                .wait(state)
                .expect("lsm snapshot gate mutex poisoned");
        }
        state.writer = true;
        OwnedLsmSnapshotWriter {
            gate: self.clone(),
            released: false,
        }
    }
}

/// Owned cursor's source-stability token.
pub(crate) struct OwnedLsmSnapshotReader {
    gate: Arc<OwnedLsmSnapshotGate>,
    released: bool,
}

impl Drop for OwnedLsmSnapshotReader {
    fn drop(&mut self) {
        if !self.released {
            let mut state = self
                .gate
                .state
                .lock()
                .expect("lsm snapshot gate mutex poisoned");
            state.readers = state.readers.saturating_sub(1);
            self.released = true;
            self.gate.changed.notify_all();
        }
    }
}

struct OwnedLsmSnapshotWriter {
    gate: Arc<OwnedLsmSnapshotGate>,
    released: bool,
}

impl Drop for OwnedLsmSnapshotWriter {
    fn drop(&mut self) {
        if !self.released {
            let mut state = self
                .gate
                .state
                .lock()
                .expect("lsm snapshot gate mutex poisoned");
            state.writer = false;
            self.released = true;
            self.gate.changed.notify_all();
        }
    }
}

/// LSM-Tree ベースの KV ストア（Disk モード）。
///
/// 設計: 仕様書 §4.1
#[derive(Debug)]
pub struct LsmKV {
    /// 設定。
    pub config: LsmKVConfig,
    /// データディレクトリ。
    pub data_dir: PathBuf,
    /// SSTable ディレクトリ。
    pub sst_dir: PathBuf,
    /// WAL ファイルパス。
    pub wal_path: PathBuf,
    /// WAL Writer。
    pub wal: RwLock<WalWriter>,
    /// アクティブ MemTable。
    pub active_memtable: RwLock<MemTable>,
    /// Immutable MemTable キュー。
    pub immutable_memtables: RwLock<VecDeque<Arc<ImmutableMemTable>>>,
    /// レベル別 SSTable 一覧（コンパクションの単位）。
    pub levels: RwLock<Vec<Vec<SSTableMeta>>>,
    /// SSTable データブロックのバッファプール。
    pub buffer_pool: BufferPool,
    /// 開いたままにする SSTable リーダー（file_id -> reader）。
    sstable_readers: SSTableReaderCache,
    /// メトリクス（Atomic カウンタ）。
    pub metrics: Arc<LsmMetrics>,
    /// タイムスタンプオラクル。
    pub ts_oracle: TimestampOracle,
    /// トランザクションマネージャ。
    pub txn_manager: LsmTxnManager,
    /// コミットの直列化ロック（OCC の検証ウィンドウを閉じる）。
    pub commit_lock: Mutex<()>,
    /// Read timestamps still in use; their minimum bounds what compaction may discard.
    snapshots: Arc<snapshot::SnapshotRegistry>,
    /// Source-layout stability gate for owned incremental cursors.
    owned_snapshot_gate: Arc<OwnedLsmSnapshotGate>,
    /// 次に割り当てる SSTable ID。
    pub next_sstable_id: AtomicU64,
    /// WAL の現在使用量（バイト）。
    pub wal_used_bytes: AtomicU64,
    /// 最終チェックポイント時刻（epoch ms）。
    pub last_checkpoint_ms: AtomicU64,
    /// 収束先の `.alopex` コンテナ（対象外なら `None`）。
    container_path: Option<PathBuf>,
    /// Tables read in place from the container instead of from `sst_dir` (fixed at open).
    #[cfg(unix)]
    embedded_tables: container::EmbeddedTables,
    #[cfg(not(target_arch = "wasm32"))]
    overflow: Option<overflow::OverflowState>,
    /// 直近の収束以降にコミットがあったか。
    dirty: AtomicBool,
    /// コンテナが現在の状態を完全に含んでいるか。
    container_current: AtomicBool,
    /// `close()` 済みか（多重 close と Drop 時の二重収束を防ぐ）。
    closed: AtomicBool,
    /// データディレクトリの排他ロック（issue #181）。
    ///
    /// **必ず最後のフィールドに置くこと。** Rust はフィールドを宣言順に破棄し、
    /// `Drop::drop` 本体はそのすべてより前に走る。converge と `prune_sidecar` は
    /// その本体の中で実行されるので、ここに置くことで「サイドカーを消し終えるまで
    /// ロックが効いている」ことが型レベルで保証される（裁定 D6）。
    _open_lock: lock::DirectoryLock,
}

impl LsmKV {
    /// Allocate a read timestamp and keep it pinned (so compaction preserves every version it
    /// can see) until the returned guard drops.
    pub(crate) fn pin_snapshot(&self) -> snapshot::SnapshotPin {
        self.snapshots.pin(&self.ts_oracle)
    }

    /// Allocate a transaction id for an owned local session without borrowing this store.
    pub(crate) fn allocate_owned_transaction_id(&self) -> TxnId {
        TxnId(self.txn_manager.next_txn_id.fetch_add(1, Ordering::Relaxed))
    }

    /// LsmKV をデフォルト設定で開く。
    ///
    /// `path` はデータディレクトリとして扱い、内部で WAL ファイルを作成/再利用する。
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let (store, _recovery) = Self::open_with_config(path, LsmKVConfig::default())?;
        Ok(store)
    }

    /// 設定付きで LsmKV を開く。
    ///
    /// 既存 WAL がある場合は WAL をリプレイして MemTable を復元する（クラッシュリカバリ）。
    ///
    /// # Errors
    ///
    /// Returns [`Error::AlreadyOpen`] when another handle — in this process or any
    /// other — already holds this data directory (issue #181). The lock is taken
    /// **before** anything else happens, in particular before the container
    /// rehydrate path, which `remove_dir_all`s and rewrites the sidecar (裁定 D5).
    pub fn open_with_config(
        path: impl AsRef<Path>,
        config: LsmKVConfig,
    ) -> Result<(Self, RecoveryResult)> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            Self::open_inner(path, config, None)
        }
        #[cfg(target_arch = "wasm32")]
        {
            Self::open_inner(path, config)
        }
    }

    /// Preflight the replacement against individual and aggregate write-set
    /// budgets. Publish the returned counters only with a successful insertion.
    pub(crate) fn validate_overflow_write(
        &self,
        usage: WriteSetUsage,
        key: &[u8],
        value: Option<&[u8]>,
        previous: Option<&Option<Value>>,
    ) -> Result<WriteSetUsage> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(state) = &self.overflow {
            return state.validate_write(usage, key, value, previous);
        }
        let _ = (key, value, previous);
        Ok(usage)
    }

    /// Open with explicitly bounded WAL overflow. Reopening requires the same
    /// opt-in; the durable container/WAL fence intentionally excludes old readers.
    /// Windows uses synced, closed files and write-through publication, including
    /// newly created ancestors. Publication failures are returned to the caller.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open_with_overflow(
        path: impl AsRef<Path>,
        config: LsmKVConfig,
        overflow: overflow::LsmOverflowConfig,
    ) -> Result<(Self, RecoveryResult)> {
        overflow.validate()?;
        wal::overflow::validate_wal_config(&config.wal)?;
        Self::open_inner(path, config, Some(overflow))
    }

    fn open_inner(
        path: impl AsRef<Path>,
        config: LsmKVConfig,
        #[cfg(not(target_arch = "wasm32"))] overflow: Option<overflow::LsmOverflowConfig>,
    ) -> Result<(Self, RecoveryResult)> {
        let data_dir = path.as_ref().to_path_buf();
        let metrics = Arc::new(LsmMetrics::default());

        // WASM has no container writer, so it must keep `container_path` at None
        // exactly as `restore_from_container` used to return it there.
        #[cfg(not(target_arch = "wasm32"))]
        let container_path = container::container_path_for(&data_dir, &config.converge);
        #[cfg(target_arch = "wasm32")]
        let container_path: Option<PathBuf> = None;

        #[cfg(not(target_arch = "wasm32"))]
        let publication_directories = if overflow.is_some() {
            overflow::publication_directories(&data_dir, container_path.as_deref())?
        } else {
            Vec::new()
        };

        // Single-process enforcement comes first: everything below this line,
        // starting with the rehydrate, is destructive.
        let open_lock =
            lock::acquire(&data_dir, &lock::lock_path_for(&data_dir, &config.converge))?;

        #[cfg(not(target_arch = "wasm32"))]
        overflow::check_container_access(container_path.as_deref(), overflow.is_some())?;
        let restored =
            Self::restore_from_container(&data_dir, container_path.as_deref(), &config, &metrics)?;

        crate::storage::publication::create_dir_all(&data_dir)?;
        let wal_path = data_dir.join(container::SIDECAR_WAL_FILE);
        let rehydrated = restored.is_some();
        let Restored {
            prechecked,
            table_levels,
            #[cfg(unix)]
                embedded: mut embedded_tables,
        } = restored.unwrap_or_default();
        #[cfg(unix)]
        let mut table_levels = table_levels;
        #[cfg(unix)]
        let mut prechecked = prechecked;
        // A sidecar that reads tables in place from its container keeps a table list where
        // older versions expect the table directory, and flushes into `tables/` instead.
        #[cfg(not(target_arch = "wasm32"))]
        let in_place = container::has_embedded_fence(&data_dir);
        #[cfg(target_arch = "wasm32")]
        let in_place = false;
        #[cfg(unix)]
        if in_place && !rehydrated {
            let container = container_path.as_deref().ok_or_else(|| {
                Error::InvalidFormat(
                    "sidecar reads tables from a container but none is configured".into(),
                )
            })?;
            let (attached, levels) = container::attach_embedded(container, &data_dir)?;
            embedded_tables = attached;
            table_levels = levels;
            prechecked.extend(embedded_tables.keys().copied());
        }
        #[cfg(all(not(unix), not(target_arch = "wasm32")))]
        if in_place {
            container::reject_embedded_fence(&data_dir)?;
        }
        let sst_dir = data_dir.join(if in_place {
            container::SIDECAR_TABLES_DIR
        } else {
            container::SIDECAR_SST_DIR
        });
        crate::storage::publication::create_dir_all(&sst_dir)?;
        // A crash may have interrupted a compaction after it was recorded: its inputs must not
        // come back, or a key whose tombstone the compaction dropped would reappear.
        #[cfg(not(target_arch = "wasm32"))]
        {
            let retired = compact::recover_compaction(&data_dir, &sst_dir)?;
            #[cfg(unix)]
            if retired.iter().any(|id| embedded_tables.contains_key(id)) {
                embedded_tables.retain(|id, _| !retired.contains(id));
                if container::has_embedded_fence(&data_dir) {
                    let mut ids: Vec<u64> = embedded_tables.keys().copied().collect();
                    ids.sort_unstable();
                    container::write_embedded_fence(&data_dir, &ids)?;
                }
            }
            if !retired.is_empty() {
                compact::finish_recovered_compaction(&data_dir)?;
            }
        }
        let checkpoint_path = data_dir.join(container::SIDECAR_CHECKPOINT_FILE);

        #[cfg(not(target_arch = "wasm32"))]
        let mut recovered_references = None;
        let (wal_writer, recovered, next_ts, recovery, last_checkpoint_ms) = {
            #[cfg(not(target_arch = "wasm32"))]
            let is_overflow = overflow.is_some()
                && wal_path.exists()
                && wal::overflow::detect_version(&wal_path, &config.wal)?
                    == wal::overflow::FORMAT_VERSION;
            #[cfg(target_arch = "wasm32")]
            let is_overflow = false;
            if is_overflow {
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let (recovered, references) =
                        overflow::recover(&data_dir, &config.wal, overflow.as_ref().unwrap())?;
                    recovered_references = references;
                    recovered
                }
                #[cfg(target_arch = "wasm32")]
                {
                    unreachable!()
                }
            } else if wal_path.exists() {
                let wal_version = detect_wal_format_version(&wal_path, &config.wal)?;
                if wal_version < WAL_FORMAT_VERSION {
                    Self::migrate_legacy_wal(&wal_path, &checkpoint_path, &config.wal)?;
                }
                let start = Instant::now();
                let checkpoint = load_checkpoint_meta(&checkpoint_path)?;
                let checkpoint_lsn = checkpoint.as_ref().map(|meta| meta.checkpoint_lsn);
                let last_checkpoint_ms =
                    checkpoint.as_ref().map(|meta| meta.created_at).unwrap_or(0);
                let mut reader = WalReader::open(&wal_path, config.wal.clone())?;
                let replay = reader.replay()?;
                let mut mem = MemTable::new();
                let entries: Vec<_> = if let Some(start_lsn) = checkpoint_lsn {
                    replay
                        .entries
                        .into_iter()
                        .filter(|entry| entry.lsn > start_lsn)
                        .collect()
                } else {
                    replay.entries
                };
                #[cfg(not(target_arch = "wasm32"))]
                if let Some(options) = &overflow {
                    if entries
                        .iter()
                        .any(|entry| entry.encoded_len() > options.inline_bytes)
                    {
                        return Err(Error::InvalidFormat(
                            "legacy WAL record exceeds overflow inline budget".into(),
                        ));
                    }
                }
                let mut last_lsn = apply_wal_replay(&mut mem, &entries);
                if let Some(start_lsn) = checkpoint_lsn {
                    last_lsn = last_lsn.max(start_lsn);
                }
                let next = last_lsn.saturating_add(1).max(1);
                for warning in &replay.warnings {
                    warn!(warning = %warning, "WAL recovery warning");
                }
                if let Some(reason) = &replay.stop_reason {
                    warn!(stop_reason = %reason, "WAL recovery stopped early");
                }

                let stopped_at = replay.stopped_at;
                let recovery = RecoveryResult {
                    entries_recovered: entries.len(),
                    last_lsn,
                    warnings: replay.warnings,
                    stop_reason: replay.stop_reason,
                    checkpoint_lsn,
                };
                let duration_ms = start.elapsed().as_millis() as u64;
                info!(
                    entries_recovered = recovery.entries_recovered,
                    checkpoint_lsn = ?recovery.checkpoint_lsn,
                    duration_ms,
                    "WAL recovery completed"
                );
                let mut wal_writer = WalWriter::open(&wal_path, config.wal.clone())?;
                if let Some(valid_end) = stopped_at {
                    wal_writer.truncate_tail_to(valid_end)?;
                }
                (wal_writer, mem, next, recovery, last_checkpoint_ms)
            } else {
                // A missing WAL does not mean a fresh database: a checkpoint may have
                // persisted everything into SSTables already. Resuming the timestamp
                // oracle at 1 would hand out commit timestamps below the timestamps
                // already stored in those SSTables, which surfaces as spurious
                // `TxnConflict`s and reads that return stale values.
                let checkpoint = load_checkpoint_meta(&checkpoint_path)?;
                let checkpoint_lsn = checkpoint.as_ref().map(|meta| meta.checkpoint_lsn);
                let last_checkpoint_ms =
                    checkpoint.as_ref().map(|meta| meta.created_at).unwrap_or(0);
                let next = checkpoint_lsn.unwrap_or(0).saturating_add(1).max(1);
                (
                    WalWriter::create(&wal_path, config.wal.clone(), 1, next)?,
                    MemTable::new(),
                    next,
                    RecoveryResult {
                        entries_recovered: 0,
                        last_lsn: checkpoint_lsn.unwrap_or(0),
                        warnings: Vec::new(),
                        stop_reason: None,
                        checkpoint_lsn,
                    },
                    last_checkpoint_ms,
                )
            }
        };
        #[cfg(not(target_arch = "wasm32"))]
        let overflow_state = overflow
            .map(|options| overflow::OverflowState::new(options, &recovered))
            .transpose()?;
        #[cfg(not(target_arch = "wasm32"))]
        let wal_writer = if let Some(options) = &overflow {
            // All old handles must close before atomic replacement. On failure
            // no LsmKV is published and the exclusive owner lock is released.
            drop(wal_writer);
            options.activate(
                &data_dir,
                container_path.as_deref(),
                &config.wal,
                recovery.last_lsn,
                &publication_directories,
            )?
        } else {
            wal_writer
        };
        let wal_used_bytes = wal_writer.used_bytes();
        #[cfg(unix)]
        let embedded_locations: Vec<(u64, sstable::TableLocation)> = embedded_tables
            .iter()
            .map(|(id, table)| (*id, sstable::TableLocation::Embedded(table.clone())))
            .collect();
        #[cfg(not(unix))]
        let embedded_locations: Vec<(u64, sstable::TableLocation)> = Vec::new();
        let next_sstable_id = embedded_locations
            .iter()
            .map(|(id, _)| id.saturating_add(1))
            .fold(next_sstable_id_from_dir(&sst_dir)?, u64::max);
        let (levels, opened_readers) = load_sstable_levels(
            &sst_dir,
            config.compaction.max_levels,
            &prechecked,
            &table_levels,
            embedded_locations,
        )?;
        // A store rebuilt from the container whose WAL replayed nothing holds exactly what the
        // container holds, so closing it must not rewrite the container.
        let container_current = rehydrated && recovered.min_timestamp().is_none();
        let sstable_readers = SSTableReaderCache::default();
        for (file_id, reader) in opened_readers {
            // Loading already validated each file; keep the reader so the first lookup after
            // open does not read and checksum the whole file a second time.
            sstable_readers.insert(file_id, Arc::new(Mutex::new(reader)))?;
        }

        let store = Self {
            wal: RwLock::new(wal_writer),
            active_memtable: RwLock::new(recovered),
            immutable_memtables: RwLock::new(VecDeque::new()),
            levels: RwLock::new(levels),
            buffer_pool: BufferPool::new(config.buffer_pool),
            sstable_readers,
            metrics: Arc::clone(&metrics),
            ts_oracle: TimestampOracle::new(next_ts),
            txn_manager: LsmTxnManager::default(),
            commit_lock: Mutex::new(()),
            snapshots: Arc::default(),
            owned_snapshot_gate: Arc::new(OwnedLsmSnapshotGate::default()),
            next_sstable_id: AtomicU64::new(next_sstable_id),
            wal_used_bytes: AtomicU64::new(wal_used_bytes),
            last_checkpoint_ms: AtomicU64::new(last_checkpoint_ms),
            container_path,
            #[cfg(unix)]
            embedded_tables,
            #[cfg(not(target_arch = "wasm32"))]
            overflow: overflow_state,
            dirty: AtomicBool::new(false),
            container_current: AtomicBool::new(container_current),
            closed: AtomicBool::new(false),
            data_dir,
            sst_dir,
            wal_path,
            config,
            _open_lock: open_lock,
        };
        store.refresh_memtable_size_metrics();
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(references) = recovered_references {
            store.collect_recovered_overflow(&references);
        }
        Ok((store, recovery))
    }

    /// Decide between the sidecar working directory and the `.alopex` container,
    /// rebuilding the sidecar from the container when the container is the only
    /// authoritative copy left.
    ///
    /// The rule is one line (裁定 D7): **`X.alopex.d/lsm.wal` exists ⇒ the sidecar
    /// wins**. A container is consulted only when no live sidecar is present, so
    /// crash recovery behaves exactly as it did before this file existed.
    ///
    /// The caller resolves `container_path` and, crucially, takes the data
    /// directory lock before calling this: `discard_dead_sidecar` and
    /// `rehydrate` below destroy and rebuild the working directory, which two
    /// concurrent openers must never do to each other (裁定 D5).
    #[cfg(not(target_arch = "wasm32"))]
    fn restore_from_container(
        data_dir: &Path,
        container_path: Option<&Path>,
        config: &LsmKVConfig,
        metrics: &LsmMetrics,
    ) -> Result<Option<Restored>> {
        let Some(container_path) = container_path else {
            return Ok(None);
        };
        if container::sidecar_is_live(data_dir) {
            // Two-file steady state while running: the sidecar is authoritative.
            return Ok(None);
        }
        if container::is_legacy_marker(container_path) {
            // Either no container at all, or the v0.8.6 zero-byte marker. Both mean
            // "there is nothing to restore"; fall through to the normal open path.
            return Ok(None);
        }
        if data_dir.exists() {
            // A sidecar without a WAL is the debris of an interrupted prune. The
            // container already supersedes it, so discard it before rebuilding.
            container::discard_dead_sidecar(data_dir)?;
        }
        crate::storage::publication::create_dir_all(data_dir)?;
        let outcome = container::rehydrate(container_path, data_dir, &config.wal)?;
        metrics.add_rehydrate_bytes_read(outcome.bytes_read);
        info!(
            container = ?container_path,
            tables_restored = outcome.tables_restored,
            converged_lsn = outcome.converged_lsn,
            bytes_read = outcome.bytes_read,
            "Rehydrated a sidecar working directory from a single .alopex container"
        );
        Ok(Some(Restored {
            prechecked: outcome.restored_file_ids,
            table_levels: outcome.table_levels,
            #[cfg(unix)]
            embedded: outcome.embedded,
        }))
    }

    /// WASM has no container writer, so nothing ever converges there.
    #[cfg(target_arch = "wasm32")]
    fn restore_from_container(
        _data_dir: &Path,
        _container_path: Option<&Path>,
        _config: &LsmKVConfig,
        _metrics: &LsmMetrics,
    ) -> Result<Option<Restored>> {
        Ok(None)
    }

    /// The `.alopex` container this store converges into, if any.
    pub fn container_path(&self) -> Option<&Path> {
        self.container_path.as_deref()
    }

    fn migrate_legacy_wal(
        wal_path: &Path,
        checkpoint_path: &Path,
        config: &WalConfig,
    ) -> Result<()> {
        let mut reader = WalReader::open_allow_legacy(wal_path, config.clone())?;
        let replay = reader.replay()?;
        for warning in &replay.warnings {
            warn!(warning = %warning, "Legacy WAL replay warning during migration");
        }
        if let Some(reason) = &replay.stop_reason {
            warn!(
                stop_reason = %reason,
                "Legacy WAL replay stopped early during migration"
            );
        }

        let entries = replay.entries;
        let first_lsn = entries.first().map(|entry| entry.lsn).unwrap_or(1);
        let temp_path = wal_path.with_extension("wal.migrate");
        let backup_path = wal_path.with_extension("wal.bak");

        if temp_path.exists() {
            fs::remove_file(&temp_path)?;
        }

        let mut writer = WalWriter::create(&temp_path, config.clone(), 1, first_lsn)?;
        for entry in &entries {
            writer.append(entry)?;
        }
        writer.force_sync()?;
        drop(writer);

        if backup_path.exists() {
            fs::remove_file(&backup_path)?;
        }
        fs::rename(wal_path, &backup_path)?;
        fs::rename(&temp_path, wal_path)?;

        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let meta = CheckpointMeta::new(0, created_at);
        save_checkpoint_meta(checkpoint_path, &meta)?;

        info!(
            entries_migrated = entries.len(),
            backup = ?backup_path,
            "Legacy WAL migration completed"
        );

        Ok(())
    }

    /// MemTable をフラッシュする（手動）。
    ///
    /// Active MemTable を freeze し、Immutable キューに溜まった分を SSTable として
    /// 実際にディスクへ書き出す。WAL の truncate は行わない（それは
    /// [`Self::checkpoint`] / [`Self::converge`] の仕事）。
    pub fn flush(&self) -> Result<()> {
        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        self.flush_inner()?;
        self.persist_immutable_memtables()
    }

    /// Flush while the caller already owns the snapshot writer gate.
    fn flush_inner(&self) -> Result<()> {
        let old = {
            let mut guard = self
                .active_memtable
                .write()
                .expect("lsm active_memtable lock poisoned");
            std::mem::take(&mut *guard)
        };
        let imm = Arc::new(old.freeze());

        {
            let mut queue = self
                .immutable_memtables
                .write()
                .expect("lsm immutable_memtables lock poisoned");
            queue.push_back(imm);
        }
        self.metrics.inc_memtable_flush_count();
        self.refresh_memtable_size_metrics();

        // Overflowing immutable MemTables are *persisted*, never dropped. The
        // previous `pop_front()` silently discarded unpersisted data as soon as
        // more than `max_immutable_count` tables piled up.
        let limit = self.config.memtable.max_immutable_count;
        self.drain_immutables_while(move |len| len > limit)
    }

    /// 明示的にチェックポイントを作成する。
    ///
    /// An explicit checkpoint (the server runs one periodically) also compacts, so a process
    /// that runs for a long time without converging keeps its read path short. The checkpoint
    /// the commit path takes when the WAL fills does not, so commits never wait on compaction.
    pub fn checkpoint(&self) -> Result<CheckpointResult> {
        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        let _guard = self.commit_lock.lock().expect("lsm commit_lock poisoned");
        let result = self.checkpoint_locked()?;
        #[cfg(not(target_arch = "wasm32"))]
        self.compact_locked()?;
        Ok(result)
    }

    /// Caller owns snapshot writer gate and commit lock, but no WAL lock.
    fn checkpoint_locked(&self) -> Result<CheckpointResult> {
        self.wal
            .read()
            .expect("lsm wal lock poisoned")
            .ensure_healthy()?;
        let start = Instant::now();

        self.flush_inner()?;
        self.persist_immutable_memtables()?;

        let checkpoint_lsn = self.ts_oracle.current_timestamp();
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let meta = CheckpointMeta::new(checkpoint_lsn, created_at);
        let checkpoint_path = self.data_dir.join("checkpoint.meta");
        save_checkpoint_meta(&checkpoint_path, &meta)?;

        let mut wal = self.wal.write().expect("lsm wal lock poisoned");
        let wal_bytes_reclaimed = wal.used_bytes();
        let end_offset = wal.end_offset();
        wal.advance_start(end_offset)?;
        self.wal_used_bytes
            .store(wal.used_bytes(), Ordering::Relaxed);
        drop(wal);
        #[cfg(not(target_arch = "wasm32"))]
        self.collect_overflow(checkpoint_lsn);
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(state) = &self.overflow {
            state.charged.store(0, Ordering::Relaxed);
        }
        self.last_checkpoint_ms.store(created_at, Ordering::Relaxed);
        self.metrics
            .record_checkpoint(wal_bytes_reclaimed, start.elapsed().as_micros() as u64);

        Ok(CheckpointResult {
            checkpoint_lsn,
            wal_bytes_reclaimed,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    }

    /// WAL occupancy and successful checkpoint work since this handle opened.
    pub fn wal_checkpoint_stats(&self) -> metrics::WalCheckpointStats {
        self.metrics
            .wal_checkpoint_stats(self.wal_used_bytes.load(Ordering::Relaxed))
    }

    /// 単一 `.alopex` ファイルへ収束する。
    ///
    /// 「安定状態」= すべての MemTable が SSTable 化され、その全量と manifest が
    /// `.alopex` コンテナ 1 本に入り、WAL が空になった状態。収束後の `.alopex` は
    /// 単体でコピーしても完全に復元できる（`docs-public/tech/file-format-comparison.md`
    /// L67「安定後は `.alopex` 単体で完全状態」）。
    ///
    /// 収束対象外（素のディレクトリ運用や [`ConvergePolicy::Never`]）の場合は
    /// MemTable の SSTable 化だけを行い、WAL には触れない。
    pub fn converge(&self) -> Result<ConvergeResult> {
        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        let _guard = self.commit_lock.lock().expect("lsm commit_lock poisoned");
        self.converge_locked()
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn converge_locked(&self) -> Result<ConvergeResult> {
        self.wal
            .read()
            .expect("lsm wal lock poisoned")
            .ensure_healthy()?;
        let Some(container_path) = self.container_path.as_ref() else {
            self.flush_inner()?;
            self.persist_immutable_memtables()?;
            if self.dirty.load(Ordering::Relaxed) {
                self.compact_locked()?;
            }
            self.dirty.store(false, Ordering::Relaxed);
            return Ok(ConvergeResult::skipped(self.ts_oracle.current_timestamp()));
        };

        if !self.dirty.load(Ordering::Relaxed) && self.container_current.load(Ordering::Relaxed) {
            // Nothing changed since the last converge: never rewrite the file.
            return Ok(ConvergeResult::skipped(self.ts_oracle.current_timestamp()));
        }

        // 1. Every MemTable becomes an SSTable. This is what "stable" means here.
        self.flush_inner()?;
        self.persist_immutable_memtables()?;
        // The container is about to be rewritten anyway; write it compacted.
        self.compact_locked()?;

        let converged_lsn = self.ts_oracle.current_timestamp();
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        // 2. Record the checkpoint before touching the container.
        let checkpoint_path = self.data_dir.join(container::SIDECAR_CHECKPOINT_FILE);
        save_checkpoint_meta(
            &checkpoint_path,
            &CheckpointMeta::new(converged_lsn, created_at),
        )?;

        // 3. Write the container atomically (tmp -> fsync -> rename -> fsync dir).
        let tables: Vec<SSTableMeta> = self
            .levels
            .read()
            .expect("lsm levels lock poisoned")
            .iter()
            .flatten()
            .cloned()
            .collect();
        let result = container::write_container_version(
            container_path,
            &tables,
            converged_lsn,
            if self.overflow.is_some() {
                wal::overflow::FORMAT_VERSION
            } else {
                WAL_FORMAT_VERSION
            },
            &|id| self.table_location(id),
        )?;

        // 4. Only now may the WAL be reclaimed. Truncating before the container is
        //    durable would turn converge into a data-loss device.
        {
            let mut wal = self.wal.write().expect("lsm wal lock poisoned");
            let end_offset = wal.end_offset();
            wal.advance_start(end_offset)?;
            self.wal_used_bytes
                .store(wal.used_bytes(), Ordering::Relaxed);
        }
        self.collect_overflow(converged_lsn);
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(state) = &self.overflow {
            state.charged.store(0, Ordering::Relaxed);
        }
        self.last_checkpoint_ms.store(created_at, Ordering::Relaxed);
        self.dirty.store(false, Ordering::Relaxed);
        self.container_current.store(true, Ordering::Relaxed);
        self.metrics
            .record_converge(result.bytes_written, result.duration_ms);
        if result.bytes_written >= CONVERGE_WARN_BYTES {
            warn!(
                bytes_written = result.bytes_written,
                duration_ms = result.duration_ms,
                container = ?container_path,
                "Converging a large database copies every live SSTable into the container"
            );
        }
        Ok(result)
    }

    #[cfg(target_arch = "wasm32")]
    fn converge_locked(&self) -> Result<ConvergeResult> {
        self.wal
            .read()
            .expect("lsm wal lock poisoned")
            .ensure_healthy()?;
        self.flush_inner()?;
        self.persist_immutable_memtables()?;
        self.dirty.store(false, Ordering::Relaxed);
        Ok(ConvergeResult::skipped(self.ts_oracle.current_timestamp()))
    }

    /// Converge and mark the store closed. Idempotent; errors are visible.
    ///
    /// The sidecar is intentionally *not* pruned here (裁定 D8): live cursors and
    /// `owned_visible_at` reopen `sst/<id>.sst` on demand, so deleting the working
    /// directory behind a usable handle would break reads. Pruning happens on drop.
    ///
    /// For the same reason the data-directory lock is **not** released here
    /// (裁定 D6): this store stays writable after `close()`, so handing the
    /// directory to another process now would recreate exactly the two-writer
    /// corruption of issue #181. Drop the handle to release the lock.
    pub fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        match self.converge() {
            Ok(_) => Ok(()),
            Err(err) => {
                self.closed.store(false, Ordering::SeqCst);
                Err(err)
            }
        }
    }

    /// Whether every lock this store owns is usable (i.e. none is poisoned).
    ///
    /// `Drop` consults this before doing any I/O so a panic elsewhere can never be
    /// escalated into a panic inside a destructor.
    #[cfg(not(target_arch = "wasm32"))]
    fn locks_are_healthy(&self) -> bool {
        !self.active_memtable.is_poisoned()
            && !self.immutable_memtables.is_poisoned()
            && !self.levels.is_poisoned()
            && !self.wal.is_poisoned()
            && !self.commit_lock.is_poisoned()
            && !self.owned_snapshot_gate.state.is_poisoned()
    }

    /// Determine whether an auto-checkpoint should run based on size and time thresholds.
    pub fn should_checkpoint(&self) -> bool {
        if !self.config.checkpoint.auto_checkpoint {
            return false;
        }
        let wal_used = self.wal_used_bytes.load(Ordering::Relaxed);
        if wal_used <= self.config.checkpoint.wal_size_threshold {
            return false;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let last = self.last_checkpoint_ms.load(Ordering::Relaxed);
        now_ms.saturating_sub(last) >= self.config.checkpoint.min_interval_ms
    }

    /// コンパクションを実行する（手動）。
    ///
    /// Flushes the MemTables, then runs leveled compaction until no level is over its
    /// target. The compacted tables reach the `.alopex` container at the next converge.
    pub fn compact(&self) -> Result<()> {
        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        let _guard = self.commit_lock.lock().expect("lsm commit_lock poisoned");
        self.flush_inner()?;
        self.persist_immutable_memtables()?;
        #[cfg(not(target_arch = "wasm32"))]
        self.compact_locked()?;
        Ok(())
    }

    /// Manual full compaction: flushes the MemTables, pushes every table to the bottom
    /// level and rewrites it, dropping every tombstone and shadowed version that no live
    /// snapshot can see. For use after a bulk rewrite of many keys; the result reaches the
    /// `.alopex` container at the next converge.
    pub fn compact_all(&self) -> Result<()> {
        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        let _guard = self.commit_lock.lock().expect("lsm commit_lock poisoned");
        self.flush_inner()?;
        self.persist_immutable_memtables()?;
        #[cfg(not(target_arch = "wasm32"))]
        self.compact_all_locked()?;
        Ok(())
    }

    /// メトリクスを取得する。
    pub fn metrics(&self) -> LsmMetricsSnapshot {
        // Atomic カウンタの値を取得し、スナップショットに補完情報を足す。
        let counters = self.metrics.counters_snapshot();
        let sstable_count_per_level = self
            .levels
            .read()
            .expect("lsm levels lock poisoned")
            .iter()
            .map(|l| l.len())
            .collect::<Vec<_>>();

        let bp_stats = self.buffer_pool.stats();
        let bp_total = bp_stats.hits + bp_stats.misses;
        let hit_rate = if bp_total == 0 {
            1.0
        } else {
            (bp_stats.hits as f64) / (bp_total as f64)
        };
        LsmMetricsSnapshot {
            wal_write_bytes: counters.wal_write_bytes,
            wal_sync_duration_ms: counters.wal_sync_duration_ms,
            memtable_size_bytes: counters.memtable_size_bytes,
            memtable_flush_count: counters.memtable_flush_count,
            sstable_read_bytes: counters.sstable_read_bytes,
            sstable_count_per_level,
            buffer_pool_hit_rate: hit_rate,
            buffer_pool_size_bytes: self.buffer_pool.current_size_bytes() as u64,
            compaction_bytes_written: counters.compaction_bytes_written,
            compaction_duration_ms: counters.compaction_duration_ms,
            converge_count: counters.converge_count,
            converge_bytes_written: counters.converge_bytes_written,
            converge_duration_ms: counters.converge_duration_ms,
            rehydrate_bytes_read: counters.rehydrate_bytes_read,
        }
    }

    /// Changes the LSM buffer-pool capacity in bytes.
    pub fn set_cache_capacity_bytes(&self, capacity: usize) {
        self.buffer_pool.set_capacity_bytes(capacity);
    }

    /// Clears the LSM buffer pool and returns removed bytes.
    pub fn clear_cache(&self) -> usize {
        self.buffer_pool.clear()
    }

    /// Reset the current thread's test-only SSTable file-open counter and reader cache.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn test_reset_sstable_open_count(&self) {
        TEST_SSTABLE_OPEN_COUNT.with(|count| count.set(0));
        self.sstable_readers
            .readers
            .lock()
            .expect("lsm sstable reader cache poisoned")
            .clear();
        self.sstable_readers
            .verified
            .lock()
            .expect("lsm sstable verified set poisoned")
            .clear();
    }

    /// Return the current thread's test-only SSTable file-open count.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn test_sstable_open_count(&self) -> usize {
        TEST_SSTABLE_OPEN_COUNT.with(Cell::get)
    }

    /// 推定ディスク使用量（バイト）を返す。
    pub fn disk_usage(&self) -> u64 {
        fs::metadata(&self.wal_path).map(|m| m.len()).unwrap_or(0)
    }

    fn sstable_path_for(&self, file_id: u64) -> PathBuf {
        self.sst_dir.join(format!("{file_id}.sst"))
    }

    /// Where `file_id`'s bytes live: in place in the container, or in its own file.
    fn table_location(&self, file_id: u64) -> sstable::TableLocation {
        #[cfg(unix)]
        if let Some(table) = self.embedded_tables.get(&file_id) {
            return sstable::TableLocation::Embedded(table.clone());
        }
        sstable::TableLocation::File(self.sstable_path_for(file_id))
    }

    /// Return a shared, already-validated reader for `file_id`.
    fn sstable_reader(&self, file_id: u64) -> Result<Arc<Mutex<SSTableReader>>> {
        // Build the path only on a miss: formatting it on every probe dominated the cost of
        // a point lookup that the Bloom filter rejects.
        self.sstable_readers
            .get_or_open(file_id, || self.table_location(file_id))
    }

    fn persist_immutable_memtables(&self) -> Result<()> {
        self.drain_immutables_while(|len| len > 0)?;
        // Both checkpoint and converge publish recovery metadata next. Table
        // directory entries must be durable before either watermark is saved.
        #[cfg(not(target_arch = "wasm32"))]
        container::sync_dir(&self.sst_dir)?;
        Ok(())
    }

    /// Persist immutable MemTables from the front of the queue while `keep_going`
    /// holds for the current queue length.
    ///
    /// Each table is written to an SSTable **before** it leaves the queue, so a
    /// failed write can never silently drop unpersisted data: the table stays
    /// readable in memory and the error propagates to the caller. During the short
    /// window where a table is both in the queue and in `levels`, reads simply see
    /// the same entries twice and pick the newest, which is already how the merge
    /// path resolves duplicates.
    fn drain_immutables_while(&self, keep_going: impl Fn(usize) -> bool) -> Result<()> {
        loop {
            let front = {
                let queue = self
                    .immutable_memtables
                    .read()
                    .expect("lsm immutable_memtables lock poisoned");
                if !keep_going(queue.len()) {
                    break;
                }
                queue.front().cloned()
            };
            let Some(front) = front else {
                break;
            };

            self.persist_immutable_table(&front)?;

            let mut queue = self
                .immutable_memtables
                .write()
                .expect("lsm immutable_memtables lock poisoned");
            match queue.front() {
                Some(head) if Arc::ptr_eq(head, &front) => {
                    queue.pop_front();
                }
                // Another writer already retired this table. Stop instead of
                // risking an unbounded loop; anything left is still readable.
                _ => break,
            }
        }
        self.refresh_memtable_size_metrics();
        Ok(())
    }

    /// Write one immutable MemTable to an SSTable and register it at level 0.
    fn persist_immutable_table(&self, mem: &ImmutableMemTable) -> Result<()> {
        let mut entries = mem.all_versions().peekable();
        if entries.peek().is_none() {
            return Ok(());
        }

        let file_id = self.next_sstable_id.fetch_add(1, Ordering::Relaxed);
        let path = self.sstable_path_for(file_id);
        // Incomplete SSTables are never discovered during reopen.
        let temporary = path.with_extension("sst.tmp");
        let mut writer = SSTableWriter::create(&temporary, self.config.sstable)?;

        let mut first_key: Option<Key> = None;
        let mut last_key: Option<Key> = None;
        for (key, entry) in entries {
            if first_key.is_none() {
                first_key = Some(key.clone());
            }
            last_key = Some(key.clone());
            writer.append(SSTableEntry {
                key,
                value: entry.value,
                timestamp: entry.timestamp,
                sequence: entry.sequence,
            })?;
        }
        writer.finish()?;
        crate::storage::publication::replace_file(&temporary, &path)?;
        let size_bytes = fs::metadata(&path)?.len();

        let meta = SSTableMeta {
            id: file_id,
            level: 0,
            size_bytes,
            key_range: KeyRange {
                first_key: first_key.expect("non-empty table has a first key"),
                last_key: last_key.expect("non-empty table has a last key"),
            },
        };
        self.levels
            .write()
            .expect("lsm levels lock poisoned")
            .get_mut(0)
            .expect("lsm always has at least one level")
            .push(meta);
        Ok(())
    }

    fn refresh_memtable_size_metrics(&self) {
        let active_bytes = self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned")
            .memory_usage_bytes() as u64;
        let imm_bytes = self
            .immutable_memtables
            .read()
            .expect("lsm immutable_memtables lock poisoned")
            .iter()
            .map(|t| t.memory_usage_bytes() as u64)
            .sum::<u64>();
        self.metrics
            .set_memtable_size_bytes(active_bytes.saturating_add(imm_bytes));
    }

    pub(crate) fn visit_admitted(
        &self,
        ts: u64,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        admission: &dyn crate::kv::ReadAdmission,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        use crate::kv::{VisitError, VisitFlow, VisitSelection};
        struct Lease<'a>(&'a dyn crate::kv::ReadAdmission, usize);
        impl Drop for Lease<'_> {
            fn drop(&mut self) {
                self.0.release(self.1);
            }
        }
        let admit = |n| {
            admission.reserve(n)?;
            Ok(Lease(admission, n))
        };
        let err = |e| match e {
            Error::MemoryLimitExceeded { limit, requested } => {
                VisitError::AdmissionDenied { limit, requested }
            }
            e => VisitError::Storage(e),
        };
        // A commit may already have a timestamp while it publishes its writes.
        // Wait for publication and pin the source layout across the whole visit.
        let _snapshot = self.acquire_owned_snapshot_reader();
        let active = self.active_memtable.read().expect("active lock poisoned");
        let imm = self
            .immutable_memtables
            .read()
            .expect("immutable lock poisoned");
        let levels = self.levels.read().expect("levels lock poisoned");
        let tables = levels.iter().flatten().filter(|m| match selection {
            // A cached reader's in-memory bloom filter can rule a table out without touching
            // its file; tables with no cached reader are still read.
            VisitSelection::Point(k) => {
                m.key_range.contains(k)
                    && self.sstable_readers.cached(m.id).is_none_or(|reader| {
                        reader
                            .lock()
                            .expect("lsm sstable reader poisoned")
                            .may_contain(k)
                    })
            }
            VisitSelection::Range(s, e) => {
                s < e
                    && m.key_range.last_key.as_slice() >= s
                    && m.key_range.first_key.as_slice() < e
            }
        });
        let count = tables.clone().count();
        if count == 0 {
            return active.visit_visible(&imm, selection, ts, include_value, visitor);
        }
        let overflow = || VisitError::MemoryDenied;
        let _slots = admit(
            count
                .checked_mul(std::mem::size_of::<sstable::AdmittedSSTableReader<Lease<'_>>>())
                .ok_or_else(overflow)?,
        )
        .map_err(err)?;
        let mut readers = Vec::with_capacity(count);
        for meta in tables {
            // A table this process already verified and holds open is read through its resident
            // index: re-opening the file and re-reading its index on every visit dominated the
            // cost of posting and row lookups.
            if self.sstable_readers.is_verified(meta.id) {
                if let Some(cached) = self.sstable_readers.cached(meta.id) {
                    readers.push((
                        sstable::AdmittedSSTableReader::resident(cached).map_err(err)?,
                        meta.id,
                    ));
                    continue;
                }
            }
            #[cfg(unix)]
            if let Some(table) = self.embedded_tables.get(&meta.id) {
                let verified = self.sstable_readers.is_verified(meta.id);
                readers.push((
                    sstable::AdmittedSSTableReader::open_at(
                        &sstable::TableLocation::Embedded(table.clone()),
                        !verified,
                        admit,
                    )
                    .map_err(err)?,
                    meta.id,
                ));
                if !verified {
                    self.sstable_readers.mark_verified(meta.id);
                }
                continue;
            }
            // A u64 filename occupies at most 20 digits plus ".sst".
            let mut name = [0u8; 24];
            let mut output = std::io::Cursor::new(&mut name[..]);
            std::io::Write::write_fmt(&mut output, format_args!("{}.sst", meta.id))
                .map_err(|e| VisitError::Storage(e.into()))?;
            let used = output.position() as usize;
            let capacity = self
                .sst_dir
                .as_os_str()
                .len()
                .checked_add(1 + used)
                .ok_or_else(overflow)?;
            let _path_lease = admit(capacity).map_err(err)?;
            let mut path = std::path::PathBuf::with_capacity(capacity);
            path.push(&self.sst_dir);
            path.push(std::str::from_utf8(&name[..used]).expect("ASCII table name"));
            let verified = self.sstable_readers.is_verified(meta.id);
            readers.push((
                sstable::AdmittedSSTableReader::open_at(
                    &sstable::TableLocation::File(path),
                    !verified,
                    admit,
                )
                .map_err(err)?,
                meta.id,
            ));
            if !verified {
                self.sstable_readers.mark_verified(meta.id);
            }
        }
        struct Candidate<'a> {
            key: Vec<u8>,
            value: Option<Vec<u8>>,
            version: (u64, u64),
            _lease: Lease<'a>,
        }
        /// Each table's first visible entry at or after the current lower bound. A table is
        /// re-read only after its head was emitted or shadowed, so a range of n rows costs about
        /// n table reads instead of n x tables.
        /// Each table's next visible entries at or after the current lower bound, read a few at
        /// a time so consecutive rows from one table share one block read.
        struct Head<'a> {
            queue: std::collections::VecDeque<Candidate<'a>>,
            done: bool,
            _slots: Option<Lease<'a>>,
        }
        const HEAD_BATCH: usize = 32;
        const HEAD_BATCH_BYTES: usize = 32 * 1024;
        let lease =
            |key: &[u8], value: Option<&[u8]>, version: (u64, u64)| -> Result<Candidate<'_>> {
                let bytes = key
                    .len()
                    .checked_add(if include_value {
                        value.map_or(0, |v| v.len())
                    } else {
                        0
                    })
                    .ok_or(Error::MemoryLimitExceeded {
                        limit: usize::MAX,
                        requested: usize::MAX,
                    })?;
                let lease = admit(bytes)?;
                Ok(Candidate {
                    key: key.to_vec(),
                    value: value.map(|v| {
                        if include_value {
                            v.to_vec()
                        } else {
                            Vec::new()
                        }
                    }),
                    version,
                    _lease: lease,
                })
            };
        let _head_slots = admit(
            count
                .checked_mul(std::mem::size_of::<Head<'_>>())
                .ok_or_else(overflow)?,
        )
        .map_err(err)?;
        let mut heads: Vec<Head<'_>> = Vec::with_capacity(count);
        heads.resize_with(count, || Head {
            queue: std::collections::VecDeque::new(),
            done: false,
            _slots: None,
        });
        let point = matches!(selection, VisitSelection::Point(_));
        let mut lower: Option<(Vec<u8>, Lease<'_>)> = None;
        loop {
            let current = match selection {
                VisitSelection::Range(start, end) => {
                    VisitSelection::Range(lower.as_ref().map_or(start, |b| b.0.as_slice()), end)
                }
                point => point,
            };
            for ((reader, file_id), head) in readers.iter_mut().zip(heads.iter_mut()) {
                if head.done || !head.queue.is_empty() {
                    continue;
                }
                let batch = if point { 1 } else { HEAD_BATCH };
                if head._slots.is_none() {
                    head._slots =
                        Some(admit(batch * std::mem::size_of::<Candidate<'_>>()).map_err(err)?);
                    head.queue.reserve_exact(batch);
                }
                let queue = &mut head.queue;
                let mut bytes = 0usize;
                let mut take = |key: &[u8], value: Option<&[u8]>, timestamp, sequence| {
                    let candidate = lease(key, value, (timestamp, sequence))?;
                    bytes = bytes.saturating_add(
                        candidate.key.len() + candidate.value.as_ref().map_or(0, Vec::len),
                    );
                    queue.push_back(candidate);
                    Ok(queue.len() < batch && bytes < HEAD_BATCH_BYTES)
                };
                let pool = (&self.buffer_pool, *file_id);
                match current {
                    VisitSelection::Point(k) => {
                        reader.visit_point_pooled(k, ts, pool, admit, &mut take)
                    }
                    VisitSelection::Range(s, e) => {
                        reader.visit_range_pooled(s, Some(e), ts, pool, admit, &mut take)
                    }
                }
                .map_err(err)?;
                head.done = head.queue.is_empty();
            }
            let mut memtable: Option<Candidate<'_>> = None;
            active.first_visible(&imm, current, ts, |k, e| {
                memtable =
                    Some(lease(k, e.value.as_deref(), (e.timestamp, e.sequence)).map_err(err)?);
                Ok(())
            })?;
            // Smallest key wins; among equal keys the newest version wins.
            let mut best: Option<&Candidate<'_>> = memtable.as_ref();
            for c in heads.iter().filter_map(|head| head.queue.front()) {
                if best.is_none_or(|b| c.key < b.key || (c.key == b.key && c.version > b.version)) {
                    best = Some(c);
                }
            }
            let Some(best) = best else { break };
            if let Some(v) = best.value.as_deref() {
                if visitor(&best.key, include_value.then_some(v))?.is_break() {
                    return Ok(VisitFlow::Break(()));
                }
            }
            if point {
                break;
            }
            let len = best.key.len().checked_add(1).ok_or_else(overflow)?;
            let next_lease = admit(len).map_err(err)?;
            let mut next = Vec::with_capacity(len);
            next.extend_from_slice(&best.key);
            next.push(0);
            for head in &mut heads {
                while head
                    .queue
                    .front()
                    .is_some_and(|c| c.key.as_slice() < next.as_slice())
                {
                    head.queue.pop_front();
                }
            }
            lower = Some((next, next_lease));
        }
        Ok(VisitFlow::Continue(()))
    }

    pub(crate) fn visit_memtables(
        &self,
        ts: u64,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        let active = self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned");
        let imm = self
            .immutable_memtables
            .read()
            .expect("lsm immutable_memtables lock poisoned");
        let levels = self.levels.read().expect("lsm levels lock poisoned");
        if levels.iter().flatten().any(|meta| match selection {
            crate::kv::VisitSelection::Point(k) => meta.key_range.contains(k),
            crate::kv::VisitSelection::Range(start, end) => {
                meta.key_range.last_key.as_slice() >= start
                    && meta.key_range.first_key.as_slice() < end
            }
        }) {
            return Err(crate::kv::VisitError::Unsupported);
        }
        active.visit_visible(&imm, selection, ts, include_value, visitor)
    }

    /// Return the visible entry for `key`, surfacing persisted-source errors instead of
    /// silently skipping a damaged SSTable.
    pub(crate) fn owned_visible_at(
        &self,
        key: &[u8],
        read_timestamp: u64,
    ) -> Result<Option<MemTableEntry>> {
        if let Some(entry) = self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned")
            .get(key, read_timestamp)
        {
            return Ok(Some(entry));
        }
        let immutables = self
            .immutable_memtables
            .read()
            .expect("lsm immutable_memtables lock poisoned");
        for table in immutables.iter().rev() {
            if let Some(entry) = table.get(key, read_timestamp) {
                return Ok(Some(entry));
            }
        }

        let levels = self.levels.read().expect("lsm levels lock poisoned");
        let mut best: Option<MemTableEntry> = None;
        for level in levels.iter() {
            for meta in level.iter().rev() {
                if !meta.key_range.contains(key) {
                    continue;
                }
                let reader = self.sstable_reader(meta.id)?;
                let mut reader = reader.lock().expect("lsm sstable reader lock poisoned");
                if !table_may_beat(&reader, read_timestamp, best.as_ref()) {
                    continue;
                }
                let Some(found) = reader.get_with_buffer_pool(
                    &self.buffer_pool,
                    &self.metrics,
                    meta.id,
                    key,
                    read_timestamp,
                )?
                else {
                    continue;
                };
                let candidate = MemTableEntry {
                    value: found.value,
                    timestamp: found.timestamp,
                    sequence: found.sequence,
                };
                let better = match &best {
                    None => true,
                    Some(current) => {
                        candidate.timestamp > current.timestamp
                            || (candidate.timestamp == current.timestamp
                                && candidate.sequence > current.sequence)
                    }
                };
                if better {
                    best = Some(candidate);
                }
            }
        }
        Ok(best)
    }

    /// Acquire the source-stability token that an owned LSM cursor retains until close/drop.
    pub(crate) fn acquire_owned_snapshot_reader(&self) -> OwnedLsmSnapshotReader {
        self.owned_snapshot_gate.acquire_reader()
    }

    /// Enumerate physical keys in overlapping tables; callers resolve values at their snapshot.
    pub(crate) fn open_owned_sstable_cursors(
        &self,
        bounds: &OwnedLsmScanBounds,
    ) -> Result<Vec<SSTableCursor>> {
        let tables = {
            let levels = self.levels.read().expect("lsm levels lock poisoned");
            levels
                .iter()
                .flatten()
                .map(|meta| (meta.id, meta.key_range.clone()))
                .collect::<Vec<_>>()
        };

        let mut cursors = Vec::new();
        for (file_id, key_range) in tables {
            if key_range.last_key.as_slice() < bounds.start().as_slice()
                || bounds
                    .end()
                    .is_some_and(|end| key_range.first_key.as_slice() >= end.as_slice())
            {
                continue;
            }
            // Share the cached, already-validated reader instead of re-opening (and
            // re-checksumming) the whole file for every cursor.
            cursors.push(SSTableCursor::open_shared(
                self.sstable_reader(file_id)?,
                file_id,
                bounds.start().clone(),
                bounds.end().cloned(),
                u64::MAX,
            )?);
        }
        Ok(cursors)
    }

    /// Find the next physical key without skipping post-snapshot keys outside the scan budget.
    /// Callers resolve the candidate's value separately at their actual read timestamp.
    pub(crate) fn owned_next_memtable_key_after(
        &self,
        after: Option<&Key>,
        bounds: &OwnedLsmScanBounds,
    ) -> Option<Key> {
        let mut candidate = self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned")
            .next_visible_after(
                after.map(Vec::as_slice),
                bounds.start(),
                bounds.end().map(Vec::as_slice),
                bounds.prefix_constraint().map(Vec::as_slice),
                u64::MAX,
            )
            .map(|(key, _)| key);

        let immutables = self
            .immutable_memtables
            .read()
            .expect("lsm immutable_memtables lock poisoned");
        for table in immutables.iter() {
            let Some((key, _)) = table.next_visible_after(
                after.map(Vec::as_slice),
                bounds.start(),
                bounds.end().map(Vec::as_slice),
                bounds.prefix_constraint().map(Vec::as_slice),
                u64::MAX,
            ) else {
                continue;
            };
            if candidate.as_ref().is_none_or(|current| key < *current) {
                candidate = Some(key);
            }
        }
        candidate
    }

    /// Commit a staged LSM write set while respecting owned-cursor source stability.
    ///
    /// Both legacy borrowed transactions and owned sessions call this one implementation so a
    /// cursor never observes a half-flushed source layout and WAL-before-MemTable ordering stays
    /// identical across the two APIs.
    pub(crate) fn commit_write_set(
        &self,
        start_ts: u64,
        read_set: &HashSet<Key>,
        write_set: BTreeMap<Key, Option<Value>>,
    ) -> Result<()> {
        if write_set.is_empty() {
            return Ok(());
        }

        let _snapshot_writer = self.owned_snapshot_gate.acquire_writer();
        let _commit_guard = self.commit_lock.lock().expect("lsm commit_lock poisoned");
        for key in read_set {
            if self.has_version_after(key, start_ts)? {
                return Err(Error::TxnConflict);
            }
        }
        for key in write_set.keys() {
            if self.has_version_after(key, start_ts)? {
                return Err(Error::TxnConflict);
            }
        }

        #[cfg(not(target_arch = "wasm32"))]
        let commit_ts = if let Some(options) = &self.overflow {
            self.append_overflow_write_set(&write_set, options)?
        } else {
            self.append_inline_write_set(&write_set)?
        };
        #[cfg(target_arch = "wasm32")]
        let commit_ts = self.append_inline_write_set(&write_set)?;
        // The durable WAL record is what makes this commit real, so the container
        // is stale from this point on.
        self.dirty.store(true, Ordering::Relaxed);
        self.container_current.store(false, Ordering::Relaxed);

        {
            let active = self
                .active_memtable
                .read()
                .expect("lsm active_memtable lock poisoned");
            let mut sequence = 1u64;
            for (key, value) in write_set {
                match value {
                    Some(value) => active.put(key, value, commit_ts, sequence),
                    None => active.delete(key, commit_ts, sequence),
                }
                sequence = sequence.wrapping_add(1);
            }
        }
        self.refresh_memtable_size_metrics();

        if self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned")
            .memory_usage_bytes()
            >= self.config.memtable.flush_threshold
        {
            self.flush_inner()?;
        }
        Ok(())
    }

    fn append_inline_write_set(&self, write_set: &BTreeMap<Key, Option<Value>>) -> Result<u64> {
        let mut ops = Vec::with_capacity(write_set.len());
        for (key, value) in write_set {
            ops.push(match value {
                Some(value) => WalBatchOp {
                    op_type: WalOpType::Put,
                    key: key.clone(),
                    value: Some(value.clone()),
                },
                None => WalBatchOp {
                    op_type: WalOpType::Delete,
                    key: key.clone(),
                    value: None,
                },
            });
        }
        let mut entry = WalEntry::batch(0, ops);
        self.prepare_wal_capacity(entry.encoded_len() as u64)?;
        // Allocate only after checkpoint: its watermark must exclude this write.
        let commit_ts = self.ts_oracle.next_timestamp();
        entry.lsn = commit_ts;
        {
            let mut wal = self.wal.write().expect("lsm wal lock poisoned");
            let stats = wal.append_with_stats(&entry)?;
            self.metrics.add_wal_write_bytes(stats.bytes_written);
            let sync_duration_ms = if stats.sync_duration_ms == 0
                && !matches!(self.config.wal.sync_mode, SyncMode::EveryWrite)
            {
                wal.force_sync()?
            } else {
                stats.sync_duration_ms
            };
            self.metrics.add_wal_sync_duration_ms(sync_duration_ms);
            self.wal_used_bytes
                .store(wal.used_bytes(), Ordering::Relaxed);
        }
        Ok(commit_ts)
    }

    /// Within this capacity check, at most one checkpoint and one recheck occur
    /// before this write reaches the WAL. The caller may have checkpointed
    /// earlier for replay or spool limits. Never retry after an append I/O error.
    fn prepare_wal_capacity(&self, requested: u64) -> Result<()> {
        let (capacity, used) = {
            let wal = self.wal.read().expect("lsm wal lock poisoned");
            (wal.ring_len(), wal.used_bytes())
        };
        if requested > capacity {
            return Err(Error::WalCapacityExceeded {
                reason: format!(
                    "WAL entry exceeds ring capacity: requested={requested}, capacity={capacity}"
                ),
            });
        }
        // Capacity pressure overrides the advisory threshold/interval, including
        // auto_checkpoint=false: that switch disables proactive work only.
        if requested > capacity - used || self.should_checkpoint() {
            self.checkpoint_locked()?;
            let wal = self.wal.read().expect("lsm wal lock poisoned");
            if requested > wal.ring_len() - wal.used_bytes() {
                return Err(Error::WalCapacityExceeded {
                    reason: format!("WAL remains full after one checkpoint: requested={requested}, used={}, capacity={}", wal.used_bytes(), wal.ring_len()),
                });
            }
        }
        Ok(())
    }

    /// OCC validation: whether `key` has a committed version newer than `after_ts`.
    ///
    /// Equivalent to `latest_timestamp(key) > after_ts`, but an SSTable whose newest version is
    /// not newer than `after_ts` cannot change the answer, so it is not probed at all. Tables
    /// flushed before the transaction began are skipped this way, which keeps commit validation of
    /// a large read set from touching disk.
    fn has_version_after(&self, key: &[u8], after_ts: u64) -> Result<bool> {
        if let Some(e) = self
            .active_memtable
            .read()
            .expect("lsm active_memtable lock poisoned")
            .get(key, u64::MAX)
        {
            return Ok(e.timestamp > after_ts);
        }
        {
            let imm = self
                .immutable_memtables
                .read()
                .expect("lsm immutable_memtables lock poisoned");
            for t in imm.iter().rev() {
                if let Some(e) = t.get(key, u64::MAX) {
                    return Ok(e.timestamp > after_ts);
                }
            }
        }
        let levels = self.levels.read().expect("lsm levels lock poisoned");
        for level in levels.iter() {
            for meta in level.iter().rev() {
                if !meta.key_range.contains(key) {
                    continue;
                }
                let reader = self.sstable_reader(meta.id)?;
                let mut reader = reader.lock().expect("lsm sstable reader lock poisoned");
                if reader.entry_count() > 0
                    && reader.min_timestamp() <= reader.max_timestamp()
                    && reader.max_timestamp() <= after_ts
                {
                    continue;
                }
                // An unreadable table must fail the commit: skipping it could miss a conflict.
                if let Some(found) = reader.get_with_buffer_pool(
                    &self.buffer_pool,
                    &self.metrics,
                    meta.id,
                    key,
                    u64::MAX,
                )? {
                    if found.timestamp > after_ts {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    fn scan_prefix_visible(&self, prefix: &[u8], read_timestamp: u64) -> Result<Vec<VisibleEntry>> {
        let prefix_end = lexical_prefix_end(prefix);
        let end = prefix_end.as_deref().unwrap_or(&[]);
        self.collect_visible_runs(
            end,
            prefix,
            |t| t.scan_prefix(prefix, read_timestamp),
            |t| t.scan_prefix(prefix, read_timestamp),
            |reader, pool, metrics, id| {
                reader.scan_prefix_with_buffer_pool(pool, metrics, id, prefix, read_timestamp)
            },
        )
    }

    fn scan_range_visible(
        &self,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<VisibleEntry>> {
        self.collect_visible_runs(
            end,
            start,
            |t| t.scan_range(start, end, read_timestamp),
            |t| t.scan_range(start, end, read_timestamp),
            |reader, pool, metrics, id| {
                reader.scan_range_with_buffer_pool(pool, metrics, id, start, end, read_timestamp)
            },
        )
    }

    /// Gather each source's sorted visible run (active, immutables, then every SSTable whose
    /// key range meets `[start, end)`) and merge them into one ascending, key-unique list.
    ///
    /// Every source already returns ascending, key-unique entries, so the runs are merged
    /// with [`merge_visible_runs`] instead of inserting every key into a `BTreeMap`: the old
    /// merge paid a tree search, an allocation and a key clone per entry per source, which
    /// dominated full-table scans.
    fn collect_visible_runs(
        &self,
        end: &[u8],
        start: &[u8],
        active_scan: impl Fn(&MemTable) -> Vec<VisibleEntry>,
        immutable_scan: impl Fn(&ImmutableMemTable) -> Vec<VisibleEntry>,
        sstable_scan: impl Fn(
            &mut SSTableReader,
            &BufferPool,
            &LsmMetrics,
            u64,
        ) -> Result<Vec<crate::lsm::sstable::SSTableEntry>>,
    ) -> Result<Vec<VisibleEntry>> {
        let mut runs: Vec<Vec<VisibleEntry>> = Vec::new();
        {
            let active = self
                .active_memtable
                .read()
                .expect("lsm active_memtable lock poisoned");
            runs.push(active_scan(&active));
        }
        {
            let imm = self
                .immutable_memtables
                .read()
                .expect("lsm immutable_memtables lock poisoned");
            for t in imm.iter().rev() {
                runs.push(immutable_scan(t));
            }
        }

        let levels = self.levels.read().expect("lsm levels lock poisoned");
        for level in levels.iter() {
            for meta in level.iter() {
                // A table outside [start, end) contributes nothing; skip it before touching it.
                if meta.key_range.last_key.as_slice() < start
                    || (!end.is_empty() && meta.key_range.first_key.as_slice() >= end)
                {
                    continue;
                }
                // Reuse the validated reader: opening one re-reads and re-checksums the whole
                // file, which made every range scan cost the size of every live SSTable.
                // An unreadable table is an error: skipping it would return partial results.
                let reader = self.sstable_reader(meta.id)?;
                let mut reader = reader.lock().expect("lsm sstable reader lock poisoned");
                let entries = sstable_scan(&mut reader, &self.buffer_pool, &self.metrics, meta.id)?;
                runs.push(
                    entries
                        .into_iter()
                        .map(|e| {
                            (
                                e.key,
                                crate::lsm::memtable::MemTableEntry {
                                    value: e.value,
                                    timestamp: e.timestamp,
                                    sequence: e.sequence,
                                },
                            )
                        })
                        .collect(),
                );
            }
        }
        Ok(merge_visible_runs(runs))
    }
}

/// Overlay a transaction's pending writes on a snapshot scan, dropping tombstones.
///
/// Both inputs are ascending and key-unique; a pending write replaces the snapshot's
/// version of the same key, and a pending delete hides it.
fn overlay_visible(
    base: Vec<VisibleEntry>,
    overlay: Vec<(Key, Option<Value>)>,
) -> Vec<(Key, Value)> {
    if overlay.is_empty() {
        return base
            .into_iter()
            .filter_map(|(k, e)| e.value.map(|v| (k, v)))
            .collect();
    }
    let mut out = Vec::with_capacity(base.len() + overlay.len());
    let mut base = base.into_iter().peekable();
    for (key, pending) in overlay {
        while let Some((k, e)) = base.next_if(|(k, _)| k < &key) {
            if let Some(v) = e.value {
                out.push((k, v));
            }
        }
        let _ = base.next_if(|(k, _)| k == &key);
        if let Some(v) = pending {
            out.push((key, v));
        }
    }
    out.extend(base.filter_map(|(k, e)| e.value.map(|v| (k, v))));
    out
}

/// One visible version of a user key, as the snapshot scans return it.
type VisibleEntry = (Key, crate::lsm::memtable::MemTableEntry);

/// Merge ascending per-source runs into one ascending list holding, for each key, the
/// version with the greatest `(timestamp, sequence)`.
///
/// The runs are concatenated and sorted with the standard library's stable, run-adaptive
/// merge sort, which detects the already sorted runs and merges them in `O(n log k)`
/// comparisons; ties on a key are ordered newest first and `dedup_by` keeps that one.
/// This is the same winner the previous `BTreeMap` merge picked.
fn merge_visible_runs(mut runs: Vec<Vec<VisibleEntry>>) -> Vec<VisibleEntry> {
    runs.retain(|run| !run.is_empty());
    if runs.len() == 1 {
        return runs.pop().unwrap_or_default();
    }
    let total = runs.iter().map(Vec::len).sum();
    let mut all = Vec::with_capacity(total);
    for run in runs {
        all.extend(run);
    }
    all.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| b.1.timestamp.cmp(&a.1.timestamp))
            .then_with(|| b.1.sequence.cmp(&a.1.sequence))
    });
    all.dedup_by(|later, earlier| later.0 == earlier.0);
    all
}
/// Best-effort convergence when a handle is released without an explicit close.
///
/// The issue this fixes (#178) reproduces through `open` → commit → normal exit,
/// which only ever passes through `Drop`, so converging here is mandatory. A
/// destructor cannot report errors, so [`LsmKV::close`] stays the error-visible
/// path and everything here is defensive:
///
/// * stores with no container (plain directories, `alopex-server`) return immediately,
///   leaving their on-disk layout byte-identical to previous releases;
/// * a panicking thread or any poisoned lock skips the work rather than risking a
///   panic inside a destructor;
/// * failures are logged, never propagated — the sidecar remains authoritative, so
///   a failed converge costs nothing but a slower next open.
#[cfg(not(target_arch = "wasm32"))]
impl Drop for LsmKV {
    fn drop(&mut self) {
        if self.container_path.is_none() {
            return;
        }
        if std::thread::panicking() || !self.locks_are_healthy() {
            warn!(
                data_dir = ?self.data_dir,
                "Skipping converge on drop: the store is unwinding or a lock is poisoned"
            );
            return;
        }
        if let Err(err) = self.converge() {
            warn!(
                error = %err,
                data_dir = ?self.data_dir,
                "Converge on drop failed; the sidecar working directory stays authoritative"
            );
            return;
        }
        if !self.config.prune_sidecar_on_drop || !self.container_current.load(Ordering::Relaxed) {
            return;
        }
        if let Err(err) = container::prune_sidecar(&self.data_dir) {
            warn!(
                error = %err,
                data_dir = ?self.data_dir,
                "Failed to prune the sidecar working directory after converge"
            );
        }
    }
}

fn next_sstable_id_from_dir(dir: &Path) -> Result<u64> {
    let mut max_id = 0u64;
    if dir.exists() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("sst") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let Ok(id) = stem.parse::<u64>() else {
                continue;
            };
            max_id = max_id.max(id);
        }
    }
    Ok(max_id.saturating_add(1))
}

/// Whether `reader` can still hold the version a point lookup at `read_timestamp` returns.
///
/// A table whose every version is newer than the snapshot has nothing visible, and a table whose
/// newest version is older than the best candidate found so far cannot replace it (ties on the
/// timestamp are still probed because the sequence breaks them). Footer timestamps are written by
/// [`SSTableWriter`] for every table, so this only skips work, never a visible version.
fn table_may_beat(
    reader: &SSTableReader,
    read_timestamp: u64,
    best: Option<&MemTableEntry>,
) -> bool {
    if reader.entry_count() == 0 || reader.min_timestamp() > reader.max_timestamp() {
        return true;
    }
    if reader.min_timestamp() > read_timestamp {
        return false;
    }
    match best {
        Some(best) => reader.max_timestamp() >= best.timestamp,
        None => true,
    }
}

/// SSTable levels found on disk, plus the readers opened (and validated) while finding them.
type LoadedLevels = (Vec<Vec<SSTableMeta>>, Vec<(u64, SSTableReader)>);

/// What restoring from the container produced.
#[derive(Default)]
struct Restored {
    /// Tables whose exact bytes were just checked against the container's section checksums.
    prechecked: std::collections::HashSet<u64>,
    /// Level each container table held when the container was written.
    table_levels: std::collections::HashMap<u64, u32>,
    /// Tables left in the container and read from it in place.
    #[cfg(unix)]
    embedded: container::EmbeddedTables,
}

/// `prechecked` names tables whose exact bytes were just verified against the container's
/// section checksum while being restored; re-checksumming each whole file would read every
/// byte of the database a second time on open. Block CRCs are still checked on every read.
fn load_sstable_levels(
    dir: &Path,
    max_levels: usize,
    prechecked: &std::collections::HashSet<u64>,
    table_levels: &std::collections::HashMap<u64, u32>,
    embedded: Vec<(u64, sstable::TableLocation)>,
) -> Result<LoadedLevels> {
    let mut levels = vec![Vec::new(); max_levels];
    let mut readers = Vec::new();
    if max_levels == 0 {
        return Ok((levels, readers));
    }
    // Tables in the container are never skipped: an unreadable one is an error, because
    // dropping it would silently lose its data.
    for (file_id, location) in embedded {
        let reader = SSTableReader::open_at(&location, !prechecked.contains(&file_id))?;
        let Some((first_key, last_key)) = reader.key_range() else {
            continue;
        };
        levels[0].push(SSTableMeta {
            id: file_id,
            level: 0,
            size_bytes: location.len()?,
            key_range: KeyRange {
                first_key,
                last_key,
            },
        });
        readers.push((file_id, reader));
    }
    if !dir.exists() {
        return Ok((place_loaded_levels(levels, table_levels), readers));
    }

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("sst") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Ok(file_id) = stem.parse::<u64>() else {
            continue;
        };
        let reader = match SSTableReader::open_checked(&path, !prechecked.contains(&file_id)) {
            Ok(reader) => reader,
            Err(err) => {
                warn!(error = %err, path = ?path, "Skipping unreadable SSTable");
                continue;
            }
        };
        let Some((first_key, last_key)) = reader.key_range() else {
            continue;
        };
        let size_bytes = fs::metadata(&path)?.len();
        let meta = SSTableMeta {
            id: file_id,
            level: 0,
            size_bytes,
            key_range: KeyRange {
                first_key,
                last_key,
            },
        };
        levels[0].push(meta);
        readers.push((file_id, reader));
    }
    Ok((place_loaded_levels(levels, table_levels), readers))
}

/// Move loaded tables (all collected in L0) to the level their container recorded.
///
/// Tables the container does not know (flushed or compacted into the sidecar since) stay in
/// L0, which only costs read amplification. Levels below L0 must hold disjoint key ranges; a
/// level that does not (a container written by a version that never compacted) is folded
/// back into L0 so the planner can rebuild it.
fn place_loaded_levels(
    mut levels: Vec<Vec<SSTableMeta>>,
    table_levels: &std::collections::HashMap<u64, u32>,
) -> Vec<Vec<SSTableMeta>> {
    let max_levels = levels.len();
    if max_levels > 1 && !table_levels.is_empty() {
        let loaded = std::mem::take(&mut levels[0]);
        for mut meta in loaded {
            let level = table_levels
                .get(&meta.id)
                .map_or(0, |level| (*level as usize).min(max_levels - 1));
            meta.level = level;
            levels[level].push(meta);
        }
        for level in 1..max_levels {
            levels[level].sort_by(|a, b| a.key_range.first_key.cmp(&b.key_range.first_key));
            let disjoint = levels[level]
                .windows(2)
                .all(|pair| pair[0].key_range.last_key < pair[1].key_range.first_key);
            if !disjoint {
                let folded = std::mem::take(&mut levels[level]);
                levels[0].extend(folded.into_iter().map(|mut meta| {
                    meta.level = 0;
                    meta
                }));
            }
        }
    }
    // `read_dir` order is unspecified; keep L0 in flush order (file ids only grow) so lookups
    // that walk it newest-first see the newest table first after a reopen too.
    levels[0].sort_by_key(|meta| meta.id);
    levels
}

fn apply_wal_replay(mem: &mut MemTable, entries: &[crate::lsm::wal::WalEntry]) -> u64 {
    let mut last = 0u64;
    for e in entries {
        last = last.max(e.lsn);
        match &e.payload {
            WalEntryPayload::Put { key, value } => {
                mem.put(key.clone(), value.clone(), e.lsn, 0);
            }
            WalEntryPayload::Delete { key } => {
                mem.delete(key.clone(), e.lsn, 0);
            }
            WalEntryPayload::Batch(ops) => {
                let mut seq = 0u64;
                for op in ops {
                    match op.op_type {
                        crate::lsm::wal::WalOpType::Put => {
                            let val = op.value.clone().unwrap_or_default();
                            mem.put(op.key.clone(), val, e.lsn, seq);
                        }
                        crate::lsm::wal::WalOpType::Delete => {
                            mem.delete(op.key.clone(), e.lsn, seq);
                        }
                    }
                    seq = seq.wrapping_add(1);
                }
            }
        }
    }
    last
}

/// LSM 用トランザクション（Snapshot Isolation + OCC）。
///
/// - 開始時点の `start_ts` をスナップショットとして読み取る。
/// - `read_set` を記録し、コミット時に read-write conflict を検出する（ファントム検出は未対応）。
/// - 書き込みは `write_set` にバッファし、コミット時に WAL → MemTable の順で反映する。
#[derive(Debug)]
pub struct LsmTransaction<'a> {
    /// 開始タイムスタンプ。
    start_ts: u64,
    /// Keeps `start_ts` registered so compaction never discards a version it can see.
    _snapshot: snapshot::SnapshotPin,
    /// トランザクション ID。
    txn_id: TxnId,
    /// モード。
    mode: TxnMode,
    /// 読み取りセット。
    read_set: HashSet<Vec<u8>>,
    /// 書き込みセット（`None` は tombstone）。
    write_set: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// Snapshot values for keys actually mutated, captured before their first write.
    journal_before: BTreeMap<Key, Option<Value>>,
    write_usage: WriteSetUsage,
    /// KV ストア参照。
    store: &'a LsmKV,
}

impl<'a> LsmTransaction<'a> {
    fn new(
        store: &'a LsmKV,
        txn_id: TxnId,
        mode: TxnMode,
        snapshot: snapshot::SnapshotPin,
    ) -> Self {
        Self {
            start_ts: snapshot.timestamp(),
            _snapshot: snapshot,
            txn_id,
            mode,
            read_set: HashSet::new(),
            write_set: BTreeMap::new(),
            journal_before: BTreeMap::new(),
            write_usage: WriteSetUsage::default(),
            store,
        }
    }

    /// Whether reads must be remembered for commit-time conflict validation.
    ///
    /// Only read-write transactions validate their read set; a read-only one commits
    /// without looking at it, so recording reads there is pure overhead.
    fn tracks_reads(&self) -> bool {
        self.mode != TxnMode::ReadOnly
    }

    fn capture_journal_before(&mut self, key: &Key) -> Result<()> {
        if !self.journal_before.contains_key(key) {
            // Unlike the legacy infallible get path, a journal must not turn a
            // damaged persisted value into an absent before-image.
            let before = self
                .store
                .owned_visible_at(key, self.start_ts)?
                .and_then(|entry| entry.value);
            self.journal_before.insert(key.clone(), before);
        }
        Ok(())
    }

    /// トランザクションを消費せずにロールバックする。
    pub(crate) fn rollback_in_place(&mut self) -> Result<()> {
        self.read_set.clear();
        self.write_set.clear();
        self.journal_before.clear();
        self.write_usage = WriteSetUsage::default();
        Ok(())
    }

    fn write_iter_prefix<'b>(
        &'b self,
        prefix: &'b [u8],
    ) -> impl Iterator<Item = (&'b Key, &'b Option<Value>)> + 'b {
        let prefix_vec = prefix.to_vec();
        self.write_set
            .range(prefix_vec..)
            .take_while(move |(k, _)| k.starts_with(prefix))
    }

    fn next_search_entry(
        &mut self,
        state: &mut LsmSearchState,
    ) -> Result<Option<(Key, Option<Value>)>> {
        let memory_key = self
            .store
            .owned_next_memtable_key_after(state.last_key.as_ref(), &state.bounds);
        let table_key = state.table_candidate(self.store)?;
        let base_key = match (memory_key, table_key) {
            (Some(memory), Some(table)) => Some(memory.min(table)),
            (Some(memory), None) => Some(memory),
            (None, Some(table)) => Some(table),
            (None, None) => None,
        };
        let write = match state.last_key.as_ref() {
            Some(last) => self
                .write_set
                .range::<Key, _>((Excluded(last), Unbounded))
                .next(),
            None => self
                .write_set
                .range::<Key, _>((Included(state.bounds.start()), Unbounded))
                .next(),
        }
        .filter(|(key, _)| state.bounds.contains(key))
        .map(|(key, value)| (key.clone(), value.clone()));

        let (key, value, observed) = match (base_key, write) {
            (Some(base), Some((write_key, write_value))) if base == write_key => {
                (base, write_value, true)
            }
            (Some(base), Some((write_key, _))) if base < write_key => {
                let entry = self.store.owned_visible_at(&base, self.start_ts)?;
                let observed = entry.is_some();
                (base, entry.and_then(|entry| entry.value), observed)
            }
            (Some(_), Some((key, value))) => (key, value, true),
            (Some(base), None) => {
                let entry = self.store.owned_visible_at(&base, self.start_ts)?;
                let observed = entry.is_some();
                (base, entry.and_then(|entry| entry.value), observed)
            }
            (None, Some((key, value))) => (key, value, true),
            (None, None) => return Ok(None),
        };
        // Physical candidates newer than the snapshot consume work, not the read set.
        if observed && self.tracks_reads() {
            self.read_set.insert(key.clone());
        }
        state.last_key = Some(key.clone());
        Ok(Some((key, value)))
    }
}

struct LsmSearchTableCursor {
    cursor: SSTableCursor,
    candidate: Option<SSTableEntry>,
}

struct LsmSearchState {
    _snapshot: OwnedLsmSnapshotReader,
    bounds: OwnedLsmScanBounds,
    tables: Vec<LsmSearchTableCursor>,
    last_key: Option<Key>,
}

/// Incremental read-only range cursor that owns a stable LSM source snapshot.
struct LsmRangeScan<'a> {
    store: &'a LsmKV,
    read_timestamp: u64,
    state: LsmSearchState,
}

impl OwnedKVScan for LsmRangeScan<'_> {
    fn next_entry(&mut self) -> Result<Option<(Key, Value)>> {
        loop {
            let memory_key = self
                .store
                .owned_next_memtable_key_after(self.state.last_key.as_ref(), &self.state.bounds);
            let table_key = self.state.table_candidate(self.store)?;
            let key = match (memory_key, table_key) {
                (Some(memory), Some(table)) => Some(memory.min(table)),
                (Some(memory), None) => Some(memory),
                (None, Some(table)) => Some(table),
                (None, None) => None,
            };
            let Some(key) = key else {
                return Ok(None);
            };
            self.state.last_key = Some(key.clone());
            let Some(entry) = self.store.owned_visible_at(&key, self.read_timestamp)? else {
                continue;
            };
            if let Some(value) = entry.value {
                return Ok(Some((key, value)));
            }
        }
    }
}

impl LsmSearchState {
    fn table_candidate(&mut self, store: &LsmKV) -> Result<Option<Key>> {
        let mut least = None;
        for table in &mut self.tables {
            loop {
                if let Some(candidate) = &table.candidate {
                    if self
                        .last_key
                        .as_ref()
                        .is_none_or(|last| candidate.key > *last)
                    {
                        if least
                            .as_ref()
                            .is_none_or(|current: &Key| candidate.key < *current)
                        {
                            least = Some(candidate.key.clone());
                        }
                        break;
                    }
                }
                let Some(candidate) = table
                    .cursor
                    .next_entry(&store.buffer_pool, &store.metrics)?
                else {
                    break;
                };
                table.candidate = Some(candidate);
            }
        }
        Ok(least)
    }
}

impl<'a> KVTransaction<'a> for LsmTransaction<'a> {
    fn id(&self) -> TxnId {
        self.txn_id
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
        if let crate::kv::VisitSelection::Point(k) = selection {
            if let Some(staged) = self.write_set.get(k) {
                return match staged {
                    Some(v) => visitor(k, include_value.then_some(v.as_slice())),
                    None => Ok(crate::kv::VisitFlow::Continue(())),
                };
            }
        }
        if self.mode != TxnMode::ReadOnly {
            return Err(crate::kv::VisitError::Unsupported);
        }
        self.store
            .visit_memtables(self.start_ts, selection, include_value, visitor)
    }

    /// Visit entries with caller accounting for producer storage.
    fn visit_entries_admitted(
        &mut self,
        selection: crate::kv::VisitSelection<'_>,
        include_value: bool,
        admission: &dyn crate::kv::ReadAdmission,
        visitor: &mut crate::kv::EntryVisitor<'_>,
    ) -> std::result::Result<crate::kv::VisitFlow, crate::kv::VisitError> {
        if let crate::kv::VisitSelection::Point(k) = selection {
            if let Some(staged) = self.write_set.get(k) {
                return match staged {
                    Some(v) => visitor(k, include_value.then_some(v.as_slice())),
                    None => Ok(crate::kv::VisitFlow::Continue(())),
                };
            }
        }
        if self.mode != TxnMode::ReadOnly {
            return Err(crate::kv::VisitError::Unsupported);
        }
        self.store
            .visit_admitted(self.start_ts, selection, include_value, admission, visitor)
    }
    fn get(&mut self, key: &Key) -> Result<Option<Value>> {
        if let Some(v) = self.write_set.get(key) {
            return Ok(v.clone());
        }

        if self.tracks_reads() {
            self.read_set.insert(key.clone());
        }
        // A damaged or unreadable SSTable is an error, not a missing key.
        let entry = self.store.owned_visible_at(key, self.start_ts)?;
        Ok(entry.and_then(|e| e.value))
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        if self.mode == TxnMode::ReadOnly {
            return Err(Error::TxnReadOnly);
        }
        let usage = self.store.validate_overflow_write(
            self.write_usage,
            &key,
            Some(&value),
            self.write_set.get(&key),
        )?;
        self.capture_journal_before(&key)?;
        self.write_set.insert(key, Some(value));
        self.write_usage = usage;
        Ok(())
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        if self.mode == TxnMode::ReadOnly {
            return Err(Error::TxnReadOnly);
        }
        let usage = self.store.validate_overflow_write(
            self.write_usage,
            &key,
            None,
            self.write_set.get(&key),
        )?;
        self.capture_journal_before(&key)?;
        self.write_set.insert(key, None);
        self.write_usage = usage;
        Ok(())
    }

    fn scan_prefix(
        &mut self,
        prefix: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        let base = self.store.scan_prefix_visible(prefix, self.start_ts)?;
        let overlay: Vec<(Key, Option<Value>)> = self
            .write_iter_prefix(prefix)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        // Observed keys feed read-write conflict detection at commit. A read-only
        // transaction never validates its reads (`commit_self` returns early), so it
        // skips hashing and cloning every scanned key.
        if self.tracks_reads() {
            self.read_set.extend(base.iter().map(|(k, _)| k.clone()));
            self.read_set.extend(overlay.iter().map(|(k, _)| k.clone()));
        }
        Ok(Box::new(overlay_visible(base, overlay).into_iter()))
    }

    fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Box<dyn Iterator<Item = (Key, Value)> + '_>> {
        let base = self.store.scan_range_visible(start, end, self.start_ts)?;
        let overlay: Vec<(Key, Option<Value>)> = self
            .write_set
            .range(start.to_vec()..end.to_vec())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        // Observed keys feed read-write conflict detection at commit. A read-only
        // transaction never validates its reads (`commit_self` returns early), so it
        // skips hashing and cloning every scanned key.
        if self.tracks_reads() {
            self.read_set.extend(base.iter().map(|(k, _)| k.clone()));
            self.read_set.extend(overlay.iter().map(|(k, _)| k.clone()));
        }
        Ok(Box::new(overlay_visible(base, overlay).into_iter()))
    }

    fn scan_range_cursor(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<Box<dyn OwnedKVScan + 'a>>> {
        // The owned cursor is intended for a stable read-only snapshot. Staged writes and
        // read-write conflict tracking stay on the legacy borrowed scan path.
        if self.mode != TxnMode::ReadOnly || !self.write_set.is_empty() {
            return Ok(None);
        }
        let bounds = OwnedLsmScanBounds::range(start.to_vec(), end.to_vec());
        let snapshot = self.store.acquire_owned_snapshot_reader();
        let tables = self
            .store
            .open_owned_sstable_cursors(&bounds)?
            .into_iter()
            .map(|cursor| LsmSearchTableCursor {
                cursor,
                candidate: None,
            })
            .collect();
        Ok(Some(Box::new(LsmRangeScan {
            store: self.store,
            read_timestamp: self.start_ts,
            state: LsmSearchState {
                _snapshot: snapshot,
                bounds,
                tables,
                last_key: None,
            },
        })))
    }

    fn search_keys_with_cancellation(
        &mut self,
        request: &KeySearchRequest,
        cancellation: &KeySearchCancellation,
    ) -> Result<KeySearchPage> {
        let prepared = crate::kv::search::PreparedKeySearch::new(request)?;
        let bounds = if let Some(cursor) = &request.cursor {
            let mut start = cursor.clone();
            start.push(0);
            if start.as_slice() < prepared.prefix() {
                start = prepared.prefix().to_vec();
            }
            OwnedLsmScanBounds::from(start)
        } else {
            OwnedLsmScanBounds::prefix(prepared.prefix().to_vec())
        };
        let snapshot = self.store.acquire_owned_snapshot_reader();
        let tables = self
            .store
            .open_owned_sstable_cursors(&bounds)?
            .into_iter()
            .map(|cursor| LsmSearchTableCursor {
                cursor,
                candidate: None,
            })
            .collect();
        let mut state = LsmSearchState {
            _snapshot: snapshot,
            bounds,
            tables,
            last_key: None,
        };
        prepared.collect(|| self.next_search_entry(&mut state), request, cancellation)
    }

    fn journal_pending_writes(&self) -> Option<Vec<crate::kv::JournalPendingWrite>> {
        Some(
            self.write_set
                .iter()
                .map(|(key, after)| {
                    (
                        key.clone(),
                        self.journal_before
                            .get(key)
                            .expect("buffered LSM write has a before-image")
                            .clone(),
                        after.clone(),
                    )
                })
                .collect(),
        )
    }

    fn visit_pending_write_keys(&self, visitor: &mut dyn FnMut(&[u8])) -> bool {
        for key in self.write_set.keys() {
            visitor(key);
        }
        true
    }

    fn commit_self(mut self) -> Result<()> {
        if self.mode == TxnMode::ReadOnly || self.write_set.is_empty() {
            return Ok(());
        }
        self.store.commit_write_set(
            self.start_ts,
            &self.read_set,
            std::mem::take(&mut self.write_set),
        )
    }

    fn rollback_self(mut self) -> Result<()> {
        self.write_set.clear();
        self.journal_before.clear();
        self.write_usage = WriteSetUsage::default();
        Ok(())
    }
}

impl<'a> TxnManager<'a, LsmTransaction<'a>> for LsmTxnManagerRef<'a> {
    fn begin(&'a self, mode: TxnMode) -> Result<LsmTransaction<'a>> {
        Ok(LsmTransaction::new(
            self.store,
            self.allocate_txn_id(),
            mode,
            self.store.pin_snapshot(),
        ))
    }

    fn commit(&'a self, txn: LsmTransaction<'a>) -> Result<()> {
        txn.commit_self()
    }

    fn rollback(&'a self, txn: LsmTransaction<'a>) -> Result<()> {
        txn.rollback_self()
    }
}

impl KVStore for LsmKV {
    type Transaction<'a>
        = LsmTransaction<'a>
    where
        Self: 'a;
    type Manager<'a>
        = LsmTxnManagerRef<'a>
    where
        Self: 'a;

    fn txn_manager(&self) -> Self::Manager<'_> {
        LsmTxnManagerRef { store: self }
    }

    fn begin(&self, mode: TxnMode) -> Result<Self::Transaction<'_>> {
        let manager = LsmTxnManagerRef { store: self };
        Ok(LsmTransaction::new(
            self,
            manager.allocate_txn_id(),
            mode,
            self.pin_snapshot(),
        ))
    }

    fn runtime_stats(&self) -> Option<crate::kv::RuntimeStats> {
        Some(crate::kv::RuntimeStats::Lsm(self.metrics()))
    }

    fn set_cache_capacity_bytes(&self, capacity: usize) -> Result<()> {
        self.set_cache_capacity_bytes(capacity);
        Ok(())
    }

    fn clear_cache(&self) -> Result<usize> {
        Ok(self.clear_cache())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod kv_store {
    use super::*;

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            ..Default::default()
        }
    }

    fn new_test_store() -> LsmKV {
        let cfg = test_config();
        let data_dir = tempfile::tempdir().expect("tempdir").keep();
        let sst_dir = data_dir.join("sst");
        fs::create_dir_all(&sst_dir).expect("create sst dir");
        let wal_path = data_dir.join("lsm.wal");
        let wal = WalWriter::create(&wal_path, cfg.wal.clone(), 1, 1).expect("wal create");

        let levels = vec![Vec::new(); cfg.compaction.max_levels];
        LsmKV {
            config: cfg,
            data_dir,
            sst_dir,
            wal_path,
            wal: RwLock::new(wal),
            active_memtable: RwLock::new(MemTable::new()),
            immutable_memtables: RwLock::new(VecDeque::new()),
            levels: RwLock::new(levels),
            buffer_pool: BufferPool::new(BufferPoolConfig::default()),
            sstable_readers: SSTableReaderCache::default(),
            metrics: Arc::new(LsmMetrics::default()),
            ts_oracle: TimestampOracle::new(1),
            txn_manager: LsmTxnManager::default(),
            commit_lock: Mutex::new(()),
            snapshots: Arc::default(),
            owned_snapshot_gate: Arc::new(OwnedLsmSnapshotGate::default()),
            next_sstable_id: AtomicU64::new(1),
            wal_used_bytes: AtomicU64::new(0),
            last_checkpoint_ms: AtomicU64::new(0),
            container_path: None,
            #[cfg(unix)]
            embedded_tables: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            overflow: None,
            dirty: AtomicBool::new(false),
            container_current: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            // Hand-built stores are single-instance test fixtures that never
            // race anybody, so they skip the lock entirely.
            _open_lock: lock::DirectoryLock::disabled(),
        }
    }

    fn new_test_store_with_sync(sync_mode: SyncMode) -> LsmKV {
        let mut cfg = test_config();
        cfg.wal.sync_mode = sync_mode;
        let data_dir = tempfile::tempdir().expect("tempdir").keep();
        let sst_dir = data_dir.join("sst");
        fs::create_dir_all(&sst_dir).expect("create sst dir");
        let wal_path = data_dir.join("lsm.wal");
        let wal = WalWriter::create(&wal_path, cfg.wal.clone(), 1, 1).expect("wal create");

        let levels = vec![Vec::new(); cfg.compaction.max_levels];
        LsmKV {
            config: cfg,
            data_dir,
            sst_dir,
            wal_path,
            wal: RwLock::new(wal),
            active_memtable: RwLock::new(MemTable::new()),
            immutable_memtables: RwLock::new(VecDeque::new()),
            levels: RwLock::new(levels),
            buffer_pool: BufferPool::new(BufferPoolConfig::default()),
            sstable_readers: SSTableReaderCache::default(),
            metrics: Arc::new(LsmMetrics::default()),
            ts_oracle: TimestampOracle::new(1),
            txn_manager: LsmTxnManager::default(),
            commit_lock: Mutex::new(()),
            snapshots: Arc::default(),
            owned_snapshot_gate: Arc::new(OwnedLsmSnapshotGate::default()),
            next_sstable_id: AtomicU64::new(1),
            wal_used_bytes: AtomicU64::new(0),
            last_checkpoint_ms: AtomicU64::new(0),
            container_path: None,
            #[cfg(unix)]
            embedded_tables: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            overflow: None,
            dirty: AtomicBool::new(false),
            container_current: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            // Hand-built stores are single-instance test fixtures that never
            // race anybody, so they skip the lock entirely.
            _open_lock: lock::DirectoryLock::disabled(),
        }
    }

    #[test]
    fn commit_forces_fsync_across_sync_modes() {
        let modes = [
            SyncMode::EveryWrite,
            SyncMode::BatchSync {
                max_batch_size: 1024 * 1024,
                max_wait_ms: 60_000,
            },
            SyncMode::NoSync,
        ];

        for mode in modes {
            let store = new_test_store_with_sync(mode);
            crate::lsm::wal::reset_sync_calls();

            let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
            tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
            tx.commit_self().unwrap();

            assert!(
                crate::lsm::wal::sync_calls() >= 1,
                "expected fsync during commit for sync mode"
            );
        }
    }

    #[test]
    fn commit_makes_writes_visible() {
        let store = new_test_store();
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
        tx.commit_self().unwrap();

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn rollback_discards_writes() {
        let store = new_test_store();
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.rollback_self().unwrap();

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), None);
    }

    #[test]
    fn read_only_rejects_writes() {
        let store = new_test_store();
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        assert!(tx.put(b"k".to_vec(), b"v".to_vec()).is_err());
    }

    #[test]
    fn detects_write_conflict() {
        let store = new_test_store();
        let mut a = store.begin(TxnMode::ReadWrite).unwrap();
        let mut b = store.begin(TxnMode::ReadWrite).unwrap();

        a.put(b"k".to_vec(), b"v1".to_vec()).unwrap();
        a.commit_self().unwrap();

        b.put(b"k".to_vec(), b"v2".to_vec()).unwrap();
        assert!(b.commit_self().is_err());
    }

    #[test]
    fn scan_populates_read_set_for_conflict_detection() {
        let store = new_test_store();

        let mut init = store.begin(TxnMode::ReadWrite).unwrap();
        init.put(b"p:a".to_vec(), b"v1".to_vec()).unwrap();
        init.commit_self().unwrap();

        let mut scan_tx = store.begin(TxnMode::ReadWrite).unwrap();
        let got: Vec<(Key, Value)> = scan_tx.scan_prefix(b"p:").unwrap().collect();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, b"p:a".to_vec());
        assert_eq!(got[0].1, b"v1".to_vec());

        let mut updater = store.begin(TxnMode::ReadWrite).unwrap();
        updater.put(b"p:a".to_vec(), b"v2".to_vec()).unwrap();
        updater.commit_self().unwrap();

        scan_tx.put(b"q:z".to_vec(), b"ok".to_vec()).unwrap();
        assert!(scan_tx.commit_self().is_err());
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod txn {
    use super::*;

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            ..Default::default()
        }
    }

    fn new_test_store() -> LsmKV {
        let cfg = test_config();
        let data_dir = tempfile::tempdir().expect("tempdir").keep();
        let sst_dir = data_dir.join("sst");
        fs::create_dir_all(&sst_dir).expect("create sst dir");
        let wal_path = data_dir.join("lsm.wal");
        let wal = WalWriter::create(&wal_path, cfg.wal.clone(), 1, 1).expect("wal create");

        let levels = vec![Vec::new(); cfg.compaction.max_levels];
        LsmKV {
            config: cfg,
            data_dir,
            sst_dir,
            wal_path,
            wal: RwLock::new(wal),
            active_memtable: RwLock::new(MemTable::new()),
            immutable_memtables: RwLock::new(VecDeque::new()),
            levels: RwLock::new(levels),
            buffer_pool: BufferPool::new(BufferPoolConfig::default()),
            sstable_readers: SSTableReaderCache::default(),
            metrics: Arc::new(LsmMetrics::default()),
            ts_oracle: TimestampOracle::new(1),
            txn_manager: LsmTxnManager::default(),
            commit_lock: Mutex::new(()),
            snapshots: Arc::default(),
            owned_snapshot_gate: Arc::new(OwnedLsmSnapshotGate::default()),
            next_sstable_id: AtomicU64::new(1),
            wal_used_bytes: AtomicU64::new(0),
            last_checkpoint_ms: AtomicU64::new(0),
            container_path: None,
            #[cfg(unix)]
            embedded_tables: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            overflow: None,
            dirty: AtomicBool::new(false),
            container_current: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            // Hand-built stores are single-instance test fixtures that never
            // race anybody, so they skip the lock entirely.
            _open_lock: lock::DirectoryLock::disabled(),
        }
    }

    #[test]
    fn detects_read_write_conflict_after_get() {
        let store = new_test_store();

        let mut init = store.begin(TxnMode::ReadWrite).unwrap();
        init.put(b"k".to_vec(), b"v1".to_vec()).unwrap();
        init.commit_self().unwrap();

        let mut a = store.begin(TxnMode::ReadWrite).unwrap();
        assert_eq!(a.get(&b"k".to_vec()).unwrap(), Some(b"v1".to_vec()));

        let mut b = store.begin(TxnMode::ReadWrite).unwrap();
        b.put(b"k".to_vec(), b"v2".to_vec()).unwrap();
        b.commit_self().unwrap();

        a.put(b"other".to_vec(), b"x".to_vec()).unwrap();
        assert!(a.commit_self().is_err());
    }

    #[test]
    fn rollback_discards_write_set() {
        let store = new_test_store();
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.rollback_self().unwrap();

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), None);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod methods {
    use super::*;

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            ..Default::default()
        }
    }

    #[test]
    fn admitted_native_combines_immutable_active_and_cached_disk() {
        use crate::kv::{ReadAdmission, VisitError, VisitFlow, VisitSelection};
        struct Account;
        impl ReadAdmission for Account {
            fn reserve(&self, _: usize) -> Result<()> {
                Ok(())
            }
            fn release(&self, _: usize) {}
        }
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = LsmKV::open_with_config(dir.path(), test_config()).unwrap();
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for key in [b"a", b"b", b"d"] {
            tx.put(key.to_vec(), vec![1]).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.delete(b"b".to_vec()).unwrap();
        tx.put(b"c".to_vec(), vec![2]).unwrap();
        assert!(tx
            .visit_entries_admitted(VisitSelection::Point(b"c"), true, &Account, &mut |_, v| {
                assert_eq!(v, Some([2].as_slice()));
                Ok(VisitFlow::Break(()))
            })
            .unwrap()
            .is_break());
        assert!(matches!(
            tx.visit_entries_admitted(
                VisitSelection::Point(b"d"),
                true,
                &Account,
                &mut |_, _| panic!()
            ),
            Err(VisitError::Unsupported)
        ));
        tx.commit_self().unwrap();
        store.flush_inner().unwrap();
        assert!(!store.immutable_memtables.read().unwrap().is_empty());
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"a".to_vec(), vec![3]).unwrap();
        tx.commit_self().unwrap();
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(tx.get(&b"d".to_vec()).unwrap(), Some(vec![1]));
        let mut rows = Vec::new();
        assert!(tx
            .visit_entries_admitted(
                VisitSelection::Range(b"a", b"e"),
                true,
                &Account,
                &mut |k, v| {
                    assert_eq!(store.owned_snapshot_gate.state.lock().unwrap().readers, 1);
                    rows.push((k[0], v.unwrap()[0]));
                    Ok(VisitFlow::Continue(()))
                }
            )
            .unwrap()
            .is_continue());
        assert_eq!(rows, [(b'a', 3), (b'c', 2), (b'd', 1)]);
        assert_eq!(store.owned_snapshot_gate.state.lock().unwrap().readers, 0);
    }

    #[test]
    fn open_creates_wal_and_returns_metrics() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");
        let m = store.metrics();
        assert_eq!(m.wal_write_bytes, 0);
        assert_eq!(m.memtable_flush_count, 0);
        assert!(store.disk_usage() > 0);
    }

    #[test]
    fn open_replays_wal_entries() {
        let dir = tempfile::tempdir().expect("tempdir");

        {
            let (store, _recovery) =
                LsmKV::open_with_config(dir.path(), test_config()).expect("open");
            let mut wal = store.wal.write().unwrap();
            wal.append(&crate::lsm::wal::WalEntry::put(
                10,
                b"k".to_vec(),
                b"v".to_vec(),
            ))
            .unwrap();
        }

        let (store, _recovery) =
            LsmKV::open_with_config(dir.path(), test_config()).expect("reopen");
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn flush_moves_active_to_immutable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");

        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.commit_self().unwrap();

        store.flush().unwrap();

        let m = store.metrics();
        assert_eq!(m.memtable_flush_count, 1);

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }

    /// `flush()` must actually produce an SSTable, not merely freeze the MemTable.
    /// Its documentation always claimed it did, but before v0.8.8 only
    /// `checkpoint()` ever wrote one, which is why embedded databases kept every
    /// row in the WAL and `sst/` stayed empty.
    #[test]
    fn flush_writes_an_sstable_to_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");

        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.commit_self().unwrap();
        store.flush().unwrap();

        let sst_files: Vec<_> = fs::read_dir(dir.path().join("sst"))
            .expect("read sst dir")
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.path().extension().and_then(|e| e.to_str()) == Some("sst"))
            .collect();
        assert_eq!(sst_files.len(), 1, "flush must persist one SSTable");
        assert_eq!(store.metrics().sstable_count_per_level[0], 1);
    }

    /// Overflowing the immutable-MemTable queue used to drop the oldest table with
    /// `pop_front()`, silently losing every unpersisted row in it. With converge
    /// truncating the WAL at every close, that would have become deterministic data
    /// loss, so overflow now persists before it pops.
    #[test]
    fn immutable_queue_overflow_persists_instead_of_dropping_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = LsmKVConfig {
            memtable: MemTableConfig {
                // Every commit freezes the active table, so the queue overflows
                // without any explicit flush draining it first.
                flush_threshold: 1,
                max_immutable_count: 2,
            },
            ..test_config()
        };
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), config).expect("open");

        // Six freezes against a queue capped at two: four tables must overflow.
        for index in 0..6u32 {
            let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
            tx.put(
                format!("k{index}").into_bytes(),
                format!("v{index}").into_bytes(),
            )
            .unwrap();
            tx.commit_self().unwrap();
        }
        assert!(
            store.immutable_memtables.read().unwrap().len() <= 2,
            "the queue must stay capped"
        );
        store.checkpoint().unwrap();

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        for index in 0..6u32 {
            assert_eq!(
                ro.get(&format!("k{index}").into_bytes()).unwrap(),
                Some(format!("v{index}").into_bytes()),
                "row k{index} was dropped from the immutable queue"
            );
        }
    }

    /// A surviving `checkpoint.meta` must keep the MVCC clock ahead of the
    /// timestamps already written into SSTables. Resuming at 1 used to hand out
    /// commit timestamps below them, producing spurious conflicts and stale reads.
    #[test]
    fn missing_wal_resumes_the_clock_from_checkpoint_meta() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path();
        fs::create_dir_all(data_dir.join("sst")).unwrap();
        save_checkpoint_meta(
            &data_dir.join("checkpoint.meta"),
            &CheckpointMeta::new(5000, 1),
        )
        .unwrap();

        let (store, recovery) = LsmKV::open_with_config(data_dir, test_config()).expect("open");
        assert_eq!(recovery.checkpoint_lsn, Some(5000));
        assert!(
            store.ts_oracle.current_timestamp() >= 5000,
            "timestamp oracle rewound to {}",
            store.ts_oracle.current_timestamp()
        );
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod write_path {
    use super::*;

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            memtable: MemTableConfig {
                flush_threshold: 1,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn commit_appends_wal_and_reopen_replays() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let (store, _recovery) =
                LsmKV::open_with_config(dir.path(), test_config()).expect("open");
            let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
            tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
            tx.commit_self().unwrap();
        }

        let (store, _recovery) =
            LsmKV::open_with_config(dir.path(), test_config()).expect("reopen");
        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn flush_trigger_moves_to_immutable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");

        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.commit_self().unwrap();

        // flush_threshold=1 のため commit 後に自動で flush される。
        let metrics = store.metrics();
        assert_eq!(metrics.memtable_flush_count, 1);

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod recovery_tests {
    use super::*;
    use crate::lsm::checkpoint::{save_checkpoint_meta, CheckpointMeta};
    use std::io::{Read, Seek, SeekFrom, Write};

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            ..Default::default()
        }
    }

    fn create_corrupted_tail_wal(dir: &Path, wal_cfg: WalConfig) {
        let wal_path = dir.join("lsm.wal");
        let mut writer = WalWriter::create(&wal_path, wal_cfg, 1, 1).unwrap();
        let e1 = WalEntry::put(1, b"a".to_vec(), b"1".to_vec());
        let e2 = WalEntry::put(2, b"b".to_vec(), b"2".to_vec());
        let _off1 = writer.append(&e1).unwrap();
        let off2 = writer.append(&e2).unwrap();
        let e2_bytes = e2.encode().unwrap();
        drop(writer);

        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal_path)
            .unwrap();
        let corrupt_offset = off2 + (e2_bytes.len() as u64).saturating_sub(1);
        file.seek(SeekFrom::Start(corrupt_offset)).unwrap();
        let mut buf = [0u8; 1];
        file.read_exact(&mut buf).unwrap();
        buf[0] ^= 0xFF;
        file.seek(SeekFrom::Start(corrupt_offset)).unwrap();
        file.write_all(&buf).unwrap();
        file.flush().unwrap();
    }

    #[test]
    fn recovery_uses_checkpoint_lsn_when_present() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"before".to_vec(), b"1".to_vec()).unwrap();
        tx.commit_self().unwrap();

        let checkpoint_lsn = store.ts_oracle.current_timestamp();
        let meta = CheckpointMeta::new(checkpoint_lsn, 0);
        let checkpoint_path = dir.path().join("checkpoint.meta");
        save_checkpoint_meta(&checkpoint_path, &meta).unwrap();

        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"after".to_vec(), b"2".to_vec()).unwrap();
        tx.commit_self().unwrap();

        // Shadowing the binding below would keep the first handle alive to the
        // end of the scope, which is not a reopen at all — it is two live
        // writers on one directory (issue #181). Release it first.
        drop(store);

        let (store, recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("reopen");
        assert!(recovery.checkpoint_lsn.is_some());
        assert_eq!(recovery.entries_recovered, 1);

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"after".to_vec()).unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn recovery_falls_back_when_checkpoint_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        tx.commit_self().unwrap();

        // See `recovery_uses_checkpoint_lsn_when_present`: shadowing does not
        // drop, so the first handle has to be released explicitly.
        drop(store);

        let (store, recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("reopen");
        assert!(recovery.checkpoint_lsn.is_none());
        assert!(recovery.entries_recovered >= 1);

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn recovery_stops_on_corrupted_entry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_cfg = WalConfig {
            segment_size: 4096,
            max_segments: 1,
            sync_mode: SyncMode::NoSync,
        };
        create_corrupted_tail_wal(dir.path(), wal_cfg.clone());

        let cfg = LsmKVConfig {
            wal: wal_cfg,
            ..Default::default()
        };
        let (store, recovery) = LsmKV::open_with_config(dir.path(), cfg).expect("reopen");
        assert!(recovery.stop_reason.is_some());
        assert_eq!(recovery.entries_recovered, 1);
        assert_eq!(recovery.last_lsn, 1);

        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"a".to_vec()).unwrap(), Some(b"1".to_vec()));
    }

    #[test]
    fn recovery_is_idempotent_across_reopens() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_cfg = WalConfig {
            segment_size: 4096,
            max_segments: 1,
            sync_mode: SyncMode::NoSync,
        };
        create_corrupted_tail_wal(dir.path(), wal_cfg.clone());

        let cfg = LsmKVConfig {
            wal: wal_cfg,
            ..Default::default()
        };

        let (first_recovery, first_data) = {
            let (store, recovery) =
                LsmKV::open_with_config(dir.path(), cfg.clone()).expect("first reopen");
            let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
            let data = (
                ro.get(&b"a".to_vec()).unwrap(),
                ro.get(&b"b".to_vec()).unwrap(),
            );
            (recovery, data)
        };

        let (second_recovery, second_data) = {
            let (store, recovery) =
                LsmKV::open_with_config(dir.path(), cfg).expect("second reopen");
            let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
            let data = (
                ro.get(&b"a".to_vec()).unwrap(),
                ro.get(&b"b".to_vec()).unwrap(),
            );
            (recovery, data)
        };

        assert_eq!(
            first_recovery.entries_recovered,
            second_recovery.entries_recovered
        );
        assert_eq!(first_recovery.last_lsn, second_recovery.last_lsn);
        assert_eq!(first_recovery.entries_recovered, 1);
        assert_eq!(first_recovery.last_lsn, 1);
        assert_eq!(first_data, second_data);
        assert_eq!(first_data, (Some(b"1".to_vec()), None));
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod read_path {
    use super::*;

    use crate::compaction::leveled::KeyRange;
    use crate::lsm::sstable::{SSTableEntry, SSTableWriter};

    fn test_config() -> LsmKVConfig {
        LsmKVConfig {
            wal: WalConfig {
                segment_size: 4096,
                max_segments: 2,
                sync_mode: SyncMode::NoSync,
            },
            ..Default::default()
        }
    }

    #[test]
    fn reads_from_sstable_via_buffer_pool() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (store, _recovery) = LsmKV::open_with_config(dir.path(), test_config()).expect("open");

        // SSTable を1つ作成して L0 に登録する。
        let file_id = 1u64;
        let path = store.sstable_path_for(file_id);
        let mut writer = SSTableWriter::create(&path, store.config.sstable).expect("sst create");
        writer
            .append(SSTableEntry {
                key: b"k".to_vec(),
                value: Some(b"v".to_vec()),
                timestamp: 0,
                sequence: 1,
            })
            .unwrap();
        writer.finish().unwrap();

        let size_bytes = fs::metadata(&path).unwrap().len();
        let meta = SSTableMeta {
            id: file_id,
            level: 0,
            size_bytes,
            key_range: KeyRange {
                first_key: b"k".to_vec(),
                last_key: b"k".to_vec(),
            },
        };
        store.levels.write().unwrap()[0].push(meta);

        let before = store.buffer_pool.stats();
        let mut ro = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
        assert_eq!(ro.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
        let after = store.buffer_pool.stats();

        assert!(after.misses > before.misses);
        assert!(after.hits > before.hits);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod integration;
