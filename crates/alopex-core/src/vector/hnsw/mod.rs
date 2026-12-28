//! Hierarchical Navigable Small World (HNSW) vector index module.

mod cosine;
mod cow;
mod graph;
mod stats;
mod storage;
mod types;

pub(crate) use graph::HnswGraph;
pub(crate) use storage::HnswStorage;
#[cfg(feature = "async")]
pub(crate) use types::HnswMetadata;
pub use types::{HnswConfig, HnswSearchResult, HnswStats, InsertStats, SearchStats};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::kv::KVTransaction;
use crate::vector::CompactionResult;
use crate::{Error, Result};
use std::collections::HashSet;

/// コンパクション待ちのタイムアウト（長時間ブロックを避けるため）。
const COMPACTION_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
const BULK_PRUNE_INTERVAL: usize = 256;
/// Upper bound for an HNSW search breadth accepted by public entry points.
pub const MAX_HNSW_EF_SEARCH: usize = 1_000_000;
type SearchCallback = Box<dyn Fn(&SearchStats) + Send + Sync>;
type InsertCallback = Box<dyn Fn(&InsertStats) + Send + Sync>;

fn vector_norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|&value| f64::from(value) * f64::from(value))
        .sum::<f64>()
        .sqrt()
}

/// Validates the public HNSW search-breadth contract.
pub fn validate_ef_search(ef_search: usize) -> Result<()> {
    if !(1..=MAX_HNSW_EF_SEARCH).contains(&ef_search) {
        return Err(Error::InvalidParameter {
            param: "ef_search".to_string(),
            reason: format!("must be between 1 and {MAX_HNSW_EF_SEARCH}"),
        });
    }
    Ok(())
}

struct SharedIndexMetadata {
    graph: Arc<RwLock<HnswGraph>>,
    name: Arc<str>,
    storage: HnswStorage,
    changed: Condvar,
    mutex: Mutex<()>,
}

/// HNSW インデックスの公開 API。
///
/// - `create`/`load` で生成・復元
/// - `upsert`/`delete` で更新
/// - `search` で top-k 近傍検索
/// - `compact` で削除済みノードを物理除去
pub struct HnswIndex {
    on_search: Option<SearchCallback>,
    on_insert: Option<InsertCallback>,
    stats_cache: Arc<HnswStats>,
    compacting: AtomicBool,
    metadata: Arc<SharedIndexMetadata>,
}

impl HnswIndex {
    /// 新規インデックスを作成する（未永続化）。
    pub fn create(name: &str, config: HnswConfig) -> Result<Self> {
        let graph = HnswGraph::new(config)?;
        Ok(Self::from_graph(name, graph))
    }

    /// 既存インデックスを永続化ストアからロードする。
    pub fn load<'a, T: KVTransaction<'a>>(name: &str, txn: &mut T) -> Result<Self> {
        let storage = HnswStorage::new(name);
        let graph = storage.load(txn)?;
        Ok(Self::from_parts(name, storage, graph))
    }

    /// Read the active node count from the persistent header without loading nodes.
    /// The full graph checksum is verified by `load`, not by this metadata-only read.
    pub fn load_node_count<'a, T: KVTransaction<'a>>(name: &str, txn: &mut T) -> Result<u64> {
        HnswStorage::new(name)
            .load_metadata(txn)
            .map(|metadata| metadata.node_count)
    }

    /// Clone an independent mutable graph without rereading persistent nodes.
    /// Used for the first write through a shared, immutable cache handle.
    pub fn fork_owned(&self) -> Self {
        let graph = self
            .metadata
            .graph
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        Self::from_parts(&self.metadata.name, self.metadata.storage.clone(), graph)
    }

    /// インデックス名を返す。
    pub fn name(&self) -> &str {
        &self.metadata.name
    }

    /// Creates a read-only handle that shares the immutable graph state.
    ///
    /// Callers must not stage writes through the returned handle. Write
    /// transactions must fork an owned graph so an uncommitted graph cannot leak
    /// into a shared query cache. The name, statistics, storage name, and
    /// compaction wait objects are shared too, so a transaction begin does not
    /// allocate them again for every cached index.
    pub fn clone_for_read(&self) -> Self {
        Self {
            on_search: None,
            on_insert: None,
            stats_cache: Arc::clone(&self.stats_cache),
            compacting: AtomicBool::new(self.compacting.load(Ordering::Relaxed)),
            metadata: Arc::clone(&self.metadata),
        }
    }

    /// Pointer identity of the parts `clone_for_read` shares.
    ///
    /// Order: name, graph, storage name, statistics, compaction condvar, compaction mutex.
    /// The only caller is the non-wasm test module. Wasm builds deny unused
    /// methods, so this stays out of that target.
    #[cfg(all(test, not(target_arch = "wasm32")))]
    pub(crate) fn read_share_ptrs(&self) -> (usize, usize, usize, usize, usize, usize) {
        (
            Arc::as_ptr(&self.metadata.name) as *const () as usize,
            Arc::as_ptr(&self.metadata.graph) as usize,
            Arc::as_ptr(&self.metadata.storage.index_name) as *const () as usize,
            Arc::as_ptr(&self.stats_cache) as usize,
            std::ptr::from_ref(&self.metadata.changed) as usize,
            std::ptr::from_ref(&self.metadata.mutex) as usize,
        )
    }

    /// ベクトルを挿入または更新する（既存キーは上書き）。
    pub fn upsert(&mut self, key: &[u8], vector: &[f32], metadata: &[u8]) -> Result<()> {
        self.wait_for_compaction("upsert")?;
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let node_id = graph.upsert(key, vector, metadata)?;
        self.stats_cache = Arc::new(graph.refresh_statistics());

        if let Some(callback) = &self.on_insert {
            let insert_stats = self.build_insert_stats(&graph, node_id);
            callback(&insert_stats);
        }

        Ok(())
    }

    /// Inserts or updates a batch while computing aggregate statistics once.
    pub fn upsert_batch(&mut self, entries: &[(&[u8], &[f32], &[u8])]) -> Result<()> {
        let mut seen = HashSet::with_capacity(entries.len());
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        for (key, vector, _) in entries {
            if !seen.insert(*key) {
                return Err(Error::InvalidParameter {
                    param: "key".to_string(),
                    reason: "duplicate key in batch".to_string(),
                });
            }
            graph.validate_vector(vector)?;
        }
        let all_new = entries
            .iter()
            .all(|(key, _, _)| graph.find_node_id(key).is_none());
        let mut previous_insert = None;
        for (position, (key, vector, metadata)) in entries.iter().enumerate() {
            if all_new {
                previous_insert =
                    Some(graph.insert_unpruned(key, vector, metadata, previous_insert)?);
                if (position + 1) % BULK_PRUNE_INTERVAL == 0 {
                    graph.prune_overfull_neighbors();
                }
            } else {
                graph.upsert(key, vector, metadata)?;
            }
        }
        if all_new {
            graph.prune_overfull_neighbors();
        }
        self.stats_cache = Arc::new(graph.refresh_statistics());
        Ok(())
    }

    /// Top-K 検索を実行する（読み取りロックのみ）。
    ///
    /// 注: compact 実行中は write ロックにより待たされるため、v0.3 では短時間ブロックを許容。
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        ef_search: Option<usize>,
    ) -> Result<(Vec<HnswSearchResult>, SearchStats)> {
        self.search_with_effective_ef(query, k, ef_search)
            .map(|(results, stats, _)| (results, stats))
    }

    /// Searches and returns the actual layer-zero breadth as the third value.
    ///
    /// The breadth is measured under the same graph read lock as the search.
    /// It is zero when no layer-zero search runs. Explicit `ef_search` values
    /// retain the public bounds; an omitted value is derived internally from
    /// `k` and capped by the graph's active node count.
    pub fn search_with_effective_ef(
        &self,
        query: &[f32],
        k: usize,
        ef_search: Option<usize>,
    ) -> Result<(Vec<HnswSearchResult>, SearchStats, usize)> {
        let start = Instant::now();
        let graph = self
            .metadata
            .graph
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(ef) = ef_search {
            validate_ef_search(ef)?;
        }
        let ef = ef_search.unwrap_or(k.max(50));
        let (results, mut stats, effective_ef) = graph.search_with_effective_ef(query, k, ef)?;
        stats.search_time_us = start.elapsed().as_micros() as u64;

        if let Some(callback) = &self.on_search {
            callback(&stats);
        }

        Ok((results, stats, effective_ef))
    }

    /// 指定キーを論理削除する。
    pub fn delete(&mut self, key: &[u8]) -> Result<bool> {
        self.wait_for_compaction("delete")?;
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let deleted = graph.delete(key)?;
        if deleted {
            self.stats_cache = Arc::new(graph.refresh_statistics());
        }
        Ok(deleted)
    }

    /// グラフを保存する（フル保存）。
    pub fn save<'a, T: KVTransaction<'a>>(&self, txn: &mut T) -> Result<()> {
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let metadata = self.metadata.storage.save(txn, &graph)?;
        graph.persisted_metadata = Some(metadata);
        graph.dirty_nodes.clear();
        Ok(())
    }

    #[cfg(feature = "async")]
    pub(crate) fn graph_handle(&self) -> Arc<RwLock<HnswGraph>> {
        Arc::clone(&self.metadata.graph)
    }

    /// インデックスデータをストアから削除する。
    pub fn drop<'a, T: KVTransaction<'a>>(self, txn: &mut T) -> Result<()> {
        self.metadata.storage.delete(txn)
    }

    /// True when the graph holds neither active nor logically deleted nodes.
    ///
    /// Reads the cached counters only, so callers on a hot path avoid cloning [`HnswStats`].
    pub fn is_empty(&self) -> bool {
        self.stats_cache.node_count == 0 && self.stats_cache.deleted_count == 0
    }

    /// 現在の統計情報を返す。
    pub fn stats(&self) -> HnswStats {
        HnswStats::clone(&self.stats_cache)
    }

    /// コンパクションを実行する（論理削除されたノードを物理削除）。
    ///
    /// v0.3 方針: グラフをクローンしてロック外で compact を実行し、短時間のスワップのみ
    /// write ロックを取得することで search をほぼブロックしないようにする。
    ///
    /// TODO(v0.4): compacting フラグの set/reset を compact_mutex と併用して
    /// Condvar 連携を厳密化する。現行でも実質動作は問題ないが明示的に整合させる。
    /// TODO(v0.4): クローン方式は巨大グラフでメモリ増分・コピーコストが増えるため、
    /// 段階的/CoW コンパクションなどへの置き換えを検討する。
    pub fn compact(&mut self) -> Result<CompactionResult> {
        self.compacting.store(true, Ordering::Release);
        // 1) 読み取りロックでクローンを取得（search を止めない）
        let mut working_graph = {
            let graph = self
                .metadata
                .graph
                .read()
                .unwrap_or_else(|e| e.into_inner());
            graph.clone()
        };
        // 2) ロック外でコンパクション実行
        let result = working_graph.compact()?;
        // 3) 短時間だけ write ロックで差し替え
        {
            let mut graph = self
                .metadata
                .graph
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *graph = working_graph;
            self.stats_cache = Arc::new(graph.refresh_statistics());
        }
        self.compacting.store(false, Ordering::Release);
        self.metadata.changed.notify_all();
        Ok(result)
    }

    /// トランザクション内での upsert（変更をステージング）。
    pub fn upsert_staged(
        &mut self,
        key: &[u8],
        vector: &[f32],
        metadata: &[u8],
        state: &mut HnswTransactionState,
    ) -> Result<()> {
        self.wait_for_compaction("upsert")?;
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        graph.validate_vector(vector)?;
        state.ensure_snapshot(&graph);

        let existed = graph.find_node_id(key).is_some();
        let node_id = graph.upsert(key, vector, metadata)?;
        if existed {
            state.record_upsert(node_id, false);
        } else {
            state.record_upsert(node_id, true);
        }
        Ok(())
    }

    /// Stages a batch atomically. Duplicate keys and invalid vectors are rejected before mutation.
    pub fn upsert_staged_batch(
        &mut self,
        entries: &[(&[u8], &[f32], &[u8])],
        state: &mut HnswTransactionState,
    ) -> Result<()> {
        self.wait_for_compaction("upsert")?;
        let mut seen = HashSet::with_capacity(entries.len());
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        for (key, vector, _) in entries {
            if !seen.insert(*key) {
                return Err(Error::InvalidParameter {
                    param: "key".to_string(),
                    reason: "duplicate key in batch".to_string(),
                });
            }
            graph.validate_vector(vector)?;
        }
        state.ensure_snapshot(&graph);
        let all_new = entries
            .iter()
            .all(|(key, _, _)| graph.find_node_id(key).is_none());
        let mut previous_insert = None;
        for (position, (key, vector, metadata)) in entries.iter().enumerate() {
            let existed = graph.find_node_id(key).is_some();
            let node_id = if all_new {
                let node_id = graph.insert_unpruned(key, vector, metadata, previous_insert)?;
                previous_insert = Some(node_id);
                node_id
            } else {
                graph.upsert(key, vector, metadata)?
            };
            state.record_upsert(node_id, !existed);
            if all_new && (position + 1) % BULK_PRUNE_INTERVAL == 0 {
                graph.prune_overfull_neighbors();
            }
        }
        if all_new {
            graph.prune_overfull_neighbors();
        }
        Ok(())
    }

    /// トランザクション内での論理削除（変更をステージング）。
    pub fn delete_staged(&mut self, key: &[u8], state: &mut HnswTransactionState) -> Result<bool> {
        self.wait_for_compaction("delete")?;
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(node_id) = graph.find_node_id(key) else {
            return Ok(false);
        };
        state.ensure_snapshot(&graph);
        let deleted = graph.delete(key)?;
        if deleted {
            state.record_delete(node_id);
            self.stats_cache = Arc::new(graph.refresh_statistics());
        }
        Ok(deleted)
    }

    /// ステージした変更を保存する。
    pub fn commit_staged<'a, T: KVTransaction<'a>>(
        &mut self,
        txn: &mut T,
        state: &mut HnswTransactionState,
    ) -> Result<()> {
        let (modified, inserted) = state.prepare_for_commit();
        let mut graph = self
            .metadata
            .graph
            .write()
            .unwrap_or_else(|e| e.into_inner());
        // Graph mutation tracks reverse-edge changes as well as addressed nodes.
        // Keep dirty slots on failure so retry never loses a partially saved change.
        let metadata = self.metadata.storage.save_incremental(
            txn,
            &graph,
            state.snapshot(),
            &modified,
            &inserted,
        )?;
        graph.persisted_metadata = Some(metadata);
        graph.dirty_nodes.clear();
        self.stats_cache = Arc::new(graph.refresh_statistics());
        state.clear();
        Ok(())
    }

    /// ステージした変更を破棄し、スナップショットへ完全に戻す。
    pub fn rollback(&mut self, state: &mut HnswTransactionState) -> Result<()> {
        if let Some(snapshot) = state
            .changes
            .as_mut()
            .and_then(|changes| changes.snapshot.take())
        {
            let mut graph = self
                .metadata
                .graph
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *graph = snapshot;
            self.stats_cache = Arc::new(graph.refresh_statistics());
        }
        state.clear();
        Ok(())
    }

    /// 検索コールバックを設定する。
    pub fn on_search<F>(&mut self, callback: F)
    where
        F: Fn(&SearchStats) + Send + Sync + 'static,
    {
        self.on_search = Some(Box::new(callback));
    }

    /// 挿入コールバックを設定する。
    pub fn on_insert<F>(&mut self, callback: F)
    where
        F: Fn(&InsertStats) + Send + Sync + 'static,
    {
        self.on_insert = Some(Box::new(callback));
    }

    pub(crate) fn from_graph(name: &str, graph: HnswGraph) -> Self {
        let storage = HnswStorage::new(name);
        Self::from_parts(name, storage, graph)
    }

    pub(crate) fn from_parts(name: &str, storage: HnswStorage, mut graph: HnswGraph) -> Self {
        let stats_cache = Arc::new(graph.refresh_statistics());
        Self {
            on_search: None,
            on_insert: None,
            stats_cache,
            compacting: AtomicBool::new(false),
            metadata: Arc::new(SharedIndexMetadata {
                graph: Arc::new(RwLock::new(graph)),
                name: Arc::from(name),
                storage,
                changed: Condvar::new(),
                mutex: Mutex::new(()),
            }),
        }
    }

    fn wait_for_compaction(&self, operation: &str) -> Result<()> {
        let mut guard = self.metadata.mutex.lock().unwrap();
        if self.compacting.load(Ordering::Acquire) {
            let (g, timeout) = self
                .metadata
                .changed
                .wait_timeout_while(guard, COMPACTION_WAIT_TIMEOUT, |_| {
                    self.compacting.load(Ordering::Acquire)
                })
                .unwrap();
            guard = g;
            if timeout.timed_out() && self.compacting.load(Ordering::Acquire) {
                return Err(Error::IndexBusy {
                    operation: operation.to_string(),
                });
            }
        }
        drop(guard);
        Ok(())
    }

    #[cfg(all(test, not(target_arch = "wasm32")))]
    fn compute_stats_full(graph: &HnswGraph) -> HnswStats {
        let mut level_distribution = vec![0u64; graph.max_level + 1];
        let mut total_edges = 0u64;
        let mut active_nodes = 0u64;

        for node in graph.nodes.iter().flatten() {
            if !node.deleted {
                active_nodes += 1;
                let node_level = node.neighbors.len().saturating_sub(1);
                if node_level < level_distribution.len() {
                    level_distribution[node_level] += 1;
                }
                for level_neighbors in &node.neighbors {
                    total_edges += level_neighbors.len() as u64;
                }
            }
        }

        let avg_edges_per_node = if active_nodes > 0 {
            total_edges as f64 / active_nodes as f64
        } else {
            0.0
        };

        HnswStats {
            node_count: active_nodes,
            deleted_count: graph.deleted_count,
            level_distribution,
            memory_bytes: Self::estimate_memory_bytes(graph),
            avg_edges_per_node,
        }
    }

    #[cfg(all(test, not(target_arch = "wasm32")))]
    fn estimate_memory_bytes(graph: &HnswGraph) -> u64 {
        let mut total_bytes: u64 = 0;

        for node in graph.nodes.iter().flatten() {
            if !node.deleted {
                total_bytes += (node.vector.len() * 4) as u64;
                total_bytes += node.key.len() as u64;
                total_bytes += node.metadata.len() as u64;
                for level_neighbors in &node.neighbors {
                    total_bytes += (level_neighbors.len() * 4) as u64;
                    total_bytes += 24;
                }
                total_bytes += (4 * 2 * std::mem::size_of::<usize>()) as u64;
            }
        }

        total_bytes +=
            (graph.nodes.capacity() * std::mem::size_of::<Option<cow::SharedNode>>()) as u64;
        total_bytes += (graph.free_list.capacity() * 4) as u64;

        total_bytes
    }

    fn build_insert_stats(&self, graph: &HnswGraph, node_id: u32) -> InsertStats {
        let level = graph
            .nodes
            .get(node_id as usize)
            .and_then(|n| n.as_ref())
            .map(|n| n.neighbors.len().saturating_sub(1))
            .unwrap_or(0);
        let connected_neighbors = graph
            .nodes
            .get(node_id as usize)
            .and_then(|n| n.as_ref())
            .and_then(|n| n.neighbors.first())
            .map(|v| v.len())
            .unwrap_or(0);

        InsertStats {
            node_id,
            level,
            connected_neighbors,
        }
    }
}

/// トランザクション内の HNSW 変更を追跡する。
#[derive(Clone, Default)]
pub struct HnswTransactionState {
    changes: Option<Box<HnswGraphChanges>>,
}

#[derive(Clone, Default)]
struct HnswGraphChanges {
    snapshot: Option<HnswGraph>,
    modified_nodes: HashSet<u32>,
    inserted_nodes: HashSet<u32>,
    deleted_nodes: HashSet<u32>,
}

impl HnswTransactionState {
    fn ensure_snapshot(&mut self, graph: &HnswGraph) {
        self.changes
            .get_or_insert_with(Box::default)
            .snapshot
            .get_or_insert_with(|| graph.clone());
    }

    fn snapshot(&self) -> Option<&HnswGraph> {
        self.changes
            .as_ref()
            .and_then(|changes| changes.snapshot.as_ref())
    }

    fn record_upsert(&mut self, node_id: u32, is_new: bool) {
        let changes = self.changes.get_or_insert_with(Box::default);
        if is_new {
            changes.inserted_nodes.insert(node_id);
        } else {
            changes.modified_nodes.insert(node_id);
        }
    }

    fn record_delete(&mut self, node_id: u32) {
        let changes = self.changes.get_or_insert_with(Box::default);
        changes.deleted_nodes.insert(node_id);
        changes.modified_nodes.insert(node_id);
    }

    fn prepare_for_commit(&self) -> (Vec<u32>, Vec<u32>) {
        let Some(changes) = &self.changes else {
            return (Vec::new(), Vec::new());
        };
        let modified: Vec<u32> = changes
            .modified_nodes
            .difference(&changes.inserted_nodes)
            .copied()
            .collect();
        let inserted: Vec<u32> = changes.inserted_nodes.iter().copied().collect();
        (modified, inserted)
    }

    fn clear(&mut self) {
        self.changes = None;
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
