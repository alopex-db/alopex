//! HNSW graph algorithms and data structure implementation.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};

use super::cosine::CosineKernel;
use super::cow::{KeyMap, PagedVec, SharedNode};
use super::types::{HnswConfig, HnswNode, HnswSearchResult, HnswStats, InsertStats, SearchStats};
use crate::vector::simd::{select_kernel, DistanceKernel};
use crate::vector::{validate_dimensions, CompactionResult, Metric};
use crate::{Error, Result};

/// Core in-memory HNSW graph.
#[allow(dead_code)]
pub struct HnswGraph {
    pub(crate) nodes: PagedVec<Option<SharedNode>>,
    /// Slots changed since the last successful synchronous save, including reverse edges.
    pub(crate) dirty_nodes: HashSet<u32>,
    pub(crate) statistics: super::stats::GraphStatistics,
    /// Header of the last successful save/load; a different target requires a full save.
    pub(crate) persisted_metadata: Option<Vec<u8>>,
    pub(crate) key_to_node: KeyMap,
    pub(crate) entry_point: Option<u32>,
    pub(crate) max_level: usize,
    pub(crate) config: HnswConfig,
    pub(crate) kernel: Box<dyn DistanceKernel>,
    pub(super) cosine_kernel: CosineKernel,
    pub(crate) free_list: PagedVec<u32>,
    pub(crate) active_count: u64,
    pub(crate) deleted_count: u64,
}

impl Clone for HnswGraph {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
            dirty_nodes: self.dirty_nodes.clone(),
            statistics: self.statistics.clone(),
            persisted_metadata: self.persisted_metadata.clone(),
            key_to_node: self.key_to_node.clone(),
            entry_point: self.entry_point,
            max_level: self.max_level,
            config: self.config.clone(),
            kernel: select_kernel(),
            cosine_kernel: CosineKernel::select(),
            free_list: self.free_list.clone(),
            active_count: self.active_count,
            deleted_count: self.deleted_count,
        }
    }
}

#[allow(dead_code)]
impl HnswGraph {
    /// Creates a new, empty HNSW graph using the provided configuration.
    pub fn new(config: HnswConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            nodes: PagedVec::default(),
            dirty_nodes: HashSet::new(),
            statistics: super::stats::GraphStatistics::default(),
            persisted_metadata: None,
            key_to_node: KeyMap::default(),
            entry_point: None,
            max_level: 0,
            kernel: select_kernel(),
            cosine_kernel: CosineKernel::select(),
            config,
            free_list: PagedVec::default(),
            active_count: 0,
            deleted_count: 0,
        })
    }

    pub(crate) fn validate_vector(&self, vector: &[f32]) -> Result<()> {
        validate_dimensions(self.config.dimension, vector.len())?;
        validate_hnsw_vector(self.config.metric, vector)
    }

    /// Inserts a vector into the graph, returning the assigned node id.
    pub fn insert(&mut self, key: &[u8], vector: &[f32], metadata: &[u8]) -> Result<u32> {
        self.insert_with_pruning(key, vector, metadata, true, None)
    }

    /// Inserts a vector while deferring reverse-edge pruning to the bulk owner.
    /// An optional batch-local hint supplements the existing entry without changing ef.
    pub(crate) fn insert_unpruned(
        &mut self,
        key: &[u8],
        vector: &[f32],
        metadata: &[u8],
        entry_hint: Option<u32>,
    ) -> Result<u32> {
        self.insert_with_pruning(key, vector, metadata, false, entry_hint)
    }

    fn insert_with_pruning(
        &mut self,
        key: &[u8],
        vector: &[f32],
        metadata: &[u8],
        prune_reverse_edges: bool,
        entry_hint: Option<u32>,
    ) -> Result<u32> {
        self.validate_vector(vector)?;

        if self.key_to_node.contains_key(key) {
            return Err(Error::InvalidParameter {
                param: "key".to_string(),
                reason: "duplicate key".to_string(),
            });
        }

        let level = self.level_for_key(key);
        let node_id = self.allocate_node_id();
        let neighbors = vec![Vec::new(); level + 1];
        let node = HnswNode {
            key: key.into(),
            vector: vector.into(),
            norm: super::vector_norm(vector),
            metadata: metadata.into(),
            neighbors: neighbors.into(),
            deleted: false,
        };

        self.mark_node_changed(node_id);
        if let Some(slot) = self.nodes.get_mut(node_id as usize) {
            *slot = Some(node.into());
        } else {
            self.nodes.push(Some(node.into()));
        }
        self.key_to_node.insert(key.to_vec(), node_id);

        // First node shortcut.
        if self.entry_point.is_none() {
            self.entry_point = Some(node_id);
            self.max_level = level;
            self.active_count = 1;
            return Ok(node_id);
        }

        // Remember the current entry/max before wiring to avoid isolating the new node.
        let prev_entry = self.entry_point.expect("entry point set above");
        let mut enter_point = prev_entry;

        // If current entry is deleted, retarget to a live entry (or initialize if none).
        if self.node(enter_point).is_none_or(|n| n.deleted) {
            if let Some(new_entry) = self.select_new_entry_point() {
                enter_point = new_entry;
                self.entry_point = Some(new_entry);
                self.max_level = self.calculate_max_level();
            } else {
                // Everything deleted; treat this insertion as first node initialization.
                self.entry_point = Some(node_id);
                self.max_level = level;
                self.active_count = 1;
                return Ok(node_id);
            }
        }

        // Baseline after potential retarget.
        let baseline_max_level = self.max_level;

        let query = PreparedQuery::new(self.config.metric, vector);

        // Greedy search on upper layers until just above the node level.
        if baseline_max_level > level {
            for l in (level + 1..=baseline_max_level).rev() {
                enter_point = self.greedy_search(query, enter_point, l);
            }
        }

        // Connect across layers down to 0.
        for l in (0..=level.min(self.max_level)).rev() {
            let candidates = self.search_layer(
                query,
                enter_point,
                l,
                self.config.ef_construction,
                entry_hint.filter(|&hint| hint != node_id).as_slice(),
                &[],
                None,
            );
            let max_conn = if l == 0 {
                self.config.m * 2
            } else {
                self.config.m
            };
            let selected = self.select_neighbors_heuristic(&candidates, max_conn);
            self.connect_new_node(node_id, &selected, l);

            if prune_reverse_edges {
                // Prune neighbor lists to maintain degree constraints.
                for &n in &selected {
                    self.prune_neighbors(n, l, max_conn);
                }
            }

            if let Some(&first) = selected.first() {
                enter_point = first;
            }
        }

        self.active_count += 1;

        // Only after connections are made, update entry point if this node is now the highest level.
        if level > baseline_max_level {
            self.entry_point = Some(node_id);
            self.max_level = level;
        }

        // Hook for future callback usage (HnswIndex).
        let _ = InsertStats {
            node_id,
            level,
            connected_neighbors: self.nodes[node_id as usize]
                .as_ref()
                .map(|n| n.neighbors.first().map(|v| v.len()).unwrap_or(0))
                .unwrap_or(0),
        };

        Ok(node_id)
    }

    /// 既存キーならベクトルとメタデータを更新し、無ければ挿入する。
    /// 既存ノードが deleted の場合は再有効化する。
    pub fn upsert(&mut self, key: &[u8], vector: &[f32], metadata: &[u8]) -> Result<u32> {
        self.validate_vector(vector)?;
        if let Some(node_id) = self.find_node_id(key) {
            let was_deleted = self.node(node_id).is_some_and(|node| node.deleted);
            let affected: Vec<_> = self
                .nodes
                .iter()
                .enumerate()
                .filter_map(|(id, other)| {
                    other
                        .as_ref()
                        .filter(|node| {
                            node.neighbors
                                .iter()
                                .any(|neighbors| neighbors.contains(&node_id))
                        })
                        .map(|_| id)
                })
                .collect();
            for id in affected {
                self.mark_node_changed(id as u32);
                let other = self.nodes[id].as_mut().expect("affected node exists");
                for neighbors in &mut other.neighbors {
                    neighbors.retain(|&neighbor| neighbor != node_id);
                }
            }
            self.mark_node_changed(node_id);
            let Some(node) = self
                .nodes
                .get_mut(node_id as usize)
                .and_then(|n| n.as_mut())
            else {
                // マップに存在しても実体が無い場合は新規挿入扱い。
                return self.insert(key, vector, metadata);
            };
            node.vector = vector.into();
            node.norm = super::vector_norm(vector);
            node.metadata = metadata.into();
            if node.deleted {
                node.deleted = false;
                self.deleted_count = self.deleted_count.saturating_sub(1);
                self.active_count = self.active_count.saturating_add(1);
            }
            if !was_deleted || self.entry_point.is_some() {
                self.reconnect_existing(node_id)?;
            }
            Ok(node_id)
        } else {
            self.insert(key, vector, metadata)
        }
    }

    fn reconnect_existing(&mut self, node_id: u32) -> Result<()> {
        let Some(node) = self.node(node_id) else {
            return Ok(());
        };
        let level = node.neighbors.len().saturating_sub(1);
        let Some(mut enter_point) = self.entry_point.filter(|&id| id != node_id) else {
            self.entry_point = Some(node_id);
            self.max_level = level;
            return Ok(());
        };
        if self.node(enter_point).is_none_or(|n| n.deleted) {
            if let Some(new_entry) = self.select_new_entry_point() {
                enter_point = new_entry;
            }
        }
        let baseline = self.max_level;
        let vector = self
            .node(node_id)
            .map(|n| n.vector.clone())
            .unwrap_or_default();
        let query = PreparedQuery::new(self.config.metric, &vector);
        for l in (0..=level.min(baseline)).rev() {
            let candidates = self.search_layer(
                query,
                enter_point,
                l,
                self.config.ef_construction,
                &[],
                &[],
                None,
            );
            let max_conn = if l == 0 {
                self.config.m * 2
            } else {
                self.config.m
            };
            let selected: Vec<ScoredEntry> = candidates
                .into_iter()
                .filter(|entry| entry.node_id != node_id)
                .collect();
            let selected = self.select_neighbors_heuristic(&selected, max_conn);
            self.connect_new_node(node_id, &selected, l);
            for &neighbor in &selected {
                self.prune_neighbors(neighbor, l, max_conn);
            }
            if let Some(&first) = selected.first() {
                enter_point = first;
            }
        }
        Ok(())
    }

    /// Executes a top-k search. Returns results and search statistics.
    #[cfg(test)]
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        ef_search: usize,
    ) -> Result<(Vec<HnswSearchResult>, SearchStats)> {
        self.search_with_effective_ef(query, k, ef_search)
            .map(|(results, stats, _)| (results, stats))
    }

    pub fn search_with_effective_ef(
        &self,
        query: &[f32],
        k: usize,
        ef_search: usize,
    ) -> Result<(Vec<HnswSearchResult>, SearchStats, usize)> {
        validate_dimensions(self.config.dimension, query.len())?;
        validate_hnsw_vector(self.config.metric, query)?;
        if k == 0 || self.entry_point.is_none() || self.active_count == 0 {
            return Ok((Vec::new(), SearchStats::default(), 0));
        }

        let mut stats = SearchStats::default();
        // Cosine scoring accumulates in f64; widen the query once per search
        // instead of once per scored chunk.
        let mut inline = [0.0; 128];
        let heap;
        let widened: &[f64] = if self.config.metric != Metric::Cosine {
            &[]
        } else if let Some(dst) = inline.get_mut(..query.len()) {
            for (dst, &value) in dst.iter_mut().zip(query) {
                *dst = f64::from(value);
            }
            dst
        } else {
            heap = query.iter().copied().map(f64::from).collect::<Vec<_>>();
            &heap
        };
        let mut query = PreparedQuery::new(self.config.metric, query);
        query.values64 = widened;
        #[cfg(test)]
        {
            stats.query_norm_computations = u64::from(self.config.metric == Metric::Cosine);
        }
        let mut max_level = self.max_level;
        let mut enter_point = match self.entry_point {
            Some(ep) if self.node(ep).is_some_and(|n| !n.deleted) => ep,
            _ => match self.select_new_entry_point() {
                Some(ep) => {
                    // Use the recalculated max level for this search to avoid traversing stale layers.
                    max_level = self.calculate_max_level();
                    ep
                }
                None => return Ok((Vec::new(), stats, 0)),
            },
        };

        let original_entry = enter_point;
        let active_count = usize::try_from(self.active_count).unwrap_or(usize::MAX);
        let ef = ef_search.max(k).min(active_count);
        #[cfg(test)]
        {
            stats.effective_ef_search = ef;
        }

        let (upper_entries, upper_known) =
            self.search_upper_layers(query, enter_point, max_level, ef, &mut stats);
        enter_point = upper_entries[0];
        let mut candidates = self.search_layer(
            query,
            enter_point,
            0,
            ef,
            &upper_entries[1..],
            &upper_known,
            Some(&mut stats),
        );
        // Upper-layer descent can miss a better base-layer basin. Preserve the
        // original search before considering another route: adding a seed to
        // its heap could evict a useful entry before that entry is expanded.
        if enter_point != original_entry {
            let cutoff = candidates.get(k - 1).map_or(f64::NEG_INFINITY, |c| c.score);
            // The root route only matters if it reaches a base entry that beats
            // the first route's k-th result. It replaces an abandoned
            // `max_level`-hop descent plus an ef-wide search, so allow half of
            // ef hops on top of that; a slower ladder is abandoned.
            let max_hops = (ef / 2).max(1).saturating_add(max_level);
            let probed =
                self.probe_base_entry_above(query, original_entry, cutoff, max_hops, &mut stats);
            if let Some(base_entry) = probed.filter(|&base_entry| {
                base_entry != enter_point
                    && self.node(base_entry).is_some_and(|node| !node.deleted)
                    && !candidates.iter().any(|c| c.node_id == base_entry)
            }) {
                // At most two ef-bounded searches; their retained results and
                // all additional distance work are part of the resource cost.
                // Seed the second heap with the first search's candidates so
                // filling ef does not require traversing known worse regions.
                let retained_ids: Vec<u32> = candidates.iter().map(|c| c.node_id).collect();
                candidates.extend(self.search_layer(
                    query,
                    base_entry,
                    0,
                    ef,
                    &retained_ids,
                    &[],
                    Some(&mut stats),
                ));
                candidates.sort_by(|a, b| {
                    b.score
                        .total_cmp(&a.score)
                        .then_with(|| self.node_key(a.node_id).cmp(self.node_key(b.node_id)))
                });
                candidates.dedup_by_key(|c| c.node_id);
                candidates.truncate(ef);
            }
        }

        // Both the layer search and the optional merged search order candidates
        // by descending score and then ascending key.
        let results = candidates
            .into_iter()
            .filter_map(|c| self.node(c.node_id).map(|n| (c, n)))
            .filter(|(_, n)| !n.deleted)
            .take(k)
            .map(|(c, n)| HnswSearchResult {
                key: n.key.to_vec(),
                distance: self.public_distance(c.score),
                metadata: n.metadata.to_vec(),
            })
            .collect();

        Ok((results, stats, ef))
    }

    /// Logically deletes a node by key. Returns true if a node was deleted.
    pub fn delete(&mut self, key: &[u8]) -> Result<bool> {
        let Some(&node_id) = self.key_to_node.get(key) else {
            return Ok(false);
        };
        if self.node(node_id).is_none_or(|node| node.deleted) {
            return Ok(false);
        }
        self.mark_node_changed(node_id);
        let node = self.nodes[node_id as usize]
            .as_mut()
            .expect("live node checked above");
        node.deleted = true;
        self.active_count = self.active_count.saturating_sub(1);
        self.deleted_count += 1;
        Ok(true)
    }

    /// Returns the node id for the given key, if present.
    pub fn find_node_id(&self, key: &[u8]) -> Option<u32> {
        self.key_to_node.get(key).copied()
    }

    /// Physically removes deleted nodes, pruning neighbor references.
    pub fn compact(&mut self) -> Result<CompactionResult> {
        if self.deleted_count == 0 {
            return Ok(CompactionResult {
                old_segment_id: 0,
                new_segment_id: None,
                vectors_removed: 0,
                space_reclaimed: 0,
            });
        }

        let mut removed_ids = Vec::new();
        let mut removed_keys = Vec::new();
        for (idx, node) in self.nodes.iter().enumerate() {
            if let Some(n) = node {
                if n.deleted {
                    removed_keys.push(n.key.clone());
                    removed_ids.push(idx as u32);
                }
            }
        }
        for &id in &removed_ids {
            self.mark_node_changed(id);
            self.nodes[id as usize] = None;
        }

        for key in removed_keys {
            self.key_to_node.remove(&key);
        }

        for id in &removed_ids {
            self.free_list.push(*id);
        }

        self.reconnect_edges_after_compaction(&removed_ids);
        self.entry_point = self.select_new_entry_point();
        self.max_level = self.calculate_max_level();
        let removed = removed_ids.len() as u64;
        self.deleted_count = 0;

        Ok(CompactionResult {
            old_segment_id: 0,
            new_segment_id: None,
            vectors_removed: removed,
            space_reclaimed: 0,
        })
    }

    /// Returns current statistics (counts only; size estimation is deferred).
    pub fn stats(&self) -> HnswStats {
        HnswStats {
            node_count: self.active_count,
            deleted_count: self.deleted_count,
            level_distribution: self.level_distribution(),
            memory_bytes: 0,
            avg_edges_per_node: self.average_edges(),
        }
    }

    /// 次に割り当てるノードID（ノード配列長に相当）を返す。
    pub(crate) fn next_node_id(&self) -> u32 {
        self.nodes.len() as u32
    }

    fn allocate_node_id(&mut self) -> u32 {
        self.free_list.pop().unwrap_or(self.nodes.len() as u32)
    }

    fn level_for_key(&self, key: &[u8]) -> usize {
        if self.config.m <= 1 {
            return 0;
        }
        let r = (f64::from(crc32fast::hash(key)) + 1.0) / (f64::from(u32::MAX) + 2.0);
        let ml = 1.0_f64 / (self.config.m as f64).ln();
        (-r.ln() * ml).floor() as usize
    }

    /// Keep alternative routes through upper layers. A single locally best
    /// entry can have a worse base-layer basin than another upper candidate.
    /// Like an HNSW upper beam, this retains at most min(m, effective ef) live
    /// entries per layer; it does not enlarge the requested base search heap.
    fn search_upper_layers(
        &self,
        query: PreparedQuery<'_>,
        mut entry: u32,
        max_level: usize,
        ef: usize,
        stats: &mut SearchStats,
    ) -> (Vec<u32>, Vec<ScoredEntry>) {
        let width = self.config.m.min(ef);
        if width == 1 {
            for level in (1..=max_level).rev() {
                entry = self.greedy_search_with_stats(query, entry, level, stats);
            }
            return (vec![entry], Vec::new());
        }
        let mut entries = vec![entry];
        let mut known: Vec<ScoredEntry> = Vec::new();
        for level in (1..=max_level).rev() {
            let candidates = self.search_layer(
                query,
                entries[0],
                level,
                width,
                &entries[1..],
                &known,
                Some(stats),
            );
            entries.clear();
            entries.extend(candidates.iter().map(|candidate| candidate.node_id));
            known = candidates;
        }
        (entries, known)
    }

    fn greedy_search(&self, target: PreparedQuery<'_>, start: u32, level: usize) -> u32 {
        self.greedy_search_with_stats(target, start, level, &mut SearchStats::default())
    }

    fn greedy_search_with_stats(
        &self,
        target: PreparedQuery<'_>,
        start: u32,
        level: usize,
        stats: &mut SearchStats,
    ) -> u32 {
        let mut current = start;
        let mut current_score = self.distance(target, current, stats);
        loop {
            let mut best = current;
            let mut best_score = current_score;
            if let Some(node) = self.node(current) {
                if let Some(neighbors) = node.neighbors.get(level) {
                    for &n in neighbors {
                        let s = self.distance(target, n, stats);
                        if s > best_score {
                            best = n;
                            best_score = s;
                        }
                    }
                }
            }
            if best == current {
                break;
            }
            current = best;
            current_score = best_score;
        }
        current
    }

    /// Base-layer greedy probe from `start` that succeeds with the first node
    /// scoring above `cutoff`. Returns `None` if the walk stalls below
    /// `cutoff` or has not crossed it within `max_hops` moves, so a partial,
    /// below-cutoff node can never seed another search.
    fn probe_base_entry_above(
        &self,
        target: PreparedQuery<'_>,
        start: u32,
        cutoff: f64,
        max_hops: usize,
        stats: &mut SearchStats,
    ) -> Option<u32> {
        let mut current = start;
        let mut current_score = self.distance(target, current, stats);
        for hop in 0..=max_hops {
            if current_score > cutoff {
                return Some(current);
            }
            if hop == max_hops {
                break;
            }
            let mut best = current;
            let mut best_score = current_score;
            if let Some(neighbors) = self.node(current).and_then(|node| node.neighbors.first()) {
                for &n in neighbors {
                    let s = self.distance(target, n, stats);
                    if s > best_score {
                        best = n;
                        best_score = s;
                    }
                }
            }
            if best == current {
                return None;
            }
            current = best;
            current_score = best_score;
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn search_layer(
        &self,
        query: PreparedQuery<'_>,
        entry_point: u32,
        level: usize,
        ef: usize,
        entry_hints: &[u32],
        known: &[ScoredEntry],
        stats: Option<&mut SearchStats>,
    ) -> Vec<ScoredEntry> {
        // The metric is fixed for a graph. Select the scoring operation once
        // per layer, so each visited node uses the same specialized operation.
        match self.config.metric {
            Metric::Cosine => self.search_layer_with_score(
                entry_point,
                level,
                ef,
                entry_hints,
                known,
                stats,
                |node| {
                    self.cosine_kernel
                        .score(query.values, &node.vector, query.norm, node.norm)
                },
                |nodes: [&HnswNode; 4]| {
                    if !query.values64.is_empty() {
                        return self.cosine_kernel.score4_q64(
                            query.values64,
                            [
                                &nodes[0].vector,
                                &nodes[1].vector,
                                &nodes[2].vector,
                                &nodes[3].vector,
                            ],
                            query.norm,
                            [nodes[0].norm, nodes[1].norm, nodes[2].norm, nodes[3].norm],
                        );
                    }
                    self.cosine_kernel.score4(
                        query.values,
                        [
                            &nodes[0].vector,
                            &nodes[1].vector,
                            &nodes[2].vector,
                            &nodes[3].vector,
                        ],
                        query.norm,
                        [nodes[0].norm, nodes[1].norm, nodes[2].norm, nodes[3].norm],
                    )
                },
            ),
            Metric::L2 => {
                let score = |node: &HnswNode| f64::from(self.kernel.l2(query.values, &node.vector));
                self.search_layer_with_score(
                    entry_point,
                    level,
                    ef,
                    entry_hints,
                    known,
                    stats,
                    score,
                    |nodes: [&HnswNode; 4]| nodes.map(score),
                )
            }
            Metric::InnerProduct => {
                let score = |node: &HnswNode| {
                    f64::from(self.kernel.inner_product(query.values, &node.vector))
                };
                self.search_layer_with_score(
                    entry_point,
                    level,
                    ef,
                    entry_hints,
                    known,
                    stats,
                    score,
                    |nodes: [&HnswNode; 4]| nodes.map(score),
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn search_layer_with_score(
        &self,
        entry_point: u32,
        level: usize,
        ef: usize,
        entry_hints: &[u32],
        known: &[ScoredEntry],
        mut stats: Option<&mut SearchStats>,
        score: impl Fn(&HnswNode) -> f64,
        score4: impl Fn([&HnswNode; 4]) -> [f64; 4],
    ) -> Vec<ScoredEntry> {
        // HNSW traversals address nodes by a dense internal id.  A marker array avoids
        // hashing and per-entry allocation on the search hot path.
        let mut visited = vec![false; self.nodes.len()];
        let mut candidates = BinaryHeap::with_capacity(ef);
        let mut best: BinaryHeap<Reverse<ScoredEntry>> = BinaryHeap::with_capacity(ef);
        let mut fresh: Vec<(u32, Option<&HnswNode>)> = Vec::with_capacity(64);
        let mut scores: Vec<f64> = Vec::with_capacity(64);

        let mut scratch = SearchStats::default();
        let stats_ref: &mut SearchStats = match stats {
            Some(ref mut s) => s,
            None => &mut scratch,
        };
        let visited_count = std::cell::Cell::new(0u64);
        let distance_count = std::cell::Cell::new(0u64);
        let distance = |node: Option<&HnswNode>| {
            visited_count.set(visited_count.get() + 1);
            if let Some(node) = node {
                distance_count.set(distance_count.get() + 1);
                score(node)
            } else {
                f64::NEG_INFINITY
            }
        };

        let entry_node = self.node(entry_point);
        // A node scored by the previous layer of this query has the same score
        // here: reuse it, counting the visit but not a second distance.
        let score_or_reuse =
            |id: u32, node: Option<&HnswNode>| match known.iter().find(|k| k.node_id == id) {
                Some(known) => {
                    visited_count.set(visited_count.get() + 1);
                    known.score
                }
                None => distance(node),
            };
        let entry_score = score_or_reuse(entry_point, entry_node);
        let entry = ScoredEntry {
            node_id: entry_point,
            score: entry_score,
        };
        visited[entry_point as usize] = true;
        candidates.push(entry.clone());
        if entry_node.is_some_and(|node| !node.deleted) {
            best.push(Reverse(entry));
        }

        for &hint in entry_hints {
            let hint_node = self.node(hint);
            if hint_node.is_none_or(|node| node.deleted || level >= node.neighbors.len())
                || visited[hint as usize]
            {
                continue;
            }
            visited[hint as usize] = true;
            let entry = ScoredEntry {
                node_id: hint,
                score: score_or_reuse(hint, hint_node),
            };
            candidates.push(entry.clone());
            retain_best(&mut best, entry, ef);
        }

        while let Some(candidate) = candidates.pop() {
            let worst_best = best.peek().map(|r| r.0.score).unwrap_or(f64::NEG_INFINITY);
            if best.len() >= ef && candidate.score < worst_best {
                break;
            }

            if let Some(node) = self.node(candidate.node_id) {
                if let Some(neighbors) = node.neighbors.get(level) {
                    // Resolve the unseen neighbors first, then score them four
                    // at a time. Scores do not depend on admission state, so the
                    // in-order admission below sees exactly the sequential scores.
                    fresh.clear();
                    for &n in neighbors {
                        let Some(seen) = visited.get_mut(n as usize) else {
                            continue;
                        };
                        if *seen {
                            continue;
                        }
                        *seen = true;
                        let neighbor = self.node(n);
                        if let Some(node) = neighbor {
                            prefetch_vector(&node.vector);
                        }
                        fresh.push((n, neighbor));
                    }
                    scores.clear();
                    scores.resize(fresh.len(), 0.0);
                    let mut scored = 0;
                    while scored < fresh.len() {
                        let group = &fresh[scored..];
                        if group.len() >= 4 && group[..4].iter().all(|(_, node)| node.is_some()) {
                            let nodes = [
                                group[0].1.unwrap(),
                                group[1].1.unwrap(),
                                group[2].1.unwrap(),
                                group[3].1.unwrap(),
                            ];
                            let batch = score4(nodes);
                            visited_count.set(visited_count.get() + 4);
                            distance_count.set(distance_count.get() + 4);
                            scores[scored..scored + 4].copy_from_slice(&batch);
                            scored += 4;
                        } else {
                            scores[scored] = distance(group[0].1);
                            scored += 1;
                        }
                    }
                    for (index, &(n, neighbor)) in fresh.iter().enumerate() {
                        let s = scores[index];
                        let should_add =
                            best.len() < ef || best.peek().is_none_or(|worst| s > worst.0.score);
                        if should_add {
                            let entry = ScoredEntry {
                                node_id: n,
                                score: s,
                            };
                            candidates.push(entry.clone());
                            // Deleted nodes remain traversal bridges, but must not
                            // consume ef slots reserved for live search results.
                            if neighbor.is_some_and(|node| !node.deleted) {
                                retain_best(&mut best, entry, ef);
                            }
                        }
                    }
                }
            }
        }

        stats_ref.nodes_visited = stats_ref.nodes_visited.saturating_add(visited_count.get());
        stats_ref.distance_computations = stats_ref
            .distance_computations
            .saturating_add(distance_count.get());
        let mut results: Vec<ScoredEntry> = best.into_iter().map(|r| r.0).collect();
        results.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| self.node_key(a.node_id).cmp(self.node_key(b.node_id)))
        });
        results
    }

    fn select_neighbors_heuristic(&self, candidates: &[ScoredEntry], max: usize) -> Vec<u32> {
        if candidates.len() < max {
            return candidates
                .iter()
                .map(|candidate| candidate.node_id)
                .collect();
        }
        let mut sorted = candidates.to_vec();
        sorted.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| self.node_key(a.node_id).cmp(self.node_key(b.node_id)))
        });
        let mut selected = Vec::with_capacity(max);
        let mut duplicates = Vec::new();
        for candidate in sorted {
            if selected.len() >= max {
                break;
            }
            // Preserve other directions before filling spare edges with duplicate vectors.
            if selected.iter().any(|&chosen| {
                self.node(candidate.node_id)
                    .zip(self.node(chosen))
                    .is_some_and(|(candidate, chosen)| candidate.vector == chosen.vector)
            }) {
                if duplicates.len() < max {
                    duplicates.push(candidate.node_id);
                }
                continue;
            }
            let diverse = selected.iter().all(|&chosen| {
                let similarity = self.node_similarity(candidate.node_id, chosen);
                similarity <= candidate.score
            });
            if diverse || selected.is_empty() {
                selected.push(candidate.node_id);
            }
        }
        selected.extend(duplicates.into_iter().take(max - selected.len()));
        selected
    }

    fn connect_new_node(&mut self, node_id: u32, neighbors: &[u32], level: usize) {
        self.mark_node_changed(node_id);
        if let Some(node) = self
            .nodes
            .get_mut(node_id as usize)
            .and_then(|n| n.as_mut())
        {
            if let Some(neigh) = node.neighbors.get_mut(level) {
                for &n in neighbors {
                    if !neigh.contains(&n) {
                        neigh.push(n);
                    }
                }
            }
        }

        for &n in neighbors {
            if self.node(n).is_some_and(|node| {
                level < node.neighbors.len() && !node.neighbors[level].contains(&node_id)
            }) {
                self.mark_node_changed(n);
                self.nodes[n as usize]
                    .as_mut()
                    .expect("neighbor checked above")
                    .neighbors[level]
                    .push(node_id);
            }
        }
    }

    pub(crate) fn prune_neighbors(&mut self, node_id: u32, level: usize, max_degree: usize) {
        let neighbors_snapshot = {
            let Some(node) = self.node(node_id) else {
                return;
            };
            if level >= node.neighbors.len() || node.neighbors[level].len() <= max_degree {
                return;
            }
            node.neighbors[level].clone()
        };

        let selected: Vec<ScoredEntry> = neighbors_snapshot
            .iter()
            .copied()
            .filter(|&n| self.node(n).is_some())
            .map(|neighbor_id| ScoredEntry {
                node_id: neighbor_id,
                score: self.node_similarity(node_id, neighbor_id),
            })
            .collect();

        let selected = self.select_neighbors_heuristic(&selected, max_degree);

        self.mark_node_changed(node_id);
        if let Some(node) = self
            .nodes
            .get_mut(node_id as usize)
            .and_then(|n| n.as_mut())
        {
            if level < node.neighbors.len() {
                node.neighbors[level] = selected;
            }
        }
    }

    /// Restores degree limits after a bulk construction chunk.
    pub(crate) fn prune_overfull_neighbors(&mut self) {
        for node_id in 0..self.nodes.len() as u32 {
            let level_count = self
                .node(node_id)
                .map(|node| node.neighbors.len())
                .unwrap_or_default();
            for level in 0..level_count {
                let max_degree = if level == 0 {
                    self.config.m * 2
                } else {
                    self.config.m
                };
                self.prune_neighbors(node_id, level, max_degree);
            }
        }
    }

    fn reconnect_edges_after_compaction(&mut self, removed_ids: &[u32]) {
        if removed_ids.is_empty() {
            return;
        }
        let removed: HashSet<u32> = removed_ids.iter().copied().collect();
        let affected: Vec<_> = self
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(id, node)| {
                node.as_ref()
                    .filter(|node| {
                        node.neighbors
                            .iter()
                            .flatten()
                            .any(|neighbor| removed.contains(neighbor))
                    })
                    .map(|_| id)
            })
            .collect();
        for id in affected {
            self.mark_node_changed(id as u32);
            let node = self.nodes[id].as_mut().expect("affected node exists");
            for neighbors in &mut node.neighbors {
                neighbors.retain(|neighbor| !removed.contains(neighbor));
            }
        }
    }

    fn select_new_entry_point(&self) -> Option<u32> {
        let mut best: Option<(u32, usize)> = None;
        for (id, node_opt) in self.nodes.iter().enumerate() {
            if let Some(node) = node_opt {
                if node.deleted {
                    continue;
                }
                let level = node.neighbors.len().saturating_sub(1);
                match best {
                    None => best = Some((id as u32, level)),
                    Some((_, l)) if level > l => best = Some((id as u32, level)),
                    _ => {}
                }
            }
        }
        best.map(|(id, _)| id)
    }

    fn calculate_max_level(&self) -> usize {
        self.nodes
            .iter()
            .filter_map(|n| n.as_ref())
            .filter(|n| !n.deleted)
            .map(|n| n.neighbors.len().saturating_sub(1))
            .max()
            .unwrap_or(0)
    }

    fn level_distribution(&self) -> Vec<u64> {
        let mut levels = Vec::new();
        for node in self.nodes.iter().flatten() {
            if node.deleted {
                continue;
            }
            let lvl = node.neighbors.len();
            if levels.len() < lvl {
                levels.resize(lvl, 0);
            }
            levels[lvl - 1] += 1;
        }
        levels
    }

    fn average_edges(&self) -> f64 {
        let mut total_edges = 0usize;
        let mut nodes = 0usize;
        for node in self.nodes.iter().flatten() {
            if node.deleted {
                continue;
            }
            total_edges += node.neighbors.iter().map(|n| n.len()).sum::<usize>();
            nodes += 1;
        }
        if nodes == 0 {
            0.0
        } else {
            total_edges as f64 / nodes as f64
        }
    }

    fn mark_node_changed(&mut self, id: u32) {
        self.dirty_nodes.insert(id);
        self.statistics.record_before(
            id,
            self.nodes.get(id as usize).and_then(|node| node.as_deref()),
        );
    }

    fn node(&self, id: u32) -> Option<&HnswNode> {
        self.nodes.get(id as usize).and_then(|n| n.as_deref())
    }

    fn node_key(&self, id: u32) -> &[u8] {
        self.node(id).map_or(&[], |node| node.key.as_slice())
    }

    /// Scores two existing nodes with the same metric used by HNSW wiring.
    /// Cosine similarity reuses the norms stored at insertion time.
    pub(crate) fn node_similarity(&self, left_id: u32, right_id: u32) -> f64 {
        let (Some(left), Some(right)) = (self.node(left_id), self.node(right_id)) else {
            return f64::NEG_INFINITY;
        };
        match self.config.metric {
            Metric::Cosine => {
                self.cosine_kernel
                    .score(&left.vector, &right.vector, left.norm, right.norm)
            }
            Metric::L2 => f64::from(self.kernel.l2(&left.vector, &right.vector)),
            Metric::InnerProduct => {
                f64::from(self.kernel.inner_product(&left.vector, &right.vector))
            }
        }
    }

    fn distance(&self, query: PreparedQuery<'_>, node_id: u32, stats: &mut SearchStats) -> f64 {
        self.distance_to_node(query, self.node(node_id), stats)
    }

    fn distance_to_node(
        &self,
        query: PreparedQuery<'_>,
        node: Option<&HnswNode>,
        stats: &mut SearchStats,
    ) -> f64 {
        stats.nodes_visited = stats.nodes_visited.saturating_add(1);
        if let Some(node) = node {
            stats.distance_computations = stats.distance_computations.saturating_add(1);
            return match self.config.metric {
                Metric::Cosine => {
                    self.cosine_kernel
                        .score(query.values, &node.vector, query.norm, node.norm)
                }
                Metric::L2 => f64::from(self.kernel.l2(query.values, &node.vector)),
                Metric::InnerProduct => {
                    f64::from(self.kernel.inner_product(query.values, &node.vector))
                }
            };
        }
        f64::NEG_INFINITY
    }

    /// Convert the internal higher-is-better score into the public distance contract.
    fn public_distance(&self, score: f64) -> f32 {
        match self.config.metric {
            Metric::Cosine => (1.0 - score) as f32,
            Metric::L2 | Metric::InnerProduct => -score as f32,
        }
    }
}

#[derive(Clone, Copy)]
struct PreparedQuery<'a> {
    values: &'a [f32],
    values64: &'a [f64],
    norm: f64,
}

impl<'a> PreparedQuery<'a> {
    fn new(metric: Metric, values: &'a [f32]) -> Self {
        let norm = if metric == Metric::Cosine {
            super::vector_norm(values)
        } else {
            0.0
        };
        Self {
            values,
            values64: &[],
            norm,
        }
    }
}

/// Request the first cache line while the remaining neighbor IDs are resolved.
#[inline]
fn prefetch_vector(vector: &[f32]) {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        // A prefetch hint does not dereference the address.
        std::arch::x86_64::_mm_prefetch(vector.as_ptr().cast(), std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(target_arch = "aarch64")]
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{ptr}]", ptr = in(reg) vector.as_ptr(),
                        options(nostack, preserves_flags, readonly));
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = vector;
}

fn validate_hnsw_vector(metric: Metric, vector: &[f32]) -> Result<()> {
    if vector.iter().any(|value| !value.is_finite()) {
        return Err(Error::InvalidParameter {
            param: "vector".to_string(),
            reason: "HNSW vectors must contain only finite values".to_string(),
        });
    }
    if metric == Metric::Cosine && vector.iter().all(|value| *value == 0.0) {
        return Err(Error::InvalidParameter {
            param: "vector".to_string(),
            reason: "cosine HNSW vectors must have a non-zero norm".to_string(),
        });
    }
    Ok(())
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
struct ScoredEntry {
    node_id: u32,
    score: f64,
}

/// Keep the same highest-ranked entries as push followed by a bounded pop.
/// Once full, replacing the root avoids growing the heap and repairing it twice.
#[inline]
fn retain_best(best: &mut BinaryHeap<Reverse<ScoredEntry>>, entry: ScoredEntry, limit: usize) {
    if best.len() < limit {
        best.push(Reverse(entry));
    } else if let Some(mut worst) = best.peek_mut() {
        if entry > worst.0 {
            *worst = Reverse(entry);
        }
    }
}

impl PartialEq for ScoredEntry {
    fn eq(&self, other: &Self) -> bool {
        self.node_id == other.node_id && self.score.to_bits() == other.score.to_bits()
    }
}

impl Eq for ScoredEntry {}

impl PartialOrd for ScoredEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoredEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod scoring_dispatch_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn layer_scoring_matches_dynamic_distance_bits_order_and_statistics(
            vectors in prop::collection::vec(prop_oneof![prop::array::uniform5(-10i16..=10), Just([0; 5])], 2..8),
            query in prop_oneof![prop::array::uniform5(-10i16..=10), Just([0; 5])],
            ef in 1usize..9,
            initial in prop::sample::select(vec![0u64, u64::MAX - 1, u64::MAX]),
        ) {
            let query: Vec<f32> = query.into_iter().map(|value| if value == 0 { -0.0 } else { f32::from(value) }).collect();
            for metric in [Metric::Cosine, Metric::L2, Metric::InnerProduct] {
                let mut graph = HnswGraph::new(HnswConfig {
                    dimension: 5,
                    metric,
                    ..HnswConfig::default()
                }).unwrap();
                let missing = vectors.len() as u32;
                let neighbors: Vec<u32> = (0..=missing).chain([u32::MAX]).collect();
                for (index, values) in vectors.iter().enumerate() {
                    let vector: Vec<f32> = values.iter().copied().map(f32::from).collect();
                    graph.nodes.push(Some(HnswNode {
                        key: format!("node-{index}").into_bytes().into(),
                        norm: super::super::vector_norm(&vector),
                        vector: vector.into(),
                        metadata: Vec::new().into(),
                        neighbors: vec![neighbors.clone(), neighbors.clone()].into(),
                        deleted: index == 1,
                    }.into()));
                }
                graph.nodes.push(None);
                let prepared = PreparedQuery::new(metric, &query);
                let hints = [0, 1, 1, 2, 2, missing, u32::MAX];
                for level in [0, 1] {
                    let mut actual_stats = SearchStats {
                        nodes_visited: initial,
                        distance_computations: initial,
                        search_time_us: 17,
                        ..SearchStats::default()
                    };
                    let mut expected_stats = actual_stats.clone();
                    let actual = graph.search_layer(prepared, 0, level, ef, &hints, &[], Some(&mut actual_stats));
                    // Compare Cosine against the original scalar arithmetic,
                    // and other metrics against the dynamic greedy scorer.
                    // Include exact score bits, ordering and public counters.
                    let reference = |node: &HnswNode| {
                        if metric == Metric::Cosine {
                            super::super::cosine::scalar(prepared.values, &node.vector, prepared.norm, node.norm)
                        } else {
                            graph.distance_to_node(prepared, Some(node), &mut SearchStats::default())
                        }
                    };
                    let expected = graph.search_layer_with_score(0, level, ef, &hints, &[], Some(&mut expected_stats), reference, |nodes: [&HnswNode; 4]| nodes.map(reference));
                    prop_assert_eq!(&actual, &expected);
                    prop_assert_eq!(actual_stats.nodes_visited, expected_stats.nodes_visited);
                    prop_assert_eq!(actual_stats.distance_computations, expected_stats.distance_computations);
                    // Every node is adjacent to every other node. Exactly one
                    // absent slot is visited without being scored; the deleted
                    // node is scored as a traversal bridge, but never returned.
                    prop_assert_eq!(actual_stats.nodes_visited, initial.saturating_add(u64::from(missing) + 1));
                    prop_assert_eq!(actual_stats.distance_computations, initial.saturating_add(u64::from(missing)));
                    prop_assert_eq!(actual_stats.search_time_us, 17);
                    prop_assert!(actual.iter().all(|entry| entry.node_id != 1 && entry.node_id < missing));
                    prop_assert_eq!(&graph.search_layer(prepared, 0, level, ef, &hints, &[], None), &actual);
                    if metric == Metric::Cosine {
                        // The f64 query path scores with the same bits.
                        let wide: Vec<f64> = query.iter().map(|&value| f64::from(value)).collect();
                        let mut prepared64 = prepared;
                        prepared64.values64 = &wide;
                        prop_assert_eq!(&graph.search_layer(prepared64, 0, level, ef, &hints, &[], None), &actual);
                    }
                    // Scores from the previous layer are reused: same result and
                    // visits, with one fewer distance per reused entry or hint.
                    let mut fresh_stats = SearchStats::default();
                    let fresh = graph.search_layer(prepared, 0, level, ef, &hints, &[], Some(&mut fresh_stats));
                    let mut reuse_stats = SearchStats::default();
                    let reused = graph.search_layer(prepared, 0, level, ef, &hints, &actual, Some(&mut reuse_stats));
                    prop_assert_eq!(&reused, &fresh);
                    prop_assert_eq!(reuse_stats.nodes_visited, fresh_stats.nodes_visited);
                    let mut seeds = vec![0u32];
                    for &hint in &hints {
                        if hint < missing && hint != 1 && !seeds.contains(&hint) {
                            seeds.push(hint);
                        }
                    }
                    let reusable = seeds.iter().filter(|id| actual.iter().any(|entry| entry.node_id == **id)).count() as u64;
                    prop_assert_eq!(reuse_stats.distance_computations + reusable, fresh_stats.distance_computations);
                }
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod bounded_heap_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn retains_reference_top_entries_without_full_heap_growth(
            limit in 0usize..9,
            entries in prop::collection::vec((0u32..8, prop_oneof![
                any::<u64>(), Just(0u64), Just((-0.0f64).to_bits()),
                Just(f64::INFINITY.to_bits()), Just(f64::NEG_INFINITY.to_bits()),
                Just(f64::NAN.to_bits()),
            ]), 0..25),
        ) {
            let mut best = BinaryHeap::with_capacity(limit);
            let capacity = best.capacity();
            let mut expected = Vec::new();
            for (node_id, bits) in entries {
                let entry = ScoredEntry { node_id, score: f64::from_bits(bits) };
                expected.push(entry.clone());
                expected.sort_by(|a, b| b.cmp(a));
                expected.truncate(limit);
                retain_best(&mut best, entry, limit);
                let actual: Vec<_> = best.clone().into_sorted_vec().into_iter().map(|r| r.0).collect();
                prop_assert_eq!(&actual, &expected);
                prop_assert_eq!(best.capacity(), capacity);
            }
        }
    }
}
