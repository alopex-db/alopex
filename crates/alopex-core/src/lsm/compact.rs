//! Leveled compaction for [`LsmKV`].
//!
//! Each part follows a reference implementation named in the storage spec
//! (`alopex-spec-workflow/archive/specs/alopex-sql-storage/design.md`):
//!
//! - **What to compact** — [`LeveledCompaction::pick_plan`]: L0 first (Pebble, mini-lsm), then
//!   the level furthest over its size target, oldest table first (mini-lsm leveled controller).
//! - **Trivial move** — tables that overlap nothing in the next level change level without
//!   being rewritten (fjall `lsm-tree` leveled strategy).
//! - **Merge** — a k-way heap merge over every stored version, ordered key ascending, newest
//!   first (mini-lsm `MergeIterator`), but fallible: a damaged input aborts the compaction.
//! - **Which versions survive** — every version above the watermark plus the newest version at
//!   or below it; that newest version is dropped too when it is a tombstone no other table could
//!   be hiding an older value behind (mini-lsm-mvcc `compact_generate_sst_from_iter`, and the
//!   obsolete-version filter YugabyteDB runs during compaction).
//! - **Output split** — a new table starts only at a key boundary once the current one reaches
//!   the target size, so all versions of a key stay in one table (mini-lsm).
//! - **Publication** — outputs are written as `*.sst.tmp`, synced and renamed, then the input
//!   set is recorded as obsolete before anything is removed, so a crash at any point leaves
//!   either the inputs or the outputs authoritative, never a mix that could resurrect a key
//!   whose tombstone was dropped. The container keeps one file: the next converge writes the
//!   compacted table set (docs `tech/file-format-comparison.md`, section replacement).

use std::collections::{BinaryHeap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tracing::warn;

use super::container;
use super::sstable::{compare_entries, SSTableEntry, SSTableReader, SSTableWriter};
use super::LsmKV;
use crate::compaction::leveled::{CompactionPlan, KeyRange, LeveledCompaction, SSTableMeta};
use crate::error::{Error, Result};
use crate::types::Key;

/// Sidecar file listing tables that a finished compaction made obsolete.
pub(crate) const OBSOLETE_RECORD: &str = "compaction.obsolete";
const OBSOLETE_MAGIC: &[u8; 8] = b"ALXOBS01";
/// Upper bound on compaction rounds per call, so one call cannot loop forever on a planner bug.
const MAX_ROUNDS_PER_CALL: usize = 64;

/// Every stored version of one table, block by block.
struct TableStream {
    reader: Arc<Mutex<SSTableReader>>,
    next_block: usize,
    blocks: usize,
    pending: std::vec::IntoIter<SSTableEntry>,
}

impl TableStream {
    fn new(reader: Arc<Mutex<SSTableReader>>) -> Self {
        let blocks = reader
            .lock()
            .expect("lsm sstable reader lock poisoned")
            .block_count();
        Self {
            reader,
            next_block: 0,
            blocks,
            pending: Vec::new().into_iter(),
        }
    }

    fn next(&mut self) -> Result<Option<SSTableEntry>> {
        loop {
            if let Some(entry) = self.pending.next() {
                return Ok(Some(entry));
            }
            if self.next_block >= self.blocks {
                return Ok(None);
            }
            let entries = self
                .reader
                .lock()
                .expect("lsm sstable reader lock poisoned")
                .read_block_versions(self.next_block)?;
            self.next_block += 1;
            self.pending = entries.into_iter();
        }
    }
}

struct HeapItem {
    entry: SSTableEntry,
    source: usize,
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // `BinaryHeap` pops the greatest item; the smallest entry (key asc, newest first) must
        // come out first, so the comparison is reversed.
        compare_entries(
            (
                other.entry.key.as_slice(),
                other.entry.timestamp,
                other.entry.sequence,
            ),
            (
                self.entry.key.as_slice(),
                self.entry.timestamp,
                self.entry.sequence,
            ),
        )
        .then_with(|| other.source.cmp(&self.source))
    }
}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for HeapItem {}

/// k-way merge of table streams into one sorted run of distinct versions.
struct MergedVersions {
    streams: Vec<TableStream>,
    heap: BinaryHeap<HeapItem>,
    last: Option<(Key, u64, u64)>,
}

impl MergedVersions {
    fn new(mut streams: Vec<TableStream>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(streams.len());
        for (source, stream) in streams.iter_mut().enumerate() {
            if let Some(entry) = stream.next()? {
                heap.push(HeapItem { entry, source });
            }
        }
        Ok(Self {
            streams,
            heap,
            last: None,
        })
    }

    fn next(&mut self) -> Result<Option<SSTableEntry>> {
        while let Some(HeapItem { entry, source }) = self.heap.pop() {
            if let Some(next) = self.streams[source].next()? {
                heap_push(&mut self.heap, next, source);
            }
            // The same version can sit in two tables (a crash between publishing a flush and
            // retiring its MemTable); keep one copy.
            let identity = (entry.key.clone(), entry.timestamp, entry.sequence);
            if self.last.as_ref() == Some(&identity) {
                continue;
            }
            self.last = Some(identity);
            return Ok(Some(entry));
        }
        Ok(None)
    }
}

fn heap_push(heap: &mut BinaryHeap<HeapItem>, entry: SSTableEntry, source: usize) {
    heap.push(HeapItem { entry, source });
}

/// The output table currently being written.
struct OpenOutput {
    id: u64,
    temporary: PathBuf,
    path: PathBuf,
    writer: SSTableWriter,
    first_key: Key,
    last_key: Key,
    bytes: u64,
}

impl LsmKV {
    /// Run compaction rounds until the planner has nothing left to do.
    ///
    /// The caller holds the owned-snapshot writer gate and the commit lock, so no flush,
    /// commit or owned cursor runs concurrently. Plain readers may still run: they hold the
    /// `levels` read lock for a whole lookup and see either the old or the new table set.
    /// Returns whether the table set changed.
    pub(super) fn compact_locked(&self) -> Result<bool> {
        let Ok(planner) = LeveledCompaction::new(self.config.compaction) else {
            return Ok(false);
        };
        let mut changed = false;
        for _ in 0..MAX_ROUNDS_PER_CALL {
            let levels = self
                .levels
                .read()
                .expect("lsm levels lock poisoned")
                .clone();
            let Some(plan) = planner.pick_plan(&levels) else {
                break;
            };
            self.run_compaction(&levels, &plan, true)?;
            changed = true;
        }
        if changed {
            // The container must be rewritten to hold the compacted table set.
            self.dirty.store(true, Ordering::Relaxed);
            self.container_current.store(false, Ordering::Relaxed);
        }
        Ok(changed)
    }

    /// Manual full compaction (RocksDB `CompactRange` over the whole key space with
    /// bottommost-level compaction forced; Pebble `DB.Compact`).
    ///
    /// Pushes every table down level by level to the deepest level holding data, then
    /// rewrites that level, so every tombstone and shadowed version no live snapshot can see
    /// is dropped. Size-triggered compaction leaves those in place until a level outgrows its
    /// target, which after a bulk rewrite (such as moving rows to new keys) can be never.
    /// Same locking contract as [`Self::compact_locked`].
    pub(super) fn compact_all_locked(&self) -> Result<bool> {
        let mut changed = false;
        let bottom = {
            let levels = self.levels.read().expect("lsm levels lock poisoned");
            match levels.iter().rposition(|level| !level.is_empty()) {
                Some(bottom) => bottom,
                None => return Ok(false),
            }
        };
        for level in 0..bottom {
            let levels = self
                .levels
                .read()
                .expect("lsm levels lock poisoned")
                .clone();
            if levels[level].is_empty() {
                continue;
            }
            let input_ids: Vec<u64> = levels[level].iter().map(|meta| meta.id).collect();
            let overlapping_output_ids: Vec<u64> = levels[level + 1]
                .iter()
                .filter(|next| {
                    levels[level]
                        .iter()
                        .any(|input| input.key_range.overlaps(&next.key_range))
                })
                .map(|meta| meta.id)
                .collect();
            let plan = CompactionPlan {
                input_level: level,
                output_level: level + 1,
                input_ids,
                overlapping_output_ids,
            };
            self.run_compaction(&levels, &plan, true)?;
            changed = true;
        }
        let levels = self
            .levels
            .read()
            .expect("lsm levels lock poisoned")
            .clone();
        if !levels[bottom].is_empty() {
            let plan = CompactionPlan {
                input_level: bottom,
                output_level: bottom,
                input_ids: levels[bottom].iter().map(|meta| meta.id).collect(),
                overlapping_output_ids: Vec::new(),
            };
            self.run_compaction(&levels, &plan, false)?;
            changed = true;
        }
        if changed {
            self.dirty.store(true, Ordering::Relaxed);
            self.container_current.store(false, Ordering::Relaxed);
        }
        Ok(changed)
    }

    fn run_compaction(
        &self,
        levels: &[Vec<SSTableMeta>],
        plan: &CompactionPlan,
        allow_trivial_move: bool,
    ) -> Result<()> {
        let started = Instant::now();
        let input_ids: HashSet<u64> = plan
            .input_ids
            .iter()
            .chain(&plan.overlapping_output_ids)
            .copied()
            .collect();
        let inputs: Vec<&SSTableMeta> = levels
            .iter()
            .flatten()
            .filter(|meta| input_ids.contains(&meta.id))
            .collect();
        if inputs.len() != input_ids.len() {
            return Err(Error::InvalidFormat(
                "compaction plan names a table that is not live".into(),
            ));
        }

        // Trivial move (fjall): nothing in the output level overlaps and the inputs are
        // disjoint, so the tables keep their bytes and only change level.
        if allow_trivial_move
            && plan.overlapping_output_ids.is_empty()
            && pairwise_disjoint(&inputs)
        {
            let mut guard = self.levels.write().expect("lsm levels lock poisoned");
            let moved: Vec<SSTableMeta> = guard[plan.input_level]
                .iter()
                .filter(|meta| input_ids.contains(&meta.id))
                .cloned()
                .collect();
            guard[plan.input_level].retain(|meta| !input_ids.contains(&meta.id));
            let output = &mut guard[plan.output_level];
            output.extend(moved.into_iter().map(|mut meta| {
                meta.level = plan.output_level;
                meta
            }));
            output.sort_by(|a, b| a.key_range.first_key.cmp(&b.key_range.first_key));
            return Ok(());
        }

        let watermark = self.snapshots.watermark(&self.ts_oracle);
        // Any other table that may hold the same key could hide an older value behind a
        // tombstone we would drop; such tombstones are kept.
        let others: Vec<KeyRange> = levels
            .iter()
            .flatten()
            .filter(|meta| !input_ids.contains(&meta.id))
            .map(|meta| meta.key_range.clone())
            .collect();

        let mut streams = Vec::with_capacity(inputs.len());
        for meta in &inputs {
            streams.push(TableStream::new(self.sstable_reader(meta.id)?));
        }
        let mut merged = MergedVersions::new(streams)?;
        let mut outputs: Vec<SSTableMeta> = Vec::new();
        let result = self.write_compacted(
            &mut merged,
            plan.output_level,
            watermark,
            &others,
            &mut outputs,
        );
        if let Err(err) = result {
            for meta in &outputs {
                let _ = fs::remove_file(self.sstable_path_for(meta.id));
            }
            return Err(err);
        }
        container::sync_dir(&self.sst_dir)?;
        let bytes_written: u64 = outputs.iter().map(|meta| meta.size_bytes).sum();
        self.install_compaction(plan, &input_ids, outputs)?;
        self.metrics.add_compaction_bytes_written(bytes_written);
        self.metrics
            .add_compaction_duration_ms(started.elapsed().as_millis() as u64);
        Ok(())
    }

    /// Stream the merged versions into output tables, keeping what a live snapshot can see.
    fn write_compacted(
        &self,
        merged: &mut MergedVersions,
        output_level: usize,
        watermark: u64,
        others: &[KeyRange],
        outputs: &mut Vec<SSTableMeta>,
    ) -> Result<()> {
        let target = self.config.compaction.target_file_size as u64;
        let mut current: Option<OpenOutput> = None;
        let mut key: Option<Key> = None;
        let mut kept_visible_floor = false;
        let finish = |output: OpenOutput, outputs: &mut Vec<SSTableMeta>| -> Result<()> {
            output.writer.finish()?;
            crate::storage::publication::replace_file(&output.temporary, &output.path)?;
            let size_bytes = fs::metadata(&output.path)?.len();
            outputs.push(SSTableMeta {
                id: output.id,
                level: output_level,
                size_bytes,
                key_range: KeyRange {
                    first_key: output.first_key,
                    last_key: output.last_key,
                },
            });
            Ok(())
        };

        let outcome = (|| -> Result<()> {
            while let Some(entry) = merged.next()? {
                let new_key = key.as_deref() != Some(entry.key.as_slice());
                if new_key {
                    key = Some(entry.key.clone());
                    kept_visible_floor = false;
                }
                if entry.timestamp <= watermark {
                    // Only the newest version at or below the watermark is visible to any
                    // snapshot; everything older is garbage.
                    if kept_visible_floor {
                        continue;
                    }
                    kept_visible_floor = true;
                    if entry.value.is_none()
                        && !others.iter().any(|range| range.contains(&entry.key))
                    {
                        continue;
                    }
                }

                // Split only between keys, so every version of a key stays in one table.
                if new_key && current.as_ref().is_some_and(|out| out.bytes >= target) {
                    let full = current.take().expect("checked above");
                    finish(full, outputs)?;
                }
                if current.is_none() {
                    let id = self.next_sstable_id.fetch_add(1, Ordering::Relaxed);
                    let path = self.sstable_path_for(id);
                    let temporary = path.with_extension("sst.tmp");
                    let writer = SSTableWriter::create(&temporary, self.config.sstable)?;
                    current = Some(OpenOutput {
                        id,
                        temporary,
                        path,
                        writer,
                        first_key: entry.key.clone(),
                        last_key: entry.key.clone(),
                        bytes: 0,
                    });
                }
                let out = current.as_mut().expect("opened above");
                out.bytes = out.bytes.saturating_add(
                    (entry.key.len() + entry.value.as_ref().map_or(0, Vec::len) + 25) as u64,
                );
                out.last_key.clone_from(&entry.key);
                out.writer.append(entry)?;
            }
            if let Some(last) = current.take() {
                finish(last, outputs)?;
            }
            Ok(())
        })();
        if let Some(open) = current.take() {
            drop(open.writer);
            let _ = fs::remove_file(&open.temporary);
        }
        outcome
    }

    /// Swap the compacted tables in and retire the inputs, crash-safely.
    fn install_compaction(
        &self,
        plan: &CompactionPlan,
        input_ids: &HashSet<u64>,
        outputs: Vec<SSTableMeta>,
    ) -> Result<()> {
        // 1. From here on the inputs are obsolete: a reopen deletes them before loading.
        let mut obsolete: Vec<u64> = input_ids.iter().copied().collect();
        obsolete.sort_unstable();
        write_obsolete_record(&self.data_dir, &obsolete)?;

        // 2. Publish the new table set.
        let live_ids: Vec<u64> = {
            let mut guard = self.levels.write().expect("lsm levels lock poisoned");
            for level in guard.iter_mut() {
                level.retain(|meta| !input_ids.contains(&meta.id));
            }
            let output = &mut guard[plan.output_level];
            output.extend(outputs);
            output.sort_by(|a, b| a.key_range.first_key.cmp(&b.key_range.first_key));
            guard.iter().flatten().map(|meta| meta.id).collect()
        };

        // 3. A live in-place sidecar lists the container tables it reads; drop retired ones so
        //    a crash-reopen does not attach them again.
        #[cfg(unix)]
        if input_ids
            .iter()
            .any(|id| self.embedded_tables.contains_key(id))
            && container::has_embedded_fence(&self.data_dir)
        {
            let mut still_embedded: Vec<u64> = live_ids
                .iter()
                .copied()
                .filter(|id| self.embedded_tables.contains_key(id))
                .collect();
            still_embedded.sort_unstable();
            container::write_embedded_fence(&self.data_dir, &still_embedded)?;
        }
        #[cfg(not(unix))]
        let _ = live_ids;

        // 4. Retire the inputs. Readers already holding one keep it open until they finish.
        for id in input_ids {
            self.sstable_readers.forget(*id);
        }
        if remove_table_files(&self.sst_dir, input_ids) {
            container::sync_dir(&self.sst_dir)?;
            remove_obsolete_record(&self.data_dir)?;
        }
        Ok(())
    }
}

fn pairwise_disjoint(tables: &[&SSTableMeta]) -> bool {
    let mut ranges: Vec<&KeyRange> = tables.iter().map(|meta| &meta.key_range).collect();
    ranges.sort_by(|a, b| a.first_key.cmp(&b.first_key));
    ranges
        .windows(2)
        .all(|pair| pair[0].last_key < pair[1].first_key)
}

/// Delete the sidecar files of `ids`; tables read in place from the container have none.
/// Returns false when a file could not be removed (the obsolete record then stays, and the
/// next open removes it).
fn remove_table_files(sst_dir: &Path, ids: &HashSet<u64>) -> bool {
    let mut all_removed = true;
    for id in ids {
        let path = sst_dir.join(format!("{id}.sst"));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                warn!(error = %err, path = ?path, "Could not remove a compacted SSTable");
                all_removed = false;
            }
        }
    }
    all_removed
}

fn write_obsolete_record(data_dir: &Path, ids: &[u64]) -> Result<()> {
    use std::io::Write;
    let mut bytes = Vec::with_capacity(16 + ids.len() * 8);
    bytes.extend_from_slice(OBSOLETE_MAGIC);
    let count = u32::try_from(ids.len())
        .map_err(|_| Error::InvalidFormat("too many compaction inputs".into()))?;
    bytes.extend_from_slice(&count.to_le_bytes());
    for id in ids {
        bytes.extend_from_slice(&id.to_le_bytes());
    }
    let crc = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    let target = data_dir.join(OBSOLETE_RECORD);
    let temporary = data_dir.join(format!("{OBSOLETE_RECORD}.tmp"));
    let mut file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    crate::storage::publication::replace_file(&temporary, &target)?;
    container::sync_dir(data_dir)
}

fn remove_obsolete_record(data_dir: &Path) -> Result<()> {
    match fs::remove_file(data_dir.join(OBSOLETE_RECORD)) {
        Ok(()) => container::sync_dir(data_dir),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn read_obsolete_record(data_dir: &Path) -> Result<Option<HashSet<u64>>> {
    let bytes = match fs::read(data_dir.join(OBSOLETE_RECORD)) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let invalid = || Error::InvalidFormat("sidecar compaction record is corrupt".into());
    if bytes.len() < 16 || &bytes[..8] != OBSOLETE_MAGIC {
        return Err(invalid());
    }
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    if crc32fast::hash(body) != u32::from_le_bytes(crc.try_into().expect("four bytes")) {
        return Err(Error::ChecksumMismatch);
    }
    let count = u32::from_le_bytes(body[8..12].try_into().expect("four bytes")) as usize;
    let ids = &body[12..];
    if ids.len() != count.checked_mul(8).ok_or_else(invalid)? {
        return Err(invalid());
    }
    Ok(Some(
        ids.chunks_exact(8)
            .map(|id| u64::from_le_bytes(id.try_into().expect("eight bytes")))
            .collect(),
    ))
}

/// Finish a compaction that a crash interrupted after it was recorded: delete the retired
/// sidecar tables and return their ids so the caller also stops reading retired container
/// tables. The record is removed by [`finish_recovered_compaction`] once that is done.
pub(super) fn recover_compaction(data_dir: &Path, sst_dir: &Path) -> Result<HashSet<u64>> {
    let Some(obsolete) = read_obsolete_record(data_dir)? else {
        return Ok(HashSet::new());
    };
    for id in &obsolete {
        let path = sst_dir.join(format!("{id}.sst"));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    container::sync_dir(sst_dir)?;
    Ok(obsolete)
}

/// Drop the record of a recovered compaction once its inputs can no longer be loaded.
pub(super) fn finish_recovered_compaction(data_dir: &Path) -> Result<()> {
    remove_obsolete_record(data_dir)
}

#[cfg(test)]
pub(super) fn write_obsolete_record_for_test(data_dir: &Path, ids: &[u64]) {
    write_obsolete_record(data_dir, ids).unwrap();
}
