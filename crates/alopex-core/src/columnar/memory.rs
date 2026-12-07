//! インメモリカラムナーストア。

use std::collections::HashMap;
use std::fs::{rename, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use crate::columnar::error::{ColumnarError, Result};
use crate::columnar::kvs_bridge::ColumnarKvsBridge;
use crate::columnar::segment_v2::{
    ColumnSegmentV2, InMemorySegmentSource, RecordBatch, Schema, SegmentReaderV2,
};
use crate::storage::format::{AlopexFileWriter, ColumnarSectionWriter};

/// インメモリにカラムナーセグメントを保持する。
pub struct InMemorySegmentStore {
    segments: RwLock<HashMap<(u32, u64), ColumnSegmentV2>>,
    memory_usage: AtomicU64,
    memory_limit: RwLock<Option<u64>>,
}

impl InMemorySegmentStore {
    /// `memory_limit` バイト上限付きで生成する。`None` は無制限。
    pub fn new(memory_limit: Option<u64>) -> Self {
        Self {
            segments: RwLock::new(HashMap::new()),
            memory_usage: AtomicU64::new(0),
            memory_limit: RwLock::new(memory_limit),
        }
    }

    /// Update the configured memory limit in bytes at runtime.
    pub fn set_memory_limit(&self, limit: Option<u64>) {
        let mut guard = self.memory_limit.write().unwrap();
        *guard = limit;
    }

    /// Return the currently configured memory limit in bytes, if any.
    pub fn memory_limit(&self) -> Option<u64> {
        *self.memory_limit.read().unwrap()
    }

    fn reserve_and_insert_locked(
        &self,
        guard: &mut HashMap<(u32, u64), ColumnSegmentV2>,
        table_id: u32,
        segment_id: u64,
        segment: ColumnSegmentV2,
    ) -> Result<()> {
        let size = segment.data.len() as u64;
        let limit = *self.memory_limit.read().unwrap();
        let current = self.memory_usage.load(Ordering::Acquire);
        let requested =
            current
                .checked_add(size)
                .ok_or_else(|| ColumnarError::MemoryLimitExceeded {
                    limit: limit
                        .map(|value| std::cmp::min(value, usize::MAX as u64) as usize)
                        .unwrap_or(usize::MAX),
                    requested: usize::MAX,
                })?;
        if let Some(limit) = limit {
            if requested > limit {
                return Err(ColumnarError::MemoryLimitExceeded {
                    limit: std::cmp::min(limit, usize::MAX as u64) as usize,
                    requested: std::cmp::min(requested, usize::MAX as u64) as usize,
                });
            }
        }
        guard.insert((table_id, segment_id), segment);
        self.memory_usage.store(requested, Ordering::Release);
        Ok(())
    }

    /// セグメントを書き込み、割り当てたセグメントIDを返す。
    pub fn write_segment(&self, table_id: u32, segment: ColumnSegmentV2) -> Result<u64> {
        let mut guard = self.segments.write().unwrap();
        let next_id = match guard
            .keys()
            .filter(|(tid, _)| *tid == table_id)
            .map(|(_, sid)| *sid)
            .max()
        {
            Some(id) => id.checked_add(1).ok_or_else(|| {
                ColumnarError::InvalidFormat("columnar segment id exhausted".into())
            })?,
            None => 0,
        };
        self.reserve_and_insert_locked(&mut guard, table_id, next_id, segment)?;
        Ok(next_id)
    }

    /// Insert a copied segment while preserving its original segment id.
    pub fn write_segment_with_id(
        &self,
        table_id: u32,
        segment_id: u64,
        segment: ColumnSegmentV2,
    ) -> Result<()> {
        let mut guard = self.segments.write().unwrap();
        if guard.contains_key(&(table_id, segment_id)) {
            return Err(ColumnarError::InvalidFormat(
                "columnar segment id already exists".into(),
            ));
        }
        self.reserve_and_insert_locked(&mut guard, table_id, segment_id, segment)
    }

    /// Return an owned snapshot of all segment ids and segment payloads.
    pub fn snapshot_segments(&self) -> Vec<(u32, u64, ColumnSegmentV2)> {
        self.snapshot_segments_with(|| ()).1
    }

    /// Pin a related snapshot while segment writers are excluded, then copy the
    /// segments visible at that instant. The callback must not mutate this store.
    pub fn snapshot_segments_with<T>(
        &self,
        pin: impl FnOnce() -> T,
    ) -> (T, Vec<(u32, u64, ColumnSegmentV2)>) {
        let guard = self.segments.read().unwrap();
        let pinned = pin();
        let mut segments: Vec<_> = guard
            .iter()
            .map(|(&(table_id, segment_id), segment)| (table_id, segment_id, segment.clone()))
            .collect();
        drop(guard);
        segments.sort_by_key(|(table_id, segment_id, _)| (*table_id, *segment_id));
        (pinned, segments)
    }

    /// セグメントを読み取り、指定カラムを返す。
    pub fn read_segment(
        &self,
        table_id: u32,
        segment_id: u64,
        columns: &[usize],
    ) -> Result<Vec<RecordBatch>> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?
            .clone();
        drop(guard);
        let reader =
            SegmentReaderV2::open(Box::new(InMemorySegmentSource::new(segment.data.clone())))?
                .with_legacy_row_group_metadata(&segment.meta.row_groups)?;
        reader.read_columns(columns)
    }

    /// 現在のメモリ使用量（バイト）を返す。
    pub fn memory_usage(&self) -> u64 {
        self.memory_usage.load(Ordering::Acquire)
    }

    /// セグメントをファイルへフラッシュする（fsync + rename）。
    pub fn flush_to_segment_file<P: AsRef<Path>>(
        &self,
        table_id: u32,
        segment_id: u64,
        path: P,
    ) -> Result<()> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?
            .clone();
        drop(guard);

        let tmp_path = path.as_ref().with_extension("tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        file.write_all(&segment.data)?;
        file.sync_all()?;
        rename(&tmp_path, path)?;
        Ok(())
    }

    /// KVS へフラッシュする（ColumnarKvsBridge 経由）。
    pub fn flush_to_kvs(
        &self,
        table_id: u32,
        segment_id: u64,
        bridge: &ColumnarKvsBridge,
    ) -> Result<u64> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?
            .clone();
        drop(guard);
        bridge.write_segment(table_id, &segment)
    }

    /// `.alopex` ファイルへフラッシュする。
    pub fn flush_to_alopex(
        &self,
        table_id: u32,
        segment_id: u64,
        writer: &mut AlopexFileWriter,
    ) -> Result<u32> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?
            .clone();
        drop(guard);

        ColumnarSectionWriter::write_section(writer, &segment)
            .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))
    }

    /// カラム数を返す（メタデータから取得）。
    pub fn column_count(&self, table_id: u32, segment_id: u64) -> Result<usize> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?;
        Ok(segment.meta.schema.column_count())
    }

    /// スキーマを返す（メタデータから取得）。
    pub fn schema(&self, table_id: u32, segment_id: u64) -> Result<Schema> {
        let guard = self.segments.read().unwrap();
        let segment = guard
            .get(&(table_id, segment_id))
            .ok_or(ColumnarError::NotFound)?;
        Ok(segment.meta.schema.clone())
    }

    /// すべてのセグメント (table_id, segment_id) を返す。
    pub fn list_segments(&self) -> Vec<(u32, u64)> {
        let guard = self.segments.read().unwrap();
        guard.keys().cloned().collect()
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::columnar::encoding::{Column, LogicalType};
    use crate::columnar::segment_v2::{ColumnSchema, Schema, SegmentWriterV2};
    use crate::kv::memory::MemoryKV;
    use crate::storage::format::{
        AlopexFileReader, FileFlags, FileReader, FileSource, FileVersion, SectionType,
    };
    use tempfile::tempdir;

    fn make_segment() -> ColumnSegmentV2 {
        let schema = Schema {
            columns: vec![
                ColumnSchema {
                    name: "id".into(),
                    logical_type: LogicalType::Int64,
                    nullable: false,
                    fixed_len: None,
                },
                ColumnSchema {
                    name: "val".into(),
                    logical_type: LogicalType::Int64,
                    nullable: false,
                    fixed_len: None,
                },
            ],
        };
        let batch = RecordBatch::new(
            schema,
            vec![Column::Int64(vec![1, 2]), Column::Int64(vec![10, 20])],
            vec![None, None],
        );
        let mut writer = SegmentWriterV2::new(Default::default());
        writer.write_batch(batch).unwrap();
        writer.finish().unwrap()
    }

    #[test]
    fn test_memory_limit_enforcement() {
        let store = InMemorySegmentStore::new(Some(1));
        let segment = make_segment();
        let err = store.write_segment(1, segment).unwrap_err();
        assert!(matches!(err, ColumnarError::MemoryLimitExceeded { .. }));
    }

    #[test]
    fn test_write_and_read_segment() {
        let store = InMemorySegmentStore::new(None);
        let id = store.write_segment(2, make_segment()).unwrap();
        let batches = store.read_segment(2, id, &[0, 1]).unwrap();
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn test_flush_to_segment_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("seg.bin");
        let store = InMemorySegmentStore::new(None);
        let id = store.write_segment(1, make_segment()).unwrap();
        store
            .flush_to_segment_file(1, id, &path)
            .expect("flush succeeds");
        let bytes = std::fs::read(&path).unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn test_flush_to_kvs() {
        let store = InMemorySegmentStore::new(None);
        let seg = make_segment();
        let id = store.write_segment(4, seg.clone()).unwrap();
        let kv = MemoryKV::new();
        let bridge = ColumnarKvsBridge::new(std::sync::Arc::new(crate::kv::AnyKV::Memory(kv)));
        let new_id = store.flush_to_kvs(4, id, &bridge).unwrap();
        assert_eq!(new_id, 0);
        let batches = bridge.read_segment(4, new_id, &[0, 1]).unwrap();
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[test]
    fn test_flush_to_alopex() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test.alopex");
        let mut writer =
            AlopexFileWriter::new(path.clone(), FileVersion::CURRENT, FileFlags(0)).unwrap();
        let store = InMemorySegmentStore::new(None);
        let id = store.write_segment(1, make_segment()).unwrap();
        let section_id = store.flush_to_alopex(1, id, &mut writer).unwrap();
        assert_eq!(section_id, 0);
        writer.finalize().unwrap();

        let reader =
            AlopexFileReader::open(FileSource::Path(path)).expect("alopex file should open");
        let entry = reader
            .section_index()
            .find_by_id(section_id)
            .expect("entry exists");
        assert_eq!(entry.section_type, SectionType::ColumnarSegment);
    }

    #[test]
    fn write_segment_with_id_preserves_ids_and_rejects_duplicates() {
        let store = InMemorySegmentStore::new(None);
        let seg1 = make_segment();
        let expected_single = seg1.data.len() as u64;

        store.write_segment_with_id(7, 5, seg1).unwrap();
        assert_eq!(store.memory_usage(), expected_single);
        assert_eq!(store.list_segments(), vec![(7, 5)]);

        let next = store.write_segment(7, make_segment()).unwrap();
        assert_eq!(next, 6);
        assert_eq!(store.memory_usage(), expected_single * 2);

        let err = store
            .write_segment_with_id(7, 5, make_segment())
            .unwrap_err();
        assert!(matches!(err, ColumnarError::InvalidFormat(_)));
        assert_eq!(store.memory_usage(), expected_single * 2);
        assert_eq!(store.read_segment(7, 5, &[0, 1]).unwrap()[0].num_rows(), 2);
        assert_eq!(store.read_segment(7, 6, &[0, 1]).unwrap()[0].num_rows(), 2);
    }

    #[test]
    fn write_segment_rejects_exhausted_segment_id() {
        let store = InMemorySegmentStore::new(None);
        let seg = make_segment();
        let expected_bytes = seg.data.len() as u64;

        store.write_segment_with_id(3, u64::MAX, seg).unwrap();
        let err = store.write_segment(3, make_segment()).unwrap_err();
        assert!(matches!(err, ColumnarError::InvalidFormat(_)));
        assert_eq!(store.memory_usage(), expected_bytes);
        assert_eq!(store.list_segments(), vec![(3, u64::MAX)]);
        assert_eq!(
            store.read_segment(3, u64::MAX, &[0]).unwrap()[0].num_rows(),
            2
        );
    }

    #[test]
    fn write_segment_with_id_enforces_exact_memory_limit_and_runtime_updates() {
        let seg = make_segment();
        let seg_len = seg.data.len() as u64;
        let store = InMemorySegmentStore::new(Some(seg_len));
        assert_eq!(store.memory_limit(), Some(seg_len));

        store.write_segment_with_id(1, 2, seg.clone()).unwrap();
        assert_eq!(store.memory_usage(), seg_len);

        let err = store.write_segment_with_id(1, 3, seg.clone()).unwrap_err();
        assert!(matches!(
            err,
            ColumnarError::MemoryLimitExceeded { limit, requested }
                if limit == seg_len as usize && requested == (seg_len * 2) as usize
        ));
        assert_eq!(store.memory_usage(), seg_len);

        store.set_memory_limit(Some(seg_len - 1));
        assert_eq!(store.memory_limit(), Some(seg_len - 1));
        assert!(matches!(
            store.write_segment(1, seg.clone()),
            Err(ColumnarError::MemoryLimitExceeded { .. })
        ));
        assert_eq!(store.memory_usage(), seg_len);

        store.set_memory_limit(Some(seg_len * 2));
        store.write_segment_with_id(1, 3, seg).unwrap();
        assert_eq!(store.memory_usage(), seg_len * 2);
    }

    #[test]
    fn snapshot_segments_returns_sorted_independent_copies() {
        let store = InMemorySegmentStore::new(None);
        store.write_segment_with_id(10, 4, make_segment()).unwrap();
        store.write_segment_with_id(2, 9, make_segment()).unwrap();
        store.write_segment_with_id(10, 1, make_segment()).unwrap();

        let (pinned, snapshot) = store.snapshot_segments_with(|| {
            assert!(matches!(
                store.segments.try_write(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
            17
        });
        assert_eq!(pinned, 17);
        let ids: Vec<(u32, u64)> = snapshot.iter().map(|(t, s, _)| (*t, *s)).collect();
        assert_eq!(ids, vec![(2, 9), (10, 1), (10, 4)]);

        let next = store.write_segment(2, make_segment()).unwrap();
        assert_eq!(next, 10);

        let after_ids: Vec<(u32, u64)> = store
            .snapshot_segments()
            .into_iter()
            .map(|(t, s, _)| (t, s))
            .collect();
        assert_eq!(after_ids, vec![(2, 9), (2, 10), (10, 1), (10, 4)]);
        assert_eq!(snapshot.len(), 3);
    }
}
