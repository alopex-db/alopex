//! KVS ブリッジ: カラムナーセグメントをトランザクション経由で読み書きする。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bincode::Options;
use crc32fast::Hasher;

use crate::columnar::error::{ColumnarError, Result};
use crate::columnar::segment_v08::{
    ChecksummedMetadataV08, ChunkedSegmentAccessV08, RangeAddressableSegmentProvider,
    SegmentReferenceV08, StreamingSegmentHeaderV08, DEFAULT_V08_METADATA_LIMIT_BYTES,
    STREAMING_SEGMENT_MAGIC_V08,
};
use crate::columnar::segment_v2::{
    ColumnSegmentV2, InMemorySegmentSource, RecordBatch, SegmentMetaV2, SegmentReaderV2,
    SEGMENT_FORMAT_VERSION_V2, SEGMENT_FORMAT_VERSION_V3, SEGMENT_HEADER_SIZE, SEGMENT_MAGIC,
};
use crate::kv::any::{AnyKV, AnyKVTransaction};
use crate::kv::{KVStore, KVTransaction};
use crate::storage::format::bincode_config;
use crate::txn::TxnManager;
use crate::types::{Key, TxnMode, Value};

/// キーレイアウトおよびプレフィックス。
///
/// Raw KV writers such as `Transaction::put` share the same physical byte
/// keyspace with no write-time prefix reservation. Columnar key ownership is
/// therefore defined by exact producer key/value layouts rather than a
/// single leading-byte ban:
///
/// - V2 segment payload (`ColumnarKvsBridge::write_segment`, `alopex-sql` `persist_segment`):
///   `[PREFIX_COLUMN_SEGMENT (0x11)][table_id:u32 LE][segment_id:u64 LE][column_idx:u16 LE]`
///   (exact 15 bytes; `column_idx == 0`, bincode `ColumnSegmentV2` with `ALXC` header/data magic).
/// - Segment index (`ColumnarKvsBridge::write_segment`, `alopex-sql` `persist_segment`):
///   `[PREFIX_SEGMENT_INDEX (0x12)][table_id:u32 LE]`
///   (exact 5 bytes; bincode `Vec<u64>` of segment IDs).
/// - Segment statistics (`ColumnarKvsBridge::write_segment`, `alopex-sql` `persist_segment`):
///   `[PREFIX_STATISTICS (0x13)][table_id:u32 LE][segment_id:u64 LE]`
///   (exact 13 bytes; bincode `SegmentMetaV2`).
/// - RowGroup statistics (`alopex-sql` `persist_segment`):
///   `[PREFIX_ROW_GROUP (0x14)][table_id:u32 LE][segment_id:u64 LE]` (exact 13 bytes).
/// - Provisioned read-only V08 objects (`segment_v08`):
///   `[PREFIX_COLUMN_SEGMENT_V08 (0x15)][table_id:u32 LE][segment_id:u64 LE][object:u8]`
///   (exact 14 bytes for header/schema/directory; `object == 0` holds checksummed
///   `ChecksummedMetadataV08<StreamingSegmentHeaderV08>` with `ALX8` magic) or 20-byte chunk keys.
pub mod key_layout {
    /// テーブルメタデータ（予約）。
    pub const PREFIX_TABLE_META: u8 = 0x10;
    /// カラムナーセグメント本体。
    pub const PREFIX_COLUMN_SEGMENT: u8 = 0x11;
    /// セグメントインデックス。
    pub const PREFIX_SEGMENT_INDEX: u8 = 0x12;
    /// 統計情報。
    pub const PREFIX_STATISTICS: u8 = 0x13;
    /// RowGroup 単位の付加情報。
    pub const PREFIX_ROW_GROUP: u8 = 0x14;
    /// Provisioned V08 range-addressable columnar segment objects.
    pub const PREFIX_COLUMN_SEGMENT_V08: u8 = 0x15;

    /// Table-owned data keyspaces, excluding reserved table metadata.
    /// Callers delete these prefixes through their existing transaction.
    pub fn table_data_prefixes(table_id: u32) -> [[u8; 5]; 5] {
        [
            PREFIX_COLUMN_SEGMENT,
            PREFIX_SEGMENT_INDEX,
            PREFIX_STATISTICS,
            PREFIX_ROW_GROUP,
            PREFIX_COLUMN_SEGMENT_V08,
        ]
        .map(|kind| {
            let mut prefix = [0; 5];
            prefix[0] = kind;
            prefix[1..].copy_from_slice(&table_id.to_le_bytes());
            prefix
        })
    }

    const V08_OBJECT_HEADER: u8 = 0;
    const V08_OBJECT_SCHEMA: u8 = 1;
    const V08_OBJECT_DIRECTORY: u8 = 2;
    const V08_OBJECT_CHUNK: u8 = 3;

    /// カラムナーセグメントのキーを生成する。
    pub fn column_segment_key(table_id: u32, segment_id: u64, column_idx: u16) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + 4 + 8 + 2);
        key.push(PREFIX_COLUMN_SEGMENT);
        key.extend_from_slice(&table_id.to_le_bytes());
        key.extend_from_slice(&segment_id.to_le_bytes());
        key.extend_from_slice(&column_idx.to_le_bytes());
        key
    }

    /// テーブル単位のセグメントインデックスキーを生成する。
    pub fn segment_index_key(table_id: u32) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + 4);
        key.push(PREFIX_SEGMENT_INDEX);
        key.extend_from_slice(&table_id.to_le_bytes());
        key
    }

    /// 統計情報キーを生成する。
    pub fn statistics_key(table_id: u32, segment_id: u64) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + 4 + 8);
        key.push(PREFIX_STATISTICS);
        key.extend_from_slice(&table_id.to_le_bytes());
        key.extend_from_slice(&segment_id.to_le_bytes());
        key
    }

    /// RowGroup 統計情報キーを生成する。
    pub fn row_group_stats_key(table_id: u32, segment_id: u64) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + 4 + 8);
        key.push(PREFIX_ROW_GROUP);
        key.extend_from_slice(&table_id.to_le_bytes());
        key.extend_from_slice(&segment_id.to_le_bytes());
        key
    }

    /// Generates the independent V08 header key.
    pub fn v08_header_key(table_id: u32, segment_id: u64) -> Vec<u8> {
        v08_object_key(table_id, segment_id, V08_OBJECT_HEADER)
    }

    /// Generates the independent V08 schema key.
    pub fn v08_schema_key(table_id: u32, segment_id: u64) -> Vec<u8> {
        v08_object_key(table_id, segment_id, V08_OBJECT_SCHEMA)
    }

    /// Generates the independent V08 directory key.
    pub fn v08_directory_key(table_id: u32, segment_id: u64) -> Vec<u8> {
        v08_object_key(table_id, segment_id, V08_OBJECT_DIRECTORY)
    }

    /// Generates one independently addressable V08 column chunk key.
    pub fn v08_chunk_key(
        table_id: u32,
        segment_id: u64,
        row_group_index: u32,
        column_index: u16,
    ) -> Vec<u8> {
        let mut key = v08_object_key(table_id, segment_id, V08_OBJECT_CHUNK);
        key.extend_from_slice(&row_group_index.to_le_bytes());
        key.extend_from_slice(&column_index.to_le_bytes());
        key
    }

    fn v08_object_key(table_id: u32, segment_id: u64, object: u8) -> Vec<u8> {
        let mut key = Vec::with_capacity(1 + 4 + 8 + 1 + 4 + 2);
        key.push(PREFIX_COLUMN_SEGMENT_V08);
        key.extend_from_slice(&table_id.to_le_bytes());
        key.extend_from_slice(&segment_id.to_le_bytes());
        key.push(object);
        key
    }

    /// Parses an exact 5-byte `[PREFIX_SEGMENT_INDEX][table_id:u32 LE]` key.
    pub(crate) fn parse_segment_index_key(key: &[u8]) -> Option<u32> {
        if key.len() != 5 || key[0] != PREFIX_SEGMENT_INDEX {
            return None;
        }
        Some(u32::from_le_bytes([key[1], key[2], key[3], key[4]]))
    }

    /// Parses an exact 15-byte
    /// `[PREFIX_COLUMN_SEGMENT][table_id:u32 LE][segment_id:u64 LE][column_idx:u16 LE]` key.
    pub(crate) fn parse_column_segment_key(key: &[u8]) -> Option<(u32, u64, u16)> {
        if key.len() != 15 || key[0] != PREFIX_COLUMN_SEGMENT {
            return None;
        }
        let table_id = u32::from_le_bytes([key[1], key[2], key[3], key[4]]);
        let segment_id = u64::from_le_bytes([
            key[5], key[6], key[7], key[8], key[9], key[10], key[11], key[12],
        ]);
        let column_idx = u16::from_le_bytes([key[13], key[14]]);
        Some((table_id, segment_id, column_idx))
    }

    /// Parses an exact 13-byte `[PREFIX_STATISTICS][table_id:u32 LE][segment_id:u64 LE]` key.
    pub(crate) fn parse_statistics_key(key: &[u8]) -> Option<(u32, u64)> {
        if key.len() != 13 || key[0] != PREFIX_STATISTICS {
            return None;
        }
        let table_id = u32::from_le_bytes([key[1], key[2], key[3], key[4]]);
        let segment_id = u64::from_le_bytes([
            key[5], key[6], key[7], key[8], key[9], key[10], key[11], key[12],
        ]);
        Some((table_id, segment_id))
    }

    /// Parses an exact 14-byte V08 header key (`object == 0`).
    pub(crate) fn parse_v08_header_key(key: &[u8]) -> Option<(u32, u64)> {
        if key.len() != 14 || key[0] != PREFIX_COLUMN_SEGMENT_V08 || key[13] != V08_OBJECT_HEADER {
            return None;
        }
        let table_id = u32::from_le_bytes([key[1], key[2], key[3], key[4]]);
        let segment_id = u64::from_le_bytes([
            key[5], key[6], key[7], key[8], key[9], key[10], key[11], key[12],
        ]);
        Some((table_id, segment_id))
    }

    /// Parses an exact 14-byte V08 schema (`object == 1`) or directory (`object == 2`) key.
    pub(crate) fn parse_v08_metadata_companion_key(key: &[u8]) -> Option<(u32, u64)> {
        if key.len() != 14
            || key[0] != PREFIX_COLUMN_SEGMENT_V08
            || !matches!(key[13], V08_OBJECT_SCHEMA | V08_OBJECT_DIRECTORY)
        {
            return None;
        }
        let table_id = u32::from_le_bytes([key[1], key[2], key[3], key[4]]);
        let segment_id = u64::from_le_bytes([
            key[5], key[6], key[7], key[8], key[9], key[10], key[11], key[12],
        ]);
        Some((table_id, segment_id))
    }
}

/// Preflight result for DataFrame streaming over an embedded segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamingSegmentLayoutPreflightV08 {
    /// A separately-addressable V08 header is provisioned.
    Available,
    /// The legacy V2 blob exists but cannot be used for bounded streaming.
    RequiresV08ChunkedLayout,
    /// Neither V08 nor legacy V2 data exists for this segment reference.
    NotFound,
}

/// カラムナーセグメントを KVS に永続化するブリッジ。
#[derive(Clone)]
pub struct ColumnarKvsBridge {
    store: Arc<AnyKV>,
    max_retries: usize,
}

impl ColumnarKvsBridge {
    /// 新規ブリッジを生成する。
    pub fn new(store: Arc<AnyKV>) -> Self {
        Self {
            store,
            max_retries: 10,
        }
    }

    fn read_v08_object(&self, key: Vec<u8>) -> Result<Vec<u8>> {
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        txn.get(&key)?.ok_or(ColumnarError::NotFound)
    }

    fn load_index<'a>(txn: &mut AnyKVTransaction<'a>, table_id: u32) -> Result<Vec<u64>> {
        let key = key_layout::segment_index_key(table_id);
        if let Some(bytes) = txn.get(&key)? {
            bincode_config()
                .deserialize(&bytes)
                .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))
        } else {
            Ok(Vec::new())
        }
    }

    fn persist_index<'a>(
        txn: &mut AnyKVTransaction<'a>,
        table_id: u32,
        index: &[u64],
    ) -> Result<()> {
        let key = key_layout::segment_index_key(table_id);
        let bytes = bincode_config()
            .serialize(index)
            .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))?;
        txn.put(key, bytes)?;
        Ok(())
    }

    /// セグメントを書き込み、割り当てたセグメントIDを返す。
    ///
    /// 競合が起きた場合は簡易リトライを行う。
    pub fn write_segment(&self, table_id: u32, segment: &ColumnSegmentV2) -> Result<u64> {
        let mut attempts = 0usize;
        loop {
            attempts += 1;
            let store = self.store.clone();
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite)?;
            let mut index = Self::load_index(&mut txn, table_id)?;
            let segment_id = index.last().copied().unwrap_or(0);
            let next_id = if index.is_empty() {
                0
            } else {
                segment_id.saturating_add(1)
            };

            let segment_key = key_layout::column_segment_key(table_id, next_id, 0);
            let bytes = bincode_config()
                .serialize(segment)
                .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))?;
            txn.put(segment_key, bytes)?;

            // 統計は SegmentMetaV2 をそのまま保持。
            let stats_key = key_layout::statistics_key(table_id, next_id);
            let stats_bytes = bincode_config()
                .serialize(&segment.meta)
                .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))?;
            txn.put(stats_key, stats_bytes)?;

            index.push(next_id);
            Self::persist_index(&mut txn, table_id, &index)?;

            let commit_result = manager.commit(txn).map_err(ColumnarError::from);

            match commit_result {
                Ok(()) => return Ok(next_id),
                Err(ColumnarError::TxnConflict) if attempts < self.max_retries => {
                    let backoff_ms = 10u64.saturating_mul(attempts as u64);
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// セグメントを読み取り、指定カラムのみを返す。
    pub fn read_segment(
        &self,
        table_id: u32,
        segment_id: u64,
        columns: &[usize],
    ) -> Result<Vec<RecordBatch>> {
        let reader = self.open_segment_reader(table_id, segment_id)?;
        reader.read_columns(columns)
    }

    /// セグメント本体を取得する。
    pub fn read_segment_raw(&self, table_id: u32, segment_id: u64) -> Result<ColumnSegmentV2> {
        let key = key_layout::column_segment_key(table_id, segment_id, 0);
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        let bytes = txn.get(&key)?.ok_or(ColumnarError::NotFound)?;
        bincode_config()
            .deserialize(&bytes)
            .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))
    }

    /// Classifies whether this segment can be opened without a V2 blob read.
    pub fn streaming_layout_preflight_v08(
        &self,
        table_id: u32,
        segment_id: u64,
    ) -> Result<StreamingSegmentLayoutPreflightV08> {
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        if txn
            .get(&key_layout::v08_header_key(table_id, segment_id))?
            .is_some()
        {
            return Ok(StreamingSegmentLayoutPreflightV08::Available);
        }
        // V2 persists a separate small statistics object.  Looking up this
        // marker avoids fetching its monolithic segment blob merely to decide
        // that bounded streaming must reject it.
        if txn
            .get(&key_layout::statistics_key(table_id, segment_id))?
            .is_some()
        {
            return Ok(StreamingSegmentLayoutPreflightV08::RequiresV08ChunkedLayout);
        }
        Ok(StreamingSegmentLayoutPreflightV08::NotFound)
    }

    /// Opens a provisioned V08 read-only chunk provider.
    ///
    /// Legacy V2 data is classified before it is read and is never converted
    /// into artificial streaming batches.
    pub fn open_v08_segment(
        &self,
        table_id: u32,
        segment_id: u64,
    ) -> Result<ChunkedSegmentAccessV08> {
        self.open_v08_segment_with_metadata_limit(
            table_id,
            segment_id,
            DEFAULT_V08_METADATA_LIMIT_BYTES,
        )
    }

    /// Opens a provisioned V08 reader with the caller's metadata bound.
    pub fn open_v08_segment_with_metadata_limit(
        &self,
        table_id: u32,
        segment_id: u64,
        metadata_limit_bytes: u64,
    ) -> Result<ChunkedSegmentAccessV08> {
        match self.streaming_layout_preflight_v08(table_id, segment_id)? {
            StreamingSegmentLayoutPreflightV08::Available => {
                ChunkedSegmentAccessV08::open_with_metadata_limit(
                    Arc::new(self.clone()),
                    SegmentReferenceV08::new(table_id, segment_id),
                    metadata_limit_bytes,
                )
            }
            StreamingSegmentLayoutPreflightV08::RequiresV08ChunkedLayout => {
                Err(ColumnarError::RequiresV08ChunkedLayout)
            }
            StreamingSegmentLayoutPreflightV08::NotFound => Err(ColumnarError::NotFound),
        }
    }

    /// セグメントリーダーを開く。
    pub fn open_segment_reader(&self, table_id: u32, segment_id: u64) -> Result<SegmentReaderV2> {
        let segment = self.read_segment_raw(table_id, segment_id)?;
        SegmentReaderV2::open(Box::new(InMemorySegmentSource::new(segment.data)))
            .and_then(|reader| reader.with_legacy_row_group_metadata(&segment.meta.row_groups))
    }

    /// セグメントメタデータのみ取得する（統計用）。
    pub fn read_statistics(&self, table_id: u32, segment_id: u64) -> Result<Vec<u8>> {
        let key = key_layout::statistics_key(table_id, segment_id);
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        let bytes = txn.get(&key)?.ok_or(ColumnarError::NotFound)?;
        Ok(bytes)
    }

    /// インデックスを取得する（テスト用ユーティリティ）。
    pub fn segment_index(&self, table_id: u32) -> Result<Vec<u64>> {
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        let index = Self::load_index(&mut txn, table_id)?;
        Ok(index)
    }

    /// カラム数を取得する（統計メタから取得）。
    pub fn column_count(&self, table_id: u32, segment_id: u64) -> Result<usize> {
        let stats = self.read_statistics(table_id, segment_id)?;
        let meta: SegmentMetaV2 = bincode_config()
            .deserialize(&stats)
            .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))?;
        Ok(meta.schema.column_count())
    }

    /// すべてのセグメント (table_id, segment_id) を返す。
    ///
    /// Exact 5-byte `PREFIX_SEGMENT_INDEX (0x12)` キーをスキャンして全テーブルの
    /// セグメントを収集する。
    ///
    /// Non-5-byte raw KV entries starting with `0x12`, as well as 5-byte `0x12`
    /// entries whose value is not `bincode(Vec<u64>)` and that have no
    /// corroborating V2 segment (`0x11`) or statistics (`0x13`) entry for the
    /// same `table_id`, are ignored as ordinary raw KV entries. An exact 5-byte
    /// `[0x12][u32 LE]` entry holding valid `bincode(Vec<u64>)` shares the
    /// exact producer index layout (which has no magic or checksum) and is
    /// interpreted as a segment index.
    pub fn list_segments(&self) -> Result<Vec<(u32, u64)>> {
        let mut txn = self.store.begin(TxnMode::ReadOnly)?;
        let mut result = Vec::new();

        // Collect 0x12 candidates first so corroboration scans can reuse `txn`.
        let prefix = vec![key_layout::PREFIX_SEGMENT_INDEX];
        let entries: Vec<(Key, Value)> = txn.scan_prefix(&prefix)?.collect();
        for (key, value) in entries {
            let Some(table_id) = key_layout::parse_segment_index_key(&key) else {
                continue;
            };
            match bincode_config().deserialize::<Vec<u64>>(&value) {
                Ok(index) => {
                    for seg_id in index {
                        result.push((table_id, seg_id));
                    }
                }
                Err(e) => {
                    if Self::table_has_corroborating_columnar_data(&mut txn, table_id)? {
                        return Err(ColumnarError::InvalidFormat(e.to_string()));
                    }
                }
            }
        }
        Ok(result)
    }

    fn table_has_corroborating_columnar_data<'a>(
        txn: &mut AnyKVTransaction<'a>,
        table_id: u32,
    ) -> Result<bool> {
        let mut seg_prefix = [0u8; 5];
        seg_prefix[0] = key_layout::PREFIX_COLUMN_SEGMENT;
        seg_prefix[1..].copy_from_slice(&table_id.to_le_bytes());
        for (key, value) in txn.scan_prefix(&seg_prefix)? {
            if matches!(key_layout::parse_column_segment_key(&key), Some((_, _, 0)))
                && Self::decode_v2_segment(&value).is_ok()
            {
                return Ok(true);
            }
        }

        let mut stats_prefix = [0u8; 5];
        stats_prefix[0] = key_layout::PREFIX_STATISTICS;
        stats_prefix[1..].copy_from_slice(&table_id.to_le_bytes());
        for (key, value) in txn.scan_prefix(&stats_prefix)? {
            if key_layout::parse_statistics_key(&key).is_some()
                && Self::is_valid_v2_statistics(&value)
            {
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn is_valid_v08_header(bytes: &[u8]) -> bool {
        let Ok(envelope) = bincode_config()
            .deserialize::<ChecksummedMetadataV08<StreamingSegmentHeaderV08>>(bytes)
        else {
            return false;
        };
        if envelope.value.magic != STREAMING_SEGMENT_MAGIC_V08 {
            return false;
        }
        let Ok(serialized_header) = bincode_config().serialize(&envelope.value) else {
            return false;
        };
        let mut hasher = Hasher::new();
        hasher.update(&serialized_header);
        hasher.finalize() == envelope.checksum
    }

    fn is_v08_header_candidate(bytes: &[u8], has_companion: bool) -> bool {
        // ChecksummedMetadataV08<StreamingSegmentHeaderV08> under fixint LE bincode
        // is always 28 header bytes + 4 CRC32 bytes = 32 bytes.
        const V08_HEADER_ENVELOPE_BYTES: usize = 32;

        Self::is_valid_v08_header(bytes)
            || (has_companion
                && bytes.len() == V08_HEADER_ENVELOPE_BYTES
                && bytes.starts_with(&STREAMING_SEGMENT_MAGIC_V08))
    }

    fn decode_v2_segment(bytes: &[u8]) -> Result<ColumnSegmentV2> {
        let segment: ColumnSegmentV2 = bincode_config()
            .deserialize(bytes)
            .map_err(|e| ColumnarError::InvalidFormat(e.to_string()))?;
        if segment.header.magic != *SEGMENT_MAGIC {
            return Err(ColumnarError::InvalidFormat(
                "invalid columnar segment header magic".into(),
            ));
        }
        if segment.header.format_version != SEGMENT_FORMAT_VERSION_V2
            && segment.header.format_version != SEGMENT_FORMAT_VERSION_V3
        {
            return Err(ColumnarError::UnsupportedFormatVersion {
                found: segment.header.format_version,
                expected: SEGMENT_FORMAT_VERSION_V3,
            });
        }
        if segment.data.len() < SEGMENT_HEADER_SIZE || !segment.data.starts_with(SEGMENT_MAGIC) {
            return Err(ColumnarError::InvalidFormat(
                "invalid columnar segment payload magic".into(),
            ));
        }
        Ok(segment)
    }

    fn is_valid_v2_statistics(bytes: &[u8]) -> bool {
        let Ok(meta) = bincode_config().deserialize::<SegmentMetaV2>(bytes) else {
            return false;
        };
        meta.format_version == SEGMENT_FORMAT_VERSION_V2
            || meta.format_version == SEGMENT_FORMAT_VERSION_V3
    }

    /// Decodes all disk V2 columnar segments from a single consistent KV snapshot.
    ///
    /// Distinguishes producer-owned columnar layouts from ordinary raw KV entries
    /// written via `Transaction::put`, so unrelated keys starting with `0x11`,
    /// `0x12`, `0x13`, `0x14`, or `0x15` are ignored and preserved in the clone.
    ///
    /// # Rejections
    ///
    /// Rejects provisioned V08 chunked layouts, multi-column split keys on
    /// indexed or statistics-backed segments, duplicate segment IDs in an index,
    /// unindexed V2 segments (or unindexed primary blobs paired with V2
    /// statistics), dangling index references (`NotFound`), corrupt `0x12`
    /// index bytes when V2 segment/statistics entries exist for that `table_id`,
    /// and corrupt or unsupported-version segment payloads referenced by an index.
    ///
    /// # Inherent Exact-Layout Collision Tradeoffs
    ///
    /// Because raw KV writes share the physical byte keyspace without reserved
    /// prefixes:
    /// 1. An exact 5-byte `[0x12][table_id:u32 LE]` key whose value happens to be
    ///    a non-empty `bincode(Vec<u64>)` (`8 + 8 * N` bytes with leading little-endian
    ///    count `N >= 1`) is byte-for-byte indistinguishable from a producer
    ///    `segment_index_key` (which lacks magic/checksum) and is treated as a
    ///    segment index (failing with `NotFound` or duplicate-ID `InvalidFormat`).
    /// 2. A lone 5-byte `[0x12][4 bytes]` entry with non-`Vec<u64>` bytes and no
    ///    corroborating `0x11`/`0x13` columnar entry for that `table_id` is
    ///    preserved as raw KV rather than rejected as a corrupt index.
    /// 3. A lone 15-byte `[0x11][4 bytes][8 bytes][0x00, 0x00]` key holding a valid
    ///    bincode `ColumnSegmentV2` (`ALXC` magic) is indistinguishable from an
    ///    unindexed V2 segment and is rejected, whereas non-`ColumnSegmentV2` bytes
    ///    with no matching index or statistics entry are preserved as raw KV.
    /// 4. Only a 14-byte `[0x15][table_id:u32 LE][segment_id:u64 LE][0x00]` key
    ///    carrying a checksum-verified `ALX8` V08 header envelope (or a 32-byte
    ///    `ALX8`-prefixed header paired with a 14-byte V08 schema/directory key)
    ///    is rejected as a provisioned V08 chunked layout.
    pub fn decode_segments_from_snapshot(
        snapshot: &[(Key, Value)],
    ) -> Result<Vec<(u32, u64, ColumnSegmentV2)>> {
        let mut v08_headers: BTreeMap<(u32, u64), &[u8]> = BTreeMap::new();
        let mut v08_companions: BTreeSet<(u32, u64)> = BTreeSet::new();
        let mut index_entries: BTreeMap<u32, &[u8]> = BTreeMap::new();
        let mut primary_segments: BTreeMap<(u32, u64), &[u8]> = BTreeMap::new();
        let mut split_column_segments: BTreeSet<(u32, u64)> = BTreeSet::new();
        let mut valid_stats_segments: BTreeSet<(u32, u64)> = BTreeSet::new();
        let mut tables_with_valid_stats: BTreeSet<u32> = BTreeSet::new();

        for (key, value) in snapshot {
            if let Some(id) = key_layout::parse_v08_header_key(key) {
                v08_headers.insert(id, value.as_slice());
            } else if let Some(id) = key_layout::parse_v08_metadata_companion_key(key) {
                v08_companions.insert(id);
            } else if let Some(table_id) = key_layout::parse_segment_index_key(key) {
                index_entries.insert(table_id, value.as_slice());
            } else if let Some((table_id, segment_id, column_idx)) =
                key_layout::parse_column_segment_key(key)
            {
                if column_idx == 0 {
                    primary_segments.insert((table_id, segment_id), value.as_slice());
                } else {
                    split_column_segments.insert((table_id, segment_id));
                }
            } else if let Some((table_id, segment_id)) = key_layout::parse_statistics_key(key) {
                if Self::is_valid_v2_statistics(value) {
                    valid_stats_segments.insert((table_id, segment_id));
                    tables_with_valid_stats.insert(table_id);
                }
            }
        }

        for (&id, &bytes) in &v08_headers {
            if Self::is_v08_header_candidate(bytes, v08_companions.contains(&id)) {
                return Err(ColumnarError::InvalidFormat(
                    "unsupported V08 chunked disk columnar segment layout for in-memory clone"
                        .into(),
                ));
            }
        }

        let mut decoded_v2_segments: BTreeMap<(u32, u64), ColumnSegmentV2> = BTreeMap::new();
        let mut invalid_primary_blobs: BTreeMap<(u32, u64), ColumnarError> = BTreeMap::new();
        let mut tables_with_valid_v2_blob: BTreeSet<u32> = BTreeSet::new();

        for (id, bytes) in primary_segments {
            match Self::decode_v2_segment(bytes) {
                Ok(segment) => {
                    tables_with_valid_v2_blob.insert(id.0);
                    decoded_v2_segments.insert(id, segment);
                }
                Err(err) => {
                    invalid_primary_blobs.insert(id, err);
                }
            }
        }

        let mut indexed = Vec::new();
        let mut indexed_set = BTreeSet::new();
        for (table_id, raw_index_bytes) in index_entries {
            match bincode_config().deserialize::<Vec<u64>>(raw_index_bytes) {
                Ok(index) => {
                    for segment_id in index {
                        if !indexed_set.insert((table_id, segment_id)) {
                            return Err(ColumnarError::InvalidFormat(
                                "duplicate columnar segment id in index".into(),
                            ));
                        }
                        indexed.push((table_id, segment_id));
                    }
                }
                Err(err) => {
                    if tables_with_valid_v2_blob.contains(&table_id)
                        || tables_with_valid_stats.contains(&table_id)
                    {
                        return Err(ColumnarError::InvalidFormat(err.to_string()));
                    }
                }
            }
        }

        for id in &split_column_segments {
            if indexed_set.contains(id) || valid_stats_segments.contains(id) {
                return Err(ColumnarError::InvalidFormat(
                    "unsupported multi-column disk columnar segment layout".into(),
                ));
            }
        }

        for id in decoded_v2_segments.keys() {
            if !indexed_set.contains(id) {
                return Err(ColumnarError::InvalidFormat(
                    "unindexed columnar segment in disk snapshot".into(),
                ));
            }
        }
        for id in invalid_primary_blobs.keys() {
            if !indexed_set.contains(id) && valid_stats_segments.contains(id) {
                return Err(ColumnarError::InvalidFormat(
                    "unindexed columnar segment in disk snapshot".into(),
                ));
            }
        }

        indexed.sort_unstable();

        let mut segments = Vec::with_capacity(indexed.len());
        for (table_id, segment_id) in indexed {
            if let Some(segment) = decoded_v2_segments.remove(&(table_id, segment_id)) {
                segments.push((table_id, segment_id, segment));
            } else if let Some(err) = invalid_primary_blobs.remove(&(table_id, segment_id)) {
                return Err(err);
            } else {
                return Err(ColumnarError::NotFound);
            }
        }

        Ok(segments)
    }
}

impl RangeAddressableSegmentProvider for ColumnarKvsBridge {
    fn read_header(&self, segment: SegmentReferenceV08) -> Result<Vec<u8>> {
        self.read_v08_object(key_layout::v08_header_key(
            segment.table_id,
            segment.segment_id,
        ))
    }

    fn read_schema(&self, segment: SegmentReferenceV08) -> Result<Vec<u8>> {
        self.read_v08_object(key_layout::v08_schema_key(
            segment.table_id,
            segment.segment_id,
        ))
    }

    fn read_directory(&self, segment: SegmentReferenceV08) -> Result<Vec<u8>> {
        self.read_v08_object(key_layout::v08_directory_key(
            segment.table_id,
            segment.segment_id,
        ))
    }

    fn read_chunk(
        &self,
        segment: SegmentReferenceV08,
        row_group_index: u32,
        column_index: u16,
    ) -> Result<Vec<u8>> {
        self.read_v08_object(key_layout::v08_chunk_key(
            segment.table_id,
            segment.segment_id,
            row_group_index,
            column_index,
        ))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::columnar::encoding::{Column, LogicalType};
    use crate::columnar::segment_v2::{ColumnSchema, RecordBatch, Schema};
    use crate::kv::memory::MemoryKV;
    use tempfile::tempdir;

    fn simple_schema() -> Schema {
        Schema {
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
        }
    }

    fn make_segment() -> ColumnSegmentV2 {
        let batch = RecordBatch::new(
            simple_schema(),
            vec![
                Column::Int64(vec![1, 2, 3]),
                Column::Int64(vec![10, 20, 30]),
            ],
            vec![None, None],
        );
        let mut writer = crate::columnar::segment_v2::SegmentWriterV2::new(Default::default());
        writer.write_batch(batch).unwrap();
        writer.finish().unwrap()
    }

    #[test]
    fn test_segment_atomic_write_transaction() {
        let store = AnyKV::Memory(MemoryKV::new_with_limit(Some(16)));
        let bridge = ColumnarKvsBridge::new(Arc::new(store));
        let segment = make_segment();

        // セグメントバイトが大きすぎてメモリリミットに抵触し、コミットが拒否される。
        let err = bridge.write_segment(1, &segment).unwrap_err();
        assert!(matches!(err, ColumnarError::MemoryLimitExceeded { .. }));

        // インデックスとデータは存在しない。
        let store = bridge.store.clone();
        let manager = store.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadOnly).unwrap();
        let index_key = key_layout::segment_index_key(1);
        assert!(txn.get(&index_key).unwrap().is_none());
        manager.commit(txn).unwrap();
    }

    #[test]
    fn test_segment_write_read_via_kvs() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());
        let segment = make_segment();
        let id = bridge.write_segment(7, &segment).unwrap();
        assert_eq!(id, 0);

        let batches = bridge.read_segment(7, id, &[0, 1]).unwrap();
        assert_eq!(batches.len(), 1);
        if let Column::Int64(ids) = &batches[0].columns[0] {
            assert_eq!(ids, &vec![1, 2, 3]);
        } else {
            panic!("expected Column::Int64");
        }
    }

    #[test]
    fn test_segment_consistency_after_crash() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");
        let segment = make_segment();
        {
            let store = Arc::new(AnyKV::Memory(MemoryKV::open(&wal_path).unwrap()));
            let bridge = ColumnarKvsBridge::new(store);
            bridge.write_segment(9, &segment).unwrap();
        }
        // WAL から復旧
        let reopened = Arc::new(AnyKV::Memory(MemoryKV::open(&wal_path).unwrap()));
        let bridge = ColumnarKvsBridge::new(reopened);
        let batches = bridge.read_segment(9, 0, &[1]).unwrap();
        if let Column::Int64(vals) = &batches[0].columns[0] {
            assert_eq!(vals, &vec![10, 20, 30]);
        } else {
            panic!("expected Column::Int64");
        }
    }

    #[test]
    fn test_multiple_segments_concurrent_access() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());
        let segment = make_segment();
        let bridge_arc = Arc::new(bridge);

        let mut handles = Vec::new();
        for _ in 0..4 {
            let b = bridge_arc.clone();
            let seg = segment.clone();
            handles.push(std::thread::spawn(move || {
                b.write_segment(3, &seg).unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let index = bridge_arc.segment_index(3).unwrap();
        assert_eq!(index.len(), 4);
        // すべて読めるか確認
        for id in index {
            let batches = bridge_arc.read_segment(3, id, &[0]).unwrap();
            assert_eq!(batches[0].num_rows(), 3);
        }
    }

    #[test]
    fn v08_preflight_rejects_legacy_v2_without_opening_it() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store);
        let segment_id = bridge.write_segment(17, &make_segment()).unwrap();

        assert_eq!(
            bridge
                .streaming_layout_preflight_v08(17, segment_id)
                .unwrap(),
            StreamingSegmentLayoutPreflightV08::RequiresV08ChunkedLayout
        );
        assert!(matches!(
            bridge.open_v08_segment(17, segment_id),
            Err(ColumnarError::RequiresV08ChunkedLayout)
        ));
    }

    #[test]
    fn v08_preflight_prioritizes_provisioned_header_key() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());
        let manager = store.txn_manager();
        let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
        txn.put(key_layout::v08_header_key(18, 4), vec![1, 2, 3])
            .unwrap();
        manager.commit(txn).unwrap();

        assert_eq!(
            bridge.streaming_layout_preflight_v08(18, 4).unwrap(),
            StreamingSegmentLayoutPreflightV08::Available
        );
    }

    fn snapshot_from_store(store: &AnyKV) -> Vec<(Key, Value)> {
        let mut txn = store.begin(TxnMode::ReadOnly).unwrap();
        let pairs: Vec<(Key, Value)> = txn.scan_prefix(b"").unwrap().collect();
        txn.commit_self().unwrap();
        pairs
    }

    fn make_v08_header_bytes(checksum_override: Option<u32>, magic: [u8; 4]) -> Vec<u8> {
        let header = StreamingSegmentHeaderV08 {
            magic,
            format_version: crate::columnar::segment_v08::STREAMING_SEGMENT_LAYOUT_VERSION_V08,
            row_count: 2,
            column_count: 1,
            row_group_count: 1,
            schema_checksum: 0x1122_3344,
            directory_checksum: 0x5566_7788,
        };
        let checksum = checksum_override.unwrap_or_else(|| {
            let mut hasher = Hasher::new();
            hasher.update(&bincode_config().serialize(&header).unwrap());
            hasher.finalize()
        });
        let bytes = bincode_config()
            .serialize(&ChecksummedMetadataV08 {
                value: header,
                checksum,
            })
            .unwrap();
        assert_eq!(bytes.len(), 32);
        bytes
    }

    #[test]
    fn decode_segments_from_snapshot_decodes_sorted_v2_segments_and_ignores_unrelated_keys() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());
        let seg = make_segment();

        let id_20_a = bridge.write_segment(20, &seg).unwrap();
        let id_5_a = bridge.write_segment(5, &seg).unwrap();
        let id_20_b = bridge.write_segment(20, &seg).unwrap();
        assert_eq!((id_20_a, id_5_a, id_20_b), (0, 0, 1));

        {
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            txn.put(b"plain:key".to_vec(), b"plain:value".to_vec())
                .unwrap();
            txn.put(vec![key_layout::PREFIX_TABLE_META, 1, 2], vec![9])
                .unwrap();
            txn.put(vec![key_layout::PREFIX_COLUMN_SEGMENT], b"1byte".to_vec())
                .unwrap();
            txn.put(
                vec![key_layout::PREFIX_SEGMENT_INDEX, 1, 2],
                b"short".to_vec(),
            )
            .unwrap();
            txn.put(
                vec![key_layout::PREFIX_COLUMN_SEGMENT_V08, b'a', b'b', b'c'],
                b"user-0x15".to_vec(),
            )
            .unwrap();
            txn.put(key_layout::v08_header_key(99, 0), b"raw-v08-key".to_vec())
                .unwrap();
            txn.put(
                key_layout::v08_chunk_key(99, 0, 0, 0),
                b"sha1-len-0x15-key".to_vec(),
            )
            .unwrap();
            manager.commit(txn).unwrap();
        }

        let snapshot = snapshot_from_store(&store);
        let decoded = ColumnarKvsBridge::decode_segments_from_snapshot(&snapshot).unwrap();
        let keys: Vec<(u32, u64)> = decoded.iter().map(|(t, s, _)| (*t, *s)).collect();
        assert_eq!(keys, vec![(5, 0), (20, 0), (20, 1)]);

        let mut listed = bridge.list_segments().unwrap();
        listed.sort_unstable();
        assert_eq!(listed, vec![(5, 0), (20, 0), (20, 1)]);

        for (_, _, segment) in decoded {
            let reader =
                SegmentReaderV2::open(Box::new(InMemorySegmentSource::new(segment.data))).unwrap();
            let batches = reader.read_columns(&[0, 1]).unwrap();
            assert_eq!(batches[0].num_rows(), 3);
        }
    }

    #[test]
    fn decode_segments_from_snapshot_and_list_segments_preserve_unrelated_raw_kv_keys() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());

        let raw_entries: Vec<(Key, Value)> = vec![
            (vec![key_layout::PREFIX_COLUMN_SEGMENT], b"1b-0x11".to_vec()),
            (vec![key_layout::PREFIX_SEGMENT_INDEX], b"1b-0x12".to_vec()),
            (vec![key_layout::PREFIX_STATISTICS], b"1b-0x13".to_vec()),
            (vec![key_layout::PREFIX_ROW_GROUP], b"1b-0x14".to_vec()),
            (
                vec![key_layout::PREFIX_COLUMN_SEGMENT_V08],
                b"1b-0x15".to_vec(),
            ),
            (
                vec![key_layout::PREFIX_COLUMN_SEGMENT, 1, 2],
                b"3b-0x11".to_vec(),
            ),
            (
                vec![key_layout::PREFIX_SEGMENT_INDEX, 1, 2],
                b"3b-0x12".to_vec(),
            ),
            (
                vec![key_layout::PREFIX_COLUMN_SEGMENT_V08; 32],
                b"32b-0x15".to_vec(),
            ),
            (
                key_layout::segment_index_key(77),
                b"5b-0x12-non-bincode".to_vec(),
            ),
            (key_layout::segment_index_key(78), vec![0u8; 8]),
            (
                key_layout::column_segment_key(77, 1, 0),
                b"15b-0x11-col0-non-v2".to_vec(),
            ),
            (
                key_layout::column_segment_key(77, 1, 1),
                b"15b-0x11-col1-raw".to_vec(),
            ),
            (
                key_layout::statistics_key(77, 1),
                b"13b-0x13-non-meta".to_vec(),
            ),
            (key_layout::v08_header_key(77, 1), b"v08-header".to_vec()),
            (
                key_layout::v08_schema_key(77, 1),
                b"14b-0x15-schema-raw".to_vec(),
            ),
            (
                key_layout::v08_chunk_key(77, 1, 0, 0),
                b"20b-0x15-sha1-like".to_vec(),
            ),
            (
                [&[key_layout::PREFIX_SEGMENT_INDEX][..], &[9u8; 7]].concat(),
                bincode_config().serialize(&vec![0u64]).unwrap(),
            ),
        ];

        {
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            for (k, v) in &raw_entries {
                txn.put(k.clone(), v.clone()).unwrap();
            }
            manager.commit(txn).unwrap();
        }

        let snapshot = snapshot_from_store(&store);
        assert!(ColumnarKvsBridge::decode_segments_from_snapshot(&snapshot)
            .unwrap()
            .is_empty());
        assert!(bridge.list_segments().unwrap().is_empty());

        // Mix the same raw KV keys with a real V2 segment.
        let seg_id = bridge.write_segment(500, &make_segment()).unwrap();
        let mixed_snapshot = snapshot_from_store(&store);
        let decoded = ColumnarKvsBridge::decode_segments_from_snapshot(&mixed_snapshot).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!((decoded[0].0, decoded[0].1), (500, seg_id));
        assert_eq!(bridge.list_segments().unwrap(), vec![(500, seg_id)]);
    }

    #[test]
    fn decode_segments_from_snapshot_rejects_v08_layout() {
        let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
        let bridge = ColumnarKvsBridge::new(store.clone());
        bridge.write_segment(1, &make_segment()).unwrap();

        let valid_v08_header = make_v08_header_bytes(None, *b"ALX8");
        let v08_only = vec![(key_layout::v08_header_key(1, 0), valid_v08_header.clone())];
        let err = ColumnarKvsBridge::decode_segments_from_snapshot(&v08_only).unwrap_err();
        assert!(matches!(err, ColumnarError::InvalidFormat(_)));

        let mut mixed = snapshot_from_store(&store);
        mixed.push((key_layout::v08_header_key(1, 1), valid_v08_header));
        let err = ColumnarKvsBridge::decode_segments_from_snapshot(&mixed).unwrap_err();
        assert!(matches!(err, ColumnarError::InvalidFormat(_)));

        // Corrupt 32-byte ALX8 header paired with companion schema/directory key is also rejected.
        let corrupt_with_schema = vec![
            (
                key_layout::v08_header_key(2, 0),
                make_v08_header_bytes(Some(0xDEAD_BEEF), *b"ALX8"),
            ),
            (key_layout::v08_schema_key(2, 0), vec![1, 2, 3]),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&corrupt_with_schema),
            Err(ColumnarError::InvalidFormat(_))
        ));

        let corrupt_with_dir = vec![
            (
                key_layout::v08_header_key(2, 1),
                make_v08_header_bytes(Some(0xDEAD_BEEF), *b"ALX8"),
            ),
            (key_layout::v08_directory_key(2, 1), vec![1, 2, 3]),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&corrupt_with_dir),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // 32-byte non-ALX8 payload even with companion is treated as unrelated raw KV.
        let non_v08_magic_with_companion = vec![
            (
                key_layout::v08_header_key(2, 2),
                make_v08_header_bytes(Some(0xDEAD_BEEF), *b"USER"),
            ),
            (key_layout::v08_schema_key(2, 2), vec![1, 2, 3]),
        ];
        assert!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&non_v08_magic_with_companion)
                .unwrap()
                .is_empty()
        );

        // Arbitrary raw bytes at v08_header_key without companion or valid V08 header are preserved.
        let raw_at_v08_key = vec![(key_layout::v08_header_key(1, 0), b"v08-header".to_vec())];
        assert!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&raw_at_v08_key)
                .unwrap()
                .is_empty()
        );

        // 32-byte ALX8 payload with bad checksum and NO companion -> preserved as raw KV.
        let bad_crc_no_companion = vec![(
            key_layout::v08_header_key(2, 3),
            make_v08_header_bytes(Some(0xDEAD_BEEF), *b"ALX8"),
        )];
        assert!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&bad_crc_no_companion)
                .unwrap()
                .is_empty()
        );

        // 32-byte ALX8 payload with bad checksum paired with wrong-tag 14-byte 0x15 or 20-byte chunk key -> preserved.
        let mut wrong_tag_companion = key_layout::v08_header_key(2, 4);
        wrong_tag_companion[13] = 99;
        let bad_crc_wrong_companions = vec![
            (
                key_layout::v08_header_key(2, 4),
                make_v08_header_bytes(Some(0xDEAD_BEEF), *b"ALX8"),
            ),
            (wrong_tag_companion, vec![1, 2, 3]),
            (key_layout::v08_chunk_key(2, 4, 0, 0), vec![4, 5, 6]),
        ];
        assert!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&bad_crc_wrong_companions)
                .unwrap()
                .is_empty()
        );

        // Short ALX8 payload (len != 32) even with schema companion -> preserved.
        let short_alx8_with_companion = vec![
            (key_layout::v08_header_key(2, 5), b"ALX8short".to_vec()),
            (key_layout::v08_schema_key(2, 5), vec![1, 2, 3]),
        ];
        assert!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&short_alx8_with_companion)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn decode_segments_from_snapshot_rejects_unsupported_and_corrupt_layouts() {
        let seg = make_segment();
        let seg_bytes = bincode_config().serialize(&seg).unwrap();
        let stats_bytes = bincode_config().serialize(&seg.meta).unwrap();
        let valid_index_bytes = bincode_config().serialize(&vec![0u64]).unwrap();

        // Multi-column split key (column_idx != 0) on indexed / V2 / stats-backed segment.
        let split_with_idx = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (key_layout::column_segment_key(7, 0, 1), seg_bytes.clone()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&split_with_idx),
            Err(ColumnarError::InvalidFormat(_))
        ));

        let split_with_both = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (key_layout::column_segment_key(7, 0, 0), seg_bytes.clone()),
            (key_layout::column_segment_key(7, 0, 1), b"split".to_vec()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&split_with_both),
            Err(ColumnarError::InvalidFormat(_))
        ));

        let split_with_stats = vec![
            (key_layout::statistics_key(7, 0), stats_bytes.clone()),
            (key_layout::column_segment_key(7, 0, 1), b"split".to_vec()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&split_with_stats),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // Duplicate segment id in index.
        let dup_idx = bincode_config().serialize(&vec![0u64, 0u64]).unwrap();
        let dup_snap = vec![
            (key_layout::segment_index_key(7), dup_idx),
            (key_layout::column_segment_key(7, 0, 0), seg_bytes.clone()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&dup_snap),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // Unindexed valid V2 0x11 segment key (with empty index and without index).
        let unindexed_empty_idx = vec![
            (
                key_layout::segment_index_key(7),
                bincode_config().serialize(&Vec::<u64>::new()).unwrap(),
            ),
            (key_layout::column_segment_key(7, 0, 0), seg_bytes.clone()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&unindexed_empty_idx),
            Err(ColumnarError::InvalidFormat(_))
        ));
        let unindexed_no_idx = vec![(key_layout::column_segment_key(7, 0, 0), seg_bytes.clone())];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&unindexed_no_idx),
            Err(ColumnarError::InvalidFormat(_))
        ));
        let unindexed_corrupt_with_stats = vec![
            (key_layout::statistics_key(7, 0), stats_bytes.clone()),
            (key_layout::column_segment_key(7, 0, 0), b"corrupt".to_vec()),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&unindexed_corrupt_with_stats),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // Dangling index entry (missing 0x11 blob) -> NotFound.
        let dangling_snap = vec![(key_layout::segment_index_key(7), valid_index_bytes.clone())];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&dangling_snap),
            Err(ColumnarError::NotFound)
        ));

        // Corrupt 0x12 index corroborated by valid V2/V3 blob or valid V2/V3 statistics -> InvalidFormat
        // in both decode_segments_from_snapshot and list_segments.
        let mut legacy_meta = seg.meta.clone();
        legacy_meta.format_version = SEGMENT_FORMAT_VERSION_V2;
        let legacy_stats_bytes = bincode_config().serialize(&legacy_meta).unwrap();
        for corrupt_idx_snap in [
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (key_layout::column_segment_key(7, 0, 0), seg_bytes.clone()),
            ],
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (key_layout::statistics_key(7, 0), stats_bytes),
            ],
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (key_layout::statistics_key(7, 0), legacy_stats_bytes),
            ],
        ] {
            assert!(matches!(
                ColumnarKvsBridge::decode_segments_from_snapshot(&corrupt_idx_snap),
                Err(ColumnarError::InvalidFormat(_))
            ));
            let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            for (k, v) in &corrupt_idx_snap {
                txn.put(k.clone(), v.clone()).unwrap();
            }
            manager.commit(txn).unwrap();
            let bridge = ColumnarKvsBridge::new(store);
            assert!(matches!(
                bridge.list_segments(),
                Err(ColumnarError::InvalidFormat(_))
            ));
        }

        // Corrupt 0x12 index paired only with invalid-version statistics (99), split col=1, or corrupt col=0
        // is treated as unrelated raw KV in both decode_segments_from_snapshot and list_segments.
        let mut bad_meta = seg.meta.clone();
        bad_meta.format_version = 99;
        let bad_stats_bytes = bincode_config().serialize(&bad_meta).unwrap();
        for uncorroborated_corrupt_idx in [
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (key_layout::statistics_key(7, 0), bad_stats_bytes),
            ],
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (key_layout::column_segment_key(7, 0, 1), seg_bytes.clone()),
            ],
            vec![
                (key_layout::segment_index_key(7), vec![0xff, 0xff]),
                (
                    key_layout::column_segment_key(7, 0, 0),
                    b"not-a-segment".to_vec(),
                ),
            ],
        ] {
            assert!(
                ColumnarKvsBridge::decode_segments_from_snapshot(&uncorroborated_corrupt_idx)
                    .unwrap()
                    .is_empty()
            );
            let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            for (k, v) in &uncorroborated_corrupt_idx {
                txn.put(k.clone(), v.clone()).unwrap();
            }
            manager.commit(txn).unwrap();
            let bridge = ColumnarKvsBridge::new(store);
            assert!(bridge.list_segments().unwrap().is_empty());
        }

        // Corrupt 0x12 index on table 7 is still ignored in list_segments when only table 8 has real data.
        {
            let store = Arc::new(AnyKV::Memory(MemoryKV::new()));
            let bridge = ColumnarKvsBridge::new(store.clone());
            let seg8 = bridge.write_segment(8, &seg).unwrap();
            let manager = store.txn_manager();
            let mut txn = manager.begin(TxnMode::ReadWrite).unwrap();
            txn.put(key_layout::segment_index_key(7), vec![0xff, 0xff])
                .unwrap();
            manager.commit(txn).unwrap();
            assert_eq!(bridge.list_segments().unwrap(), vec![(8, seg8)]);
        }

        // Corrupt segment payload bytes referenced by index -> InvalidFormat.
        let corrupt_seg_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                vec![0xff, 0xff, 0xff],
            ),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&corrupt_seg_snap),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // Bad header magic / bad version / bad data magic / short ALXC data referenced by index -> rejected.
        let mut bad_header_magic = seg.clone();
        bad_header_magic.header.magic = *b"NOPE";
        let bad_header_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&bad_header_magic).unwrap(),
            ),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&bad_header_snap),
            Err(ColumnarError::InvalidFormat(_))
        ));

        let mut bad_version = seg.clone();
        bad_version.header.format_version = 99;
        let bad_version_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&bad_version).unwrap(),
            ),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&bad_version_snap),
            Err(ColumnarError::UnsupportedFormatVersion {
                found: 99,
                expected: SEGMENT_FORMAT_VERSION_V3
            })
        ));

        let mut bad_data_magic = seg.clone();
        bad_data_magic.data[0] = b'X';
        let bad_data_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&bad_data_magic).unwrap(),
            ),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&bad_data_snap),
            Err(ColumnarError::InvalidFormat(_))
        ));

        // Payload data length boundary: SEGMENT_HEADER_SIZE - 1 (23) rejected, exact 24 accepted.
        let mut short_data_seg = seg.clone();
        short_data_seg.data = short_data_seg.data[..SEGMENT_HEADER_SIZE - 1].to_vec();
        let short_data_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&short_data_seg).unwrap(),
            ),
        ];
        assert!(matches!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&short_data_snap),
            Err(ColumnarError::InvalidFormat(_))
        ));

        let mut exact_header_data_seg = seg.clone();
        exact_header_data_seg.data = exact_header_data_seg.data[..SEGMENT_HEADER_SIZE].to_vec();
        let exact_header_data_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes.clone()),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&exact_header_data_seg).unwrap(),
            ),
        ];
        assert_eq!(
            ColumnarKvsBridge::decode_segments_from_snapshot(&exact_header_data_snap)
                .unwrap()
                .len(),
            1
        );

        // Legacy V2 format_version (2) remains accepted.
        let mut legacy_v2 = seg;
        legacy_v2.header.format_version = SEGMENT_FORMAT_VERSION_V2;
        let legacy_v2_snap = vec![
            (key_layout::segment_index_key(7), valid_index_bytes),
            (
                key_layout::column_segment_key(7, 0, 0),
                bincode_config().serialize(&legacy_v2).unwrap(),
            ),
        ];
        let decoded_v2 = ColumnarKvsBridge::decode_segments_from_snapshot(&legacy_v2_snap).unwrap();
        assert_eq!(decoded_v2.len(), 1);
        assert_eq!(
            decoded_v2[0].2.header.format_version,
            SEGMENT_FORMAT_VERSION_V2
        );

        // Uncorroborated non-columnar lone keys are preserved as raw KV.
        for raw_snap in [
            vec![(vec![key_layout::PREFIX_COLUMN_SEGMENT, 1, 2], seg_bytes)],
            vec![(
                vec![key_layout::PREFIX_SEGMENT_INDEX, 1, 2],
                bincode_config().serialize(&vec![0u64]).unwrap(),
            )],
            vec![(key_layout::segment_index_key(7), vec![0xff, 0xff])],
            vec![(
                key_layout::column_segment_key(7, 9, 0),
                b"unindexed".to_vec(),
            )],
            vec![(key_layout::column_segment_key(7, 9, 1), b"raw".to_vec())],
            vec![(key_layout::statistics_key(7, 9), b"raw-stats".to_vec())],
        ] {
            assert!(
                ColumnarKvsBridge::decode_segments_from_snapshot(&raw_snap)
                    .unwrap()
                    .is_empty(),
                "expected raw-KV snapshot to be ignored cleanly: {raw_snap:?}"
            );
        }
    }
}
