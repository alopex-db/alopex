//! SSTable implementation for the LSM-tree engine.
//!
//! This is a standalone (per-table) format used by the LSM layer. It is intentionally independent
//! from the legacy `storage::sstable` implementation.
//!
//! # Ordering / MVCC
//!
//! Entries are stored in sorted order by:
//! 1) `user_key` ascending (lexicographic)
//! 2) `timestamp` descending
//! 3) `sequence` descending
//!
//! Reads at a given `read_timestamp` return the first entry for a key whose `timestamp` is
//! `<= read_timestamp` (tombstones included).
//!
//! # On-disk layout (spec §3.3.2)
//!
//! ```text
//! Header (32B)
//! Data Blocks...
//! Index Block
//! Bloom Filter (optional)
//! Footer (48B)
//! ```
//!
//! Each data block is:
//! - `entry_count: u32`
//! - `uncompressed_len: u32`
//! - `payload: [u8]` (entries bytes, possibly compressed)
//! - `crc32: u32` over `entry_count || uncompressed_len || payload`
//!
//! The index block maps key ranges to block offsets/sizes.

use std::cmp::Ordering as CmpOrdering;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};
use crate::lsm::buffer_pool::{BlockId, BufferPool, DataBlock};
use crate::lsm::metrics::LsmMetrics;
use crate::storage::{create_compressor, CompressionV2, Compressor};
use crate::types::{Key, Value};

const SST_MAGIC: [u8; 4] = *b"ASST";
const SST_MAGIC_REVERSE: [u8; 4] = *b"TSSA";
const SST_VERSION: u16 = 1;

const HEADER_SIZE: usize = 32;
const FOOTER_SIZE: usize = 48;

const FLAG_BLOOM_PRESENT: u16 = 1 << 0;
const FLAG_COMPRESSION_MASK: u16 = 0b11 << 1;

/// On-disk SSTable format version written by this build.
///
/// Recorded in the `.alopex` container manifest so a restored sidecar can be
/// matched against the SSTable reader that will consume it.
pub fn sstable_format_version() -> u16 {
    SST_VERSION
}

fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

fn compression_to_flag(compression: CompressionType) -> u16 {
    match compression {
        CompressionType::None => 0,
        CompressionType::Lz4 => 1,
        CompressionType::Zstd { .. } => 2,
    }
}

fn compression_from_flag(flag: u16, zstd_level: i32) -> Result<CompressionType> {
    match flag {
        0 => Ok(CompressionType::None),
        1 => Ok(CompressionType::Lz4),
        2 => Ok(CompressionType::Zstd { level: zstd_level }),
        _ => Err(Error::InvalidFormat(
            "unknown SSTable compression flag".into(),
        )),
    }
}

fn compression_to_v2(compression: CompressionType) -> CompressionV2 {
    match compression {
        CompressionType::None => CompressionV2::None,
        CompressionType::Lz4 => CompressionV2::Lz4,
        CompressionType::Zstd { level } => CompressionV2::Zstd { level },
    }
}

/// SSTable configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SSTableConfig {
    /// Block size (default: 4KB).
    pub block_size: usize,
    /// Enable Bloom filter.
    pub enable_bloom_filter: bool,
    /// Desired Bloom filter false positive rate (default: 1%).
    pub bloom_filter_fpr: f64,
    /// Compression algorithm.
    pub compression: CompressionType,
}

impl Default for SSTableConfig {
    fn default() -> Self {
        Self {
            block_size: 4096,
            enable_bloom_filter: true,
            bloom_filter_fpr: 0.01,
            compression: CompressionType::None,
        }
    }
}

/// Compression algorithm for data blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionType {
    /// No compression.
    None,
    /// LZ4 compression (feature-gated).
    Lz4,
    /// Zstd compression with a configurable level (feature-gated).
    Zstd {
        /// Compression level.
        level: i32,
    },
}

/// SSTable entry type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SSTableEntryType {
    /// Put operation.
    Put = 0,
    /// Delete tombstone.
    Delete = 1,
}

impl TryFrom<u8> for SSTableEntryType {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Put),
            1 => Ok(Self::Delete),
            _ => Err(Error::InvalidFormat("unknown SSTable entry type".into())),
        }
    }
}

/// One MVCC version stored in an SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SSTableEntry {
    /// User key bytes.
    pub key: Key,
    /// Optional value (None = tombstone).
    pub value: Option<Value>,
    /// MVCC timestamp.
    pub timestamp: u64,
    /// Sequence number for tie-breaking.
    pub sequence: u64,
}

pub(crate) fn compare_entries(a: (&[u8], u64, u64), b: (&[u8], u64, u64)) -> CmpOrdering {
    match a.0.cmp(b.0) {
        CmpOrdering::Equal => match b.1.cmp(&a.1) {
            CmpOrdering::Equal => b.2.cmp(&a.2),
            other => other,
        },
        other => other,
    }
}

/// SSTable header (32 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SSTableHeader {
    /// Format version.
    pub version: u16,
    /// Flags (bitset).
    pub flags: u16,
    /// Number of data blocks.
    pub block_count: u32,
    /// Number of entries.
    pub entry_count: u64,
    /// Minimum key length observed.
    pub min_key_len: u32,
    /// Maximum key length observed.
    pub max_key_len: u32,
    /// Reserved (currently used for compression flag in low bits and zstd level in high bits).
    pub reserved: u32,
}

impl SSTableHeader {
    /// Serialize to fixed-size bytes.
    pub fn to_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut out = [0u8; HEADER_SIZE];
        out[0..4].copy_from_slice(&SST_MAGIC);
        out[4..6].copy_from_slice(&self.version.to_le_bytes());
        out[6..8].copy_from_slice(&self.flags.to_le_bytes());
        out[8..12].copy_from_slice(&self.block_count.to_le_bytes());
        out[12..20].copy_from_slice(&self.entry_count.to_le_bytes());
        out[20..24].copy_from_slice(&self.min_key_len.to_le_bytes());
        out[24..28].copy_from_slice(&self.max_key_len.to_le_bytes());
        out[28..32].copy_from_slice(&self.reserved.to_le_bytes());
        out
    }

    /// Deserialize and validate.
    pub fn from_bytes(bytes: &[u8; HEADER_SIZE]) -> Result<Self> {
        if bytes[0..4] != SST_MAGIC {
            return Err(Error::InvalidFormat("SSTable header magic mismatch".into()));
        }
        let version = u16::from_le_bytes(bytes[4..6].try_into().expect("fixed slice length"));
        if version != SST_VERSION {
            return Err(Error::InvalidFormat(format!(
                "unsupported SSTable version: {version}"
            )));
        }
        let flags = u16::from_le_bytes(bytes[6..8].try_into().expect("fixed slice length"));
        let block_count = u32::from_le_bytes(bytes[8..12].try_into().expect("fixed slice length"));
        let entry_count = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed slice length"));
        let min_key_len = u32::from_le_bytes(bytes[20..24].try_into().expect("fixed slice length"));
        let max_key_len = u32::from_le_bytes(bytes[24..28].try_into().expect("fixed slice length"));
        let reserved = u32::from_le_bytes(bytes[28..32].try_into().expect("fixed slice length"));
        Ok(Self {
            version,
            flags,
            block_count,
            entry_count,
            min_key_len,
            max_key_len,
            reserved,
        })
    }
}

/// SSTable footer (48 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SSTableFooter {
    /// Index block offset (from file start).
    pub index_offset: u64,
    /// Index block size in bytes.
    pub index_size: u32,
    /// Bloom filter offset (from file start) or 0 if absent.
    pub bloom_offset: u64,
    /// Bloom filter size in bytes.
    pub bloom_size: u32,
    /// Minimum timestamp stored in this table.
    pub min_timestamp: u64,
    /// Maximum timestamp stored in this table.
    pub max_timestamp: u64,
    /// CRC32 over the entire file excluding the footer.
    pub file_crc32: u32,
}

impl SSTableFooter {
    /// Serialize to fixed-size bytes.
    pub fn to_bytes(&self) -> [u8; FOOTER_SIZE] {
        let mut out = [0u8; FOOTER_SIZE];
        out[0..8].copy_from_slice(&self.index_offset.to_le_bytes());
        out[8..12].copy_from_slice(&self.index_size.to_le_bytes());
        out[12..20].copy_from_slice(&self.bloom_offset.to_le_bytes());
        out[20..24].copy_from_slice(&self.bloom_size.to_le_bytes());
        out[24..32].copy_from_slice(&self.min_timestamp.to_le_bytes());
        out[32..40].copy_from_slice(&self.max_timestamp.to_le_bytes());
        out[40..44].copy_from_slice(&self.file_crc32.to_le_bytes());
        out[44..48].copy_from_slice(&SST_MAGIC_REVERSE);
        out
    }

    /// Deserialize and validate.
    pub fn from_bytes(bytes: &[u8; FOOTER_SIZE]) -> Result<Self> {
        if bytes[44..48] != SST_MAGIC_REVERSE {
            return Err(Error::InvalidFormat("SSTable footer magic mismatch".into()));
        }
        let index_offset = u64::from_le_bytes(bytes[0..8].try_into().expect("fixed slice length"));
        let index_size = u32::from_le_bytes(bytes[8..12].try_into().expect("fixed slice length"));
        let bloom_offset =
            u64::from_le_bytes(bytes[12..20].try_into().expect("fixed slice length"));
        let bloom_size = u32::from_le_bytes(bytes[20..24].try_into().expect("fixed slice length"));
        let min_timestamp =
            u64::from_le_bytes(bytes[24..32].try_into().expect("fixed slice length"));
        let max_timestamp =
            u64::from_le_bytes(bytes[32..40].try_into().expect("fixed slice length"));
        let file_crc32 = u32::from_le_bytes(bytes[40..44].try_into().expect("fixed slice length"));
        Ok(Self {
            index_offset,
            index_size,
            bloom_offset,
            bloom_size,
            min_timestamp,
            max_timestamp,
            file_crc32,
        })
    }
}

/// Index entry for a data block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SSTableIndexEntry {
    /// Block start offset.
    pub offset: u64,
    /// Block size in bytes.
    pub size: u32,
    /// First user key contained.
    pub first_key: Key,
    /// Last user key contained.
    pub last_key: Key,
}

fn encode_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn encode_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn decode_u32(input: &[u8], cursor: &mut usize) -> Result<u32> {
    if input.len().saturating_sub(*cursor) < 4 {
        return Err(Error::InvalidFormat("SSTable block/index truncated".into()));
    }
    let v = u32::from_le_bytes(
        input[*cursor..*cursor + 4]
            .try_into()
            .expect("fixed slice length"),
    );
    *cursor += 4;
    Ok(v)
}

fn decode_u64(input: &[u8], cursor: &mut usize) -> Result<u64> {
    if input.len().saturating_sub(*cursor) < 8 {
        return Err(Error::InvalidFormat("SSTable block/index truncated".into()));
    }
    let v = u64::from_le_bytes(
        input[*cursor..*cursor + 8]
            .try_into()
            .expect("fixed slice length"),
    );
    *cursor += 8;
    Ok(v)
}

fn encode_index(entries: &[SSTableIndexEntry]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_u32(&mut out, entries.len() as u32);
    for e in entries {
        encode_u64(&mut out, e.offset);
        encode_u32(&mut out, e.size);
        encode_u32(&mut out, e.first_key.len() as u32);
        out.extend_from_slice(&e.first_key);
        encode_u32(&mut out, e.last_key.len() as u32);
        out.extend_from_slice(&e.last_key);
    }
    out
}

fn decode_index(bytes: &[u8]) -> Result<Vec<SSTableIndexEntry>> {
    let mut cursor = 0usize;
    let count = decode_u32(bytes, &mut cursor)? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let offset = decode_u64(bytes, &mut cursor)?;
        let size = decode_u32(bytes, &mut cursor)?;
        let first_len = decode_u32(bytes, &mut cursor)? as usize;
        if bytes.len() < cursor + first_len {
            return Err(Error::InvalidFormat(
                "SSTable index truncated (first key)".into(),
            ));
        }
        let first_key = bytes[cursor..cursor + first_len].to_vec();
        cursor += first_len;
        let last_len = decode_u32(bytes, &mut cursor)? as usize;
        if bytes.len() < cursor + last_len {
            return Err(Error::InvalidFormat(
                "SSTable index truncated (last key)".into(),
            ));
        }
        let last_key = bytes[cursor..cursor + last_len].to_vec();
        cursor += last_len;
        out.push(SSTableIndexEntry {
            offset,
            size,
            first_key,
            last_key,
        });
    }
    if cursor != bytes.len() {
        return Err(Error::InvalidFormat(
            "SSTable index block has trailing bytes".into(),
        ));
    }
    Ok(out)
}

/// Simple Bloom filter (bitset + k hashes).
#[derive(Debug, Clone)]
pub struct BloomFilter {
    k: u32,
    bits: Vec<u8>,
}

impl BloomFilter {
    fn new(k: u32, bits: Vec<u8>) -> Self {
        Self { k, bits }
    }

    fn bit_len(&self) -> u32 {
        (self.bits.len() as u32) * 8
    }

    fn set_bit(&mut self, bit: u32) {
        let idx = (bit / 8) as usize;
        let off = (bit % 8) as u8;
        self.bits[idx] |= 1u8 << off;
    }

    fn get_bit(&self, bit: u32) -> bool {
        let idx = (bit / 8) as usize;
        let off = (bit % 8) as u8;
        (self.bits[idx] & (1u8 << off)) != 0
    }

    fn hashes(&self, key: &[u8]) -> (u32, u32) {
        // Same values as hashing `key ++ [0xA5]` (the persisted bit layout depends on them),
        // without allocating a copy of the key on every probe.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(key);
        let h1 = hasher.clone().finalize();
        hasher.update(&[0xA5]);
        let h2 = hasher.finalize();
        (h1, h2.max(1))
    }

    fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = self.hashes(key);
        let m = self.bit_len();
        for i in 0..self.k {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % m;
            self.set_bit(bit);
        }
    }

    /// Check if the key may be present.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = self.hashes(key);
        let m = self.bit_len();
        for i in 0..self.k {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % m;
            if !self.get_bit(bit) {
                return false;
            }
        }
        true
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_u32(&mut out, self.k);
        encode_u32(&mut out, self.bits.len() as u32);
        out.extend_from_slice(&self.bits);
        out
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut cursor = 0usize;
        let k = decode_u32(bytes, &mut cursor)?;
        let len = decode_u32(bytes, &mut cursor)? as usize;
        if bytes.len() < cursor + len {
            return Err(Error::InvalidFormat("SSTable bloom truncated".into()));
        }
        let bits = bytes[cursor..cursor + len].to_vec();
        cursor += len;
        if cursor != bytes.len() {
            return Err(Error::InvalidFormat(
                "SSTable bloom has trailing bytes".into(),
            ));
        }
        Ok(Self::new(k, bits))
    }
}

fn bloom_params(entry_count: u64, fpr: f64) -> (u32, usize) {
    let n = entry_count.max(1) as f64;
    let p = fpr.clamp(1e-9, 0.5);
    let m_bits = (-(n * p.ln()) / (2f64.ln().powi(2))).ceil().max(8.0);
    let k = ((m_bits / n) * 2f64.ln()).round().max(1.0);
    let m_bytes = (m_bits as usize).div_ceil(8);
    (k as u32, m_bytes.max(1))
}

/// Writer for a single SSTable file.
pub struct SSTableWriter {
    file: File,
    config: SSTableConfig,
    compressor: Box<dyn Compressor>,
    data_block_buf: Vec<u8>,
    data_block_entry_count: u32,
    block_index: Vec<SSTableIndexEntry>,
    entry_count: u64,
    last_key: Option<(Key, u64, u64)>,
    first_key_in_block: Option<Key>,
    last_key_in_block: Option<Key>,
    min_key_len: u32,
    max_key_len: u32,
    min_timestamp: u64,
    max_timestamp: u64,
    bloom: Option<BloomFilter>,
    /// Distinct user keys encountered (used to build Bloom filter at finish()).
    ///
    /// Note: this is an in-memory buffer. For very large tables it can still be substantial; a
    /// future improvement is to support incremental Bloom insertion with an upfront size estimate.
    bloom_keys: Vec<Key>,
    last_bloom_key: Option<Key>,
    closed: bool,
}

impl SSTableWriter {
    /// Create a new SSTable file.
    pub fn create(path: &Path, config: SSTableConfig) -> Result<Self> {
        if config.block_size < 64 {
            return Err(Error::InvalidFormat("SSTable block_size too small".into()));
        }

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(path)?;

        let compression_v2 = compression_to_v2(config.compression);
        let compressor = create_compressor(compression_v2)
            .map_err(|e| Error::InvalidFormat(format!("SSTable compression unavailable: {e:?}")))?;

        let mut writer = Self {
            file,
            config,
            compressor,
            data_block_buf: Vec::new(),
            data_block_entry_count: 0,
            block_index: Vec::new(),
            entry_count: 0,
            last_key: None,
            first_key_in_block: None,
            last_key_in_block: None,
            min_key_len: u32::MAX,
            max_key_len: 0,
            min_timestamp: u64::MAX,
            max_timestamp: 0,
            bloom: None,
            bloom_keys: Vec::new(),
            last_bloom_key: None,
            closed: false,
        };

        // Placeholder header.
        let header = SSTableHeader {
            version: SST_VERSION,
            flags: 0,
            block_count: 0,
            entry_count: 0,
            min_key_len: 0,
            max_key_len: 0,
            reserved: 0,
        };
        writer.file.write_all(&header.to_bytes())?;

        Ok(writer)
    }

    fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.file.write_all(bytes)?;
        Ok(())
    }

    fn current_offset(&mut self) -> Result<u64> {
        Ok(self.file.stream_position()?)
    }

    fn encode_entry_into_block(&mut self, entry: &SSTableEntry) -> Result<()> {
        let entry_type = if entry.value.is_some() {
            SSTableEntryType::Put
        } else {
            SSTableEntryType::Delete
        };
        let key_len = entry.key.len();
        if key_len > u32::MAX as usize {
            return Err(Error::InvalidFormat("SSTable key too large".into()));
        }
        let val_len = entry.value.as_ref().map(|v| v.len()).unwrap_or(0);
        if val_len > u32::MAX as usize {
            return Err(Error::InvalidFormat("SSTable value too large".into()));
        }

        self.min_key_len = self.min_key_len.min(key_len as u32);
        self.max_key_len = self.max_key_len.max(key_len as u32);
        self.min_timestamp = self.min_timestamp.min(entry.timestamp);
        self.max_timestamp = self.max_timestamp.max(entry.timestamp);

        if self.first_key_in_block.is_none() {
            self.first_key_in_block = Some(entry.key.clone());
        }
        self.last_key_in_block = Some(entry.key.clone());

        self.data_block_buf.push(entry_type as u8);
        encode_u64(&mut self.data_block_buf, entry.timestamp);
        encode_u64(&mut self.data_block_buf, entry.sequence);
        encode_u32(&mut self.data_block_buf, key_len as u32);
        encode_u32(&mut self.data_block_buf, val_len as u32);
        self.data_block_buf.extend_from_slice(&entry.key);
        if let Some(v) = &entry.value {
            self.data_block_buf.extend_from_slice(v);
        }
        Ok(())
    }

    fn flush_block_if_needed(&mut self, upcoming_len: usize) -> Result<()> {
        let projected = self.data_block_buf.len().saturating_add(upcoming_len);
        let overhead = 4 /*entry_count*/ + 4 /*uncompressed_len*/ + 4 /*crc*/;
        if self.data_block_entry_count > 0 && projected + overhead > self.config.block_size {
            self.finish_block()?;
        }
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.data_block_entry_count == 0 {
            return Ok(());
        }

        let entry_count = self.data_block_entry_count;
        let uncompressed = std::mem::take(&mut self.data_block_buf);
        let compressed = self
            .compressor
            .compress(&uncompressed)
            .map_err(|e| Error::InvalidFormat(format!("SSTable compression failed: {e:?}")))?;

        let uncompressed_len: u32 = uncompressed
            .len()
            .try_into()
            .map_err(|_| Error::InvalidFormat("SSTable block too large".into()))?;
        let mut block = Vec::with_capacity(4 + 4 + compressed.len() + 4);
        block.extend_from_slice(&entry_count.to_le_bytes());
        block.extend_from_slice(&uncompressed_len.to_le_bytes());
        block.extend_from_slice(&compressed);
        let c = crc32(&block);
        block.extend_from_slice(&c.to_le_bytes());

        let offset = self.current_offset()?;
        self.write_bytes(&block)?;

        let first_key = self
            .first_key_in_block
            .take()
            .expect("block has at least one entry");
        let last_key = self
            .last_key_in_block
            .take()
            .expect("block has at least one entry");
        let size = block
            .len()
            .try_into()
            .map_err(|_| Error::InvalidFormat("SSTable block size overflow".into()))?;
        self.block_index.push(SSTableIndexEntry {
            offset,
            size,
            first_key,
            last_key,
        });

        self.data_block_entry_count = 0;
        Ok(())
    }

    /// Append an entry (must be in sorted order).
    pub fn append(&mut self, entry: SSTableEntry) -> Result<()> {
        if self.closed {
            return Err(Error::InvalidFormat("SSTable writer already closed".into()));
        }

        if let Some((k, ts, seq)) = &self.last_key {
            let ord = compare_entries(
                (k.as_slice(), *ts, *seq),
                (entry.key.as_slice(), entry.timestamp, entry.sequence),
            );
            if ord != CmpOrdering::Less {
                return Err(Error::InvalidFormat(
                    "SSTable entries must be appended in sorted order".into(),
                ));
            }
        }
        self.last_key = Some((entry.key.clone(), entry.timestamp, entry.sequence));

        if self.config.enable_bloom_filter
            && self
                .last_bloom_key
                .as_ref()
                .is_none_or(|k| k.as_slice() != entry.key.as_slice())
        {
            self.bloom_keys.push(entry.key.clone());
            self.last_bloom_key = Some(entry.key.clone());
        }

        // Estimate entry size in block (uncompressed).
        let val_len = entry.value.as_ref().map(|v| v.len()).unwrap_or(0);
        let upcoming = 1 + 8 + 8 + 4 + 4 + entry.key.len() + val_len;
        self.flush_block_if_needed(upcoming)?;
        self.encode_entry_into_block(&entry)?;
        self.data_block_entry_count += 1;
        self.entry_count += 1;
        Ok(())
    }

    /// Finish writing and fsync the SSTable.
    pub fn finish(mut self) -> Result<()> {
        if self.closed {
            return Err(Error::InvalidFormat("SSTable writer already closed".into()));
        }
        self.closed = true;

        // Build Bloom filter now that entry count is known (using buffered keys).
        if self.config.enable_bloom_filter {
            let (k, bytes) = bloom_params(self.entry_count, self.config.bloom_filter_fpr);
            let mut bloom = BloomFilter::new(k, vec![0u8; bytes]);
            for k in &self.bloom_keys {
                bloom.insert(k);
            }
            self.bloom = Some(bloom);
        }

        self.finish_block()?;

        // Write index block.
        let index_offset = self.current_offset()?;
        let index_bytes = encode_index(&self.block_index);
        self.write_bytes(&index_bytes)?;
        let index_size = index_bytes
            .len()
            .try_into()
            .map_err(|_| Error::InvalidFormat("SSTable index size overflow".into()))?;

        // Write bloom filter (optional).
        let bloom_bytes = self.bloom.as_ref().map(BloomFilter::to_bytes);
        let (bloom_offset, bloom_size) = if let Some(bytes) = bloom_bytes {
            let off = self.current_offset()?;
            self.write_bytes(&bytes)?;
            let size = bytes
                .len()
                .try_into()
                .map_err(|_| Error::InvalidFormat("SSTable bloom size overflow".into()))?;
            (off, size)
        } else {
            (0, 0)
        };

        let footer_offset = self.current_offset()?;

        // Patch header at offset 0.
        let mut flags = 0u16;
        if bloom_size > 0 {
            flags |= FLAG_BLOOM_PRESENT;
        }
        let compression_flag = compression_to_flag(self.config.compression) & 0x3;
        flags |= (compression_flag << 1) & FLAG_COMPRESSION_MASK;
        let zstd_level = match self.config.compression {
            CompressionType::Zstd { level } => level,
            _ => 0,
        };
        let zstd_level = zstd_level.clamp(0, 255) as u32;
        let reserved = zstd_level << 8;
        let header = SSTableHeader {
            version: SST_VERSION,
            flags,
            block_count: self.block_index.len() as u32,
            entry_count: self.entry_count,
            min_key_len: if self.entry_count == 0 {
                0
            } else {
                self.min_key_len
            },
            max_key_len: self.max_key_len,
            reserved,
        };
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&header.to_bytes())?;

        // Compute CRC over the entire file excluding the footer.
        self.file.seek(SeekFrom::Start(0))?;
        let mut hasher = crc32fast::Hasher::new();
        let mut remaining = footer_offset;
        let mut buf = vec![0u8; 64 * 1024];
        while remaining > 0 {
            let chunk = (remaining as usize).min(buf.len());
            self.file.read_exact(&mut buf[..chunk])?;
            hasher.update(&buf[..chunk]);
            remaining -= chunk as u64;
        }
        let file_crc32 = hasher.finalize();

        let footer = SSTableFooter {
            index_offset,
            index_size,
            bloom_offset,
            bloom_size,
            min_timestamp: if self.entry_count == 0 {
                0
            } else {
                self.min_timestamp
            },
            max_timestamp: self.max_timestamp,
            file_crc32,
        };

        // Footer is not part of file CRC.
        self.file.seek(SeekFrom::Start(footer_offset))?;
        self.file.write_all(&footer.to_bytes())?;
        self.file.sync_all()?;
        Ok(())
    }
}

/// Structural checks always run. The whole-file CRC pass is skipped only when the caller already
/// verified this immutable file earlier in the process; block CRCs are still checked on every read.
/// Where an immutable table's bytes live: its own file, or a byte range of a container that this
/// process holds open. Tables never change once written, so either form can be read concurrently.
#[derive(Clone, Debug)]
pub(crate) enum TableLocation {
    /// A standalone `.sst` file.
    File(PathBuf),
    /// A stored-uncompressed SSTable section of an open `.alopex` container.
    #[cfg(unix)]
    Embedded(EmbeddedTable),
}

/// A table read in place from a container file. The descriptor keeps the container's bytes alive
/// even after a later converge renames a new container over the same path.
#[cfg(unix)]
#[derive(Clone, Debug)]
pub(crate) struct EmbeddedTable {
    pub(crate) file: Arc<File>,
    pub(crate) offset: u64,
    pub(crate) len: u64,
}

impl TableLocation {
    fn open(&self) -> Result<TableFile> {
        match self {
            TableLocation::File(path) => {
                let file = OpenOptions::new().read(true).open(path)?;
                let len = file.metadata()?.len();
                Ok(TableFile {
                    source: TableSource::File(file),
                    base: 0,
                    len,
                    pos: 0,
                })
            }
            #[cfg(unix)]
            TableLocation::Embedded(table) => Ok(TableFile {
                source: TableSource::Shared(Arc::clone(&table.file)),
                base: table.offset,
                len: table.len,
                pos: 0,
            }),
        }
    }

    /// Size of the table in bytes.
    pub(crate) fn len(&self) -> Result<u64> {
        match self {
            TableLocation::File(path) => Ok(std::fs::metadata(path)?.len()),
            #[cfg(unix)]
            TableLocation::Embedded(table) => Ok(table.len),
        }
    }

    /// Read the whole table.
    pub(crate) fn read_all(&self) -> Result<Vec<u8>> {
        let mut file = self.open()?;
        let mut bytes = vec![
            0u8;
            usize::try_from(file.len).map_err(|_| {
                Error::InvalidFormat("SSTable larger than the address space".into())
            })?
        ];
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    }
}

enum TableSource {
    File(File),
    #[cfg(unix)]
    Shared(Arc<File>),
}

/// Positional reader over one table. On unix every read is a single `pread` at the tracked
/// position, so a block read costs one system call instead of a seek plus a read.
pub(crate) struct TableFile {
    source: TableSource,
    base: u64,
    len: u64,
    pos: u64,
}

impl TableFile {
    fn file(&self) -> &File {
        match &self.source {
            TableSource::File(file) => file,
            #[cfg(unix)]
            TableSource::Shared(file) => file,
        }
    }
}

impl Read for TableFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.len.saturating_sub(self.pos);
        let want = (buf.len() as u64).min(remaining) as usize;
        if want == 0 {
            return Ok(0);
        }
        let at = self.base + self.pos;
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(self.file(), &mut buf[..want], at)?;
        #[cfg(not(unix))]
        let n = {
            let mut file = self.file();
            file.seek(SeekFrom::Start(at))?;
            file.read(&mut buf[..want])?
        };
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for TableFile {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(d) => self.len.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        let target = target.ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "seek before table start")
        })?;
        self.pos = target;
        Ok(target)
    }
}

fn checked_file(
    location: &TableLocation,
    verify_file_crc: bool,
) -> Result<(TableFile, SSTableHeader, SSTableFooter, CompressionType)> {
    let mut file = location.open()?;
    let file_len = file.len;
    if file_len < (HEADER_SIZE + FOOTER_SIZE) as u64 {
        return Err(Error::InvalidFormat("SSTable file too small".into()));
    }
    let data_end = file_len - (FOOTER_SIZE as u64);

    let mut header_bytes = [0u8; HEADER_SIZE];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut header_bytes)?;
    let header = SSTableHeader::from_bytes(&header_bytes)?;

    let mut footer_bytes = [0u8; FOOTER_SIZE];
    file.seek(SeekFrom::Start(file_len - (FOOTER_SIZE as u64)))?;
    file.read_exact(&mut footer_bytes)?;
    let footer = SSTableFooter::from_bytes(&footer_bytes)?;

    let header_bloom_present = (header.flags & FLAG_BLOOM_PRESENT) != 0;
    let footer_bloom_present = footer.bloom_size > 0;
    if header_bloom_present != footer_bloom_present {
        return Err(Error::InvalidFormat(
            "SSTable bloom presence mismatch between header flag and footer size".into(),
        ));
    }

    // Validate footer ranges early to avoid OOM / invalid seeks on corrupted files.
    let index_end = footer
        .index_offset
        .checked_add(footer.index_size as u64)
        .ok_or_else(|| Error::InvalidFormat("SSTable index range overflow".into()))?;
    if footer.index_offset < HEADER_SIZE as u64 || index_end > data_end {
        return Err(Error::InvalidFormat(
            "SSTable index range is out of bounds".into(),
        ));
    }

    let has_bloom = footer_bloom_present;
    let bloom_end = footer
        .bloom_offset
        .checked_add(footer.bloom_size as u64)
        .ok_or_else(|| Error::InvalidFormat("SSTable bloom range overflow".into()))?;
    if has_bloom {
        if footer.bloom_offset < HEADER_SIZE as u64 || bloom_end > data_end {
            return Err(Error::InvalidFormat(
                "SSTable bloom range is out of bounds".into(),
            ));
        }
        let index_range = (footer.index_offset, index_end);
        let bloom_range = (footer.bloom_offset, bloom_end);
        let overlaps = index_range.0 < bloom_range.1 && bloom_range.0 < index_range.1;
        if overlaps {
            return Err(Error::InvalidFormat(
                "SSTable index and bloom ranges overlap".into(),
            ));
        }
    }

    // Validate file CRC.
    if verify_file_crc {
        verify_file_crc32(&mut file, data_end, footer.file_crc32)?;
    }

    // Decode compression from header flags/reserved.
    let compression_flag = (header.flags & FLAG_COMPRESSION_MASK) >> 1;
    let zstd_level = ((header.reserved >> 8) & 0x00FF) as i32;
    let compression = compression_from_flag(compression_flag, zstd_level)?;
    Ok((file, header, footer, compression))
}

fn verify_file_crc32(file: &mut TableFile, data_end: u64, expected: u32) -> Result<()> {
    #[cfg(test)]
    FILE_CRC_PASSES.with(|c| c.set(c.get() + 1));
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = crc32fast::Hasher::new();
    let mut remaining = data_end;
    let mut buf = [0u8; 8192];
    while remaining > 0 {
        let chunk = remaining.min(buf.len() as u64) as usize;
        file.read_exact(&mut buf[..chunk])?;
        hasher.update(&buf[..chunk]);
        remaining -= chunk as u64;
    }
    if hasher.finalize() != expected {
        return Err(Error::ChecksumMismatch);
    }
    Ok(())
}

#[cfg(test)]
std::thread_local! { pub(crate) static FILE_CRC_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
std::thread_local! { pub(crate) static ADMITTED_ALLOCATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
std::thread_local! { pub(crate) static ADMITTED_BLOCK_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn admitted_bytes<L>(n: usize, admit: &impl Fn(usize) -> Result<L>) -> Result<(Vec<u8>, L)> {
    let lease = admit(n)?;
    let bytes = vec![0; n];
    #[cfg(test)]
    ADMITTED_ALLOCATIONS.with(|c| c.set(c.get() + 1));
    Ok((bytes, lease))
}

/// Admitted reader. A cold one retains just the serialized index and its caller-owned lease; a
/// resident one borrows an already open, verified reader so a visit costs no file open and no
/// index read.
pub struct AdmittedSSTableReader<L> {
    source: AdmittedSource<L>,
    compression: CompressionV2,
}

enum AdmittedSource<L> {
    Cold {
        file: TableFile,
        index: Vec<u8>,
        _index_lease: L,
    },
    /// Locates blocks through the reader's resident index. Blocks are taken from the shared
    /// buffer pool when it already holds them and otherwise read into admitted buffers; admitted
    /// reads never add blocks to the pool.
    Resident { reader: Arc<Mutex<SSTableReader>> },
}

fn index_key<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
    let len = decode_u32(bytes, pos)? as usize;
    let key = bytes
        .get(*pos..)
        .and_then(|tail| tail.get(..len))
        .ok_or_else(|| Error::InvalidFormat("SSTable index key truncated".into()))?;
    *pos += len;
    Ok(key)
}

fn index_record<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<(u64, u32, &'a [u8], &'a [u8])> {
    Ok((
        decode_u64(bytes, pos)?,
        decode_u32(bytes, pos)?,
        index_key(bytes, pos)?,
        index_key(bytes, pos)?,
    ))
}

impl<L> AdmittedSSTableReader<L> {
    /// Validate the file and retain an admitted serialized index. Bloom bits stay on disk.
    pub fn open(path: &Path, admit: impl Fn(usize) -> Result<L>) -> Result<Self> {
        Self::open_at(&TableLocation::File(path.to_path_buf()), true, admit)
    }

    /// Like [`Self::open`], but reads the table wherever `location` holds it, and skips the
    /// whole-file CRC pass when `verify_file_crc` is false. Callers pass false only for an
    /// immutable table this process has already fully verified.
    pub(crate) fn open_at(
        location: &TableLocation,
        verify_file_crc: bool,
        admit: impl Fn(usize) -> Result<L>,
    ) -> Result<Self> {
        let (mut file, _, footer, compression) = checked_file(location, verify_file_crc)?;
        let compression = compression_to_v2(compression);
        if !compression.is_available() {
            return Err(Error::InvalidFormat("SSTable codec unavailable".into()));
        }
        if footer.bloom_size > 0 {
            if footer.bloom_size < 8 {
                return Err(Error::InvalidFormat("SSTable bloom truncated".into()));
            }
            file.seek(SeekFrom::Start(footer.bloom_offset + 4))?;
            let mut n = [0; 4];
            file.read_exact(&mut n)?;
            if u32::from_le_bytes(n) != footer.bloom_size - 8 {
                return Err(Error::InvalidFormat("SSTable bloom length mismatch".into()));
            }
        }
        let size = footer.index_size as usize;
        let mut retained = admitted_bytes(size, &admit)?;
        let index = &mut retained.0;
        file.seek(SeekFrom::Start(footer.index_offset))?;
        file.read_exact(index)?;
        let mut pos = 0;
        let count = decode_u32(index, &mut pos)?;
        for _ in 0..count {
            let (off, n, first, last) = index_record(index, &mut pos)?;
            if first > last
                || n < 12
                || off < HEADER_SIZE as u64
                || off.checked_add(n.into()).is_none_or(|end| {
                    end > footer.index_offset
                        || (footer.bloom_size > 0 && end > footer.bloom_offset)
                })
            {
                return Err(Error::InvalidFormat("SSTable block range invalid".into()));
            }
        }
        if pos != size {
            return Err(Error::InvalidFormat("SSTable index trailing bytes".into()));
        }
        Ok(Self {
            source: AdmittedSource::Cold {
                file,
                index: retained.0,
                _index_lease: retained.1,
            },
            compression,
        })
    }

    /// Wrap a cached reader whose whole file this process has already verified.
    pub(crate) fn resident(reader: Arc<Mutex<SSTableReader>>) -> Result<Self> {
        let compression = {
            let guard = reader
                .lock()
                .map_err(|_| Error::InvalidFormat("SSTable reader lock poisoned".into()))?;
            let flag = (guard.header.flags & FLAG_COMPRESSION_MASK) >> 1;
            let zstd_level = ((guard.header.reserved >> 8) & 0x00FF) as i32;
            compression_to_v2(compression_from_flag(flag, zstd_level)?)
        };
        if !compression.is_available() {
            return Err(Error::InvalidFormat("SSTable codec unavailable".into()));
        }
        Ok(Self {
            source: AdmittedSource::Resident { reader },
            compression,
        })
    }

    /// Visit visible keys in ascending order, including tombstones. False stops the scan.
    pub fn visit_range<B>(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        ts: u64,
        admit: impl Fn(usize) -> Result<B>,
        visit: impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
    ) -> Result<()> {
        self.visit(start, end, false, ts, None, admit, visit)
    }

    /// Visit the first visible version of one key.
    pub fn visit_point<B>(
        &mut self,
        key: &[u8],
        ts: u64,
        admit: impl Fn(usize) -> Result<B>,
        visit: impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
    ) -> Result<()> {
        self.visit(key, None, true, ts, None, admit, visit)
    }

    /// [`Self::visit_range`] that may serve a resident reader's blocks from `pool`.
    pub(crate) fn visit_range_pooled<B>(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        ts: u64,
        pool: (&BufferPool, u64),
        admit: impl Fn(usize) -> Result<B>,
        visit: impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
    ) -> Result<()> {
        self.visit(start, end, false, ts, Some(pool), admit, visit)
    }

    /// [`Self::visit_point`] that may serve a resident reader's blocks from `pool`.
    pub(crate) fn visit_point_pooled<B>(
        &mut self,
        key: &[u8],
        ts: u64,
        pool: (&BufferPool, u64),
        admit: impl Fn(usize) -> Result<B>,
        visit: impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
    ) -> Result<()> {
        self.visit(key, None, true, ts, Some(pool), admit, visit)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit<B>(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        point: bool,
        ts: u64,
        pool: Option<(&BufferPool, u64)>,
        admit: impl Fn(usize) -> Result<B>,
        mut visit: impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
    ) -> Result<()> {
        let compression = self.compression;
        match &mut self.source {
            AdmittedSource::Cold { file, index, .. } => {
                let mut pos = 4;
                let mut previous_tail = None;
                while pos < index.len() {
                    let (off, n, first, last) = index_record(index, &mut pos)?;
                    if last < start {
                        continue;
                    }
                    if end.is_some_and(|e| first >= e) || (point && first > start) {
                        break;
                    }
                    let physical = read_admitted_block(file, off, n, &admit)?;
                    let (more, tail) = walk_admitted_block(
                        &physical.0,
                        compression,
                        AdmittedWalk {
                            start,
                            end,
                            point,
                            ts,
                            last,
                            previous_tail,
                        },
                        &admit,
                        &mut visit,
                    )?;
                    if !more {
                        break;
                    }
                    previous_tail = tail;
                }
            }
            AdmittedSource::Resident { reader } => {
                let mut guard = reader
                    .lock()
                    .map_err(|_| Error::InvalidFormat("SSTable reader lock poisoned".into()))?;
                let SSTableReader {
                    file,
                    index,
                    footer,
                    ..
                } = &mut *guard;
                let mut previous_tail = None;
                // Blocks are sorted by key, so start at the first block that can hold `start`.
                let first_block = index.partition_point(|b| b.last_key.as_slice() < start);
                for meta in &index[first_block..] {
                    let (off, n) = (meta.offset, meta.size);
                    let (first, last) = (meta.first_key.as_slice(), meta.last_key.as_slice());
                    if end.is_some_and(|e| first >= e) || (point && first > start) {
                        break;
                    }
                    if first > last
                        || n < 12
                        || off < HEADER_SIZE as u64
                        || off.checked_add(n.into()).is_none_or(|end| {
                            end > footer.index_offset
                                || (footer.bloom_size > 0 && end > footer.bloom_offset)
                        })
                    {
                        return Err(Error::InvalidFormat("SSTable block range invalid".into()));
                    }
                    let cached = pool.and_then(|(pool, file_id)| {
                        pool.get(&BlockId {
                            file_id,
                            block_offset: off,
                        })
                    });
                    let walk = AdmittedWalk {
                        start,
                        end,
                        point,
                        ts,
                        last,
                        previous_tail,
                    };
                    let (more, tail) = match cached {
                        // A pooled block was CRC-checked when it entered the pool; charge its
                        // size while it is borrowed.
                        Some(block) if block.as_slice().len() == n as usize => {
                            let _lease = admit(n as usize)?;
                            walk_admitted_block(
                                block.as_slice(),
                                compression,
                                walk,
                                &admit,
                                &mut visit,
                            )?
                        }
                        _ => {
                            let physical = read_admitted_block(file, off, n, &admit)?;
                            walk_admitted_block(&physical.0, compression, walk, &admit, &mut visit)?
                        }
                    };
                    if !more {
                        break;
                    }
                    previous_tail = tail;
                }
            }
        }
        Ok(())
    }
}

/// Position of one admitted visit within a table.
struct AdmittedWalk<'k> {
    start: &'k [u8],
    end: Option<&'k [u8]>,
    point: bool,
    ts: u64,
    /// The block's last key, carried over so a key's older versions in the next block are
    /// skipped.
    last: &'k [u8],
    previous_tail: Option<&'k [u8]>,
}

/// Read one block into an admitted buffer and check its CRC.
fn read_admitted_block<L>(
    file: &mut TableFile,
    off: u64,
    n: u32,
    admit: &impl Fn(usize) -> Result<L>,
) -> Result<(Vec<u8>, L)> {
    let mut physical = admitted_bytes(n as usize, admit)?;
    let block = &mut physical.0;
    file.seek(SeekFrom::Start(off))?;
    file.read_exact(block)?;
    #[cfg(test)]
    ADMITTED_BLOCK_READS.with(|c| c.set(c.get() + 1));
    let crc_pos = block.len() - 4;
    if crc32(&block[..crc_pos]) != u32::from_le_bytes(block[crc_pos..].try_into().unwrap()) {
        return Err(Error::ChecksumMismatch);
    }
    Ok(physical)
}

/// Decode one CRC-checked block and visit its visible entries. Returns whether the visit goes
/// on and the key to skip at the start of the next block.
fn walk_admitted_block<'k, B>(
    block: &[u8],
    compression: CompressionV2,
    walk: AdmittedWalk<'k>,
    admit: &impl Fn(usize) -> Result<B>,
    visit: &mut impl FnMut(&[u8], Option<&[u8]>, u64, u64) -> Result<bool>,
) -> Result<(bool, Option<&'k [u8]>)> {
    let AdmittedWalk {
        start,
        end,
        point,
        ts,
        last,
        previous_tail,
    } = walk;
    let crc_pos = block.len() - 4;
    #[cfg(not(any(feature = "compression-lz4", feature = "compression-zstd")))]
    let _ = admit;
    let mut head = 0;
    let count = decode_u32(block, &mut head)? as usize;
    let len = decode_u32(block, &mut head)? as usize;
    let input = &block[head..crc_pos];
    #[cfg(any(feature = "compression-lz4", feature = "compression-zstd"))]
    let mut decoded;
    let invalid = || Error::InvalidFormat("SSTable decompressed length or payload invalid".into());
    let payload = if compression == CompressionV2::None {
        if input.len() != len {
            return Err(invalid());
        }
        input
    } else {
        #[cfg(not(any(feature = "compression-lz4", feature = "compression-zstd")))]
        return Err(invalid());
        #[cfg(any(feature = "compression-lz4", feature = "compression-zstd"))]
        {
            decoded = admitted_bytes(len, &admit)?;
            let output = &mut decoded.0;
            let written: usize = match compression {
                #[cfg(feature = "compression-lz4")]
                CompressionV2::Lz4 => {
                    lz4::block::decompress_to_buffer(input, None, output).map_err(|_| invalid())?
                }
                #[cfg(feature = "compression-zstd")]
                CompressionV2::Zstd { .. } => {
                    zstd::bulk::decompress_to_buffer(input, &mut output[..])
                        .map_err(|_| invalid())?
                }
                _ => return Err(invalid()),
            };
            if written != len {
                return Err(invalid());
            }
            &output[..]
        }
    };
    let mut previous = previous_tail;
    let mut running = Ok(true);
    visit_entries(payload, count, |key, value, t, seq| {
        if !matches!(running, Ok(true))
            || t > ts
            || previous == Some(key)
            || key < start
            || end.is_some_and(|e| key >= e)
            || (point && key != start)
        {
            return;
        }
        previous = Some(key);
        running = visit(key, value, t, seq).map(|more| more && !point);
    })?;
    let more = running?;
    Ok((more, (previous == Some(last)).then_some(last)))
}

/// Reader for SSTable files.
pub struct SSTableReader {
    file: TableFile,
    header: SSTableHeader,
    footer: SSTableFooter,
    index: Vec<SSTableIndexEntry>,
    bloom: Option<BloomFilter>,
    compressor: Box<dyn Compressor>,
    /// Blocks are stored uncompressed, so a cached block can be decoded in place.
    uncompressed: bool,
}

impl SSTableReader {
    /// Open and validate an SSTable file.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_checked(path, true)
    }

    /// Like [`Self::open`], but skips the whole-file CRC pass when `verify_file_crc` is false.
    /// Callers pass false only for an immutable table this process has already fully verified.
    pub(crate) fn open_checked(path: &Path, verify_file_crc: bool) -> Result<Self> {
        Self::open_at(&TableLocation::File(path.to_path_buf()), verify_file_crc)
    }

    /// Like [`Self::open_checked`], but reads the table wherever `location` holds it.
    pub(crate) fn open_at(location: &TableLocation, verify_file_crc: bool) -> Result<Self> {
        let (mut file, header, footer, compression) = checked_file(location, verify_file_crc)?;
        let footer_bloom_present = footer.bloom_size > 0;
        let compressor = create_compressor(compression_to_v2(compression))
            .map_err(|e| Error::InvalidFormat(format!("SSTable compression unavailable: {e:?}")))?;

        // Load index block.
        file.seek(SeekFrom::Start(footer.index_offset))?;
        let mut index_bytes = vec![0u8; footer.index_size as usize];
        file.read_exact(&mut index_bytes)?;
        let index = decode_index(&index_bytes)?;

        // Load bloom filter if present.
        let bloom = if footer_bloom_present {
            file.seek(SeekFrom::Start(footer.bloom_offset))?;
            let mut bloom_bytes = vec![0u8; footer.bloom_size as usize];
            file.read_exact(&mut bloom_bytes)?;
            Some(BloomFilter::from_bytes(&bloom_bytes)?)
        } else {
            None
        };

        Ok(Self {
            file,
            header,
            footer,
            index,
            bloom,
            compressor,
            uncompressed: compression == CompressionType::None,
        })
    }

    /// Return the overall key range for this SSTable based on index entries.
    pub fn key_range(&self) -> Option<(Key, Key)> {
        let first = self.index.first()?.first_key.clone();
        let last = self.index.last()?.last_key.clone();
        Some((first, last))
    }

    /// Return the number of entries.
    pub fn entry_count(&self) -> u64 {
        self.header.entry_count
    }

    /// Minimum timestamp stored in this table.
    pub fn min_timestamp(&self) -> u64 {
        self.footer.min_timestamp
    }

    /// Maximum timestamp stored in this table.
    pub fn max_timestamp(&self) -> u64 {
        self.footer.max_timestamp
    }

    /// Get the latest visible entry for the key at `read_timestamp`.
    pub fn get(&mut self, key: &[u8], read_timestamp: u64) -> Result<Option<SSTableEntry>> {
        self.get_cached(None, None, 0, key, read_timestamp)
    }

    /// バッファプールを利用して `get` を行う。
    pub fn get_with_buffer_pool(
        &mut self,
        buffer_pool: &BufferPool,
        metrics: &LsmMetrics,
        file_id: u64,
        key: &[u8],
        read_timestamp: u64,
    ) -> Result<Option<SSTableEntry>> {
        self.get_cached(
            Some(buffer_pool),
            Some(metrics),
            file_id,
            key,
            read_timestamp,
        )
    }

    /// False only when the bloom filter proves the key is absent from this table.
    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        self.bloom
            .as_ref()
            .is_none_or(|bloom| bloom.may_contain(key))
    }

    fn get_cached(
        &mut self,
        buffer_pool: Option<&BufferPool>,
        metrics: Option<&LsmMetrics>,
        file_id: u64,
        key: &[u8],
        read_timestamp: u64,
    ) -> Result<Option<SSTableEntry>> {
        if let Some(bloom) = &self.bloom {
            if !bloom.may_contain(key) {
                return Ok(None);
            }
        }

        let mut left = 0usize;
        let mut right = self.index.len();
        while left < right {
            let mid = (left + right) / 2;
            if self.index[mid].last_key.as_slice() < key {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        if left >= self.index.len() {
            return Ok(None);
        }
        let mut idx = left;
        while idx < self.index.len() {
            let block_meta = &self.index[idx];
            if block_meta.first_key.as_slice() > key {
                break;
            }
            if key <= block_meta.last_key.as_slice() {
                let block = self.read_block_cached(buffer_pool, metrics, file_id, idx)?;
                let (entry_count, payload) = self.decompress_block_entries(block.as_slice())?;
                if let Some(found) =
                    find_in_encoded_entries(&payload, entry_count, key, read_timestamp)?
                {
                    return Ok(Some(found));
                }
            }
            idx += 1;
        }
        Ok(None)
    }

    /// Number of data blocks (compaction streams a table block by block).
    pub(crate) fn block_count(&self) -> usize {
        self.index.len()
    }

    /// Every stored version in block `idx`, in table order (key asc, timestamp desc, sequence
    /// desc). Bypasses the buffer pool so a compaction does not evict the read path's hot blocks;
    /// the block CRC is still checked.
    pub(crate) fn read_block_versions(&mut self, idx: usize) -> Result<Vec<SSTableEntry>> {
        let block = self.read_block_cached(None, None, 0, idx)?;
        self.decode_block_entries(block.as_slice())
    }

    fn read_block_cached(
        &mut self,
        buffer_pool: Option<&BufferPool>,
        metrics: Option<&LsmMetrics>,
        file_id: u64,
        idx: usize,
    ) -> Result<Arc<DataBlock>> {
        let entry = self
            .index
            .get(idx)
            .ok_or_else(|| Error::InvalidFormat("SSTable index out of bounds".into()))?;

        if let Some(pool) = buffer_pool {
            let id = BlockId {
                file_id,
                block_offset: entry.offset,
            };
            if let Some(hit) = pool.get(&id) {
                // Share the cached block instead of copying it on every hit.
                return Ok(hit);
            }
        }

        self.file.seek(SeekFrom::Start(entry.offset))?;
        let mut bytes = vec![0u8; entry.size as usize];
        self.file.read_exact(&mut bytes)?;
        if let Some(m) = metrics {
            m.add_sstable_read_bytes(bytes.len() as u64);
        }

        if bytes.len() < 4 + 4 {
            return Err(Error::InvalidFormat("SSTable block too small".into()));
        }
        let stored_crc = u32::from_le_bytes(
            bytes[bytes.len() - 4..]
                .try_into()
                .expect("fixed slice length"),
        );
        let computed_crc = crc32(&bytes[..bytes.len() - 4]);
        if stored_crc != computed_crc {
            return Err(Error::ChecksumMismatch);
        }

        let block = Arc::new(DataBlock::new(bytes));
        if let Some(pool) = buffer_pool {
            let id = BlockId {
                file_id,
                block_offset: entry.offset,
            };
            let _ = pool.put(id, Arc::clone(&block));
        }
        Ok(block)
    }

    fn decode_block_entries(&mut self, block: &[u8]) -> Result<Vec<SSTableEntry>> {
        let (entry_count, payload) = self.decompress_block_entries(block)?;
        decode_entries(&payload, entry_count)
    }

    fn decompress_block_entries<'b>(
        &mut self,
        block: &'b [u8],
    ) -> Result<(usize, std::borrow::Cow<'b, [u8]>)> {
        if block.len() < 4 + 4 + 4 {
            return Err(Error::InvalidFormat("SSTable block too small".into()));
        }
        let entry_count =
            u32::from_le_bytes(block[0..4].try_into().expect("fixed slice length")) as usize;
        let uncompressed_len =
            u32::from_le_bytes(block[4..8].try_into().expect("fixed slice length")) as usize;
        let payload = &block[8..block.len() - 4];
        if self.uncompressed {
            // The stored payload is already the encoded entries; decode it in place.
            return Ok((entry_count, std::borrow::Cow::Borrowed(payload)));
        }
        let decompressed = self
            .compressor
            .decompress(payload, uncompressed_len)
            .map_err(|e| Error::InvalidFormat(format!("SSTable decompression failed: {e:?}")))?;
        Ok((entry_count, std::borrow::Cow::Owned(decompressed)))
    }

    /// Scan keys with the given prefix, returning the latest visible version per key.
    ///
    /// Note: tombstones are returned as entries with `value == None`.
    pub fn scan_prefix(&mut self, prefix: &[u8], read_timestamp: u64) -> Result<Vec<SSTableEntry>> {
        self.scan_prefix_cached(None, None, 0, prefix, read_timestamp)
    }

    /// バッファプールを利用して `scan_prefix` を行う。
    pub fn scan_prefix_with_buffer_pool(
        &mut self,
        buffer_pool: &BufferPool,
        metrics: &LsmMetrics,
        file_id: u64,
        prefix: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<SSTableEntry>> {
        self.scan_prefix_cached(
            Some(buffer_pool),
            Some(metrics),
            file_id,
            prefix,
            read_timestamp,
        )
    }

    fn scan_prefix_cached(
        &mut self,
        buffer_pool: Option<&BufferPool>,
        metrics: Option<&LsmMetrics>,
        file_id: u64,
        prefix: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<SSTableEntry>> {
        let end = next_prefix(prefix);
        self.scan_range_cached(
            buffer_pool,
            metrics,
            file_id,
            prefix,
            end.as_deref().unwrap_or(&[]),
            read_timestamp,
        )
    }

    /// Scan keys in `[start, end)`, returning the latest visible version per key.
    ///
    /// Note: tombstones are returned as entries with `value == None`.
    pub fn scan_range(
        &mut self,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<SSTableEntry>> {
        self.scan_range_cached(None, None, 0, start, end, read_timestamp)
    }

    /// バッファプールを利用して `scan_range` を行う。
    pub fn scan_range_with_buffer_pool(
        &mut self,
        buffer_pool: &BufferPool,
        metrics: &LsmMetrics,
        file_id: u64,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<SSTableEntry>> {
        self.scan_range_cached(
            Some(buffer_pool),
            Some(metrics),
            file_id,
            start,
            end,
            read_timestamp,
        )
    }

    fn scan_range_cached(
        &mut self,
        buffer_pool: Option<&BufferPool>,
        metrics: Option<&LsmMetrics>,
        file_id: u64,
        start: &[u8],
        end: &[u8],
        read_timestamp: u64,
    ) -> Result<Vec<SSTableEntry>> {
        let mut out: Vec<SSTableEntry> = Vec::new();
        // Blocks are sorted by key: skip every block that ends before `start` by binary search
        // instead of walking the index from block 0.
        let first = self
            .index
            .partition_point(|meta| meta.last_key.as_slice() < start);
        for block_idx in first..self.index.len() {
            if !end.is_empty() && self.index[block_idx].first_key.as_slice() >= end {
                break;
            }
            let block = self.read_block_cached(buffer_pool, metrics, file_id, block_idx)?;
            let (entry_count, payload) = self.decompress_block_entries(block.as_slice())?;
            // Borrow each entry and own only the selected ones; the whole block is still
            // validated (count and truncation) as every other read path does.
            let mut past_end = false;
            visit_entries(&payload, entry_count, |key, value, timestamp, sequence| {
                if past_end || key < start {
                    return;
                }
                if !end.is_empty() && key >= end {
                    past_end = true;
                    return;
                }
                if timestamp > read_timestamp {
                    return;
                }
                // Versions of one key are stored newest first: keep the first visible one.
                if out.last().is_some_and(|last| last.key.as_slice() == key) {
                    return;
                }
                out.push(SSTableEntry {
                    key: key.to_vec(),
                    value: value.map(<[u8]>::to_vec),
                    timestamp,
                    sequence,
                });
            })?;
            if past_end {
                break;
            }
        }
        Ok(out)
    }
}

/// Incremental, snapshot-bounded reader for one SSTable.
///
/// The cursor owns its `SSTableReader` and retains at most one decoded on-disk block.  It is
/// intentionally separate from the legacy `scan_*` helpers above, which return a complete
/// `Vec` for compatibility callers.  Owned sessions advance this cursor one key at a time.
pub struct SSTableCursor {
    reader: Arc<Mutex<SSTableReader>>,
    block_count: usize,
    file_id: u64,
    read_timestamp: u64,
    start: Key,
    end: Option<Key>,
    next_block: usize,
    entries: Vec<SSTableEntry>,
    entry_index: usize,
    last_user_key: Option<Key>,
    exhausted: bool,
}

impl SSTableCursor {
    /// Open a cursor over `[start, end)` at `read_timestamp`.
    pub fn open(
        path: &Path,
        file_id: u64,
        start: Key,
        end: Option<Key>,
        read_timestamp: u64,
    ) -> Result<Self> {
        let reader = SSTableReader::open(path)?;
        Self::open_shared(
            Arc::new(Mutex::new(reader)),
            file_id,
            start,
            end,
            read_timestamp,
        )
    }

    /// Open a cursor over `[start, end)` on an already-validated, shared reader.
    ///
    /// The reader is locked only while a block is read and decoded, so several cursors and point
    /// lookups can share one open file.
    pub fn open_shared(
        reader: Arc<Mutex<SSTableReader>>,
        file_id: u64,
        start: Key,
        end: Option<Key>,
        read_timestamp: u64,
    ) -> Result<Self> {
        let (next_block, block_count) = {
            let guard = reader
                .lock()
                .map_err(|_| Error::InvalidFormat("SSTable reader lock poisoned".into()))?;
            // First block whose last key is not below `start`.
            let next_block = guard
                .index
                .partition_point(|block| block.last_key.as_slice() < start.as_slice());
            (next_block, guard.index.len())
        };
        Ok(Self {
            reader,
            block_count,
            file_id,
            read_timestamp,
            start,
            end,
            next_block,
            entries: Vec::new(),
            entry_index: 0,
            last_user_key: None,
            exhausted: false,
        })
    }

    /// Return one visible entry, decoding only the current bounded SSTable block as needed.
    pub fn next_entry(
        &mut self,
        buffer_pool: &BufferPool,
        metrics: &LsmMetrics,
    ) -> Result<Option<SSTableEntry>> {
        if self.exhausted {
            return Ok(None);
        }

        loop {
            if self.entry_index == self.entries.len() {
                if self.next_block == self.block_count {
                    self.exhausted = true;
                    return Ok(None);
                }
                let mut reader = self
                    .reader
                    .lock()
                    .map_err(|_| Error::InvalidFormat("SSTable reader lock poisoned".into()))?;
                let block = reader.read_block_cached(
                    Some(buffer_pool),
                    Some(metrics),
                    self.file_id,
                    self.next_block,
                )?;
                self.entries = reader.decode_block_entries(block.as_slice())?;
                drop(reader);
                self.entry_index = 0;
                self.next_block += 1;
            }

            let entry = self.entries[self.entry_index].clone();
            self.entry_index += 1;
            if entry.key < self.start {
                continue;
            }
            if self.end.as_ref().is_some_and(|end| entry.key >= *end) {
                self.exhausted = true;
                return Ok(None);
            }
            if self.last_user_key.as_ref() == Some(&entry.key) {
                continue;
            }
            if entry.timestamp > self.read_timestamp {
                continue;
            }
            self.last_user_key = Some(entry.key.clone());
            return Ok(Some(entry));
        }
    }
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

fn decode_entries(bytes: &[u8], expected_count: usize) -> Result<Vec<SSTableEntry>> {
    let mut out = Vec::with_capacity(expected_count);
    visit_entries(bytes, expected_count, |key, value, timestamp, sequence| {
        out.push(SSTableEntry {
            key: key.to_vec(),
            value: value.map(<[u8]>::to_vec),
            timestamp,
            sequence,
        });
    })?;
    Ok(out)
}

/// Validate the entire decompressed block while borrowing its keys/values. Point
/// lookups need to own only the selected entry; even after a match, malformed
/// trailing entries and count mismatches must still be reported.
fn visit_entries<'a>(
    bytes: &'a [u8],
    expected_count: usize,
    mut visit: impl FnMut(&'a [u8], Option<&'a [u8]>, u64, u64),
) -> Result<()> {
    let mut cursor = 0usize;
    let mut count = 0usize;
    while cursor < bytes.len() {
        if bytes.len() - cursor < 1 + 8 + 8 + 4 + 4 {
            return Err(Error::InvalidFormat("SSTable entry truncated".into()));
        }
        let entry_type = SSTableEntryType::try_from(bytes[cursor])?;
        cursor += 1;
        let timestamp = u64::from_le_bytes(
            bytes[cursor..cursor + 8]
                .try_into()
                .expect("fixed slice length"),
        );
        cursor += 8;
        let sequence = u64::from_le_bytes(
            bytes[cursor..cursor + 8]
                .try_into()
                .expect("fixed slice length"),
        );
        cursor += 8;
        let key_len = u32::from_le_bytes(
            bytes[cursor..cursor + 4]
                .try_into()
                .expect("fixed slice length"),
        ) as usize;
        cursor += 4;
        let value_len = u32::from_le_bytes(
            bytes[cursor..cursor + 4]
                .try_into()
                .expect("fixed slice length"),
        ) as usize;
        cursor += 4;
        let remaining = bytes.len() - cursor;
        if key_len > remaining || value_len > remaining - key_len {
            return Err(Error::InvalidFormat("SSTable entry truncated (kv)".into()));
        }
        let key = &bytes[cursor..cursor + key_len];
        cursor += key_len;
        let value = match entry_type {
            SSTableEntryType::Put => Some(&bytes[cursor..cursor + value_len]),
            SSTableEntryType::Delete => None,
        };
        cursor += value_len;
        visit(key, value, timestamp, sequence);
        count += 1;
    }
    if count != expected_count {
        return Err(Error::InvalidFormat("SSTable entry count mismatch".into()));
    }
    Ok(())
}

fn find_in_encoded_entries(
    bytes: &[u8],
    expected_count: usize,
    key: &[u8],
    read_timestamp: u64,
) -> Result<Option<SSTableEntry>> {
    let mut found = None;
    let mut search_done = false;
    visit_entries(
        bytes,
        expected_count,
        |entry_key, value, timestamp, sequence| {
            if search_done {
                return;
            }
            match entry_key.cmp(key) {
                CmpOrdering::Less => {}
                CmpOrdering::Greater => search_done = true,
                CmpOrdering::Equal => {
                    if timestamp <= read_timestamp {
                        found = Some(SSTableEntry {
                            key: entry_key.to_vec(),
                            value: value.map(<[u8]>::to_vec),
                            timestamp,
                            sequence,
                        });
                        search_done = true;
                    }
                }
            }
        },
    )?;
    Ok(found)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn point_fixture(
        path: &Path,
        entries: &[SSTableEntry],
        compression: CompressionType,
        block_size: usize,
    ) -> SSTableReader {
        let mut writer = SSTableWriter::create(
            path,
            SSTableConfig {
                compression,
                block_size,
                enable_bloom_filter: false,
                ..Default::default()
            },
        )
        .unwrap();
        for entry in entries {
            writer.append(entry.clone()).unwrap();
        }
        writer.finish().unwrap();
        SSTableReader::open(path).unwrap()
    }

    #[test]
    fn admitted_visits_and_capacity_edges() {
        use std::cell::Cell;
        struct Charge<'a>(&'a Cell<usize>, usize);
        impl Drop for Charge<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() - self.1)
            }
        }
        for codec in [
            CompressionType::None,
            #[cfg(feature = "compression-lz4")]
            CompressionType::Lz4,
            #[cfg(feature = "compression-zstd")]
            CompressionType::Zstd { level: 1 },
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("cold.sst");
            let entries = (0u32..4096)
                .map(|i| SSTableEntry {
                    key: i.to_be_bytes().to_vec(),
                    value: Some(if i == 0 { vec![9; 4096] } else { vec![1] }),
                    timestamp: 5,
                    sequence: 1,
                })
                .collect::<Vec<_>>();
            drop(point_fixture(&path, &entries, codec, 256));
            let used = Cell::new(0usize);
            let limit = Cell::new(usize::MAX);
            let peak = Cell::new(0usize);
            let admit = |n| {
                let next = used.get().checked_add(n).unwrap();
                if next > limit.get() {
                    return Err(Error::InvalidFormat("test capacity exceeded".into()));
                }
                used.set(next);
                peak.set(peak.get().max(next));
                Ok(Charge(&used, n))
            };
            limit.set(0);
            let count = || ADMITTED_ALLOCATIONS.with(|c| c.get());
            let before = count();
            assert!(AdmittedSSTableReader::open(&path, admit).is_err());
            assert_eq!(before, count());
            limit.set(usize::MAX);
            let mut r = AdmittedSSTableReader::open(&path, admit).unwrap();
            let retained = used.get();
            let first = 0u32.to_be_bytes();
            let mut calls = 0;
            r.visit_range(&first, None, 5, admit, |k, _, _, _| {
                assert_eq!(k, first);
                calls += 1;
                Ok(false)
            })
            .unwrap();
            assert_eq!(calls, 1);
            let b = peak.get();
            assert!(b >= retained + 4096);
            for cap in [b - 1, b, b + 1] {
                limit.set(cap);
                let mut hits = 0;
                let result = r.visit_point(&first, 5, admit, |_, v, _, _| {
                    assert_eq!(v.unwrap().len(), 4096);
                    hits += 1;
                    Ok(true)
                });
                assert_eq!(result.is_ok(), cap >= b);
                assert_eq!(hits, usize::from(cap >= b));
                assert_eq!(used.get(), retained);
            }
            drop(r);
            assert_eq!(used.get(), 0);
        }
    }

    #[test]
    fn admitted_corrupt_length_crc_and_index_bounds() {
        for codec in [
            CompressionType::None,
            #[cfg(feature = "compression-lz4")]
            CompressionType::Lz4,
            #[cfg(feature = "compression-zstd")]
            CompressionType::Zstd { level: 1 },
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("bad.sst");
            let original = point_fixture(
                &path,
                &[SSTableEntry {
                    key: b"a".to_vec(),
                    value: Some(vec![3; 64]),
                    timestamp: 2,
                    sequence: 1,
                }],
                codec,
                256,
            );
            let begin = original.index[0].offset as usize;
            let crc_pos = begin + original.index[0].size as usize - 4;
            let index = original.footer.index_offset as usize;
            drop(original);
            let good = std::fs::read(&path).unwrap();
            let mut r = AdmittedSSTableReader::open(&path, |_| Ok(())).unwrap();
            let probe = |r: &mut AdmittedSSTableReader<()>| {
                r.visit_point(b"a", 2, |_| Ok(()), |_, _, _, _| Ok(false))
            };
            let mut bad = good.clone();
            bad[begin + 4..begin + 8].copy_from_slice(&1u32.to_le_bytes());
            std::fs::write(&path, &bad).unwrap();
            assert!(matches!(probe(&mut r), Err(Error::ChecksumMismatch)));
            let crc = crc32(&bad[begin..crc_pos]);
            bad[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
            std::fs::write(&path, &bad).unwrap();
            assert!(matches!(probe(&mut r), Err(Error::InvalidFormat(_))));
            std::fs::write(&path, &good).unwrap();
            probe(&mut r).unwrap();
            let mut bad = good;
            bad[index + 4..index + 12].copy_from_slice(&u64::MAX.to_le_bytes());
            let footer_start = bad.len() - FOOTER_SIZE;
            let mut footer =
                SSTableFooter::from_bytes(bad[footer_start..].try_into().unwrap()).unwrap();
            footer.file_crc32 = crc32(&bad[..footer_start]);
            bad[footer_start..].copy_from_slice(&footer.to_bytes());
            std::fs::write(&path, bad).unwrap();
            assert!(matches!(
                AdmittedSSTableReader::open(&path, |_| Ok(())),
                Err(Error::InvalidFormat(_))
            ));
        }
    }

    fn check_point_versions(compression: CompressionType) {
        let entries = vec![
            SSTableEntry {
                key: b"a".to_vec(),
                value: None,
                timestamp: 3,
                sequence: 2,
            },
            SSTableEntry {
                key: b"a".to_vec(),
                value: Some(b"tie".to_vec()),
                timestamp: 3,
                sequence: 1,
            },
            SSTableEntry {
                key: b"a".to_vec(),
                value: Some(b"old".to_vec()),
                timestamp: 1,
                sequence: 1,
            },
            SSTableEntry {
                key: b"c".to_vec(),
                value: Some(Vec::new()),
                timestamp: 2,
                sequence: 1,
            },
        ];
        let dir = tempdir().unwrap();
        for block_size in [64, 256] {
            let mut reader = point_fixture(
                &dir.path().join("point.sst"),
                &entries,
                compression,
                block_size,
            );
            let pool = BufferPool::new(crate::lsm::buffer_pool::BufferPoolConfig::default());
            let metrics = LsmMetrics::default();
            for key in [b"".as_slice(), b"a", b"b", b"c", b"d"] {
                for timestamp in 0..=4 {
                    let expected = entries
                        .iter()
                        .find(|entry| entry.key == key && entry.timestamp <= timestamp)
                        .cloned();
                    assert_eq!(reader.get(key, timestamp).unwrap(), expected);
                    assert_eq!(
                        reader
                            .get_with_buffer_pool(&pool, &metrics, 1, key, timestamp)
                            .unwrap(),
                        expected
                    );
                }
            }
            assert!(pool.stats().hits > 0);
        }
    }

    #[test]
    fn sstable_point_versions_none() {
        check_point_versions(CompressionType::None);
    }

    #[cfg(feature = "compression-lz4")]
    #[test]
    fn sstable_point_versions_lz4() {
        check_point_versions(CompressionType::Lz4);
    }

    #[cfg(feature = "compression-zstd")]
    #[test]
    fn sstable_point_versions_zstd() {
        check_point_versions(CompressionType::Zstd { level: 1 });
    }

    #[test]
    fn sstable_point_rejects_malformed_tail_after_matching_entry() {
        // The first entry matches, but every encoding error later in the same block must surface.
        let dir = tempdir().unwrap();
        let entries = vec![
            SSTableEntry {
                key: b"a".to_vec(),
                value: Some(b"v".to_vec()),
                timestamp: 1,
                sequence: 1,
            },
            SSTableEntry {
                key: b"z".to_vec(),
                value: None,
                timestamp: 1,
                sequence: 1,
            },
        ];
        let mut reader = point_fixture(
            &dir.path().join("tail.sst"),
            &entries,
            CompressionType::None,
            256,
        );
        let original = reader
            .read_block_cached(None, None, 0, 0)
            .unwrap()
            .as_slice()
            .to_vec();
        let second = 8 + 25 + 1 + 1;
        for case in 0..6 {
            let mut block = original.clone();
            match case {
                0 => block[second] = 255,
                1 => block.truncate(second + 4 + 4), // truncated fixed entry fields
                2 => block[second + 17..second + 21].copy_from_slice(&u32::MAX.to_le_bytes()),
                3 => block[0..4].copy_from_slice(&3_u32.to_le_bytes()),
                4 => {
                    block.insert(block.len() - 4, 0);
                } // trailing incomplete entry
                5 => block[0..4].copy_from_slice(&1_u32.to_le_bytes()),
                _ => unreachable!(),
            }
            // Correct envelope checksums/length: this test targets entry validation, not CRC rejection.
            let len = block.len();
            block[4..8].copy_from_slice(&((len - 12) as u32).to_le_bytes());
            let checksum = crc32(&block[..len - 4]);
            block[len - 4..].copy_from_slice(&checksum.to_le_bytes());
            let pool = BufferPool::new(crate::lsm::buffer_pool::BufferPoolConfig::default());
            assert!(pool.put(
                BlockId {
                    file_id: 1,
                    block_offset: reader.index[0].offset,
                },
                Arc::new(DataBlock::new(block)),
            ));
            for timestamp in [0, 1] {
                assert!(
                    matches!(
                        reader.get_with_buffer_pool(
                            &pool,
                            &LsmMetrics::default(),
                            1,
                            b"a",
                            timestamp
                        ),
                        Err(Error::InvalidFormat(_))
                    ),
                    "case {case}, timestamp {timestamp}"
                );
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(24))]
        #[test]
        fn sstable_point_matches_small_version_model(rows in proptest::collection::vec((0u8..4, 0u64..4, proptest::option::of(proptest::collection::vec(proptest::num::u8::ANY, 0..4))), 1..7), timestamp in 0u64..5) {
            let mut entries: Vec<_> = rows.into_iter().enumerate().map(|(i,(key,timestamp,value))| SSTableEntry { key: vec![key], value, timestamp, sequence: i as u64 }).collect();
            entries.sort_by(|a,b| a.key.cmp(&b.key).then(b.timestamp.cmp(&a.timestamp)).then(b.sequence.cmp(&a.sequence)));
            let dir = tempdir().unwrap();
            let mut reader = point_fixture(&dir.path().join("model.sst"), &entries, CompressionType::None, 64);
            for key in 0..5 {
                let expected = entries.iter().find(|e| e.key == [key] && e.timestamp <= timestamp).cloned();
                proptest::prop_assert_eq!(reader.get(&[key], timestamp).unwrap(), expected);
            }
        }
    }

    #[test]
    fn sstable_header_footer_roundtrip() {
        let h = SSTableHeader {
            version: SST_VERSION,
            flags: 3,
            block_count: 10,
            entry_count: 99,
            min_key_len: 1,
            max_key_len: 7,
            reserved: 0xABCD,
        };
        let bytes = h.to_bytes();
        let d = SSTableHeader::from_bytes(&bytes).unwrap();
        assert_eq!(d, h);

        let f = SSTableFooter {
            index_offset: 123,
            index_size: 456,
            bloom_offset: 0,
            bloom_size: 0,
            min_timestamp: 10,
            max_timestamp: 20,
            file_crc32: 0xDEADBEEF,
        };
        let bytes = f.to_bytes();
        let d = SSTableFooter::from_bytes(&bytes).unwrap();
        assert_eq!(d, f);
    }

    #[test]
    fn sstable_writer_creates_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t.sst");
        let config = SSTableConfig {
            enable_bloom_filter: false,
            compression: CompressionType::None,
            ..Default::default()
        };
        let writer = SSTableWriter::create(&path, config).unwrap();
        drop(writer);
    }

    #[test]
    fn sstable_writer_reader_roundtrip_get_versions() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t2.sst");
        let config = SSTableConfig {
            enable_bloom_filter: true,
            compression: CompressionType::None,
            block_size: 256,
            ..Default::default()
        };

        let mut w = SSTableWriter::create(&path, config).unwrap();
        w.append(SSTableEntry {
            key: b"a".to_vec(),
            value: Some(b"v2".to_vec()),
            timestamp: 20,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"a".to_vec(),
            value: Some(b"v1".to_vec()),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"b".to_vec(),
            value: None,
            timestamp: 15,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"c".to_vec(),
            value: Some(Vec::new()),
            timestamp: 7,
            sequence: 1,
        })
        .unwrap();
        w.finish().unwrap();

        let mut r = SSTableReader::open(&path).unwrap();
        assert_eq!(r.get(b"a", 9).unwrap(), None);
        assert_eq!(
            r.get(b"a", 10).unwrap().unwrap().value.unwrap(),
            b"v1".to_vec()
        );
        assert_eq!(
            r.get(b"a", 20).unwrap().unwrap().value.unwrap(),
            b"v2".to_vec()
        );
        assert!(r.get(b"b", 99).unwrap().unwrap().value.is_none());
        assert_eq!(
            r.get(b"c", 99).unwrap().unwrap().value.unwrap(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn sstable_get_handles_versions_split_across_blocks() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t3.sst");
        let config = SSTableConfig {
            enable_bloom_filter: false,
            compression: CompressionType::None,
            block_size: 128,
            ..Default::default()
        };
        let mut w = SSTableWriter::create(&path, config).unwrap();
        w.append(SSTableEntry {
            key: b"k".to_vec(),
            value: Some(vec![0xAA; 64]),
            timestamp: 20,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"k".to_vec(),
            value: Some(vec![0xBB; 64]),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.finish().unwrap();

        let mut r = SSTableReader::open(&path).unwrap();
        assert_eq!(r.get(b"k", 15).unwrap().unwrap().timestamp, 10);
        assert_eq!(r.get(b"k", 25).unwrap().unwrap().timestamp, 20);
    }

    #[test]
    fn sstable_scan_prefix_returns_latest_visible_per_key_in_reopen() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("scan_prefix.sst");
        let config = SSTableConfig {
            enable_bloom_filter: true,
            compression: CompressionType::None,
            block_size: 256,
            ..Default::default()
        };

        {
            let mut w = SSTableWriter::create(&path, config).unwrap();
            w.append(SSTableEntry {
                key: b"p:a".to_vec(),
                value: Some(b"v2".to_vec()),
                timestamp: 20,
                sequence: 1,
            })
            .unwrap();
            w.append(SSTableEntry {
                key: b"p:a".to_vec(),
                value: Some(b"v1".to_vec()),
                timestamp: 10,
                sequence: 1,
            })
            .unwrap();
            w.append(SSTableEntry {
                key: b"p:b".to_vec(),
                value: Some(b"x".to_vec()),
                timestamp: 15,
                sequence: 1,
            })
            .unwrap();
            w.append(SSTableEntry {
                key: b"p:c".to_vec(),
                value: None,
                timestamp: 12,
                sequence: 1,
            })
            .unwrap();
            w.append(SSTableEntry {
                key: b"q:z".to_vec(),
                value: Some(b"no".to_vec()),
                timestamp: 99,
                sequence: 1,
            })
            .unwrap();
            w.finish().unwrap();
        }

        // reopen して scan できること
        let mut r = SSTableReader::open(&path).unwrap();
        let got = r.scan_prefix(b"p:", 20).unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].key, b"p:a".to_vec());
        assert_eq!(got[0].value.as_deref(), Some(b"v2".as_slice()));
        assert_eq!(got[1].key, b"p:b".to_vec());
        assert_eq!(got[2].key, b"p:c".to_vec());
        assert!(got[2].value.is_none());

        // read_timestamp により、見える版が変わる
        let got = r.scan_prefix(b"p:", 15).unwrap();
        assert_eq!(got[0].key, b"p:a".to_vec());
        assert_eq!(got[0].value.as_deref(), Some(b"v1".as_slice()));
    }

    #[test]
    fn sstable_scan_range_is_end_exclusive() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("scan_range.sst");
        let config = SSTableConfig {
            enable_bloom_filter: false,
            compression: CompressionType::None,
            block_size: 256,
            ..Default::default()
        };

        let mut w = SSTableWriter::create(&path, config).unwrap();
        w.append(SSTableEntry {
            key: b"a".to_vec(),
            value: Some(b"1".to_vec()),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"b".to_vec(),
            value: Some(b"2".to_vec()),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"c".to_vec(),
            value: Some(b"3".to_vec()),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.append(SSTableEntry {
            key: b"d".to_vec(),
            value: Some(b"4".to_vec()),
            timestamp: 10,
            sequence: 1,
        })
        .unwrap();
        w.finish().unwrap();

        let mut r = SSTableReader::open(&path).unwrap();
        let got = r.scan_range(b"b", b"d", 100).unwrap();
        let keys: Vec<_> = got.into_iter().map(|e| e.key).collect();
        assert_eq!(keys, vec![b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn next_prefix_handles_all_ff() {
        assert_eq!(next_prefix(b""), None);
        assert_eq!(next_prefix(&[0x00]), Some(vec![0x01]));
        assert_eq!(next_prefix(&[0x01, 0x02]), Some(vec![0x01, 0x03]));
        assert_eq!(next_prefix(&[0x01, 0xFF]), Some(vec![0x02]));
        assert_eq!(next_prefix(&[0xFF]), None);
        assert_eq!(next_prefix(&[0xFF, 0xFF]), None);
    }
}
