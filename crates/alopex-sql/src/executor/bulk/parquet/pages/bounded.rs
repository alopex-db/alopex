use super::super::wire_schema as parquet_wire;

use std::cell::Cell;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::wire::{encoding, page_metadata, statistics};
use brotli_decompressor::{
    Allocator, BrotliDecompressStream, BrotliResult, BrotliState, HuffmanCode, SliceWrapper,
    StandardAlloc,
};
use bytes::Bytes;
use parquet::basic::{Compression, Type};
use parquet::column::page::{Page, PageMetadata, PageReader};
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet_wire::TSerializable;
use parquet_wire::format::{PageHeader, PageType};
use thrift::protocol::TCompactInputProtocol;

use super::super::preflight;

fn invalid() -> ParquetError {
    ParquetError::General("invalid parquet page declaration".into())
}

fn nonnegative(value: i32) -> Result<usize> {
    usize::try_from(value).map_err(|_| invalid())
}

fn validate_page_header_type(header: &PageHeader) -> Result<()> {
    let present = (
        header.data_page_header.is_some(),
        header.index_page_header.is_some(),
        header.dictionary_page_header.is_some(),
        header.data_page_header_v2.is_some(),
    );
    let valid = match header.type_ {
        PageType::DATA_PAGE => present == (true, false, false, false),
        PageType::INDEX_PAGE => matches!(present, (false, _, false, false)),
        PageType::DICTIONARY_PAGE => present == (false, false, true, false),
        PageType::DATA_PAGE_V2 => present == (false, false, false, true),
        _ => false,
    };
    if !valid {
        return Err(invalid());
    }
    Ok(())
}

fn payload_layout(
    header: &PageHeader,
    compressed_size: usize,
    output_size: usize,
) -> Result<(usize, bool)> {
    validate_page_header_type(header)?;
    let (offset, is_compressed) = match header.type_ {
        PageType::DATA_PAGE_V2 => {
            let v2 = header.data_page_header_v2.as_ref().ok_or_else(invalid)?;
            let offset = nonnegative(v2.definition_levels_byte_length)?
                .checked_add(nonnegative(v2.repetition_levels_byte_length)?)
                .ok_or_else(invalid)?;
            (offset, v2.is_compressed.unwrap_or(true))
        }
        PageType::DATA_PAGE | PageType::DICTIONARY_PAGE => (0, true),
        _ => return Err(invalid()),
    };
    if offset > compressed_size || offset > output_size {
        return Err(invalid());
    }
    if !is_compressed && compressed_size != output_size {
        return Err(invalid());
    }
    Ok((offset, is_compressed))
}

struct ScratchReservation<'a> {
    reserved: &'a AtomicU64,
    bytes: Cell<u64>,
}

impl<'a> ScratchReservation<'a> {
    fn new(reserved: &'a AtomicU64, bytes: u64, limit: u64, codec: &str) -> Result<Self> {
        #[allow(deprecated, reason = "Release builds use Rust 1.90; try_update requires 1.95")]
        reserved
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&used| used <= limit)
            })
            .map_err(|_| {
                ParquetError::External(Box::new(crate::executor::ExecutorError::ResourceExhausted {
                    message: format!("READ_PARQUET {codec} workspace requires {bytes} additional bytes (limit {limit})"),
                }))
            })?;
        Ok(Self {
            reserved,
            bytes: Cell::new(bytes),
        })
    }
}

impl Drop for ScratchReservation<'_> {
    fn drop(&mut self) {
        self.reserved.fetch_sub(self.bytes.get(), Ordering::Relaxed);
    }
}

fn decode_zstd(input: &[u8], output: &mut [u8], limit: u64, reserved: &AtomicU64) -> Result<()> {
    use zstd::zstd_safe::zstd_sys;

    #[repr(C, align(8))]
    #[derive(Clone)]
    struct Word {
        _bytes: [u8; 8],
    }

    // SAFETY: This query has no arguments and allocates no context.
    let bytes = unsafe { zstd_sys::ZSTD_estimateDCtxSize() };
    let words = bytes.checked_add(7).ok_or_else(invalid)? / 8;
    let bytes = words
        .checked_mul(8)
        .filter(|&bytes| bytes != 0)
        .ok_or_else(invalid)?;
    let _reservation = ScratchReservation::new(reserved, bytes as u64, limit, "ZSTD")?;
    let mut workspace = vec![Word { _bytes: [0; 8] }; words];
    // SAFETY: The 8-byte-aligned workspace stays live and fixed through both C calls.
    // The static context never mallocs or resizes, and is not passed to freeDCtx.
    let valid = unsafe {
        let context = zstd_sys::ZSTD_initStaticDCtx(workspace.as_mut_ptr().cast(), bytes);
        !context.is_null() && {
            let decoded = zstd_sys::ZSTD_decompressDCtx(
                context,
                output.as_mut_ptr().cast(),
                output.len(),
                input.as_ptr().cast(),
                input.len(),
            );
            zstd_sys::ZSTD_isError(decoded) == 0 && decoded == output.len()
        }
    };
    if !valid {
        return Err(invalid());
    }
    Ok(())
}

struct BrotliAllocation<'a> {
    inner: StandardAlloc,
    limit: u64,
    reserved: &'a AtomicU64,
    pre_reserved: &'a Cell<u64>,
    rejected: &'a Cell<Option<usize>>,
}

impl<T> Allocator<T> for BrotliAllocation<'_>
where
    StandardAlloc: Allocator<T>,
{
    type AllocatedMemory = <StandardAlloc as Allocator<T>>::AllocatedMemory;

    fn alloc_cell(&mut self, count: usize) -> Self::AllocatedMemory {
        if self.rejected.get().is_none() {
            let bytes = count.checked_mul(std::mem::size_of::<T>());
            if let Some(bytes) = bytes.filter(|&bytes| bytes as u64 <= self.limit) {
                let prepaid = self.pre_reserved.get().min(bytes as u64);
                let additional = bytes as u64 - prepaid;
                #[allow(
                    deprecated,
                    reason = "Release builds use Rust 1.90; try_update requires 1.95"
                )]
                match self
                    .reserved
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                        used.checked_add(additional)
                            .filter(|&used| used <= self.limit)
                    }) {
                    Ok(_) => {
                        self.pre_reserved.set(self.pre_reserved.get() - prepaid);
                        return <StandardAlloc as Allocator<T>>::alloc_cell(&mut self.inner, count);
                    }
                    Err(used) => self.rejected.set(Some(
                        usize::try_from(used.saturating_add(additional)).unwrap_or(usize::MAX),
                    )),
                }
            } else {
                self.rejected.set(Some(bytes.unwrap_or(usize::MAX)));
            }
        }
        // All three allocators stay rejected so dependent tables cannot outlive a failed request.
        <StandardAlloc as Allocator<T>>::alloc_cell(&mut self.inner, 0)
    }

    fn free_cell(&mut self, memory: Self::AllocatedMemory) {
        let bytes = std::mem::size_of_val(memory.slice());
        <StandardAlloc as Allocator<T>>::free_cell(&mut self.inner, memory);
        self.reserved.fetch_sub(bytes as u64, Ordering::Relaxed);
    }
}

fn brotli_budget_error(bytes: usize, limit: u64) -> ParquetError {
    ParquetError::External(Box::new(
        crate::executor::ExecutorError::ResourceExhausted {
            message: format!("READ_PARQUET Brotli requires {bytes} bytes (limit {limit})"),
        },
    ))
}

fn decode_brotli(input: &[u8], output: &mut [u8], limit: u64, reserved: &AtomicU64) -> Result<()> {
    // Brotli 4.0.3's largest fixed Huffman request is 3 * 1080 slots.
    let minimum = 3 * 1080 * std::mem::size_of::<HuffmanCode>();
    if minimum as u64 > limit {
        return Err(brotli_budget_error(minimum, limit));
    }
    // Fixed tables include an unchecked allocation; reserve all three before entering the decoder.
    let fixed = ScratchReservation::new(
        reserved,
        ((1080 + 3240 + 3240) * std::mem::size_of::<HuffmanCode>()) as u64,
        limit,
        "Brotli",
    )?;
    let zero = Cell::new(0);
    let rejected = Cell::new(None);
    let allocator = || BrotliAllocation {
        inner: StandardAlloc::default(),
        limit,
        reserved,
        pre_reserved: &zero,
        rejected: &rejected,
    };
    let mut huffman = allocator();
    huffman.pre_reserved = &fixed.bytes;
    let mut state = BrotliState::new(allocator(), allocator(), huffman);
    let mut available_in = input.len();
    let mut available_out = output.len();
    let mut input_offset = 0;
    let mut output_offset = 0;
    let mut total_out = 0;
    // Full input lets the decoder shrink the ringbuffer for small final blocks.
    let result = BrotliDecompressStream(
        &mut available_in,
        &mut input_offset,
        input,
        &mut available_out,
        &mut output_offset,
        output,
        &mut total_out,
        &mut state,
    );
    if let Some(bytes) = rejected.get() {
        return Err(brotli_budget_error(bytes, limit));
    }
    if !matches!(result, BrotliResult::ResultSuccess) || output_offset != output.len() {
        return Err(invalid());
    }
    Ok(())
}

enum Position {
    Sequential {
        offset: u64,
        end: u64,
    },
    Indexed {
        pages: VecDeque<PageLocation>,
        total_rows: usize,
    },
}

struct Pending {
    header: PageHeader,
    data: u64,
    next: u64,
    rows: Option<usize>,
}

pub(super) struct BoundedPages {
    file: Arc<File>,
    position: Position,
    pending: Option<Pending>,
    physical_type: Type,
    limit: u64,
    chunk_start: u64,
    chunk_end: u64,
    compression: Compression,
    reserved_bytes: Arc<AtomicU64>,
}

impl BoundedPages {
    pub(super) fn new(
        file: Arc<File>,
        column: &ColumnChunkMetaData,
        total_rows: usize,
        locations: Option<Vec<PageLocation>>,
        limit: u64,
        reserved_bytes: Arc<AtomicU64>,
    ) -> Result<Self> {
        let chunk_start = u64::try_from(
            column
                .dictionary_page_offset()
                .unwrap_or(column.data_page_offset()),
        )
        .map_err(|_| invalid())?;
        let chunk_end = chunk_start
            .checked_add(u64::try_from(column.compressed_size()).map_err(|_| invalid())?)
            .ok_or_else(invalid)?;
        let position = if let Some(locations) = locations {
            let mut pages: VecDeque<_> = locations.into();
            if let Some(offset) = column.dictionary_page_offset() {
                let size = column
                    .data_page_offset()
                    .checked_sub(offset)
                    .ok_or_else(invalid)?;
                pages.push_front(PageLocation {
                    offset,
                    compressed_page_size: i32::try_from(size).map_err(|_| invalid())?,
                    first_row_index: -1,
                });
            }
            Position::Indexed { pages, total_rows }
        } else {
            Position::Sequential {
                offset: chunk_start,
                end: chunk_end,
            }
        };
        Ok(Self {
            file,
            position,
            pending: None,
            physical_type: column.column_type(),
            limit,
            chunk_start,
            chunk_end,
            compression: column.compression(),
            reserved_bytes,
        })
    }

    fn span(&self) -> Result<Option<(u64, u64, Option<usize>)>> {
        match &self.position {
            Position::Sequential { offset, end } => {
                if offset == end {
                    return Ok(None);
                }
                if offset > end {
                    return Err(invalid());
                }
                Ok(Some((*offset, *end, None)))
            }
            Position::Indexed { pages, total_rows } => {
                let Some(page) = pages.front() else {
                    return Ok(None);
                };
                let start = u64::try_from(page.offset).map_err(|_| invalid())?;
                let end = start
                    .checked_add(u64::try_from(page.compressed_page_size).map_err(|_| invalid())?)
                    .ok_or_else(invalid)?;
                let rows = if page.first_row_index == -1 {
                    None
                } else {
                    let first = usize::try_from(page.first_row_index).map_err(|_| invalid())?;
                    let next = pages
                        .get(1)
                        .map(|p| usize::try_from(p.first_row_index).map_err(|_| invalid()))
                        .transpose()?
                        .unwrap_or(*total_rows);
                    Some(next.checked_sub(first).ok_or_else(invalid)?)
                };
                Ok(Some((start, end, rows)))
            }
        }
    }

    fn advance(&mut self, next: u64) {
        match &mut self.position {
            Position::Sequential { offset, .. } => *offset = next,
            Position::Indexed { pages, .. } => {
                pages.pop_front();
            }
        }
    }

    fn prepare(&mut self) -> Result<bool> {
        if self.pending.is_some() {
            return Ok(true);
        }
        loop {
            let Some((start, end, rows)) = self.span()? else {
                return Ok(false);
            };
            if start < self.chunk_start || end > self.chunk_end {
                return Err(invalid());
            }
            let mut input = super::super::input::InputFile::from(Arc::clone(&self.file)).cursor();
            let bytes = preflight::read_page_header_bytes(&mut input, start, end, self.limit)
                .map_err(|error| ParquetError::External(Box::new(error)))?;
            let data = start.checked_add(bytes.len() as u64).ok_or_else(invalid)?;
            let mut protocol = TCompactInputProtocol::new(Cursor::new(bytes));
            let header = PageHeader::read_from_in_protocol(&mut protocol)
                .map_err(|error| ParquetError::External(Box::new(error)))?;
            let size = nonnegative(header.compressed_page_size)?;
            let next = data
                .checked_add(size as u64)
                .filter(|next| *next <= end)
                .ok_or_else(invalid)?;
            if matches!(self.position, Position::Indexed { .. }) && next != end {
                return Err(invalid());
            }
            validate_page_header_type(&header)?;
            if header.type_ == PageType::INDEX_PAGE {
                self.advance(next);
                continue;
            }
            // Validate counts before peek exposes them to Arrow's allocation decisions.
            match header.type_ {
                PageType::DICTIONARY_PAGE => {
                    nonnegative(
                        header
                            .dictionary_page_header
                            .as_ref()
                            .ok_or_else(invalid)?
                            .num_values,
                    )?;
                }
                PageType::DATA_PAGE => {
                    nonnegative(
                        header
                            .data_page_header
                            .as_ref()
                            .ok_or_else(invalid)?
                            .num_values,
                    )?;
                }
                PageType::DATA_PAGE_V2 => {
                    let values = header.data_page_header_v2.as_ref().ok_or_else(invalid)?;
                    let count = nonnegative(values.num_values)?;
                    if nonnegative(values.num_nulls)? > count
                        || nonnegative(values.num_rows)? > count
                    {
                        return Err(invalid());
                    }
                    payload_layout(&header, size, nonnegative(header.uncompressed_page_size)?)?;
                }
                _ => return Err(invalid()),
            }
            if matches!(self.position, Position::Indexed { .. })
                && (rows.is_none() != (header.type_ == PageType::DICTIONARY_PAGE))
            {
                return Err(invalid());
            }
            page_metadata(&header)?;
            self.pending = Some(Pending {
                header,
                data,
                next,
                rows,
            });
            return Ok(true);
        }
    }

    fn read_payload(&self, pending: &Pending) -> Result<Bytes> {
        let compressed_size = nonnegative(pending.header.compressed_page_size)?;
        let output_size = nonnegative(pending.header.uncompressed_page_size)?;
        if compressed_size as u64 > self.limit || output_size as u64 > self.limit {
            return Err(invalid());
        }
        let (offset, is_compressed) =
            payload_layout(&pending.header, compressed_size, output_size)?;
        let mut input = super::super::input::InputFile::from(Arc::clone(&self.file)).cursor();
        input.seek(SeekFrom::Start(pending.data))?;
        let mut compressed = vec![0; compressed_size];
        input.read_exact(&mut compressed)?;
        if let Some(crc) = pending.header.crc
            && crc32fast::hash(&compressed) != crc as u32
        {
            return Err(ParquetError::General("Page CRC checksum mismatch".into()));
        }
        if !is_compressed {
            return Ok(Bytes::from(compressed));
        }
        let mut output = vec![0; output_size];
        output[..offset].copy_from_slice(&compressed[..offset]);
        match self.compression {
            Compression::GZIP(_) if compressed_size != offset || output_size != offset => {
                let mut decoder = flate2::bufread::MultiGzDecoder::new(&compressed[offset..]);
                decoder.read_exact(&mut output[offset..])?;
                let mut extra = [0];
                if decoder.read(&mut extra)? != 0 {
                    return Err(ParquetError::General(
                        "decoded parquet output exceeds its declared size".into(),
                    ));
                }
            }
            Compression::GZIP(_) => {}
            Compression::ZSTD(_) if compressed_size != offset || output_size != offset => {
                decode_zstd(
                    &compressed[offset..],
                    &mut output[offset..],
                    self.limit,
                    &self.reserved_bytes,
                )?;
            }
            Compression::ZSTD(_) => {}
            Compression::BROTLI(_) if compressed_size != offset || output_size != offset => {
                decode_brotli(
                    &compressed[offset..],
                    &mut output[offset..],
                    self.limit,
                    &self.reserved_bytes,
                )?;
            }
            Compression::BROTLI(_) => {}
            _ => return Err(invalid()),
        }
        Ok(Bytes::from(output))
    }

    fn page(&self, header: PageHeader, buf: Bytes) -> Result<Page> {
        match header.type_ {
            PageType::DICTIONARY_PAGE => {
                let header = header.dictionary_page_header.ok_or_else(invalid)?;
                let count = nonnegative(header.num_values)?;
                let width = match self.physical_type {
                    Type::BOOLEAN => 1,
                    Type::INT32 | Type::FLOAT => 4,
                    Type::INT64 | Type::DOUBLE => 8,
                    Type::INT96 => std::mem::size_of::<parquet::data_type::Int96>(),
                    Type::BYTE_ARRAY => std::mem::size_of::<parquet::data_type::ByteArray>(),
                    Type::FIXED_LEN_BYTE_ARRAY => {
                        std::mem::size_of::<parquet::data_type::FixedLenByteArray>()
                    }
                };
                if count.checked_mul(width).ok_or_else(invalid)? as u64 > self.limit {
                    return Err(invalid());
                }
                Ok(Page::DictionaryPage {
                    buf,
                    num_values: u32::try_from(count).map_err(|_| invalid())?,
                    encoding: encoding(header.encoding)?,
                    is_sorted: header.is_sorted.unwrap_or(false),
                })
            }
            PageType::DATA_PAGE => {
                let header = header.data_page_header.ok_or_else(invalid)?;
                Ok(Page::DataPage {
                    buf,
                    num_values: u32::try_from(header.num_values).map_err(|_| invalid())?,
                    encoding: encoding(header.encoding)?,
                    def_level_encoding: encoding(header.definition_level_encoding)?,
                    rep_level_encoding: encoding(header.repetition_level_encoding)?,
                    statistics: statistics(self.physical_type, header.statistics)?,
                })
            }
            PageType::DATA_PAGE_V2 => {
                let header = header.data_page_header_v2.ok_or_else(invalid)?;
                Ok(Page::DataPageV2 {
                    buf,
                    num_values: u32::try_from(header.num_values).map_err(|_| invalid())?,
                    encoding: encoding(header.encoding)?,
                    num_nulls: u32::try_from(header.num_nulls).map_err(|_| invalid())?,
                    num_rows: u32::try_from(header.num_rows).map_err(|_| invalid())?,
                    def_levels_byte_len: u32::try_from(header.definition_levels_byte_length)
                        .map_err(|_| invalid())?,
                    rep_levels_byte_len: u32::try_from(header.repetition_levels_byte_length)
                        .map_err(|_| invalid())?,
                    is_compressed: header.is_compressed.unwrap_or(true),
                    statistics: statistics(self.physical_type, header.statistics)?,
                })
            }
            _ => Err(invalid()),
        }
    }
}

impl Iterator for BoundedPages {
    type Item = Result<Page>;
    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for BoundedPages {
    fn get_next_page(&mut self) -> Result<Option<Page>> {
        if !self.prepare()? {
            return Ok(None);
        }
        let pending = self.pending.take().ok_or_else(invalid)?;
        let buf = self.read_payload(&pending)?;
        self.advance(pending.next);
        Ok(Some(self.page(pending.header, buf)?))
    }
    fn peek_next_page(&mut self) -> Result<Option<PageMetadata>> {
        if !self.prepare()? {
            return Ok(None);
        }
        let pending = self.pending.as_ref().ok_or_else(invalid)?;
        if matches!(self.position, Position::Indexed { .. }) {
            Ok(Some(PageMetadata {
                num_rows: pending.rows,
                num_levels: None,
                is_dict: pending.header.type_ == PageType::DICTIONARY_PAGE,
            }))
        } else {
            Ok(Some(page_metadata(&pending.header)?))
        }
    }
    fn skip_next_page(&mut self) -> Result<()> {
        if self.prepare()? {
            let pending = self.pending.take().ok_or_else(invalid)?;
            self.advance(pending.next);
        }
        Ok(())
    }
    fn at_record_boundary(&mut self) -> Result<bool> {
        match self.position {
            Position::Indexed { .. } => Ok(true),
            Position::Sequential { .. } => Ok(self.peek_next_page()?.is_none()),
        }
    }
}

#[cfg(test)]
mod page_reader_tests {
    use super::*;
    use flate2::Compression as GzipLevel;
    use flate2::write::GzEncoder;
    use parquet_wire::format::{
        DataPageHeader, DataPageHeaderV2, DictionaryPageHeader, Encoding, IndexPageHeader,
    };
    use std::io::Write;
    use thrift::protocol::TCompactOutputProtocol;

    fn page_bytes(kind: PageType) -> Vec<u8> {
        let compressed = GzEncoder::new(Vec::new(), GzipLevel::default())
            .finish()
            .unwrap();
        let header = PageHeader {
            type_: kind,
            uncompressed_page_size: 0,
            compressed_page_size: i32::try_from(compressed.len()).unwrap(),
            crc: None,
            data_page_header: (kind == PageType::DATA_PAGE).then(|| {
                DataPageHeader::new(3, Encoding::PLAIN, Encoding::RLE, Encoding::RLE, None)
            }),
            index_page_header: (kind == PageType::INDEX_PAGE).then(IndexPageHeader::new),
            dictionary_page_header: (kind == PageType::DICTIONARY_PAGE)
                .then(|| DictionaryPageHeader::new(2, Encoding::PLAIN, Some(true))),
            data_page_header_v2: (kind == PageType::DATA_PAGE_V2)
                .then(|| DataPageHeaderV2::new(3, 0, 3, Encoding::PLAIN, 0, 0, Some(true), None)),
        };
        let mut bytes = Vec::new();
        header
            .write_to_out_protocol(&mut TCompactOutputProtocol::new(&mut bytes))
            .unwrap();
        bytes.extend(compressed);
        bytes
    }

    fn fixture(kinds: &[PageType]) -> (Arc<File>, Vec<PageLocation>, u64) {
        let mut file = tempfile::tempfile().unwrap();
        let mut pages = Vec::new();
        let mut offset = 0_i64;
        for (index, kind) in kinds.iter().enumerate() {
            let bytes = page_bytes(*kind);
            file.write_all(&bytes).unwrap();
            pages.push(PageLocation {
                offset,
                compressed_page_size: i32::try_from(bytes.len()).unwrap(),
                first_row_index: if *kind == PageType::DICTIONARY_PAGE
                    || *kind == PageType::INDEX_PAGE
                {
                    -1
                } else {
                    i64::try_from(index).unwrap()
                },
            });
            offset += i64::try_from(bytes.len()).unwrap();
        }
        (Arc::new(file), pages, u64::try_from(offset).unwrap())
    }

    fn reader(file: Arc<File>, position: Position, chunk_end: u64) -> BoundedPages {
        BoundedPages {
            file,
            position,
            pending: None,
            physical_type: Type::INT64,
            limit: 1_048_576,
            chunk_start: 0,
            chunk_end,
            compression: Compression::GZIP(Default::default()),
            reserved_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    fn positioned(
        file: Arc<File>,
        pages: Vec<PageLocation>,
        end: u64,
        indexed: bool,
    ) -> BoundedPages {
        let position = if indexed {
            Position::Indexed {
                pages: pages.into(),
                total_rows: 3,
            }
        } else {
            Position::Sequential { offset: 0, end }
        };
        reader(file, position, end)
    }

    #[test]
    fn page_kind_and_position_matrix_preserves_peek_and_page() {
        for indexed in [false, true] {
            for kind in [
                PageType::DICTIONARY_PAGE,
                PageType::DATA_PAGE,
                PageType::DATA_PAGE_V2,
                PageType::INDEX_PAGE,
            ] {
                let (file, pages, end) = fixture(&[kind]);
                let mut reader = positioned(file, pages, end, indexed);
                if kind == PageType::INDEX_PAGE {
                    assert!(reader.peek_next_page().unwrap().is_none());
                    assert!(reader.get_next_page().unwrap().is_none());
                    continue;
                }
                let first = reader.peek_next_page().unwrap().unwrap();
                let again = reader.peek_next_page().unwrap().unwrap();
                assert_eq!(first.num_rows, again.num_rows);
                assert_eq!(first.num_levels, again.num_levels);
                assert_eq!(first.is_dict, again.is_dict);
                assert_eq!(first.is_dict, kind == PageType::DICTIONARY_PAGE);
                assert_eq!(
                    first.num_rows,
                    if (indexed && !first.is_dict) || kind == PageType::DATA_PAGE_V2 {
                        Some(3)
                    } else {
                        None
                    }
                );
                assert_eq!(
                    first.num_levels,
                    if indexed || first.is_dict {
                        None
                    } else {
                        Some(3)
                    }
                );
                let page = reader.get_next_page().unwrap().unwrap();
                match (kind, page) {
                    (
                        PageType::DICTIONARY_PAGE,
                        Page::DictionaryPage {
                            num_values: 2,
                            is_sorted: true,
                            ..
                        },
                    )
                    | (PageType::DATA_PAGE, Page::DataPage { num_values: 3, .. })
                    | (
                        PageType::DATA_PAGE_V2,
                        Page::DataPageV2 {
                            num_values: 3,
                            num_rows: 3,
                            ..
                        },
                    ) => {}
                    (_, page) => panic!("wrong page kind: {page:?}"),
                }
                assert!(reader.peek_next_page().unwrap().is_none());
                assert!(reader.get_next_page().unwrap().is_none());
                reader.skip_next_page().unwrap();
            }
        }
    }

    #[test]
    fn skip_and_peek_advance_exactly_once_in_both_modes() {
        for indexed in [false, true] {
            let kinds = [
                PageType::INDEX_PAGE,
                PageType::DICTIONARY_PAGE,
                PageType::DATA_PAGE,
                PageType::DATA_PAGE_V2,
            ];
            let (file, mut pages, end) = fixture(&kinds);
            pages[2].first_row_index = 0;
            pages[3].first_row_index = 1;
            let mut reader = positioned(file, pages, end, indexed);
            assert!(reader.peek_next_page().unwrap().unwrap().is_dict);
            reader.skip_next_page().unwrap();
            let first = reader.peek_next_page().unwrap().unwrap();
            assert!(!first.is_dict);
            assert_eq!(first.num_rows, if indexed { Some(1) } else { None });
            assert!(matches!(
                reader.get_next_page().unwrap(),
                Some(Page::DataPage { .. })
            ));
            let second = reader.peek_next_page().unwrap().unwrap();
            assert_eq!(second.num_rows, Some(if indexed { 2 } else { 3 }));
            reader.skip_next_page().unwrap();
            assert!(reader.peek_next_page().unwrap().is_none());
            assert!(reader.get_next_page().unwrap().is_none());
            assert!(reader.at_record_boundary().unwrap());
        }
    }

    #[test]
    fn malformed_positions_fail_before_page_delivery() {
        let (file, pages, end) = fixture(&[PageType::DATA_PAGE, PageType::DATA_PAGE_V2]);
        let cases = [
            Position::Sequential {
                offset: end + 1,
                end,
            },
            Position::Indexed {
                pages: vec![PageLocation {
                    offset: -1,
                    ..pages[0].clone()
                }]
                .into(),
                total_rows: 3,
            },
            Position::Indexed {
                pages: vec![PageLocation {
                    compressed_page_size: pages[0].compressed_page_size + 1,
                    ..pages[0].clone()
                }]
                .into(),
                total_rows: 3,
            },
            Position::Indexed {
                pages: vec![
                    PageLocation {
                        first_row_index: 4,
                        ..pages[0].clone()
                    },
                    PageLocation {
                        first_row_index: 3,
                        ..pages[1].clone()
                    },
                ]
                .into(),
                total_rows: 3,
            },
        ];
        for position in cases {
            let mut reader = reader(Arc::clone(&file), position, end);
            assert!(reader.peek_next_page().is_err());
        }
        let mut outside = reader(file, Position::Sequential { offset: 0, end }, end);
        outside.chunk_start = 1;
        assert!(outside.get_next_page().is_err());
    }

    fn custom_page_bytes(header: PageHeader, payload: &[u8]) -> (Vec<u8>, u64) {
        let mut bytes = Vec::new();
        header
            .write_to_out_protocol(&mut TCompactOutputProtocol::new(&mut bytes))
            .unwrap();
        let data_offset = bytes.len() as u64;
        bytes.extend_from_slice(payload);
        (bytes, data_offset)
    }

    #[test]
    fn rejects_mismatched_page_type_and_subheaders_in_both_modes() {
        let compressed = GzEncoder::new(Vec::new(), GzipLevel::default())
            .finish()
            .unwrap();
        let v1 = || DataPageHeader::new(3, Encoding::PLAIN, Encoding::RLE, Encoding::RLE, None);
        let idx = IndexPageHeader::new;
        let dict = || DictionaryPageHeader::new(2, Encoding::PLAIN, Some(true));
        let v2 = || DataPageHeaderV2::new(3, 0, 3, Encoding::PLAIN, 0, 0, Some(false), None);
        let bad_headers = [
            PageHeader::new(
                PageType::DATA_PAGE,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                None,
                None,
                Some(v2()),
            ),
            PageHeader::new(
                PageType::DATA_PAGE,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                None,
                Some(dict()),
                None,
            ),
            PageHeader::new(
                PageType::DATA_PAGE,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                Some(idx()),
                None,
                None,
            ),
            PageHeader::new(
                PageType::DICTIONARY_PAGE,
                0,
                compressed.len() as i32,
                None,
                None,
                None,
                Some(dict()),
                Some(v2()),
            ),
            PageHeader::new(
                PageType::DICTIONARY_PAGE,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                None,
                Some(dict()),
                None,
            ),
            PageHeader::new(
                PageType::DICTIONARY_PAGE,
                0,
                compressed.len() as i32,
                None,
                None,
                Some(idx()),
                Some(dict()),
                None,
            ),
            PageHeader::new(
                PageType::INDEX_PAGE,
                0,
                compressed.len() as i32,
                None,
                None,
                Some(idx()),
                None,
                Some(v2()),
            ),
            PageHeader::new(
                PageType::INDEX_PAGE,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                None,
                None,
                None,
            ),
            PageHeader::new(
                PageType::INDEX_PAGE,
                0,
                compressed.len() as i32,
                None,
                None,
                None,
                Some(dict()),
                None,
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                0,
                compressed.len() as i32,
                None,
                None,
                None,
                None,
                None,
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                0,
                compressed.len() as i32,
                None,
                Some(v1()),
                None,
                None,
                Some(v2()),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                0,
                compressed.len() as i32,
                None,
                None,
                None,
                Some(dict()),
                Some(v2()),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                0,
                compressed.len() as i32,
                None,
                None,
                Some(idx()),
                None,
                Some(v2()),
            ),
            PageHeader::new(
                PageType(99),
                0,
                compressed.len() as i32,
                None,
                None,
                None,
                None,
                Some(v2()),
            ),
        ];

        for bad_header in bad_headers {
            let is_dict = bad_header.type_ == PageType::DICTIONARY_PAGE;
            let (bytes, _) = custom_page_bytes(bad_header, &compressed);
            let end = bytes.len() as u64;
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&bytes).unwrap();
            let file = Arc::new(file);
            for indexed in [false, true] {
                let pages = vec![PageLocation {
                    offset: 0,
                    compressed_page_size: i32::try_from(end).unwrap(),
                    first_row_index: if is_dict { -1 } else { 0 },
                }];
                for op in [0, 1, 2] {
                    let mut r = positioned(Arc::clone(&file), pages.clone(), end, indexed);
                    let res = match op {
                        0 => r.peek_next_page().map(|_| ()),
                        1 => r.get_next_page().map(|_| ()),
                        _ => r.skip_next_page(),
                    };
                    assert!(res.is_err(), "indexed={indexed} op={op}");
                }
            }
        }
    }

    #[test]
    fn read_payload_enforces_page_type_directly() {
        let v1 = || DataPageHeader::new(1, Encoding::PLAIN, Encoding::RLE, Encoding::RLE, None);
        let idx = IndexPageHeader::new;
        let dict = || DictionaryPageHeader::new(1, Encoding::PLAIN, Some(false));
        let v2_uncompressed =
            || DataPageHeaderV2::new(1, 0, 1, Encoding::PLAIN, 1, 1, Some(false), None);

        // Verify valid header types first, including INDEX_PAGE with None/Some.
        for valid in [
            PageHeader::new(
                PageType::DATA_PAGE,
                4,
                4,
                None,
                Some(v1()),
                None,
                None,
                None,
            ),
            PageHeader::new(PageType::INDEX_PAGE, 0, 0, None, None, None, None, None),
            PageHeader::new(
                PageType::INDEX_PAGE,
                0,
                0,
                None,
                None,
                Some(idx()),
                None,
                None,
            ),
            PageHeader::new(
                PageType::DICTIONARY_PAGE,
                4,
                4,
                None,
                None,
                None,
                Some(dict()),
                None,
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                4,
                4,
                None,
                None,
                None,
                None,
                Some(v2_uncompressed()),
            ),
        ] {
            assert!(validate_page_header_type(&valid).is_ok());
        }

        let payload = [0x11_u8, 0x22, 0x33, 0x44];
        let mut raw_file = tempfile::tempfile().unwrap();
        raw_file.write_all(&payload).unwrap();
        let r_raw = reader(
            Arc::new(raw_file),
            Position::Sequential {
                offset: 0,
                end: payload.len() as u64,
            },
            payload.len() as u64,
        );

        let mut gz_encoder = GzEncoder::new(Vec::new(), GzipLevel::default());
        gz_encoder.write_all(&payload).unwrap();
        let gz_payload = gz_encoder.finish().unwrap();
        let mut gz_file = tempfile::tempfile().unwrap();
        gz_file.write_all(&gz_payload).unwrap();
        let r_gz = reader(
            Arc::new(gz_file),
            Position::Sequential {
                offset: 0,
                end: gz_payload.len() as u64,
            },
            gz_payload.len() as u64,
        );
        let gz_len = gz_payload.len() as i32;

        // Every mismatched or unknown type must fail both validate_page_header_type() directly
        // and read_payload() even when the file holds a valid compressed GZIP stream.
        let invalid_type_headers = |compressed_len: i32, v2_sub: DataPageHeaderV2| {
            [
                PageHeader::new(
                    PageType::DATA_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                PageHeader::new(
                    PageType::DATA_PAGE,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    Some(idx()),
                    None,
                    None,
                ),
                PageHeader::new(
                    PageType::DATA_PAGE,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    None,
                    Some(dict()),
                    None,
                ),
                PageHeader::new(
                    PageType::DATA_PAGE,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    None,
                    None,
                    Some(v2_sub.clone()),
                ),
                PageHeader::new(
                    PageType::DICTIONARY_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                PageHeader::new(
                    PageType::DICTIONARY_PAGE,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    None,
                    Some(dict()),
                    None,
                ),
                PageHeader::new(
                    PageType::DICTIONARY_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    Some(idx()),
                    Some(dict()),
                    None,
                ),
                PageHeader::new(
                    PageType::DICTIONARY_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    Some(dict()),
                    Some(v2_sub.clone()),
                ),
                PageHeader::new(
                    PageType::INDEX_PAGE,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    None,
                    None,
                    None,
                ),
                PageHeader::new(
                    PageType::INDEX_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    Some(dict()),
                    None,
                ),
                PageHeader::new(
                    PageType::INDEX_PAGE,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    None,
                    Some(v2_sub.clone()),
                ),
                PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
                PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    4,
                    compressed_len,
                    None,
                    Some(v1()),
                    None,
                    None,
                    Some(v2_sub.clone()),
                ),
                PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    4,
                    compressed_len,
                    None,
                    None,
                    Some(idx()),
                    None,
                    Some(v2_sub.clone()),
                ),
                PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    Some(dict()),
                    Some(v2_sub),
                ),
                PageHeader::new(
                    PageType(99),
                    4,
                    compressed_len,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
            ]
        };

        for header in invalid_type_headers(
            gz_len,
            DataPageHeaderV2::new(1, 0, 1, Encoding::PLAIN, 0, 0, Some(true), None),
        ) {
            assert!(validate_page_header_type(&header).is_err());
            let pending = Pending {
                header,
                data: 0,
                next: gz_payload.len() as u64,
                rows: Some(1),
            };
            assert!(r_gz.read_payload(&pending).is_err());
        }

        // Valid INDEX_PAGE headers cannot be read as payload either.
        for index_header in [
            PageHeader::new(
                PageType::INDEX_PAGE,
                4,
                gz_len,
                None,
                None,
                None,
                None,
                None,
            ),
            PageHeader::new(
                PageType::INDEX_PAGE,
                4,
                gz_len,
                None,
                None,
                Some(idx()),
                None,
                None,
            ),
        ] {
            let pending = Pending {
                header: index_header,
                data: 0,
                next: gz_payload.len() as u64,
                rows: None,
            };
            assert!(r_gz.read_payload(&pending).is_err());
        }

        // Raw-bytes checks: V2 uncompressed bypass rejection and V2 offset/size bounds.
        let mut raw_rejected: Vec<PageHeader> = invalid_type_headers(4, v2_uncompressed()).into();
        raw_rejected.extend([
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                4,
                4,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    3,
                    2,
                    Some(false),
                    None,
                )),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                3,
                4,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    2,
                    2,
                    Some(true),
                    None,
                )),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                5,
                3,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    2,
                    2,
                    Some(true),
                    None,
                )),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                4,
                4,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    i32::MAX,
                    i32::MAX,
                    Some(false),
                    None,
                )),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                8,
                4,
                None,
                None,
                None,
                None,
                Some(v2_uncompressed()),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                4,
                4,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    -1,
                    0,
                    Some(false),
                    None,
                )),
            ),
            PageHeader::new(
                PageType::DATA_PAGE_V2,
                4,
                4,
                None,
                None,
                None,
                None,
                Some(DataPageHeaderV2::new(
                    1,
                    0,
                    1,
                    Encoding::PLAIN,
                    0,
                    -1,
                    Some(false),
                    None,
                )),
            ),
        ]);

        for header in raw_rejected {
            let pending = Pending {
                header,
                data: 0,
                next: payload.len() as u64,
                rows: Some(1),
            };
            assert!(r_raw.read_payload(&pending).is_err());
        }
    }

    #[test]
    fn data_page_v2_preserves_levels_compression_modes_all_null_and_crc() {
        let compress = |compression: Compression, raw: &[u8]| {
            let mut codec = parquet::compression::create_codec(
                compression,
                &parquet::compression::CodecOptions::default(),
            )
            .unwrap()
            .unwrap();
            let mut out = Vec::new();
            codec.compress(raw, &mut out).unwrap();
            out
        };

        let levels = [0x04_u8, 0x01, 0x05];
        let values = [0x11_u8, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];

        for compression in [
            Compression::GZIP(Default::default()),
            Compression::ZSTD(Default::default()),
            Compression::BROTLI(Default::default()),
        ] {
            let compressed_values = compress(compression, &values);
            let empty_compressed = compress(compression, &[]);

            let mut uncompressed_payload = levels.to_vec();
            uncompressed_payload.extend_from_slice(&values);

            let mut compressed_payload = levels.to_vec();
            compressed_payload.extend_from_slice(&compressed_values);

            let mut empty_stream_payload = levels.to_vec();
            empty_stream_payload.extend_from_slice(&empty_compressed);

            let cases = [
                (
                    "uncompressed_flag_false",
                    DataPageHeaderV2::new(3, 1, 2, Encoding::PLAIN, 2, 1, Some(false), None),
                    uncompressed_payload.len() as i32,
                    uncompressed_payload.clone(),
                    uncompressed_payload.clone(),
                ),
                (
                    "compressed_flag_none_defaults_true",
                    DataPageHeaderV2::new(3, 1, 2, Encoding::PLAIN, 2, 1, None, None),
                    uncompressed_payload.len() as i32,
                    compressed_payload.clone(),
                    uncompressed_payload.clone(),
                ),
                (
                    "all_null_empty_values_no_stream",
                    DataPageHeaderV2::new(3, 3, 3, Encoding::PLAIN, 2, 1, Some(true), None),
                    levels.len() as i32,
                    levels.to_vec(),
                    levels.to_vec(),
                ),
                (
                    "all_null_empty_values_with_empty_stream",
                    DataPageHeaderV2::new(3, 3, 3, Encoding::PLAIN, 2, 1, Some(true), None),
                    levels.len() as i32,
                    empty_stream_payload,
                    levels.to_vec(),
                ),
            ];

            for (label, v2, uncompressed_len, payload, expected) in cases {
                let crc = crc32fast::hash(&payload) as i32;
                let header = PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    uncompressed_len,
                    payload.len() as i32,
                    Some(crc),
                    None,
                    None,
                    None,
                    Some(v2),
                );
                let (bytes, data_offset) = custom_page_bytes(header, &payload);
                let end = bytes.len() as u64;
                let mut file = tempfile::tempfile().unwrap();
                file.write_all(&bytes).unwrap();
                let mut r = BoundedPages {
                    file: Arc::new(file),
                    position: Position::Sequential { offset: 0, end },
                    pending: None,
                    physical_type: Type::INT64,
                    limit: 1_048_576,
                    chunk_start: 0,
                    chunk_end: end,
                    compression,
                    reserved_bytes: Arc::new(AtomicU64::new(0)),
                };
                let Page::DataPageV2 { buf, .. } = r.get_next_page().unwrap().unwrap() else {
                    panic!("expected DataPageV2 for {label}");
                };
                assert_eq!(buf.as_ref(), expected.as_slice(), "{label}");

                // Corrupt one payload byte and verify CRC mismatch fails cleanly.
                let mut corrupted = bytes;
                corrupted[data_offset as usize] ^= 0x01;
                let mut bad_file = tempfile::tempfile().unwrap();
                bad_file.write_all(&corrupted).unwrap();
                let mut bad_r = BoundedPages {
                    file: Arc::new(bad_file),
                    position: Position::Sequential { offset: 0, end },
                    pending: None,
                    physical_type: Type::INT64,
                    limit: 1_048_576,
                    chunk_start: 0,
                    chunk_end: end,
                    compression,
                    reserved_bytes: Arc::new(AtomicU64::new(0)),
                };
                let err = bad_r.get_next_page().unwrap_err();
                assert!(
                    err.to_string().contains("Page CRC checksum mismatch"),
                    "unexpected error for {label}: {err}"
                );
            }

            // Corrupted or truncated streams when only one of compressed_size / output_size
            // equals offset must still enter the codec decoder and fail.
            let mut garbage_stream = levels.to_vec();
            garbage_stream.extend_from_slice(&[0xde, 0xad]);
            for (uncompressed_len, payload) in [
                (levels.len() as i32, garbage_stream),
                ((levels.len() + 4) as i32, levels.to_vec()),
            ] {
                let header = PageHeader::new(
                    PageType::DATA_PAGE_V2,
                    uncompressed_len,
                    payload.len() as i32,
                    None,
                    None,
                    None,
                    None,
                    Some(DataPageHeaderV2::new(
                        3,
                        3,
                        3,
                        Encoding::PLAIN,
                        2,
                        1,
                        Some(true),
                        None,
                    )),
                );
                let (bytes, _) = custom_page_bytes(header, &payload);
                let end = bytes.len() as u64;
                let mut bad_file = tempfile::tempfile().unwrap();
                bad_file.write_all(&bytes).unwrap();
                let mut bad_r = BoundedPages {
                    file: Arc::new(bad_file),
                    position: Position::Sequential { offset: 0, end },
                    pending: None,
                    physical_type: Type::INT64,
                    limit: 1_048_576,
                    chunk_start: 0,
                    chunk_end: end,
                    compression,
                    reserved_bytes: Arc::new(AtomicU64::new(0)),
                };
                assert!(bad_r.get_next_page().is_err());
            }
        }

        // Invalid V2 counts and offset-exceeding-size declarations fail in prepare().
        for bad_v2 in [
            DataPageHeaderV2::new(2, 3, 2, Encoding::PLAIN, 0, 0, Some(true), None),
            DataPageHeaderV2::new(2, 0, 3, Encoding::PLAIN, 0, 0, Some(true), None),
            DataPageHeaderV2::new(2, 0, 2, Encoding::PLAIN, 4, 0, Some(false), None),
        ] {
            let header = PageHeader::new(
                PageType::DATA_PAGE_V2,
                2,
                2,
                None,
                None,
                None,
                None,
                Some(bad_v2),
            );
            let (bytes, _) = custom_page_bytes(header, &[0, 0]);
            let end = bytes.len() as u64;
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&bytes).unwrap();
            let mut r = reader(Arc::new(file), Position::Sequential { offset: 0, end }, end);
            assert!(r.peek_next_page().is_err());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_scratch_is_released_after_success_and_failure() {
        let input = zstd::bulk::compress(&[7; 8], 1).unwrap();
        let mut concatenated = zstd::bulk::compress(&[7; 4], 1).unwrap();
        concatenated.extend(zstd::bulk::compress(&[7; 4], 1).unwrap());
        let mut skippable = vec![0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3];
        skippable.extend_from_slice(&input);
        let mut corrupt = input.clone();
        corrupt[0] ^= 0xff;
        let reserved = AtomicU64::new(128);
        let context = zstd::zstd_safe::DCtx::create().sizeof() as u64;
        for (data, length, valid) in [
            (input.as_slice(), 8, true),
            (concatenated.as_slice(), 8, true),
            (skippable.as_slice(), 8, true),
            (corrupt.as_slice(), 8, false),
            (&input[..input.len() - 1], 8, false),
            (input.as_slice(), 7, false),
            (input.as_slice(), 9, false),
        ] {
            let mut output = vec![0; length];
            assert_eq!(
                decode_zstd(data, &mut output, context + 128, &reserved).is_ok(),
                valid
            );
            assert_eq!(reserved.load(Ordering::Relaxed), 128);
            if valid {
                assert_eq!(output, [7; 8]);
            }
        }
        assert!(decode_zstd(&input, &mut [0; 8], context + 127, &reserved).is_err());
        assert_eq!(reserved.load(Ordering::Relaxed), 128);

        let mut codec = parquet::compression::create_codec(
            Compression::BROTLI(Default::default()),
            &parquet::compression::CodecOptions::default(),
        )
        .unwrap()
        .unwrap();
        let mut input = Vec::new();
        codec.compress(&[7; 8], &mut input).unwrap();
        for (data, length, valid) in [
            (input.as_slice(), 8, true),
            (&input[..0], 8, false),
            (&input[..1], 8, false),
            (&input[..input.len() - 1], 8, false),
            (input.as_slice(), 7, false),
            (input.as_slice(), 9, false),
        ] {
            let mut output = vec![0; length];
            assert_eq!(
                decode_brotli(data, &mut output, 6 * 1024 * 1024, &reserved).is_ok(),
                valid
            );
            assert_eq!(reserved.load(Ordering::Relaxed), 128);
            if valid {
                assert_eq!(output, [7; 8]);
            }
        }
        assert!(decode_brotli(&input, &mut [0; 8], 30_240 + 127, &reserved).is_err());
        assert_eq!(reserved.load(Ordering::Relaxed), 128);

        let reserved = AtomicU64::new(8);
        let rejected = Cell::new(None);
        let zero = Cell::new(0);
        let mut allocator = BrotliAllocation {
            inner: StandardAlloc::default(),
            limit: 8,
            reserved: &reserved,
            pre_reserved: &zero,
            rejected: &rejected,
        };
        let failed = <BrotliAllocation as Allocator<u32>>::alloc_cell(&mut allocator, 1);
        assert!(failed.slice().is_empty());
        reserved.store(0, Ordering::Relaxed);
        let later = <BrotliAllocation as Allocator<HuffmanCode>>::alloc_cell(&mut allocator, 1);
        assert!(later.slice().is_empty());
        <BrotliAllocation as Allocator<u32>>::free_cell(&mut allocator, failed);
        <BrotliAllocation as Allocator<HuffmanCode>>::free_cell(&mut allocator, later);
        assert_eq!(reserved.load(Ordering::Relaxed), 0);
        assert_eq!(rejected.get(), Some(12));
    }
}
