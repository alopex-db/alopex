//! Bounded, quote-aware CSV source for `DataFrameStream`.
//!
//! This reader deliberately does not call `read_csv_with_options`: it frames one complete CSV
//! record group, reserves conservative decode ownership, and only then invokes Arrow's CSV
//! decoder for that group.

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::csv::csv_format;
use super::csv_text::{decode_text_fields, TextFields};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_csv::reader::ReaderBuilder;

use crate::io::options::CsvReadOptions;
use crate::physical::budget::{ResourceReservation, ResourceScope};
use crate::physical::{
    BatchOpenContext, BatchSource, BatchSourceFactory, SourceLimit, StreamBatch,
};
use crate::{DataFrameError, Result};

const READER_BUFFER_BYTES: usize = 64 * 1024;

/// Re-consumable bounded CSV source factory.
#[derive(Debug, Clone)]
pub struct CsvBatchSourceFactory {
    path: PathBuf,
    options: CsvReadOptions,
}

impl CsvBatchSourceFactory {
    /// Construct a factory for a CSV path and read options.
    pub fn new(path: impl AsRef<Path>, options: CsvReadOptions) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            options,
        }
    }

    /// Construct a factory from a physical CSV scan. Predicate execution is rejected by the
    /// streaming compiler until its budgeted batch operator is installed.
    pub(crate) fn from_scan(
        path: PathBuf,
        predicate: Option<crate::Expr>,
        projection: Option<Vec<String>>,
    ) -> Self {
        let options = CsvReadOptions {
            predicate,
            projection,
            ..CsvReadOptions::default()
        };
        Self { path, options }
    }
}

impl BatchSourceFactory for CsvBatchSourceFactory {
    fn source_name(&self) -> &'static str {
        "csv"
    }

    fn schema(&self) -> Result<SchemaRef> {
        Err(DataFrameError::streaming_unsupported(
            "csv_scan",
            "schema_is_available_after_bounded_open",
        ))
    }

    fn source_limits(&self) -> Vec<SourceLimit> {
        vec![SourceLimit {
            source: crate::physical::PlanSubject::CsvScan,
            code: "stable_input_order",
            description: "CSV streaming preserves physical input record order",
        }]
    }

    fn open(&self, context: BatchOpenContext) -> Result<Box<dyn BatchSource>> {
        validate_options(&self.options)?;
        if self.options.predicate.is_some() {
            return Err(DataFrameError::streaming_unsupported(
                "csv_scan",
                "predicate_batch_operator_not_installed",
            ));
        }

        let block_bytes = bounded_block_bytes(context.options.memory_limit_bytes)?;
        let (full_schema, schema_reservation) =
            infer_schema_bounded(&self.path, &self.options, &context, block_bytes)?;
        let projection_indices =
            projection_indices(&full_schema, self.options.projection.as_deref())?;
        let output_schema = projected_schema(&full_schema, projection_indices.as_deref());

        let reader_buffer_reservation = context
            .budget
            .reserve(ResourceScope::Source, read_buffer_bytes(block_bytes) as u64)?;
        let file = File::open(&self.path)
            .map_err(|source| DataFrameError::io_with_path(source, &self.path))?;
        let mut framer = BoundedCsvFramer::new(
            file,
            self.path.clone(),
            self.options.quote_char,
            block_bytes,
        );
        if self.options.has_header {
            framer.skip_record(&context)?;
        }

        Ok(Box::new(CsvBatchSource {
            context,
            framer,
            full_schema,
            output_schema,
            projection_indices,
            options: self.options.clone(),
            schema_reservation: Some(schema_reservation),
            reader_buffer_reservation: Some(reader_buffer_reservation),
        }))
    }
}

struct CsvBatchSource {
    context: BatchOpenContext,
    framer: BoundedCsvFramer<File>,
    full_schema: SchemaRef,
    output_schema: SchemaRef,
    projection_indices: Option<Vec<usize>>,
    options: CsvReadOptions,
    // Holds the bounded schema-inference allocation for the source lifetime.
    schema_reservation: Option<ResourceReservation>,
    // Holds the reader buffer allocation for the source lifetime.
    reader_buffer_reservation: Option<ResourceReservation>,
}

impl BatchSource for CsvBatchSource {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn next_batch(&mut self) -> Result<Option<StreamBatch>> {
        let Some(frame) = self
            .framer
            .next_frame(self.context.options.batch_rows.get(), &self.context)?
        else {
            return Ok(None);
        };

        let decode_bytes = conservative_decode_upper_bound(
            frame.bytes.len(),
            frame.rows,
            self.full_schema.fields().len(),
        );
        let reservation = self
            .context
            .budget
            .reserve_batch(ResourceScope::Decode, decode_bytes)?;

        let batch = decode_frame(
            &frame.bytes,
            frame.rows,
            self.full_schema.clone(),
            &self.options,
        )?;
        let batch = project_batch(batch, self.projection_indices.as_deref())?;
        drop(frame);

        Ok(Some(StreamBatch::new(batch, reservation)))
    }

    fn close(&mut self) -> Result<()> {
        self.schema_reservation.take();
        self.reader_buffer_reservation.take();
        Ok(())
    }
}

fn infer_schema_bounded(
    path: &Path,
    options: &CsvReadOptions,
    context: &BatchOpenContext,
    block_bytes: usize,
) -> Result<(SchemaRef, ResourceReservation)> {
    let _reader_buffer_reservation = context
        .budget
        .reserve(ResourceScope::Source, read_buffer_bytes(block_bytes) as u64)?;
    let file = File::open(path).map_err(|source| DataFrameError::io_with_path(source, path))?;
    let mut framer =
        BoundedCsvFramer::new(file, path.to_path_buf(), options.quote_char, block_bytes);
    let record_count = options
        .infer_schema_length
        .saturating_add(usize::from(options.has_header))
        .max(1);
    let Some(frame) = framer.next_frame(record_count, context)? else {
        return Err(DataFrameError::schema_mismatch("CSV input is empty"));
    };
    let schema_reservation = context.budget.reserve(
        ResourceScope::Source,
        schema_reservation_bytes(frame.bytes.len()),
    )?;
    let reader = TextFields::new(
        frame.bytes.as_slice(),
        options.delimiter,
        options.quote_char.unwrap_or(b'"'),
        options.has_header,
    );
    let (schema, _) = csv_format(options, options.has_header)?
        .infer_schema(reader, Some(options.infer_schema_length))
        .map_err(|source| DataFrameError::Arrow { source })?;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if field.data_type() == &DataType::Null {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    drop(frame);
    Ok((Arc::new(schema), schema_reservation))
}

fn decode_frame(
    bytes: &[u8],
    rows: usize,
    schema: SchemaRef,
    options: &CsvReadOptions,
) -> Result<RecordBatch> {
    let input = TextFields::new(
        bytes,
        options.delimiter,
        options.quote_char.unwrap_or(b'"'),
        false,
    )
    .with_column_count(schema.fields().len());
    let marked = input.marked();
    let reader = ReaderBuilder::new(schema)
        .with_format(csv_format(options, false)?)
        .with_batch_size(rows.max(1))
        .build(input)
        .map_err(|source| DataFrameError::Arrow { source })?;
    let mut batches = reader;
    let batch = batches
        .next()
        .transpose()
        .map_err(|source| DataFrameError::Arrow { source })?
        .ok_or_else(|| DataFrameError::schema_mismatch("CSV frame contained no records"))?;
    if batches.next().is_some() {
        return Err(DataFrameError::schema_mismatch(
            "CSV frame decoded to more than one bounded batch",
        ));
    }
    decode_text_fields(batch, &marked)
}

fn validate_options(options: &CsvReadOptions) -> Result<()> {
    if options.delimiter == b'\0' {
        return Err(DataFrameError::configuration(
            "delimiter",
            "delimiter must not be NUL (0x00)",
        ));
    }
    if options.quote_char == Some(b'\0') {
        return Err(DataFrameError::configuration(
            "quote_char",
            "quote_char must not be NUL (0x00)",
        ));
    }
    Ok(())
}

fn projection_indices(
    schema: &SchemaRef,
    projection: Option<&[String]>,
) -> Result<Option<Vec<usize>>> {
    let Some(projection) = projection else {
        return Ok(None);
    };
    projection
        .iter()
        .map(|name| {
            schema
                .fields()
                .iter()
                .position(|field| field.name() == name)
                .ok_or_else(|| DataFrameError::column_not_found(name.clone()))
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

fn projected_schema(schema: &SchemaRef, projection: Option<&[usize]>) -> SchemaRef {
    let Some(projection) = projection else {
        return schema.clone();
    };
    Arc::new(Schema::new(
        projection
            .iter()
            .map(|index| schema.field(*index).clone())
            .collect::<Vec<_>>(),
    ))
}

fn project_batch(batch: RecordBatch, projection: Option<&[usize]>) -> Result<RecordBatch> {
    match projection {
        Some(indices) => batch.project(indices).map_err(|error| {
            DataFrameError::schema_mismatch(format!("failed to project CSV batch: {error}"))
        }),
        None => Ok(batch),
    }
}

fn bounded_block_bytes(memory_limit_bytes: u64) -> Result<usize> {
    // A frame contains a requested batch, not one record. A fixed 64 KiB cap
    // rejects the default 8,192-row batch before the resource budget is reached.
    let bytes = (memory_limit_bytes / 32).max(1);
    usize::try_from(bytes).map_err(|_| {
        DataFrameError::configuration("memory_limit_bytes", "does not fit this platform")
    })
}

fn read_buffer_bytes(block_bytes: usize) -> usize {
    block_bytes.clamp(1, READER_BUFFER_BYTES)
}

fn conservative_decode_upper_bound(raw_bytes: usize, rows: usize, columns: usize) -> u64 {
    let raw = u64::try_from(raw_bytes).unwrap_or(u64::MAX);
    let cells = u64::try_from(rows)
        .unwrap_or(u64::MAX)
        .saturating_mul(u64::try_from(columns).unwrap_or(u64::MAX));
    raw.saturating_mul(16)
        .saturating_add(cells.saturating_mul(16))
        .saturating_add(1024)
}

fn schema_reservation_bytes(raw_bytes: usize) -> u64 {
    u64::try_from(raw_bytes)
        .unwrap_or(u64::MAX)
        .saturating_mul(8)
        .saturating_add(128)
}

struct FramedBytes {
    bytes: Vec<u8>,
    rows: usize,
    _reservation: ResourceReservation,
}

/// Fixed-capacity framing reader that understands escaped quotes and multiline quoted records.
struct BoundedCsvFramer<R> {
    reader: BufReader<R>,
    path: PathBuf,
    quote_char: Option<u8>,
    byte_cap: usize,
    eof: bool,
}

impl<R: Read> BoundedCsvFramer<R> {
    fn new(reader: R, path: PathBuf, quote_char: Option<u8>, byte_cap: usize) -> Self {
        Self {
            reader: BufReader::with_capacity(read_buffer_bytes(byte_cap), reader),
            path,
            quote_char,
            byte_cap,
            eof: false,
        }
    }

    fn next_frame(
        &mut self,
        max_rows: usize,
        context: &BatchOpenContext,
    ) -> Result<Option<FramedBytes>> {
        if self.eof {
            return Ok(None);
        }
        let reservation = context
            .budget
            .reserve(ResourceScope::Source, self.byte_cap as u64)?;
        let mut bytes = Vec::with_capacity(self.byte_cap);
        let mut tracker = QuoteTracker::new(self.quote_char);
        let mut rows: usize = 0;

        loop {
            let available = self
                .reader
                .fill_buf()
                .map_err(|source| DataFrameError::io_with_path(source, &self.path))?;
            if available.is_empty() {
                self.eof = true;
                if bytes.is_empty() {
                    return Ok(None);
                }
                tracker.finish()?;
                if bytes.last() != Some(&b'\n') {
                    rows = rows.saturating_add(1);
                }
                break;
            }

            // Inspect the buffered slice, then copy only this frame's prefix.
            // Leave subsequent records buffered for the next call.
            let limit = available.len().min(self.byte_cap - bytes.len());
            let slice = &available[..limit];
            let mut consumed = 0;
            let mut frame_complete = false;
            // Find quote-free record boundaries in bulk while retaining the
            // byte-wise tracker for quoted spans.
            // Tiny frames are faster through the existing byte-wise path than
            // through two separate bulk searches.
            if slice.len() >= 64
                && !tracker.in_quotes
                && self
                    .quote_char
                    .is_none_or(|quote| memchr::memchr(quote, slice).is_none())
            {
                consumed = limit;
                for offset in memchr::memchr_iter(b'\n', slice) {
                    rows = rows.saturating_add(1);
                    if rows == max_rows {
                        consumed = offset + 1;
                        frame_complete = true;
                        break;
                    }
                }
            } else {
                for &byte in slice {
                    consumed += 1;
                    if tracker.observe(byte) {
                        rows = rows.saturating_add(1);
                        if rows == max_rows {
                            frame_complete = true;
                            break;
                        }
                    }
                }
            }
            bytes.extend_from_slice(&available[..consumed]);

            // A frame that exactly fills the cap is valid at EOF. Read one excess
            // byte before rejecting it, as the quote-aware tail drain expects.
            let overflow =
                if !frame_complete && consumed < available.len() && bytes.len() == self.byte_cap {
                    let byte = available[consumed];
                    consumed += 1;
                    Some(byte)
                } else {
                    None
                };
            self.reader.consume(consumed);
            if let Some(byte) = overflow {
                self.discard_record_tail(tracker, byte)?;
                return Err(self.record_limit_error(context));
            }
            if frame_complete {
                break;
            }
        }

        Ok(Some(FramedBytes {
            bytes,
            rows,
            _reservation: reservation,
        }))
    }

    fn skip_record(&mut self, context: &BatchOpenContext) -> Result<()> {
        let mut tracker = QuoteTracker::new(self.quote_char);
        let mut bytes = 0usize;
        loop {
            let Some(byte) = self.read_byte()? else {
                self.eof = true;
                tracker.finish()?;
                return Ok(());
            };
            bytes = bytes.saturating_add(1);
            if bytes > self.byte_cap {
                self.discard_record_tail(tracker, byte)?;
                return Err(self.record_limit_error(context));
            }
            if tracker.observe(byte) {
                return Ok(());
            }
        }
    }

    fn read_byte(&mut self) -> Result<Option<u8>> {
        let mut byte = [0_u8; 1];
        match self.reader.read(&mut byte) {
            Ok(0) => Ok(None),
            Ok(_) => Ok(Some(byte[0])),
            Err(source) => Err(DataFrameError::io_with_path(source, &self.path)),
        }
    }

    fn discard_record_tail(&mut self, mut tracker: QuoteTracker, first: u8) -> Result<()> {
        if tracker.observe(first) {
            return Ok(());
        }
        while let Some(byte) = self.read_byte()? {
            if tracker.observe(byte) {
                return Ok(());
            }
        }
        self.eof = true;
        tracker.finish()
    }

    fn record_limit_error(&self, context: &BatchOpenContext) -> DataFrameError {
        DataFrameError::resource_limit_exceeded(
            context.budget.memory_limit_bytes(),
            context
                .budget
                .usage()
                .reserved_bytes
                .saturating_add(self.byte_cap as u64)
                .saturating_add(1),
            context.budget.max_in_flight_batches(),
            context.budget.usage().reserved_batches,
            ResourceScope::Source,
        )
    }
}

#[derive(Clone, Copy)]
struct QuoteTracker {
    quote: Option<u8>,
    in_quotes: bool,
    quote_pending: bool,
}

impl QuoteTracker {
    fn new(quote: Option<u8>) -> Self {
        Self {
            quote,
            in_quotes: false,
            quote_pending: false,
        }
    }

    fn observe(&mut self, byte: u8) -> bool {
        let Some(quote) = self.quote else {
            return byte == b'\n';
        };

        if self.quote_pending {
            if byte == quote {
                self.quote_pending = false;
                return false;
            }
            self.quote_pending = false;
            self.in_quotes = false;
        }
        if self.in_quotes {
            if byte == quote {
                self.quote_pending = true;
            }
            return false;
        }
        if byte == quote {
            self.in_quotes = true;
            false
        } else {
            byte == b'\n'
        }
    }

    fn finish(&mut self) -> Result<()> {
        if self.quote_pending {
            self.quote_pending = false;
            self.in_quotes = false;
        }
        if self.in_quotes {
            return Err(DataFrameError::schema_mismatch(
                "CSV input ended inside a quoted record",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io::{Cursor, Read};
    use std::num::NonZeroUsize;
    use std::path::PathBuf;
    use std::rc::Rc;

    use arrow::array::Int64Array;

    use proptest::prelude::*;

    use super::{BoundedCsvFramer, CsvBatchSourceFactory, FramedBytes, QuoteTracker};
    use crate::io::CsvReadOptions;
    use crate::physical::budget::{ResourceScope, StreamOptions};
    use crate::physical::BatchOpenContext;
    use crate::physical::DataFrameStream;
    use crate::DataFrameError;

    fn options(memory_limit_bytes: u64, batch_rows: usize) -> StreamOptions {
        StreamOptions::new(
            memory_limit_bytes,
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(batch_rows).unwrap(),
        )
    }

    struct FragmentedReader {
        inner: Cursor<Vec<u8>>,
        fragment: usize,
        fail_at: Option<usize>,
        failed: bool,
    }

    impl Read for FragmentedReader {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            let mut limit = output.len().min(self.fragment);
            if let Some(at) = self.fail_at.filter(|_| !self.failed) {
                let position = self.inner.position() as usize;
                if position == at {
                    self.failed = true;
                    return Err(std::io::Error::other("injected read failure"));
                }
                limit = limit.min(at.saturating_sub(position));
            }
            self.inner.read(&mut output[..limit])
        }
    }

    fn fragmented(
        bytes: &[u8],
        fragment: usize,
        cap: usize,
        quote: Option<u8>,
        fail_at: Option<usize>,
    ) -> BoundedCsvFramer<FragmentedReader> {
        BoundedCsvFramer::new(
            FragmentedReader {
                inner: Cursor::new(bytes.to_vec()),
                fragment,
                fail_at,
                failed: false,
            },
            PathBuf::from("fragmented.csv"),
            quote,
            cap,
        )
    }

    // Frozen byte-at-a-time reference from the implementation before this optimization.
    // QuoteTracker is unchanged; explicit record oracles below check quote semantics too.
    fn reference_next_frame<R: Read>(
        framer: &mut BoundedCsvFramer<R>,
        max_rows: usize,
        context: &BatchOpenContext,
    ) -> crate::Result<Option<FramedBytes>> {
        if framer.eof {
            return Ok(None);
        }
        let reservation = context
            .budget
            .reserve(ResourceScope::Source, framer.byte_cap as u64)?;
        let mut bytes = Vec::with_capacity(framer.byte_cap);
        let mut tracker = QuoteTracker::new(framer.quote_char);
        let mut rows = 0usize;
        loop {
            let Some(byte) = framer.read_byte()? else {
                framer.eof = true;
                if bytes.is_empty() {
                    return Ok(None);
                }
                tracker.finish()?;
                if bytes.last() != Some(&b'\n') {
                    rows = rows.saturating_add(1);
                }
                break;
            };
            if bytes.len() == framer.byte_cap {
                framer.discard_record_tail(tracker, byte)?;
                return Err(framer.record_limit_error(context));
            }
            bytes.push(byte);
            if tracker.observe(byte) {
                rows = rows.saturating_add(1);
                if rows == max_rows {
                    break;
                }
            }
        }
        Ok(Some(FramedBytes {
            bytes,
            rows,
            _reservation: reservation,
        }))
    }

    fn frame_snapshot(
        result: crate::Result<Option<FramedBytes>>,
        context: &BatchOpenContext,
        cap: usize,
    ) -> std::result::Result<Option<(Vec<u8>, usize)>, String> {
        let snapshot = match result {
            Ok(Some(frame)) => {
                assert_eq!(context.budget.usage().reserved_bytes, cap as u64);
                Ok(Some((frame.bytes.clone(), frame.rows)))
            }
            Ok(None) => Ok(None),
            Err(error) => Err(format!("{error:?}")),
        };
        assert_eq!(context.budget.usage().reserved_bytes, 0);
        assert_eq!(context.budget.usage().reserved_batches, 0);
        snapshot
    }

    #[test]
    fn fragmented_quoted_records_keep_header_boundaries_and_final_record() {
        let records: [&[u8]; 3] = [b"1,\"a\r\nb\"\r\n", b"2,\"c\"\"d\"\n", b"3,last"];
        let data = [b"id,label\r\n".as_slice(), records.concat().as_slice()].concat();
        for fragment in 1..=7 {
            let context = BatchOpenContext::new(options(4096, 1));
            let mut framer = fragmented(&data, fragment, 64, Some(b'"'), None);
            framer.skip_record(&context).unwrap();
            for record in records {
                assert_eq!(
                    frame_snapshot(framer.next_frame(1, &context), &context, 64).unwrap(),
                    Some((record.to_vec(), 1))
                );
            }
            assert!(framer.next_frame(1, &context).unwrap().is_none());
            assert!(framer.next_frame(1, &context).unwrap().is_none());
        }
    }

    #[test]
    fn bounded_csv_preserves_empty_null_and_escaped_text_across_batches() {
        use arrow::array::{Array, StringArray};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fields.csv");
        std::fs::write(&path, b"label\n\"\"\n\n\"x\"\"y\nz\"\n\0abc\nNA\n").unwrap();
        let mut read = CsvReadOptions::default().with_infer_schema_length(1);
        read.null_values = vec!["NA".to_owned()];
        let factory = CsvBatchSourceFactory::new(&path, read);
        let mut stream = DataFrameStream::from_factory(&factory, options(16 * 1024, 1)).unwrap();
        for expected in [Some(""), None, Some("x\"y\nz"), Some("\0abc"), None] {
            let frame = stream.next_batch().unwrap().unwrap();
            let chunks = frame.column("label").unwrap().to_arrow();
            let column = chunks[0].as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(column.iter().collect::<Vec<_>>(), vec![expected]);
        }
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn quoted_newline_in_later_full_buffer_stays_in_one_record() {
        let mut first = b"1,\"".to_vec();
        first.extend_from_slice(&[b'a'; 61]);
        first.extend_from_slice(&[b'b'; 20]);
        first.push(b'\n');
        first.extend_from_slice(&[b'c'; 43]);
        first.extend_from_slice(b"tail\"\n");
        let mut data = first.clone();
        data.extend_from_slice(b"2,ok\n");

        let context = BatchOpenContext::new(options(4096, 1));
        let mut framer = fragmented(&data, 64, 256, Some(b'"'), None);
        assert_eq!(
            frame_snapshot(framer.next_frame(1, &context), &context, 256).unwrap(),
            Some((first, 1))
        );
        assert_eq!(
            frame_snapshot(framer.next_frame(1, &context), &context, 256).unwrap(),
            Some((b"2,ok\n".to_vec(), 1))
        );
        assert!(framer.next_frame(1, &context).unwrap().is_none());
    }

    #[test]
    fn exact_cap_eof_and_quote_aware_overflow_drain_preserve_next_record() {
        for fragment in 1..=5 {
            let context = BatchOpenContext::new(options(4096, 1));
            for input in [b"abc".as_slice(), b"ab\n".as_slice()] {
                let mut framer = fragmented(input, fragment, 3, Some(b'"'), None);
                assert_eq!(
                    frame_snapshot(framer.next_frame(1, &context), &context, 3).unwrap(),
                    Some((input.to_vec(), 1))
                );
                assert!(framer.next_frame(1, &context).unwrap().is_none());
            }
            let mut framer = fragmented(b"\"a\nb\"\nok\n", fragment, 4, Some(b'"'), None);
            assert!(matches!(
                framer.next_frame(1, &context),
                Err(DataFrameError::ResourceLimitExceeded { .. })
            ));
            assert_eq!(context.budget.usage().reserved_bytes, 0);
            assert_eq!(
                frame_snapshot(framer.next_frame(1, &context), &context, 4).unwrap(),
                Some((b"ok\n".to_vec(), 1))
            );
        }
    }

    #[test]
    fn framing_error_releases_budget_and_retains_io_path() {
        let context = BatchOpenContext::new(options(4096, 1));
        let mut framer = fragmented(b"abc\n", 2, 8, Some(b'"'), Some(2));
        let error = framer.next_frame(1, &context).err().unwrap();
        assert!(
            matches!(error, DataFrameError::Io { path: Some(path), .. } if path.as_path() == std::path::Path::new("fragmented.csv"))
        );
        assert_eq!(context.budget.usage().reserved_bytes, 0);
        let mut framer = fragmented(b"\"unterminated", 2, 32, Some(b'"'), None);
        assert!(matches!(
            framer.next_frame(1, &context),
            Err(DataFrameError::SchemaMismatch { .. })
        ));
        assert!(framer.next_frame(1, &context).unwrap().is_none());
        assert_eq!(context.budget.usage().reserved_bytes, 0);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        #[test]
        fn buffered_framing_matches_byte_reference(
            bytes in proptest::collection::vec(prop::sample::select(vec![b'a', b'b', b'"', b'\n', b'\r', b',']), 0..193),
            fragment in 1usize..129, cap in 1usize..129, rows in 1usize..4,
            quoted in any::<bool>(), fault in any::<bool>(), fault_index in 0usize..193,
        ) {
            let quote = quoted.then_some(b'"');
            let fail_at = fault.then_some(fault_index.min(bytes.len()));
            let mut actual = fragmented(&bytes, fragment, cap, quote, fail_at);
            let mut reference = fragmented(&bytes, fragment, cap, quote, fail_at);
            let actual_context = BatchOpenContext::new(options(4096, rows));
            let reference_context = BatchOpenContext::new(options(4096, rows));
            let mut exhausted = false;
            for _ in 0..bytes.len()+3 {
                let observed = frame_snapshot(actual.next_frame(rows, &actual_context), &actual_context, cap);
                let expected = frame_snapshot(reference_next_frame(&mut reference, rows, &reference_context), &reference_context, cap);
                prop_assert_eq!(&observed, &expected);
                prop_assert_eq!(actual.eof, reference.eof);
                prop_assert_eq!(actual.reader.buffer(), reference.reader.buffer());
                prop_assert_eq!(actual.reader.get_ref().inner.position(), reference.reader.get_ref().inner.position());
                prop_assert_eq!(actual.reader.get_ref().failed, reference.reader.get_ref().failed);
                if matches!(observed, Ok(None)) { exhausted = true; break; }
            }
            prop_assert!(exhausted, "bounded input must reach EOF");
        }

        #[test]
        fn fast_framing_matches_byte_reference_across_record_edges(
            prefix_len in 64usize..129,
            tail in prop::sample::select(vec![
                b"\r\nnext\r\n".to_vec(),
                b"\nlast-without-newline".to_vec(),
                b"\n\"quoted\nfield\",tail\nend\n".to_vec(),
                b"\nnext\nthird\n".to_vec(),
            ]),
            cap in 64usize..193,
            rows in 1usize..4,
        ) {
            // The first fill_buf slice has 64 quote-free bytes, so this case
            // actually executes the bulk memchr branch before any later quote.
            let mut bytes = vec![b'a'; prefix_len];
            bytes.extend_from_slice(&tail);
            let mut actual = fragmented(&bytes, 64, cap, Some(b'"'), None);
            let mut reference = fragmented(&bytes, 64, cap, Some(b'"'), None);
            let actual_context = BatchOpenContext::new(options(4096, rows));
            let reference_context = BatchOpenContext::new(options(4096, rows));
            let mut exhausted = false;
            for _ in 0..bytes.len()+3 {
                let observed = frame_snapshot(actual.next_frame(rows, &actual_context), &actual_context, cap);
                let expected = frame_snapshot(reference_next_frame(&mut reference, rows, &reference_context), &reference_context, cap);
                prop_assert_eq!(&observed, &expected);
                prop_assert_eq!(actual.eof, reference.eof);
                prop_assert_eq!(actual.reader.buffer(), reference.reader.buffer());
                prop_assert_eq!(actual.reader.get_ref().inner.position(), reference.reader.get_ref().inner.position());
                if matches!(observed, Ok(None)) { exhausted = true; break; }
            }
            prop_assert!(exhausted, "bounded input must reach EOF after overflow drain");
        }
    }

    struct CountingReader {
        inner: Cursor<Vec<u8>>,
        reads: Rc<Cell<usize>>,
    }

    impl Read for CountingReader {
        fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
            self.reads.set(self.reads.get().saturating_add(1));
            self.inner.read(bytes)
        }
    }

    #[test]
    fn framing_large_batch_does_not_read_the_source_byte_by_byte() {
        let mut csv = String::new();
        for index in 0..8_192 {
            csv.push_str(&format!("{index},row-{index:05}\n"));
        }
        let reads = Rc::new(Cell::new(0));
        let reader = CountingReader {
            inner: Cursor::new(csv.into_bytes()),
            reads: reads.clone(),
        };
        let context = BatchOpenContext::new(options(64 * 1024 * 1024, 8_192));
        let mut framer = BoundedCsvFramer::new(
            reader,
            PathBuf::from("counting.csv"),
            Some(b'"'),
            2 * 1024 * 1024,
        );

        assert_eq!(
            framer.next_frame(8_192, &context).unwrap().unwrap().rows,
            8_192
        );
        assert!(
            reads.get() <= 32,
            "framing made {} underlying reads for one bounded batch",
            reads.get()
        );
    }

    #[test]
    fn quoted_newline_is_one_record_and_input_order_is_stable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quoted.csv");
        std::fs::write(&path, "a,b\n1,\"first\nline\"\n2,second\n").unwrap();

        let factory = CsvBatchSourceFactory::new(
            &path,
            CsvReadOptions::default().with_infer_schema_length(1),
        );
        let mut stream = DataFrameStream::from_factory(&factory, options(16 * 1024, 1)).unwrap();
        let first = stream.next_batch().unwrap().unwrap();
        let second = stream.next_batch().unwrap().unwrap();

        assert_eq!(first.height(), 1);
        assert_eq!(second.height(), 1);
        let first_values = first.column("a").unwrap().to_arrow();
        let second_values = second.column("a").unwrap().to_arrow();
        assert_eq!(
            first_values[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(
            second_values[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
    }

    #[test]
    fn batch_larger_than_the_legacy_frame_cap_is_admitted_within_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large-batch.csv");
        let mut csv = String::from("id,label\n");
        for index in 0..8_192 {
            csv.push_str(&format!("{index},row-{index:05}\n"));
        }
        std::fs::write(&path, csv).unwrap();

        let factory = CsvBatchSourceFactory::new(&path, CsvReadOptions::default());
        let mut stream =
            DataFrameStream::from_factory(&factory, options(64 * 1024 * 1024, 8_192)).unwrap();

        assert_eq!(stream.next_batch().unwrap().unwrap().height(), 8_192);
        assert!(stream.next_batch().unwrap().is_none());
    }

    #[test]
    fn oversized_record_fails_without_accumulating_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oversized.csv");
        std::fs::write(&path, format!("a\n{}\n", "x".repeat(256))).unwrap();

        let factory = CsvBatchSourceFactory::new(&path, CsvReadOptions::default());
        let err = match DataFrameStream::from_factory(&factory, options(512, 1)) {
            Ok(_) => panic!("oversized CSV record must not open a stream"),
            Err(error) => error,
        };
        assert!(matches!(err, DataFrameError::ResourceLimitExceeded { .. }));
    }

    #[test]
    fn schema_error_is_terminal_and_does_not_yield_another_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid.csv");
        std::fs::write(&path, "a,b\n1,2\n3,4,5\n").unwrap();

        let factory = CsvBatchSourceFactory::new(
            &path,
            CsvReadOptions::default().with_infer_schema_length(1),
        );
        let mut stream = DataFrameStream::from_factory(&factory, options(16 * 1024, 1)).unwrap();
        assert!(stream.next_batch().unwrap().is_some());
        assert!(matches!(
            stream.next_batch(),
            Err(DataFrameError::StreamFailed { .. })
        ));
        assert!(matches!(
            stream.next_batch(),
            Err(DataFrameError::StreamFailed { .. })
        ));
    }

    #[test]
    fn invalid_utf8_is_a_repeatable_decode_terminal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid-utf8.csv");
        std::fs::write(&path, b"a\nok\n\xff\n").unwrap();

        let factory = CsvBatchSourceFactory::new(
            &path,
            CsvReadOptions::default().with_infer_schema_length(1),
        );
        let mut stream = DataFrameStream::from_factory(&factory, options(16 * 1024, 1)).unwrap();
        assert!(stream.next_batch().unwrap().is_some());
        assert!(matches!(
            stream.next_batch(),
            Err(DataFrameError::StreamFailed {
                code: "decode_error",
                ..
            })
        ));
        assert!(matches!(
            stream.next_batch(),
            Err(DataFrameError::StreamFailed {
                code: "decode_error",
                ..
            })
        ));
    }
}
