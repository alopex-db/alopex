//! Preserve quoted empty strings across Arrow CSV's decoded-field interface.
use crate::{DataFrameError, Result};
use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use std::io::{self, BufRead, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

// A quoted empty field is encoded as a single NUL before Arrow sees it. An
// original field starting with NUL gets a second NUL so every input survives.
pub(super) struct TextFields<R> {
    input: R,
    delimiter: u8,
    quote: u8,
    header: bool,
    quoted: bool,
    field_start: bool,
    header_columns: usize,
    line: Vec<u8>,
    output: Vec<u8>,
    offset: usize,
    // Set once a data field received the leading NUL marker. Until then no
    // decoded value can start with NUL, so the decode scan has nothing to undo.
    marked: Arc<AtomicBool>,
    #[cfg(test)]
    fast: bool,
}

impl<R: BufRead> TextFields<R> {
    pub(super) fn new(input: R, delimiter: u8, quote: u8, header: bool) -> Self {
        Self {
            input,
            delimiter,
            quote,
            header,
            quoted: false,
            field_start: true,
            header_columns: 1,
            line: Vec::new(),
            output: Vec::new(),
            offset: 0,
            marked: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            fast: true,
        }
    }

    #[cfg(test)]
    fn with_fast(mut self, fast: bool) -> Self {
        self.fast = fast;
        self
    }

    /// Shared flag that becomes true when any data field was marked with a NUL.
    pub(super) fn marked(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.marked)
    }

    pub(super) fn with_column_count(mut self, columns: usize) -> Self {
        self.header_columns = columns;
        self
    }

    fn fill(&mut self) -> io::Result<bool> {
        self.line.clear();
        if self.input.read_until(b'\n', &mut self.line)? == 0 {
            return Ok(false);
        }
        self.output.clear();
        self.offset = 0;
        // Arrow skips a physically blank line. In a single-column file it is
        // one unquoted NULL row; give its CSV record an explicit empty field.
        if !self.header
            && !self.quoted
            && self.header_columns == 1
            && matches!(self.line.as_slice(), b"\n" | b"\r\n")
        {
            self.output.extend_from_slice(&[self.quote, self.quote]);
        }
        let mut i = 0;
        while i < self.line.len() {
            let byte = self.line[i];
            self.output.push(byte);
            i += 1;
            if self.quoted {
                if byte == self.quote {
                    if self.line.get(i) == Some(&self.quote) {
                        self.output.push(self.quote);
                        i += 1;
                    } else {
                        self.quoted = false;
                    }
                }
            } else if byte == self.delimiter {
                if self.header {
                    self.header_columns += 1;
                }
                self.field_start = true;
            } else if matches!(byte, b'\r' | b'\n') {
                self.header = false;
                self.field_start = true;
            } else if self.field_start {
                self.field_start = false;
                if byte == self.quote {
                    self.quoted = true;
                    let empty = self.line.get(i) == Some(&self.quote)
                        && self
                            .line
                            .get(i + 1)
                            .is_none_or(|c| *c == self.delimiter || matches!(*c, b'\n' | b'\r'));
                    if !self.header && (empty || self.line.get(i) == Some(&0)) {
                        self.output.push(0);
                        self.marked.store(true, Ordering::Relaxed);
                    }
                } else if !self.header && byte == 0 {
                    self.output.push(0);
                    self.marked.store(true, Ordering::Relaxed);
                }
            }
        }
        Ok(true)
    }
}

impl<R: BufRead> TextFields<R> {
    #[cfg(test)]
    fn pass_through_enabled(&self) -> bool {
        self.fast
    }

    #[cfg(not(test))]
    fn pass_through_enabled(&self) -> bool {
        true
    }

    /// Hand whole lines that contain neither the quote nor NUL straight to the
    /// caller. For such lines `fill` copies every byte unchanged and only
    /// records line-start state, so the bytes and the state match exactly.
    /// Not used in the header, inside a quoted field, or for one-column input
    /// (where a blank line needs an explicit empty field).
    fn pass_through(&mut self, buf: &mut [u8]) -> io::Result<Option<usize>> {
        if self.header || self.quoted || self.header_columns == 1 {
            return Ok(None);
        }
        let available = self.input.fill_buf()?;
        let window = &available[..available.len().min(buf.len())];
        let limit = memchr::memchr2(self.quote, 0, window).unwrap_or(window.len());
        let Some(end) = memchr::memrchr(b'\n', &window[..limit]) else {
            return Ok(None);
        };
        let length = end + 1;
        buf[..length].copy_from_slice(&window[..length]);
        self.input.consume(length);
        self.field_start = true;
        Ok(Some(length))
    }
}

impl<R: BufRead> Read for TextFields<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.offset == self.output.len() {
            if self.pass_through_enabled() {
                if let Some(length) = self.pass_through(buf)? {
                    return Ok(length);
                }
            }
            if !self.fill()? {
                return Ok(0);
            }
        }
        let n = buf.len().min(self.output.len() - self.offset);
        buf[..n].copy_from_slice(&self.output[self.offset..self.offset + n]);
        self.offset += n;
        Ok(n)
    }
}

pub(super) fn decode_text_fields(batch: RecordBatch, marked: &AtomicBool) -> Result<RecordBatch> {
    // No data field was marked, so no decoded value can start with NUL.
    if !marked.load(Ordering::Relaxed) {
        return Ok(batch);
    }
    let mut columns = batch.columns().to_vec();
    for column in &mut columns {
        if column.data_type() != &DataType::Utf8 {
            continue;
        }
        let text = column.as_string::<i32>();
        if text.iter().flatten().any(|s| s.starts_with('\0')) {
            *column = Arc::new(StringArray::from_iter(
                text.iter()
                    .map(|s| s.map(|s| s.strip_prefix('\0').unwrap_or(s))),
            ));
        }
    }
    if columns.is_empty() {
        return Ok(batch);
    }
    RecordBatch::try_new(batch.schema(), columns).map_err(|source| DataFrameError::Arrow { source })
}

pub(super) fn write_field(output: &mut impl Write, value: &str) -> io::Result<()> {
    if !value.is_empty()
        && !value
            .bytes()
            .any(|b| matches!(b, b',' | b'"' | b'\n' | b'\r'))
    {
        return output.write_all(value.as_bytes());
    }
    output.write_all(b"\"")?;
    let mut parts = value.split('"');
    output.write_all(parts.next().unwrap_or_default().as_bytes())?;
    for part in parts {
        output.write_all(b"\"\"")?;
        output.write_all(part.as_bytes())?;
    }
    output.write_all(b"\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::io::{BufReader, Cursor};

    fn drain(
        bytes: &[u8],
        header: bool,
        columns: usize,
        fast: bool,
        capacity: usize,
        read_size: usize,
    ) -> (Vec<u8>, bool) {
        let input = BufReader::with_capacity(capacity, Cursor::new(bytes.to_vec()));
        let mut fields = TextFields::new(input, b',', b'"', header)
            .with_column_count(columns)
            .with_fast(fast);
        let marked = fields.marked();
        let mut out = Vec::new();
        let mut buf = vec![0u8; read_size];
        loop {
            let n = fields.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        (out, marked.load(Ordering::Relaxed))
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]
        #[test]
        fn pass_through_matches_the_state_machine(
            bytes in prop::collection::vec(
                prop::sample::select(vec![b'a', b'b', b' ', b',', b'"', b'\n', b'\r', 0u8]),
                0..160,
            ),
            header in any::<bool>(),
            columns in 1usize..4,
            capacity in 1usize..24,
            read_size in 1usize..48,
        ) {
            let slow = drain(&bytes, header, columns, false, capacity, read_size);
            let fast = drain(&bytes, header, columns, true, capacity, read_size);
            prop_assert_eq!(slow, fast);
        }
    }

    #[test]
    fn plain_lines_are_handed_over_without_marking() {
        let data = b"id,label\n1,a\n2,\n3,b\n";
        let (out, marked) = drain(data, true, 1, true, 8192, 8192);
        assert_eq!(out, data);
        assert!(!marked);
        let (out, marked) = drain(b"1,\"\"\n2,x\n", false, 2, true, 8192, 8192);
        assert_eq!(out, b"1,\"\0\"\n2,x\n");
        assert!(marked);
    }
}
