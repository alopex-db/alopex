//! Preserve quoted empty strings across Arrow CSV's decoded-field interface.
use crate::{DataFrameError, Result};
use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use std::io::{self, BufRead, Read, Write};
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
        }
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
                    }
                } else if !self.header && byte == 0 {
                    self.output.push(0);
                }
            }
        }
        Ok(true)
    }
}

impl<R: BufRead> Read for TextFields<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || (self.offset == self.output.len() && !self.fill()?) {
            return Ok(0);
        }
        let n = buf.len().min(self.output.len() - self.offset);
        buf[..n].copy_from_slice(&self.output[self.offset..self.offset + n]);
        self.offset += n;
        Ok(n)
    }
}

pub(super) fn decode_text_fields(batch: RecordBatch) -> Result<RecordBatch> {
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
