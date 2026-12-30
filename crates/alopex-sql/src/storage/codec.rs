use std::convert::TryFrom;

use crate::planner::ResolvedType;

use super::error::{Result, StorageError};
use super::value::SqlValue;

const MAX_INLINE_BYTES: usize = 16 * 1024 * 1024; // 16 MiB guard for Text/Blob payloads
const MAX_VECTOR_LEN: usize = 4 * 1024 * 1024; // 4 million elements (~16 MiB of f32)
const MAX_NESTED_ELEMENTS: usize = 100_000;
const MAX_NESTED_DEPTH: usize = 16;

/// RowCodec converts between `Vec<SqlValue>` and a binary TLV format with a null bitmap.
///
/// Format:
/// ```text
/// [column_count: u16 LE]
/// [null_bitmap: ceil(count/8) bytes] // bit=1 means NULL
/// for each non-null column:
///     [type_tag: u8]
///     [value_bytes: variable length]
/// ```
pub struct RowCodec;

/// Guard a fixed-width prefix learned from the first matching row in a scan.
#[derive(Default)]
pub(crate) struct BooleanScanPrefix {
    shape: Option<(u128, u128, usize)>,
}

impl BooleanScanPrefix {
    pub(crate) fn matches(&mut self, row: &[u8], column: usize, expected: bool) -> Result<bool> {
        // Up to eight columns share one null-bitmap byte.
        let (count, bitmap, payload) = match row {
            [count @ 1..=8, 0, _, rest @ ..] => (usize::from(*count), &row[2..3], rest),
            _ => split_row(row)?,
        };
        if column >= count || column >= 8 || bitmap[0] != 0 || payload.len() < 16 {
            return RowCodec::boolean_column_equals(row, column, expected);
        }
        let word = u128::from_le_bytes(payload[..16].try_into().unwrap());
        if self.shape.is_none() {
            let mut mask = 0u128;
            let mut offset = 0;
            for _ in 0..column {
                if offset >= 15 {
                    break;
                }
                let width = match payload[offset] {
                    1 | 3 | 10 => 5,
                    2 | 4 | 8 | 11 => 9,
                    _ => return RowCodec::boolean_column_equals(row, column, expected),
                };
                mask |= 255u128 << (8 * offset);
                offset += width;
            }
            if offset < 15 && payload[offset] == 7 {
                mask |= 255u128 << (8 * offset);
                self.shape = Some((mask, word & mask, offset + 1));
            }
        }
        if let Some((_, _, value)) = self
            .shape
            .filter(|(mask, pattern, value)| word & mask == *pattern && payload[*value] <= 1)
        {
            return Ok(payload[value] == u8::from(expected));
        }
        RowCodec::boolean_column_equals(row, column, expected)
    }
}

/// Decoded backing and its aggregate reservation move and drop together.
pub struct AdmittedRow<G> {
    values: Vec<SqlValue>,
    _guard: G,
}

impl<G> AdmittedRow<G> {
    pub(crate) fn into_parts(self) -> (Vec<SqlValue>, G) {
        (self.values, self._guard)
    }
}

impl<G> AsRef<[SqlValue]> for AdmittedRow<G> {
    fn as_ref(&self) -> &[SqlValue] {
        &self.values
    }
}

#[derive(Debug)]
pub enum AdmittedDecodeError {
    Corrupt(&'static str),
    UnsupportedJson,
    Admission(alopex_core::Error),
    Storage(StorageError),
}

type PlanResult<T> = std::result::Result<T, AdmittedDecodeError>;

fn take<'a>(input: &mut &'a [u8], n: usize) -> PlanResult<&'a [u8]> {
    let (head, tail) = input
        .split_at_checked(n)
        .ok_or(AdmittedDecodeError::Corrupt("truncated row"))?;
    *input = tail;
    Ok(head)
}

fn length(input: &mut &[u8]) -> PlanResult<usize> {
    Ok(u32::from_le_bytes(take(input, 4)?.try_into().unwrap()) as usize)
}

struct Capacity(usize);

impl Capacity {
    fn slots<T>(&mut self, n: usize) -> PlanResult<()> {
        self.0 = n
            .checked_mul(size_of::<T>())
            .and_then(|v| self.0.checked_add(v))
            .ok_or(AdmittedDecodeError::Corrupt("capacity overflow"))?;
        Ok(())
    }

    fn value(&mut self, input: &mut &[u8], depth: usize) -> PlanResult<()> {
        use AdmittedDecodeError::Corrupt;
        if depth > MAX_NESTED_DEPTH {
            return Err(Corrupt("depth limit"));
        }
        let tag = take(input, 1)?[0];
        match tag {
            0 => (),
            1 | 3 | 10 => {
                take(input, 4)?;
            }
            2 | 4 | 8 | 11 => {
                take(input, 8)?;
            }
            7 => {
                if take(input, 1)?[0] > 1 {
                    return Err(Corrupt("invalid boolean"));
                }
            }
            12 => {
                take(input, 16)?;
            }
            13 => {
                take(input, 17)?;
            }
            5 | 6 | 14 => {
                let n = length(input)?;
                if n > MAX_INLINE_BYTES {
                    return Err(Corrupt("inline length limit"));
                }
                let raw = take(input, n)?;
                if tag != 6 {
                    std::str::from_utf8(raw).map_err(|_| Corrupt("invalid UTF-8"))?;
                }
                if tag == 14 {
                    return Err(AdmittedDecodeError::UnsupportedJson);
                }
                self.slots::<u8>(n)?;
            }
            9 => {
                let n = length(input)?;
                if n > MAX_VECTOR_LEN {
                    return Err(Corrupt("vector length limit"));
                }
                take(input, n * 4)?;
                self.slots::<f32>(n)?;
            }
            15..=17 => {
                let n = length(input)?;
                if n > MAX_NESTED_ELEMENTS {
                    return Err(Corrupt("nested count limit"));
                }
                match tag {
                    15 => self.slots::<SqlValue>(n)?,
                    16 => self.slots::<(SqlValue, SqlValue)>(n)?,
                    _ => self.slots::<(String, SqlValue)>(n)?,
                }
                for _ in 0..n {
                    if tag == 17 {
                        let len = length(input)?;
                        std::str::from_utf8(take(input, len)?)
                            .map_err(|_| Corrupt("invalid field name"))?;
                        self.slots::<u8>(len)?;
                    }
                    for _ in 0..if tag == 16 { 2 } else { 1 } {
                        let len = length(input)?;
                        let mut nested = take(input, len)?;
                        self.value(&mut nested, depth + 1)?;
                        if !nested.is_empty() {
                            return Err(Corrupt("trailing nested bytes"));
                        }
                    }
                }
            }
            _ => return Err(Corrupt("unknown type tag")),
        }
        Ok(())
    }
}

#[cfg(test)]
std::thread_local! { static MATERIALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
std::thread_local! { static COPIED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
std::thread_local! { static LAST_PAYLOAD: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) }; }

#[cfg(test)]
fn observe_payload_copy(owned: &Vec<u8>) {
    COPIED_BYTES.with(|n| n.set(n.get() + owned.capacity()));
    LAST_PAYLOAD.with(|seen| seen.set((owned.as_ptr() as usize, owned.capacity())));
}

impl RowCodec {
    #[cfg(test)]
    pub(crate) fn materializations() -> usize {
        MATERIALIZATIONS.with(std::cell::Cell::get)
    }

    /// Reserve all decoded backing before materializing. Transfer the whole row
    /// to its next owner. A smaller backing requires a separately admitted copy.
    pub fn decode_admitted<G>(
        bytes: &[u8],
        admit: impl FnOnce(usize) -> alopex_core::Result<G>,
    ) -> PlanResult<AdmittedRow<G>> {
        Self::decode_projected_admitted(bytes, &|_| true, admit)
    }

    /// Keep ordinal slots, replacing unselected fields with NULL. Each selected
    /// ordinal has one owner. JSON (including skipped JSON) remains unsupported.
    pub(crate) fn decode_projected_admitted<G>(
        bytes: &[u8],
        selected: &dyn Fn(usize) -> bool,
        admit: impl FnOnce(usize) -> alopex_core::Result<G>,
    ) -> PlanResult<AdmittedRow<G>> {
        let mut input = bytes;
        let count = u16::from_le_bytes(take(&mut input, 2)?.try_into().unwrap()) as usize;
        let bitmap = take(&mut input, count.div_ceil(8))?;
        let payload = input;
        let mut plan = Capacity(0);
        plan.slots::<SqlValue>(count)?;
        for i in 0..count {
            if bitmap[i / 8] & (1 << (i % 8)) == 0 {
                let mut field = Capacity(0);
                field.value(&mut input, 0)?;
                if selected(i) {
                    plan.slots::<u8>(field.0)?;
                }
            }
        }
        if !input.is_empty() {
            return Err(AdmittedDecodeError::Corrupt("trailing row bytes"));
        }
        let guard = admit(plan.0).map_err(AdmittedDecodeError::Admission)?;
        #[cfg(test)]
        MATERIALIZATIONS.with(|n| n.set(n.get() + 1));
        let mut values = Vec::with_capacity(count);
        let mut input = payload;
        for i in 0..count {
            let mut value = SqlValue::Null;
            if bitmap[i / 8] & (1 << (i % 8)) == 0 {
                if selected(i) {
                    let tag = take(&mut input, 1)?[0];
                    let mut cursor = 0;
                    value = decode_value(tag, input, &mut cursor)
                        .map_err(AdmittedDecodeError::Storage)?;
                    input = &input[cursor..];
                } else {
                    Capacity(0).value(&mut input, 0)?;
                }
            }
            values.push(value);
        }
        Ok(AdmittedRow {
            values,
            _guard: guard,
        })
    }
}

impl RowCodec {
    /// Encode a row into binary form.
    pub fn encode(row: &[SqlValue]) -> Vec<u8> {
        let column_count =
            u16::try_from(row.len()).expect("row column count exceeds u16::MAX (design limit)");
        let null_bytes = (column_count as usize).div_ceil(8);

        // Pre-allocate roughly: header + bitmap + average 8 bytes per column.
        let mut buf = Vec::with_capacity(2 + null_bytes + row.len() * 8);
        buf.extend_from_slice(&column_count.to_le_bytes());

        let mut null_bitmap = vec![0u8; null_bytes];
        for (idx, val) in row.iter().enumerate() {
            if val.is_null() {
                null_bitmap[idx / 8] |= 1 << (idx % 8);
            }
        }
        buf.extend_from_slice(&null_bitmap);

        for value in row {
            if value.is_null() {
                continue;
            }
            buf.push(value.type_tag());
            encode_value(value, &mut buf);
        }

        buf
    }

    /// Decode a row from binary form.
    pub fn decode(bytes: &[u8]) -> Result<Vec<SqlValue>> {
        #[cfg(test)]
        MATERIALIZATIONS.with(|n| n.set(n.get() + 1));
        let mut cursor = 0;
        if bytes.len() < 2 {
            return Err(StorageError::CorruptedData {
                reason: "missing column count".into(),
            });
        }

        let column_count =
            u16::from_le_bytes(bytes[cursor..cursor + 2].try_into().unwrap()) as usize;
        cursor += 2;

        let null_bytes = column_count.div_ceil(8);
        if bytes.len() < cursor + null_bytes {
            return Err(StorageError::CorruptedData {
                reason: "missing null bitmap".into(),
            });
        }
        let null_bitmap = &bytes[cursor..cursor + null_bytes];
        cursor += null_bytes;

        let mut values = Vec::with_capacity(column_count);
        for idx in 0..column_count {
            let is_null = (null_bitmap[idx / 8] & (1 << (idx % 8))) != 0;
            if is_null {
                values.push(SqlValue::Null);
                continue;
            }

            if cursor >= bytes.len() {
                return Err(StorageError::CorruptedData {
                    reason: "missing type tag".into(),
                });
            }
            let tag = bytes[cursor];
            cursor += 1;

            let value = decode_value(tag, bytes, &mut cursor)?;
            values.push(value);
        }

        if cursor != bytes.len() {
            return Err(StorageError::CorruptedData {
                reason: "trailing bytes after decoding row".into(),
            });
        }

        Ok(values)
    }

    /// True when column `index` is a non-null boolean equal to `expected`.
    ///
    /// Null and a different boolean are false. A non-boolean tag is corrupt.
    /// Other columns are skipped without allocating their values.
    pub(crate) fn boolean_column_equals(
        bytes: &[u8],
        index: usize,
        expected: bool,
    ) -> Result<bool> {
        let (count, bitmap, mut payload) = split_row(bytes)?;
        if index >= count {
            return Err(StorageError::CorruptedData {
                reason: "boolean column index past the row".into(),
            });
        }
        for column in 0..count {
            if null_at(bitmap, column) {
                if column == index {
                    return Ok(false);
                }
                continue;
            }
            if column == index {
                let tag = take_storage(&mut payload, 1)?[0];
                if tag != 0x07 {
                    return Err(StorageError::CorruptedData {
                        reason: "boolean filter column is not a boolean".into(),
                    });
                }
                return match take_storage(&mut payload, 1)?[0] {
                    0 => Ok(!expected),
                    1 => Ok(expected),
                    _ => Err(StorageError::CorruptedData {
                        reason: "invalid boolean value".into(),
                    }),
                };
            }
            Capacity(0)
                .value(&mut payload, 0)
                .map_err(storage_from_admit)?;
        }
        Err(StorageError::CorruptedData {
            reason: "boolean column was not in the row".into(),
        })
    }

    /// Decode only `ordinals`, in that order. Unselected fields are skipped.
    pub(crate) fn decode_ordinals(bytes: &[u8], ordinals: &[usize]) -> Result<Vec<SqlValue>> {
        let (count, bitmap, mut payload) = split_row(bytes)?;
        if ordinals.iter().any(|index| *index >= count) {
            return Err(StorageError::CorruptedData {
                reason: "projected column index past the row".into(),
            });
        }
        let mut values = vec![SqlValue::Null; ordinals.len()];
        for column in 0..count {
            if null_at(bitmap, column) {
                continue;
            }
            let matches = ordinals.iter().filter(|index| **index == column).count();
            if matches == 0 {
                Capacity(0)
                    .value(&mut payload, 0)
                    .map_err(storage_from_admit)?;
                continue;
            }
            let tag = take_storage(&mut payload, 1)?[0];
            let mut cursor = 0;
            let value = decode_value(tag, payload, &mut cursor)?;
            payload = payload
                .get(cursor..)
                .ok_or_else(|| StorageError::CorruptedData {
                    reason: "truncated projected value".into(),
                })?;
            if matches == 1 {
                for (slot, index) in ordinals.iter().enumerate() {
                    if *index == column {
                        values[slot] = value;
                        break;
                    }
                }
            } else {
                for (slot, index) in ordinals.iter().enumerate() {
                    if *index == column {
                        values[slot] = value.clone();
                    }
                }
            }
        }
        if !payload.is_empty() {
            return Err(StorageError::CorruptedData {
                reason: "trailing bytes after decoding row".into(),
            });
        }
        Ok(values)
    }

    /// Decode with schema validation.
    pub fn decode_with_schema(bytes: &[u8], schema: &[ResolvedType]) -> Result<Vec<SqlValue>> {
        let values = Self::decode(bytes)?;

        if values.len() != schema.len() {
            return Err(StorageError::CorruptedData {
                reason: format!(
                    "column count mismatch: encoded={}, expected={}",
                    values.len(),
                    schema.len()
                ),
            });
        }

        values
            .into_iter()
            .zip(schema.iter())
            .map(|(value, ty)| ensure_type(value, ty))
            .collect()
    }
}

fn split_row(bytes: &[u8]) -> Result<(usize, &[u8], &[u8])> {
    if bytes.len() < 2 {
        return Err(StorageError::CorruptedData {
            reason: "missing column count".into(),
        });
    }
    let count = u16::from_le_bytes(bytes[0..2].try_into().unwrap()) as usize;
    let null_bytes = count.div_ceil(8);
    let header = 2 + null_bytes;
    if bytes.len() < header {
        return Err(StorageError::CorruptedData {
            reason: "missing null bitmap".into(),
        });
    }
    Ok((count, &bytes[2..header], &bytes[header..]))
}

fn null_at(bitmap: &[u8], column: usize) -> bool {
    bitmap[column / 8] & (1 << (column % 8)) != 0
}

fn take_storage<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (head, tail) = input
        .split_at_checked(len)
        .ok_or_else(|| StorageError::CorruptedData {
            reason: "truncated row".into(),
        })?;
    *input = tail;
    Ok(head)
}

fn storage_from_admit(err: AdmittedDecodeError) -> StorageError {
    match err {
        AdmittedDecodeError::Storage(err) => err,
        AdmittedDecodeError::Corrupt(reason) => StorageError::CorruptedData {
            reason: reason.to_string(),
        },
        AdmittedDecodeError::UnsupportedJson => StorageError::CorruptedData {
            reason: "JSON values are not skipped on the boolean scan".into(),
        },
        AdmittedDecodeError::Admission(err) => StorageError::CorruptedData {
            reason: err.to_string(),
        },
    }
}

fn encode_value(value: &SqlValue, buf: &mut Vec<u8>) {
    match value {
        SqlValue::Null => {}
        SqlValue::Integer(v) => buf.extend_from_slice(&v.to_le_bytes()),
        SqlValue::BigInt(v) => buf.extend_from_slice(&v.to_le_bytes()),
        SqlValue::Float(v) => buf.extend_from_slice(&v.to_bits().to_le_bytes()),
        SqlValue::Double(v) => buf.extend_from_slice(&v.to_bits().to_le_bytes()),
        SqlValue::Text(s) => {
            let len = u32::try_from(s.len())
                .expect("text length exceeds u32::MAX (design limit for row encoding)");
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(s.as_bytes());
        }
        SqlValue::Blob(bytes) => {
            let len = u32::try_from(bytes.len())
                .expect("blob length exceeds u32::MAX (design limit for row encoding)");
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        SqlValue::Boolean(b) => buf.push(u8::from(*b)),
        SqlValue::Timestamp(v) => buf.extend_from_slice(&v.to_le_bytes()),
        SqlValue::Vector(values) => {
            let len = u32::try_from(values.len())
                .expect("vector length exceeds u32::MAX (design limit for row encoding)");
            buf.extend_from_slice(&len.to_le_bytes());
            for f in values {
                buf.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        SqlValue::Date(v) => buf.extend_from_slice(&v.to_le_bytes()),
        SqlValue::Time(v) => buf.extend_from_slice(&v.to_le_bytes()),
        SqlValue::Interval {
            months,
            days,
            micros,
        } => {
            buf.extend_from_slice(&months.to_le_bytes());
            buf.extend_from_slice(&days.to_le_bytes());
            buf.extend_from_slice(&micros.to_le_bytes());
        }
        SqlValue::Decimal(value) => {
            buf.extend_from_slice(&value.coefficient.to_le_bytes());
            buf.push(value.scale);
        }
        SqlValue::Json(value) => {
            let bytes = value.as_str().as_bytes();
            let len = u32::try_from(bytes.len())
                .expect("JSON length exceeds u32::MAX (design limit for row encoding)");
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        SqlValue::Array(values) => {
            buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for value in values {
                encode_nested(value, buf);
            }
        }
        SqlValue::Map(values) => {
            buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for (key, value) in values {
                encode_nested(key, buf);
                encode_nested(value, buf);
            }
        }
        SqlValue::Struct(values) => {
            buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for (name, value) in values {
                buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
                buf.extend_from_slice(name.as_bytes());
                encode_nested(value, buf);
            }
        }
    }
}

fn decode_value(tag: u8, bytes: &[u8], cursor: &mut usize) -> Result<SqlValue> {
    decode_value_depth(tag, bytes, cursor, 0)
}

fn encode_nested(value: &SqlValue, buf: &mut Vec<u8>) {
    let mut encoded = vec![value.type_tag()];
    encode_value(value, &mut encoded);
    buf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
    buf.extend_from_slice(&encoded);
}

fn decode_nested(bytes: &[u8], depth: usize) -> Result<SqlValue> {
    let Some((&tag, payload)) = bytes.split_first() else {
        return Err(StorageError::CorruptedData {
            reason: "missing nested type tag".into(),
        });
    };
    let mut cursor = 0;
    let value = decode_value_depth(tag, payload, &mut cursor, depth)?;
    if cursor != payload.len() {
        return Err(StorageError::CorruptedData {
            reason: "trailing nested value bytes".into(),
        });
    }
    Ok(value)
}

fn decode_value_depth(tag: u8, bytes: &[u8], cursor: &mut usize, depth: usize) -> Result<SqlValue> {
    if depth > MAX_NESTED_DEPTH {
        return Err(StorageError::CorruptedData {
            reason: "nested value exceeds depth 16".into(),
        });
    }
    let mut take = |len: usize, reason: &'static str| -> Result<&[u8]> {
        let end = cursor
            .checked_add(len)
            .ok_or_else(|| StorageError::CorruptedData {
                reason: reason.to_string(),
            })?;
        if end > bytes.len() {
            return Err(StorageError::CorruptedData {
                reason: reason.to_string(),
            });
        }
        let slice = &bytes[*cursor..end];
        *cursor = end;
        Ok(slice)
    };

    match tag {
        0x00 => Ok(SqlValue::Null),
        0x01 => {
            let raw = take(4, "truncated Integer value")?;
            Ok(SqlValue::Integer(i32::from_le_bytes(
                raw.try_into().unwrap(),
            )))
        }
        0x02 => {
            let raw = take(8, "truncated BigInt value")?;
            Ok(SqlValue::BigInt(i64::from_le_bytes(
                raw.try_into().unwrap(),
            )))
        }
        0x03 => {
            let raw = take(4, "truncated Float value")?;
            Ok(SqlValue::Float(f32::from_bits(u32::from_le_bytes(
                raw.try_into().unwrap(),
            ))))
        }
        0x04 => {
            let raw = take(8, "truncated Double value")?;
            Ok(SqlValue::Double(f64::from_bits(u64::from_le_bytes(
                raw.try_into().unwrap(),
            ))))
        }
        0x05 => {
            let len_bytes = take(4, "truncated Text length")?;
            let len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
            if len > MAX_INLINE_BYTES {
                return Err(StorageError::CorruptedData {
                    reason: format!("text length exceeds limit: {len}"),
                });
            }
            let raw = take(len, "truncated Text payload")?;
            let owned = raw.to_vec();
            #[cfg(test)]
            observe_payload_copy(&owned);
            let s = String::from_utf8(owned).map_err(|_| StorageError::CorruptedData {
                reason: "invalid UTF-8 in Text".into(),
            })?;
            Ok(SqlValue::Text(s))
        }
        0x06 => {
            let len_bytes = take(4, "truncated Blob length")?;
            let len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
            if len > MAX_INLINE_BYTES {
                return Err(StorageError::CorruptedData {
                    reason: format!("blob length exceeds limit: {len}"),
                });
            }
            let raw = take(len, "truncated Blob payload")?;
            let owned = raw.to_vec();
            #[cfg(test)]
            observe_payload_copy(&owned);
            Ok(SqlValue::Blob(owned))
        }
        0x07 => {
            let raw = take(1, "truncated Boolean")?[0];
            match raw {
                0 => Ok(SqlValue::Boolean(false)),
                1 => Ok(SqlValue::Boolean(true)),
                other => Err(StorageError::CorruptedData {
                    reason: format!("invalid boolean value: {}", other),
                }),
            }
        }
        0x08 => {
            let raw = take(8, "truncated Timestamp value")?;
            Ok(SqlValue::Timestamp(i64::from_le_bytes(
                raw.try_into().unwrap(),
            )))
        }
        0x09 => {
            let len_bytes = take(4, "truncated Vector length")?;
            let len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
            if len > MAX_VECTOR_LEN {
                return Err(StorageError::CorruptedData {
                    reason: format!("vector length exceeds limit: {len}"),
                });
            }
            let total = len
                .checked_mul(4)
                .ok_or_else(|| StorageError::CorruptedData {
                    reason: "vector length overflow".into(),
                })?;
            let raw = take(total, "truncated Vector payload")?;

            let mut values = Vec::with_capacity(len);
            for chunk in raw.as_chunks::<4>().0 {
                values.push(f32::from_bits(u32::from_le_bytes(*chunk)));
            }
            Ok(SqlValue::Vector(values))
        }
        0x0a => Ok(SqlValue::Date(i32::from_le_bytes(
            take(4, "truncated Date value")?.try_into().unwrap(),
        ))),
        0x0b => Ok(SqlValue::Time(i64::from_le_bytes(
            take(8, "truncated Time value")?.try_into().unwrap(),
        ))),
        0x0c => Ok(SqlValue::Interval {
            months: i32::from_le_bytes(take(4, "truncated Interval months")?.try_into().unwrap()),
            days: i32::from_le_bytes(take(4, "truncated Interval days")?.try_into().unwrap()),
            micros: i64::from_le_bytes(take(8, "truncated Interval micros")?.try_into().unwrap()),
        }),
        0x0d => Ok(SqlValue::Decimal(super::DecimalValue::new(
            i128::from_le_bytes(
                take(16, "truncated Decimal coefficient")?
                    .try_into()
                    .unwrap(),
            ),
            take(1, "truncated Decimal scale")?[0],
        ))),
        0x0e => {
            let len =
                u32::from_le_bytes(take(4, "truncated JSON length")?.try_into().unwrap()) as usize;
            if len > MAX_INLINE_BYTES {
                return Err(StorageError::CorruptedData {
                    reason: format!("JSON length exceeds limit: {len}"),
                });
            }
            let text = std::str::from_utf8(take(len, "truncated JSON payload")?).map_err(|_| {
                StorageError::CorruptedData {
                    reason: "invalid UTF-8 in JSON".into(),
                }
            })?;
            Ok(SqlValue::Json(super::JsonValue::parse(text).map_err(
                |_| StorageError::CorruptedData {
                    reason: "invalid JSON payload".into(),
                },
            )?))
        }
        0x0f => {
            let len =
                u32::from_le_bytes(take(4, "truncated Array length")?.try_into().unwrap()) as usize;
            if len > MAX_NESTED_ELEMENTS {
                return Err(StorageError::CorruptedData {
                    reason: format!("array length exceeds limit: {len}"),
                });
            }
            let mut values = Vec::with_capacity(len);
            for _ in 0..len {
                let size = u32::from_le_bytes(
                    take(4, "truncated nested value length")?
                        .try_into()
                        .unwrap(),
                ) as usize;
                values.push(decode_nested(
                    take(size, "truncated nested value")?,
                    depth + 1,
                )?);
            }
            Ok(SqlValue::Array(values))
        }
        0x10 => {
            let len =
                u32::from_le_bytes(take(4, "truncated Map length")?.try_into().unwrap()) as usize;
            if len > MAX_NESTED_ELEMENTS {
                return Err(StorageError::CorruptedData {
                    reason: format!("map length exceeds limit: {len}"),
                });
            }
            let mut values = Vec::with_capacity(len);
            for _ in 0..len {
                let key_size =
                    u32::from_le_bytes(take(4, "truncated map key length")?.try_into().unwrap())
                        as usize;
                let key = decode_nested(take(key_size, "truncated map key")?, depth + 1)?;
                let value_size =
                    u32::from_le_bytes(take(4, "truncated map value length")?.try_into().unwrap())
                        as usize;
                let value = decode_nested(take(value_size, "truncated map value")?, depth + 1)?;
                values.push((key, value));
            }
            Ok(SqlValue::Map(values))
        }
        0x11 => {
            let len = u32::from_le_bytes(take(4, "truncated Struct length")?.try_into().unwrap())
                as usize;
            if len > MAX_NESTED_ELEMENTS {
                return Err(StorageError::CorruptedData {
                    reason: format!("struct length exceeds limit: {len}"),
                });
            }
            let mut values = Vec::with_capacity(len);
            for _ in 0..len {
                let name_len = u32::from_le_bytes(
                    take(4, "truncated struct field name length")?
                        .try_into()
                        .unwrap(),
                ) as usize;
                let name = std::str::from_utf8(take(name_len, "truncated struct field name")?)
                    .map_err(|_| StorageError::CorruptedData {
                        reason: "invalid UTF-8 in struct field name".into(),
                    })?
                    .to_string();
                let value_size = u32::from_le_bytes(
                    take(4, "truncated struct field length")?
                        .try_into()
                        .unwrap(),
                ) as usize;
                let value = decode_nested(take(value_size, "truncated struct field")?, depth + 1)?;
                values.push((name, value));
            }
            Ok(SqlValue::Struct(values))
        }
        other => Err(StorageError::CorruptedData {
            reason: format!("unknown type tag: 0x{other:02x}"),
        }),
    }
}

fn ensure_type(value: SqlValue, expected: &ResolvedType) -> Result<SqlValue> {
    use ResolvedType::*;
    match (expected, value) {
        (_, SqlValue::Null) => Ok(SqlValue::Null),
        (Integer, SqlValue::Integer(v)) => Ok(SqlValue::Integer(v)),
        (BigInt, SqlValue::BigInt(v)) => Ok(SqlValue::BigInt(v)),
        (Float, SqlValue::Float(v)) => Ok(SqlValue::Float(v)),
        (Double, SqlValue::Double(v)) => Ok(SqlValue::Double(v)),
        (Text, SqlValue::Text(s)) => Ok(SqlValue::Text(s)),
        (Blob, SqlValue::Blob(b)) => Ok(SqlValue::Blob(b)),
        (Boolean, SqlValue::Boolean(v)) => Ok(SqlValue::Boolean(v)),
        (Timestamp, SqlValue::Timestamp(v)) => Ok(SqlValue::Timestamp(v)),
        (Date, SqlValue::Date(v)) => Ok(SqlValue::Date(v)),
        (Time, SqlValue::Time(v)) => Ok(SqlValue::Time(v)),
        (Interval, value @ SqlValue::Interval { .. }) => Ok(value),
        (Decimal { precision, scale }, SqlValue::Decimal(value)) => {
            let value = value
                .rescale(*scale)
                .ok_or_else(|| StorageError::TypeMismatch {
                    expected: format!("Decimal({precision},{scale})"),
                    actual: "Decimal overflow".into(),
                })?;
            if value.fits_precision(*precision) {
                Ok(SqlValue::Decimal(value))
            } else {
                Err(StorageError::TypeMismatch {
                    expected: format!("Decimal({precision},{scale})"),
                    actual: value.to_string(),
                })
            }
        }
        (Json, SqlValue::Json(value)) => Ok(SqlValue::Json(value)),
        (Array(element), SqlValue::Array(values)) => values
            .into_iter()
            .map(|value| ensure_type(value, element))
            .collect::<Result<Vec<_>>>()
            .map(SqlValue::Array),
        (
            Map {
                key: key_type,
                value: value_type,
            },
            SqlValue::Map(values),
        ) => values
            .into_iter()
            .map(|(key, value)| {
                if key.is_null() {
                    return Err(StorageError::TypeMismatch {
                        expected: "non-NULL map key".into(),
                        actual: "Null".into(),
                    });
                }
                Ok((ensure_type(key, key_type)?, ensure_type(value, value_type)?))
            })
            .collect::<Result<Vec<_>>>()
            .map(SqlValue::Map),
        (Struct(fields), SqlValue::Struct(values)) if fields.len() == values.len() => values
            .into_iter()
            .zip(fields)
            .map(|((name, value), (expected_name, expected_type))| {
                if name != *expected_name {
                    return Err(StorageError::TypeMismatch {
                        expected: expected_name.clone(),
                        actual: name,
                    });
                }
                Ok((name, ensure_type(value, expected_type)?))
            })
            .collect::<Result<Vec<_>>>()
            .map(SqlValue::Struct),
        (Vector { dimension, .. }, SqlValue::Vector(values)) => {
            if values.len() as u32 == *dimension {
                Ok(SqlValue::Vector(values))
            } else {
                Err(StorageError::TypeMismatch {
                    expected: format!("Vector(dim={})", dimension),
                    actual: format!("Vector(dim={})", values.len()),
                })
            }
        }
        (expected_ty, actual) => Err(StorageError::TypeMismatch {
            expected: expected_ty.type_name().to_string(),
            actual: actual.type_name().to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn cached_boolean_prefix_preserves_row_validation() {
        let mut cache = BooleanScanPrefix::default();
        let mut rows = Vec::new();
        for first in [
            SqlValue::Integer(3),
            SqlValue::Null,
            SqlValue::BigInt(8),
            SqlValue::Text("value".into()),
        ] {
            for last in [
                SqlValue::Boolean(true),
                SqlValue::Boolean(false),
                SqlValue::Null,
                SqlValue::Integer(9),
            ] {
                rows.push(RowCodec::encode(&[
                    first.clone(),
                    SqlValue::Double(0.5),
                    last,
                ]));
            }
        }
        let mut corrupt = rows[0].clone();
        *corrupt.last_mut().unwrap() = 2;
        rows.push(corrupt);
        for row in rows {
            for end in (0..=row.len()).rev() {
                for expected in [true, false] {
                    let bytes = &row[..end];
                    assert_eq!(
                        cache.matches(bytes, 2, expected).map_err(|e| e.to_string()),
                        RowCodec::boolean_column_equals(bytes, 2, expected)
                            .map_err(|e| e.to_string())
                    );
                }
            }
        }
    }

    #[test]
    fn boolean_column_and_ordinal_decode_do_not_materialize_the_row() {
        let row = vec![
            SqlValue::Integer(4),
            SqlValue::Double(1.5),
            SqlValue::Null,
            SqlValue::Boolean(true),
        ];
        let bytes = RowCodec::encode(&row);
        let before = RowCodec::materializations();
        assert!(RowCodec::boolean_column_equals(&bytes, 3, true).unwrap());
        assert!(!RowCodec::boolean_column_equals(&bytes, 3, false).unwrap());
        assert!(!RowCodec::boolean_column_equals(&bytes, 2, true).unwrap());
        assert!(RowCodec::boolean_column_equals(&bytes, 0, true).is_err());
        assert_eq!(
            RowCodec::decode_ordinals(&bytes, &[0, 1]).unwrap(),
            vec![SqlValue::Integer(4), SqlValue::Double(1.5)]
        );
        assert_eq!(RowCodec::materializations(), before);
        assert_eq!(RowCodec::decode(&bytes).unwrap(), row);
        assert_eq!(RowCodec::materializations(), before + 1);
    }

    #[test]
    fn joined_winner_copies_only_selected_snapshot_payload() {
        use crate::{
            catalog::MemoryCatalog,
            dialect::AlopexDialect,
            executor::{
                ExecutionResult, Executor,
                memory::{MemoryPolicy, SpillPolicy},
            },
            parser::Parser,
            planner::Planner,
        };
        use alopex_core::kv::memory::MemoryKV;
        use std::sync::{Arc, RwLock};
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        let mut exec = Executor::new(Arc::new(MemoryKV::new()), catalog.clone());
        let execute = |exec: &mut Executor<MemoryKV, MemoryCatalog>, sql: &str| {
            let mut result = None;
            for stmt in Parser::parse_sql(&AlopexDialect, sql).unwrap() {
                let plan = Planner::new(&*catalog.read().unwrap()).plan(&stmt).unwrap();
                result = Some(exec.execute(plan)?);
            }
            Ok::<_, crate::executor::ExecutorError>(result)
        };
        execute(&mut exec,"CREATE TABLE docs(k INT PRIMARY KEY,body TEXT);CREATE TABLE meta(k INT, selected BLOB,unused TEXT);INSERT INTO docs VALUES(1,'token'),(2,'token');").unwrap();
        let winner = "w".repeat(8192);
        for width in [1, 65536] {
            exec.set_memory_policy(None);
            execute(&mut exec,&format!("DELETE FROM meta;INSERT INTO meta VALUES(1,CAST('{0}' AS BLOB),'{0}'),(2,CAST('{winner}' AS BLOB),'{0}')","u".repeat(width))).unwrap();
            let query = "SELECT m.selected FROM FTS_SEARCH('docs','body','token') AS f JOIN meta AS m ON f.k=m.k ORDER BY f.row_id DESC LIMIT 1";
            // Eight joined slots and three decoded slots are live at winner hydration.
            let peak = 32 + 8 * 48 + 3 * 48 + 8192;
            exec.set_memory_policy(Some(MemoryPolicy::new(
                Some(peak - 1),
                SpillPolicy::FailFast,
            )));
            COPIED_BYTES.with(|n| n.set(0));
            assert!(matches!(
                execute(&mut exec, query),
                Err(crate::executor::ExecutorError::ResourceExhausted { .. })
            ));
            assert_eq!(COPIED_BYTES.with(std::cell::Cell::get), 10);
            exec.set_memory_policy(Some(MemoryPolicy::new(Some(peak), SpillPolicy::FailFast)));
            COPIED_BYTES.with(|n| n.set(0));
            let Some(ExecutionResult::Query(result)) = execute(&mut exec, query).unwrap() else {
                panic!("expected joined result")
            };
            assert_eq!(
                result.rows,
                vec![vec![SqlValue::Blob(winner.as_bytes().to_vec())]]
            );
            // Two five-byte FTS documents and one 8 KiB winning BLOB.
            assert_eq!(COPIED_BYTES.with(std::cell::Cell::get), 8202);
            let SqlValue::Blob(blob) = &result.rows[0][0] else {
                unreachable!()
            };
            assert_eq!(
                LAST_PAYLOAD.with(std::cell::Cell::get),
                (blob.as_ptr() as usize, blob.capacity())
            );
        }
    }

    fn values_equal(a: &SqlValue, b: &SqlValue) -> bool {
        match (a, b) {
            (SqlValue::Float(x), SqlValue::Float(y)) => x.to_bits() == y.to_bits(),
            (SqlValue::Double(x), SqlValue::Double(y)) => x.to_bits() == y.to_bits(),
            (SqlValue::Vector(xs), SqlValue::Vector(ys)) => {
                xs.len() == ys.len()
                    && xs
                        .iter()
                        .zip(ys.iter())
                        .all(|(x, y)| x.to_bits() == y.to_bits())
            }
            _ => a == b,
        }
    }

    fn row_equal(a: &[SqlValue], b: &[SqlValue]) -> bool {
        a.len() == b.len()
            && a.iter()
                .zip(b.iter())
                .all(|(lhs, rhs)| values_equal(lhs, rhs))
    }

    fn sql_value_strategy() -> impl Strategy<Value = SqlValue> {
        let finite_f32 = any::<f32>();
        let finite_f64 = any::<f64>();
        let decimal_max = crate::storage::value::decimal_power(38).unwrap() - 1;
        prop_oneof![
            Just(SqlValue::Null),
            any::<i32>().prop_map(SqlValue::Integer),
            any::<i64>().prop_map(SqlValue::BigInt),
            finite_f32.prop_map(SqlValue::Float),
            finite_f64.prop_map(SqlValue::Double),
            ".*".prop_map(SqlValue::Text),
            proptest::collection::vec(any::<u8>(), 0..32).prop_map(SqlValue::Blob),
            any::<bool>().prop_map(SqlValue::Boolean),
            any::<i64>().prop_map(SqlValue::Timestamp),
            proptest::collection::vec(any::<f32>(), 0..8).prop_map(SqlValue::Vector),
            any::<i32>().prop_map(SqlValue::Date),
            any::<i64>().prop_map(SqlValue::Time),
            (any::<i32>(), any::<i32>(), any::<i64>()).prop_map(|(months, days, micros)| {
                SqlValue::Interval {
                    months,
                    days,
                    micros,
                }
            }),
            (-decimal_max..=decimal_max, 0_u8..=38).prop_map(|(coefficient, scale)| {
                SqlValue::Decimal(crate::storage::DecimalValue::new(coefficient, scale))
            }),
        ]
    }

    #[test]
    fn roundtrip_preserves_all_types() {
        let row = vec![
            SqlValue::Null,
            SqlValue::Integer(42),
            SqlValue::BigInt(-42),
            SqlValue::Float(1.5),
            SqlValue::Double(-2.5),
            SqlValue::Text("hello".into()),
            SqlValue::Blob(vec![0x01, 0x02]),
            SqlValue::Boolean(true),
            SqlValue::Timestamp(1_700_000_000),
            SqlValue::Vector(vec![0.1, 0.2, 0.3]),
            SqlValue::Date(19_782),
            SqlValue::Time(86_399_123_456),
            SqlValue::Interval {
                months: -1,
                days: 2,
                micros: 3,
            },
            SqlValue::Decimal(crate::storage::DecimalValue::new(-12345, 2)),
            SqlValue::Array(vec![SqlValue::Integer(1), SqlValue::Null]),
            SqlValue::Map(vec![(SqlValue::Text("a".into()), SqlValue::Integer(1))]),
            SqlValue::Struct(vec![(
                "items".into(),
                SqlValue::Array(vec![SqlValue::Text("x".into())]),
            )]),
        ];

        let encoded = RowCodec::encode(&row);
        let decoded = RowCodec::decode(&encoded).unwrap();

        assert!(row_equal(&row, &decoded));
    }

    #[test]
    fn pre_temporal_row_bytes_remain_readable() {
        let bytes = [
            2, 0, // column count
            0, // null bitmap
            0x01, 42, 0, 0, 0, // Integer(42)
            0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // Timestamp(-1)
        ];

        assert_eq!(
            RowCodec::decode(&bytes).unwrap(),
            vec![SqlValue::Integer(42), SqlValue::Timestamp(-1)]
        );
    }

    #[test]
    fn null_bitmap_is_respected() {
        let row = vec![SqlValue::Integer(1), SqlValue::Null, SqlValue::Integer(2)];
        let encoded = RowCodec::encode(&row);
        let decoded = RowCodec::decode(&encoded).unwrap();
        assert!(matches!(decoded[1], SqlValue::Null));
    }

    #[test]
    fn corruption_is_detected_for_truncated_payload() {
        let row = vec![SqlValue::Text("abc".into())];
        let mut encoded = RowCodec::encode(&row);
        encoded.pop(); // truncate
        let err = RowCodec::decode(&encoded).unwrap_err();
        assert!(matches!(err, StorageError::CorruptedData { .. }));
    }

    #[test]
    fn corruption_is_detected_for_unknown_tag() {
        // column_count=1, null_bitmap=0, tag=0xFF (invalid)
        let bytes = vec![1, 0, 0, 0xFF];
        let err = RowCodec::decode(&bytes).unwrap_err();
        assert!(matches!(err, StorageError::CorruptedData { .. }));
    }

    #[test]
    fn oversized_lengths_are_rejected() {
        // Text length = MAX_INLINE_BYTES + 1 with no payload.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(1u16).to_le_bytes()); // column count
        bytes.push(0); // null bitmap
        bytes.push(0x05); // text tag
        let too_large = (super::MAX_INLINE_BYTES as u32) + 1;
        bytes.extend_from_slice(&too_large.to_le_bytes());
        let err = RowCodec::decode(&bytes).unwrap_err();
        assert!(matches!(err, StorageError::CorruptedData { .. }));
    }

    #[test]
    fn oversized_vector_is_rejected() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(1u16).to_le_bytes()); // column count
        bytes.push(0); // null bitmap
        bytes.push(0x09); // vector tag
        let too_large = (super::MAX_VECTOR_LEN as u32) + 1;
        bytes.extend_from_slice(&too_large.to_le_bytes());
        let err = RowCodec::decode(&bytes).unwrap_err();
        assert!(matches!(err, StorageError::CorruptedData { .. }));
    }

    #[test]
    fn decode_with_schema_validates_types() {
        let row = vec![SqlValue::Vector(vec![1.0, 2.0])];
        let encoded = RowCodec::encode(&row);
        let schema = vec![ResolvedType::Vector {
            dimension: 3,
            metric: crate::ast::ddl::VectorMetric::Cosine,
        }];
        let err = RowCodec::decode_with_schema(&encoded, &schema).unwrap_err();
        assert!(matches!(err, StorageError::TypeMismatch { .. }));
    }

    proptest! {
        #[test]
        fn proptest_roundtrip(row in proptest::collection::vec(sql_value_strategy(), 0..16)) {
            let encoded = RowCodec::encode(&row);
            let decoded = RowCodec::decode(&encoded).unwrap();
            let admitted=RowCodec::decode_admitted(&encoded,|n|{
                assert_eq!(n,decoded.capacity()*size_of::<SqlValue>()+decoded.iter().map(SqlValue::owned_heap_bytes).sum::<usize>());
                Ok(())
            }).unwrap();
            prop_assert!(row_equal(admitted.as_ref(), &decoded));
            prop_assert!(row_equal(&row, &decoded));
        }

        #[test]
        fn decode_with_schema_matches_lengths(row in proptest::collection::vec(sql_value_strategy(), 1..5)) {
            let schema: Vec<ResolvedType> = row.iter().map(|v| v.resolved_type()).collect();
            let encoded = RowCodec::encode(&row);
            let decoded = RowCodec::decode_with_schema(&encoded, &schema).unwrap();
            prop_assert!(row_equal(&row, &decoded));
        }
    }
}

#[cfg(all(test, target_pointer_width = "64"))]
mod admission_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn literal_payload_boundaries() {
        for value in [
            SqlValue::Text("a".repeat(4096)),
            SqlValue::Blob(vec![0; 4096]),
        ] {
            let bytes = RowCodec::encode(&[value]);
            for limit in [Some(0), Some(4143), Some(4144), Some(4145), None] {
                use alopex_core::sql::{
                    stream::{MemoryPolicy, SpillPolicy},
                    workspace::Workspace,
                };
                for policy in [
                    SpillPolicy::FailFast,
                    SpillPolicy::SpillToDisk {
                        directory: Default::default(),
                    },
                ] {
                    let ws = Workspace::new(MemoryPolicy::new(limit, policy), "codec");
                    let before = MATERIALIZATIONS.with(Cell::get);
                    let result = RowCodec::decode_admitted(&bytes, |n| ws.reserve(n as u64));
                    if limit.is_none_or(|l| l >= 4144) {
                        let row = result.unwrap();
                        assert_eq!(ws.usage(), (4144, 4144));
                        assert_eq!(row.as_ref().len(), 1);
                        assert_eq!(MATERIALIZATIONS.with(Cell::get), before + 1);
                    } else {
                        assert!(
                            matches!(result,Err(AdmittedDecodeError::Admission(alopex_core::Error::MemoryLimitExceeded{limit:l,requested:4144})) if Some(l as u64)==limit)
                        );
                        assert_eq!(MATERIALIZATIONS.with(Cell::get), before);
                    }
                    assert_eq!(ws.usage().0, 0);
                }
            }
        }
    }

    #[test]
    fn nested_capacity_and_unwind() {
        struct Guard<'a>(&'a Cell<bool>);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.set(false)
            }
        }
        let bytes = RowCodec::encode(&[SqlValue::Struct(vec![(
            "field".into(),
            SqlValue::Array(vec![SqlValue::Map(vec![(
                SqlValue::Blob(vec![1; 7]),
                SqlValue::Vector(vec![0.; 3]),
            )])]),
        )])]);
        let live = Cell::new(false);
        let decode = || {
            RowCodec::decode_admitted(&bytes, |n| {
                assert_eq!(
                    n,
                    size_of::<SqlValue>() * 4 + size_of::<(String, SqlValue)>() + 5 + 7 + 12
                );
                assert!(!live.replace(true));
                Ok(Guard(&live))
            })
            .unwrap()
        };
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let row = decode();
                assert_eq!(row.as_ref(), RowCodec::decode(&bytes).unwrap());
                panic!("consumer unwind")
            }))
            .is_err()
        );
        drop(decode());
        assert!(!live.get());
    }

    #[test]
    fn sql_winner_retains_decoder_allocation() {
        use crate::{
            catalog::MemoryCatalog,
            dialect::AlopexDialect,
            executor::{
                ExecutionResult, Executor,
                memory::{MemoryPolicy, SpillPolicy},
            },
            parser::Parser,
            planner::Planner,
        };
        use std::sync::{Arc, RwLock};
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        let mut exec = Executor::new(
            Arc::new(alopex_core::kv::memory::MemoryKV::new()),
            catalog.clone(),
        )
        .with_memory_policy(MemoryPolicy::new(Some(16000), SpillPolicy::FailFast));
        let mut run = |sql: &str| {
            let stmt = Parser::parse_sql(&AlopexDialect, sql)
                .unwrap()
                .pop()
                .unwrap();
            let plan = Planner::new(&*catalog.read().unwrap()).plan(&stmt).unwrap();
            exec.execute(plan).unwrap()
        };
        run("CREATE TABLE docs(id INT PRIMARY KEY, body TEXT, payload TEXT, bin BLOB)");
        run(&format!(
            "INSERT INTO docs VALUES(1,'token','other',CAST('other' AS BLOB)),(2,'token','{}',CAST('{}' AS BLOB))",
            "t".repeat(8192),
            "b".repeat(8192)
        ));
        for col in ["payload", "bin"] {
            COPIED_BYTES.with(|n| n.set(0));
            let ExecutionResult::Query(result) = run(&format!(
                "SELECT {col} FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token') ORDER BY id DESC LIMIT 1"
            )) else {
                panic!("expected SQL result")
            };
            let (ptr, capacity) = match &result.rows[0][0] {
                SqlValue::Text(s) => (s.as_ptr(), s.capacity()),
                SqlValue::Blob(b) => (b.as_ptr(), b.capacity()),
                other => panic!("unexpected value {other:?}"),
            };
            assert_eq!(COPIED_BYTES.with(Cell::get), 2 * 5 + 8192);
            assert_eq!(LAST_PAYLOAD.with(Cell::get), (ptr as usize, capacity));
        }
    }

    #[test]
    fn projected_payload_copies_only_after_admission() {
        let bytes =
            RowCodec::encode(&[SqlValue::Text("abc".into()), SqlValue::Blob(vec![0; 65536])]);
        COPIED_BYTES.with(|n| n.set(0));
        let row = RowCodec::decode_projected_admitted(&bytes, &|i| i == 0, |n| {
            assert_eq!(n, 99);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            row.as_ref(),
            &[SqlValue::Text("abc".into()), SqlValue::Null]
        );
        assert_eq!(COPIED_BYTES.with(Cell::get), 3);
        let denied = RowCodec::decode_projected_admitted::<()>(&bytes, &|i| i == 1, |requested| {
            assert_eq!(requested, 65632);
            Err(alopex_core::Error::MemoryLimitExceeded {
                requested,
                limit: 4096,
            })
        });
        assert!(matches!(denied, Err(AdmittedDecodeError::Admission(_))));
        assert_eq!(COPIED_BYTES.with(Cell::get), 3);
        let mut corrupt = bytes;
        corrupt.pop();
        assert!(matches!(
            RowCodec::decode_projected_admitted::<()>(&corrupt, &|i| i == 0, |_| panic!()),
            Err(AdmittedDecodeError::Corrupt(_))
        ));
    }

    #[test]
    fn invalid_rows_never_request_admission() {
        for bytes in [
            vec![1],
            vec![1, 0],
            vec![1, 0, 0, 5, 1, 0, 0, 0, 255],
            vec![1, 0, 0, 6, 255, 255, 255, 255],
            vec![0, 0, 9],
            vec![1, 0, 0, 15, 255, 255, 255, 255],
        ] {
            assert!(matches!(
                RowCodec::decode_admitted::<()>(&bytes, |_| panic!()),
                Err(AdmittedDecodeError::Corrupt(_))
            ));
        }
        let mut deep = SqlValue::Null;
        for _ in 0..=MAX_NESTED_DEPTH {
            deep = SqlValue::Array(vec![deep]);
        }
        assert!(matches!(
            RowCodec::decode_admitted::<()>(&RowCodec::encode(&[deep]), |_| panic!()),
            Err(AdmittedDecodeError::Corrupt("depth limit"))
        ));
        let bytes = [1, 0, 0, 14, 2, 0, 0, 0, b'{', b'}'];
        assert!(matches!(
            RowCodec::decode_admitted::<()>(&bytes, |_| panic!()),
            Err(AdmittedDecodeError::UnsupportedJson)
        ));
        assert!(RowCodec::decode(&bytes).is_ok());
    }
}
