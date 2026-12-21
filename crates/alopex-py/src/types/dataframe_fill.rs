//! Polars selects compatible columns before applying a frame-wide scalar fill.

use alopex_dataframe::{DataFrame, DataFrameError};
use arrow::array::{Array, ArrayRef, Datum, Int64Array, Scalar};
use arrow::compute::{cast_with_options, is_null, kernels::zip::zip, CastOptions};
use arrow::datatypes::{DataType, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

fn integer_fill_type(source: &DataType, value: i64, matches_supertype: bool) -> Option<DataType> {
    use DataType::*;
    if *source == Null {
        return Some(if i32::try_from(value).is_ok() {
            Int32
        } else {
            Int64
        });
    }
    if !matches_supertype {
        return (*source == Int64).then_some(Int64);
    }
    if matches!(source, Float32 | Float64) {
        return Some(source.clone());
    }
    let width = source.primitive_width()?;
    if source.is_unsigned_integer() && value >= 0 {
        let n = value as u64;
        return Some(if width <= 1 && u8::try_from(n).is_ok() {
            UInt8
        } else if width <= 2 && u16::try_from(n).is_ok() {
            UInt16
        } else if width <= 4 && u32::try_from(n).is_ok() {
            UInt32
        } else {
            UInt64
        });
    }
    if !source.is_integer() {
        return None;
    }
    // A negative fill needs room for the original unsigned values as well.
    let width = if source.is_unsigned_integer() {
        (width * 2).min(8)
    } else {
        width
    };
    Some(if width <= 1 && i8::try_from(value).is_ok() {
        Int8
    } else if width <= 2 && i16::try_from(value).is_ok() {
        Int16
    } else if width <= 4 && i32::try_from(value).is_ok() {
        Int32
    } else {
        Int64
    })
}

pub(super) fn fill_integer(
    frame: &DataFrame,
    value: i64,
    matches_supertype: bool,
) -> alopex_dataframe::Result<DataFrame> {
    let literal = Int64Array::from(vec![value]);
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let schema = frame.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut replacements = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if let Some(target) = integer_fill_type(field.data_type(), value, matches_supertype) {
            let scalar = cast_with_options(&literal, &target, &options)
                .map_err(|source| DataFrameError::Arrow { source })?;
            replacements.push(Some(Scalar::new(scalar)));
            fields.push(Arc::new(field.as_ref().clone().with_data_type(target)));
        } else {
            fields.push(field.clone());
            replacements.push(None);
        }
    }
    if replacements.iter().all(Option::is_none) {
        return Ok(frame.clone());
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let batches = frame
        .to_arrow()
        .into_iter()
        .map(|batch| -> Result<RecordBatch, ArrowError> {
            let columns = batch
                .columns()
                .iter()
                .zip(&replacements)
                .map(|(column, fill)| -> Result<ArrayRef, ArrowError> {
                    let Some(fill) = fill else {
                        return Ok(column.clone());
                    };
                    let array = cast_with_options(column, fill.get().0.data_type(), &options)?;
                    if array.null_count() == 0 {
                        return Ok(array);
                    }
                    zip(&is_null(array.as_ref())?, fill, &array)
                })
                .collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| DataFrameError::Arrow { source })?;
    DataFrame::from_batches(batches)
}
