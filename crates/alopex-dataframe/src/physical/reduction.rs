//! Whole-input reductions used by materialized projections.
use std::sync::Arc;

use super::{expr_eval::ExprEval, operators::unique_projection_names};
use crate::expr::AggFunc;
use crate::{DataFrameError, Expr, Result};
use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, Float64Array, GenericStringArray,
    NullArray, OffsetSizeTrait, PrimitiveArray, UInt32Array,
};
use arrow::datatypes::{
    ArrowNumericType, DataType, Field, Float64Type, Int32Type, Int64Type, Schema, UInt32Type,
    UInt64Type,
};
use arrow::record_batch::RecordBatch;

fn reduction(expr: &Expr) -> Option<(AggFunc, &Expr)> {
    match expr {
        Expr::Alias { expr, .. } => reduction(expr),
        Expr::Agg { func, expr } => Some((*func, expr)),
        _ => None,
    }
}

pub(crate) fn is_reduction_projection(exprs: &[Expr]) -> bool {
    !exprs.is_empty() && exprs.iter().all(|e| reduction(e).is_some())
}

pub(crate) fn reduce_projection(batches: &[RecordBatch], exprs: &[Expr]) -> Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for expr in exprs {
        let (func, input) = reduction(expr)
            .ok_or_else(|| DataFrameError::invalid_operation("expected a reduction"))?;
        let chunks = batches
            .iter()
            .map(|batch| ExprEval::evaluate(input, batch))
            .collect::<Result<Vec<_>>>()?;
        let value = reduce(func, &chunks)?;
        fields.push(Field::new(
            expr.select_name(),
            value.data_type().clone(),
            true,
        ));
        arrays.push(value);
    }
    unique_projection_names(fields.iter().map(|field| field.name().as_str()))?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|source| DataFrameError::Arrow { source })
}

fn sum<T: ArrowNumericType>(chunks: &[ArrayRef]) -> ArrayRef {
    let total = chunks
        .iter()
        .filter_map(|chunk| arrow::compute::sum(chunk.as_primitive::<T>()))
        .fold(T::Native::ZERO, |a, b| a.add_wrapping(b));
    Arc::new(PrimitiveArray::<T>::from_iter_values([total]))
}

fn ordered_extreme<T: Ord>(values: impl Iterator<Item = T>, func: AggFunc) -> Option<T> {
    if func == AggFunc::Min {
        values.min()
    } else {
        values.max()
    }
}

fn integer_extreme<T: ArrowNumericType>(chunks: &[ArrayRef], func: AggFunc) -> ArrayRef
where
    T::Native: Ord,
{
    let value = if func == AggFunc::Min {
        chunks
            .iter()
            .filter_map(|chunk| arrow::compute::min(chunk.as_primitive::<T>()))
            .min()
    } else {
        chunks
            .iter()
            .filter_map(|chunk| arrow::compute::max(chunk.as_primitive::<T>()))
            .max()
    };
    Arc::new(PrimitiveArray::<T>::from_iter([value]))
}

fn string_extreme<O: OffsetSizeTrait>(chunks: &[ArrayRef], func: AggFunc) -> ArrayRef {
    let values = chunks
        .iter()
        .flat_map(|chunk| chunk.as_string::<O>().iter().flatten());
    Arc::new(GenericStringArray::<O>::from_iter([ordered_extreme(
        values, func,
    )]))
}

fn extreme(dtype: &DataType, chunks: &[ArrayRef], func: AggFunc) -> Result<ArrayRef> {
    Ok(match dtype {
        DataType::Int64 => integer_extreme::<Int64Type>(chunks, func),
        DataType::Int32 => integer_extreme::<Int32Type>(chunks, func),
        DataType::UInt64 => integer_extreme::<UInt64Type>(chunks, func),
        DataType::UInt32 => integer_extreme::<UInt32Type>(chunks, func),
        DataType::Float64 => {
            let values = chunks
                .iter()
                .flat_map(|chunk| chunk.as_primitive::<Float64Type>().iter().flatten());
            // Ordinary Polars extrema ignore NaN if a non-NaN value exists.
            let value = if func == AggFunc::Min {
                values.reduce(f64::min)
            } else {
                values.reduce(f64::max)
            };
            Arc::new(Float64Array::from(vec![value]))
        }
        DataType::Boolean => {
            let values = chunks
                .iter()
                .flat_map(|chunk| chunk.as_boolean().iter().flatten());
            Arc::new(BooleanArray::from(vec![ordered_extreme(values, func)]))
        }
        DataType::Utf8 => string_extreme::<i32>(chunks, func),
        DataType::LargeUtf8 => string_extreme::<i64>(chunks, func),
        DataType::Null => Arc::new(NullArray::new(1)),
        _ => {
            return Err(DataFrameError::invalid_operation(format!(
                "{func:?} unsupported for {dtype}"
            )))
        }
    })
}

pub(super) fn reduce(func: AggFunc, chunks: &[ArrayRef]) -> Result<ArrayRef> {
    let dtype = chunks
        .first()
        .ok_or_else(|| DataFrameError::invalid_operation("reduction requires input schema"))?
        .data_type();
    if func == AggFunc::Implode {
        let refs: Vec<_> = chunks.iter().map(|chunk| chunk.as_ref()).collect();
        let values =
            arrow::compute::concat(&refs).map_err(|source| DataFrameError::Arrow { source })?;
        let length = i64::try_from(values.len())
            .map_err(|_| DataFrameError::invalid_operation("list length exceeds i64"))?;
        let offsets = arrow::buffer::OffsetBuffer::new(vec![0_i64, length].into());
        let list = arrow::array::LargeListArray::try_new(
            Arc::new(Field::new("item", dtype.clone(), true)),
            offsets,
            values,
            None,
        )
        .map_err(|source| DataFrameError::Arrow { source })?;
        return Ok(Arc::new(list));
    }
    if matches!(func, AggFunc::Min | AggFunc::Max) {
        return extreme(dtype, chunks, func);
    }
    if func == AggFunc::NUnique {
        return Ok(Arc::new(UInt32Array::from(vec![
            crate::ops::unique::distinct_count(chunks)?,
        ])));
    }
    if func == AggFunc::NullCount {
        let nulls: usize = chunks.iter().map(|a| a.logical_null_count()).sum();
        let count = u32::try_from(nulls)
            .map_err(|_| DataFrameError::invalid_operation("null count exceeds UInt32"))?;
        return Ok(Arc::new(UInt32Array::from(vec![count])));
    }
    let count: usize = chunks
        .iter()
        .map(|a| a.len() - a.logical_null_count())
        .sum();
    if func == AggFunc::Count {
        let count = u32::try_from(count)
            .map_err(|_| DataFrameError::invalid_operation("count exceeds UInt32"))?;
        return Ok(Arc::new(UInt32Array::from(vec![count])));
    }
    if func == AggFunc::Mean {
        if dtype == &DataType::Null {
            return Ok(Arc::new(NullArray::new(1)));
        }
        if !matches!(
            dtype,
            DataType::Boolean
                | DataType::Float64
                | DataType::Int64
                | DataType::Int32
                | DataType::UInt64
                | DataType::UInt32
        ) {
            return Err(DataFrameError::invalid_operation(format!(
                "mean unsupported for {dtype}"
            )));
        }
        let value = if count == 0 {
            None
        } else {
            let mut total = 0.0;
            for chunk in chunks {
                let floats = arrow::compute::cast(chunk, &DataType::Float64)
                    .map_err(|source| DataFrameError::Arrow { source })?;
                total +=
                    arrow::compute::sum(floats.as_primitive::<Float64Type>()).unwrap_or_default();
            }
            Some(total / count as f64)
        };
        return Ok(Arc::new(Float64Array::from(vec![value])));
    }
    Ok(match dtype {
        DataType::Int64 => sum::<Int64Type>(chunks),
        DataType::Int32 => sum::<Int32Type>(chunks),
        DataType::UInt64 => sum::<UInt64Type>(chunks),
        DataType::UInt32 => sum::<UInt32Type>(chunks),
        DataType::Float64 => sum::<Float64Type>(chunks),
        DataType::Null => Arc::new(NullArray::new(1)),
        DataType::Boolean => {
            let n: usize = chunks.iter().map(|a| a.as_boolean().true_count()).sum();
            Arc::new(UInt32Array::from(vec![u32::try_from(n).map_err(|_| {
                DataFrameError::invalid_operation("Boolean sum exceeds UInt32")
            })?]))
        }
        _ => {
            return Err(DataFrameError::invalid_operation(format!(
                "sum unsupported for {dtype}"
            )))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::col;
    use arrow::array::Int64Array;

    #[test]
    fn aggregates_span_empty_and_nonempty_input_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let batch = |rows: Vec<Option<i64>>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(rows))]).unwrap()
        };
        let input = [
            batch(vec![Some(2), None]),
            batch(vec![]),
            batch(vec![Some(6)]),
        ];
        let expressions = [
            col("x").sum(),
            col("x").mean().alias("m"),
            col("x").count().alias("n"),
            col("x").min().alias("lo"),
            col("x").max().alias("hi"),
            col("x").implode().alias("items"),
        ];
        let output = reduce_projection(&input, &expressions).unwrap();
        assert_eq!(output.num_rows(), 1);
        let values = output.column(5).as_list::<i64>().value(0);
        assert_eq!(
            values.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(2), None, Some(6)])
        );
        assert_eq!(output.column(3).as_primitive::<Int64Type>().value(0), 2);
        assert_eq!(output.column(4).as_primitive::<Int64Type>().value(0), 6);
        assert_eq!(output.column(0).as_primitive::<Int64Type>().value(0), 8);
        assert_eq!(output.column(1).as_primitive::<Float64Type>().value(0), 4.0);
        assert_eq!(output.column(2).as_primitive::<UInt32Type>().value(0), 2);
    }
}
