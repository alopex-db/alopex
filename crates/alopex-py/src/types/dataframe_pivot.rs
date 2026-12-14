//! Eager sum pivot with a single integer index and string header column.
use std::collections::HashMap;
use std::sync::Arc;

use alopex_dataframe::{DataFrame, DataFrameError, Series};
use arrow::array::{ArrayRef, AsArray, Int64Array};
use arrow::datatypes::{DataType, Int64Type};
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;

use super::dataframe::dataframe_err;

struct PivotColumn {
    label: Option<String>,
    sums: HashMap<usize, i64>,
}

pub(super) fn pivot_sum(
    frame: &DataFrame,
    on: &str,
    index: &str,
    values: &str,
    sort_columns: bool,
) -> PyResult<DataFrame> {
    let schema = frame.schema();
    let resolve = |name: &str| {
        schema
            .index_of(name)
            .map_err(|_| dataframe_err(DataFrameError::column_not_found(name)))
    };
    let index_pos = resolve(index)?;
    let header_pos = resolve(on)?;
    let value_pos = resolve(values)?;
    if *schema.field(index_pos).data_type() != DataType::Int64
        || *schema.field(value_pos).data_type() != DataType::Int64
        || !matches!(
            schema.field(header_pos).data_type(),
            DataType::Utf8 | DataType::LargeUtf8
        )
    {
        return Err(PyNotImplementedError::new_err(
            "sum pivot requires Int64 index and values and a String header",
        ));
    }

    let mut row_ids = HashMap::new();
    let mut indices = Vec::new();
    let mut header_ids: HashMap<String, usize> = HashMap::new();
    let mut columns: Vec<PivotColumn> = Vec::new();
    for batch in frame.to_arrow() {
        let keys = batch.column(index_pos).as_primitive::<Int64Type>();
        let amounts = batch.column(value_pos).as_primitive::<Int64Type>();
        let header = arrow::compute::cast(batch.column(header_pos), &DataType::LargeUtf8)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        for ((key, header), value) in keys
            .iter()
            .zip(header.as_string::<i64>().iter())
            .zip(amounts.iter())
        {
            let row = *row_ids.entry(key).or_insert_with(|| {
                indices.push(key);
                indices.len() - 1
            });
            let name = header.unwrap_or("null");
            let column = if let Some(&i) = header_ids.get(name) {
                &mut columns[i]
            } else {
                header_ids.insert(name.to_owned(), columns.len());
                columns.push(PivotColumn {
                    label: header.map(str::to_owned),
                    sums: HashMap::new(),
                });
                columns.last_mut().expect("inserted column")
            };
            if name == index || column.label.as_deref() != header {
                return Err(PyValueError::new_err(format!(
                    "duplicate pivot output column: {name}"
                )));
            }
            if let Some(value) = value {
                let total = column.sums.entry(row).or_default();
                *total = total.wrapping_add(value);
            }
        }
    }

    if sort_columns {
        columns.sort_by(|a, b| a.label.cmp(&b.label));
    }
    let height = indices.len();
    let make_series = |name: &str, array: Int64Array| {
        Series::from_arrow(name, vec![Arc::new(array) as ArrayRef]).map_err(dataframe_err)
    };
    let mut result = vec![make_series(index, Int64Array::from(indices))?];
    for column in columns {
        let mut array = vec![0_i64; height];
        for (row, sum) in column.sums {
            array[row] = sum;
        }
        result.push(make_series(
            column.label.as_deref().unwrap_or("null"),
            Int64Array::from(array),
        )?);
    }
    DataFrame::new(result).map_err(dataframe_err)
}
