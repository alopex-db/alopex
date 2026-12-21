//! Reshape named columns in the same column-major order as Polars.
use std::collections::HashSet;
use std::sync::Arc;

use alopex_dataframe::{DataFrame, DataFrameError};
use arrow::array::{ArrayRef, LargeStringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;

use super::dataframe::dataframe_err;

fn names(value: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    if let Ok(name) = value.extract::<String>() {
        Ok(vec![name])
    } else {
        value.extract()
    }
}

pub(super) fn unpivot(
    frame: &DataFrame,
    on: Option<&Bound<'_, PyAny>>,
    index: Option<&Bound<'_, PyAny>>,
    variable_name: &str,
    value_name: &str,
) -> PyResult<DataFrame> {
    let input = frame.schema();
    let index = index.map(names).transpose()?.unwrap_or_default();
    let on = match on {
        Some(value) => names(value)?,
        None => input
            .fields()
            .iter()
            .map(|f| f.name())
            .filter(|name| !index.contains(name))
            .cloned()
            .collect(),
    };
    let resolve = |name: &String| {
        input
            .index_of(name)
            .map_err(|_| dataframe_err(DataFrameError::column_not_found(name.clone())))
    };
    let ids = index.iter().map(resolve).collect::<PyResult<Vec<_>>>()?;
    let values = on.iter().map(resolve).collect::<PyResult<Vec<_>>>()?;
    let mut used = HashSet::new();
    for name in index
        .iter()
        .map(String::as_str)
        .chain([variable_name, value_name])
    {
        if !used.insert(name) {
            return Err(PyValueError::new_err(format!(
                "duplicate output column: {name}"
            )));
        }
    }

    let mut dtype = DataType::Null;
    for &i in &values {
        let next = input.field(i).data_type();
        if *next == DataType::Null || *next == dtype {
            continue;
        }
        dtype = match (&dtype, next) {
            (DataType::Null, next) => next.clone(),
            (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
                DataType::LargeUtf8
            }
            _ => {
                return Err(PyNotImplementedError::new_err(
                    "unpivot requires a common value column type",
                ))
            }
        };
    }
    let mut fields: Vec<_> = ids.iter().map(|&i| input.fields()[i].clone()).collect();
    fields.push(Arc::new(Field::new(
        variable_name,
        DataType::LargeUtf8,
        false,
    )));
    fields.push(Arc::new(Field::new(value_name, dtype.clone(), true)));
    let output = Arc::new(Schema::new(fields));
    let batches = frame.to_arrow();
    let mut result = Vec::new();
    for &i in &values {
        for batch in &batches {
            let mut columns: Vec<ArrayRef> =
                ids.iter().map(|&id| batch.column(id).clone()).collect();
            let labels = std::iter::repeat_n(input.field(i).name().as_str(), batch.num_rows());
            columns.push(Arc::new(LargeStringArray::from_iter_values(labels)));
            columns.push(
                arrow::compute::cast(batch.column(i), &dtype)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            );
            result.push(
                RecordBatch::try_new(output.clone(), columns)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            );
        }
    }
    if result.is_empty() {
        result.push(RecordBatch::new_empty(output));
    }
    DataFrame::from_batches(result).map_err(dataframe_err)
}
