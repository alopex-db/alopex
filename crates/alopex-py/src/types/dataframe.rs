use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use alopex_dataframe::expr::{ExprFunction, Operator, Scalar};
use alopex_dataframe::{
    col, concat_str as dataframe_concat_str, lit, ConcatStrNullBehavior, DataFrame,
    DataFrameStream, Expr, LazyFrame, Series, StreamOptions,
};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, ListArray, ListBuilder, NullArray, StringArray, StringBuilder,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array,
    UInt64Array,
};
use arrow::datatypes::{DataType, TimeUnit};
use pyo3::exceptions::{PyNotImplementedError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyBool, PyDict, PyList, PyTuple};

use crate::embedded::stream::NativeStreamError;
use crate::embedded::thread_mode::{DatabaseControl, ThreadMode};
use crate::error;

#[derive(Clone, Debug, PartialEq, Eq)]
enum ColumnKind {
    Boolean,
    Utf8,
    Null,
    Float64,
    Int32,
    UInt32,
    UInt64,
    Int64,
    Date,
    Timestamp(TimeUnit, Option<Arc<str>>),
    ListUtf8,
}

/// Python wrapper around the Rust alopex-dataframe API.
#[pyclass(name = "DataFrame", skip_from_py_object)]
#[derive(Clone)]
pub struct PyDataFrame {
    inner: DataFrame,
    control: Arc<DatabaseControl>,
}

impl PyDataFrame {
    pub(crate) fn new(inner: DataFrame) -> Self {
        Self::with_control(inner, Arc::new(DatabaseControl::new(ThreadMode::Multi)))
    }

    pub(crate) fn with_control(inner: DataFrame, control: Arc<DatabaseControl>) -> Self {
        Self { inner, control }
    }

    fn project_columns(&self, expressions: Vec<Expr>) -> PyResult<Self> {
        let frame = if expressions.is_empty() {
            DataFrame::empty()
        } else {
            self.inner.select(expressions).map_err(dataframe_err)?
        };
        Ok(Self::with_control(frame, self.control.clone()))
    }

    fn ensure_access(&self) -> PyResult<()> {
        self.control.ensure_open()
    }
}

/// A named Python column backed by native Arrow chunks.
#[pyclass(name = "Series", frozen, skip_from_py_object)]
#[derive(Clone)]
pub struct PySeries {
    inner: Series,
    control: Arc<DatabaseControl>,
}

#[derive(Clone, Copy)]
enum SeriesScalarOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Greater,
}

impl PySeries {
    fn integer_scalar(&self, rhs: i64, op: SeriesScalarOp) -> PyResult<Self> {
        use arrow::compute::kernels::{cmp, numeric};
        self.control.ensure_open()?;
        if self.inner.dtype() != DataType::Int64 {
            return Err(PyTypeError::new_err(
                "integer scalar operations require an Int64 Series",
            ));
        }
        let scalar = Int64Array::new_scalar(rhs);
        let mut result = Vec::new();
        for array in self.inner.to_arrow() {
            let chunk = match op {
                SeriesScalarOp::Add => numeric::add_wrapping(&array, &scalar),
                SeriesScalarOp::Subtract => numeric::sub_wrapping(&array, &scalar),
                SeriesScalarOp::Multiply => numeric::mul_wrapping(&array, &scalar),
                SeriesScalarOp::Greater => {
                    cmp::gt(&array, &scalar).map(|a| Arc::new(a) as ArrayRef)
                }
                SeriesScalarOp::Divide => {
                    let floats = arrow::compute::cast(&array, &DataType::Float64)
                        .map_err(|e| PyValueError::new_err(e.to_string()))?;
                    // Polars scales by the reciprocal for scalar true division.
                    numeric::mul(&floats, &Float64Array::new_scalar((rhs as f64).recip()))
                }
            }
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
            result.push(chunk);
        }
        Ok(Self {
            inner: Series::from_arrow(self.inner.name(), result).map_err(dataframe_err)?,
            control: self.control.clone(),
        })
    }
}

fn sum_chunks<T: arrow::datatypes::ArrowNumericType>(chunks: &[ArrayRef]) -> PyResult<T::Native> {
    use arrow::array::{ArrowNativeTypeOp, PrimitiveArray};
    let mut total = T::Native::ZERO;
    for chunk in chunks {
        if let Some(value) =
            arrow::compute::sum(downcast_array::<PrimitiveArray<T>>(chunk, "numeric")?)
        {
            total = total.add_wrapping(value);
        }
    }
    Ok(total)
}

fn fill_scalar(
    value: &Bound<'_, PyAny>,
    source: DataType,
) -> PyResult<(DataType, arrow::array::Scalar<ArrayRef>)> {
    use pyo3::types::{PyBool, PyFloat};
    let literal: ArrayRef = if value.is_instance_of::<PyBool>() {
        Arc::new(BooleanArray::from(vec![value.extract::<bool>()?]))
    } else if value.is_instance_of::<PyFloat>() {
        Arc::new(Float64Array::from(vec![value.extract::<f64>()?]))
    } else if let Ok(text) = value.extract::<String>() {
        Arc::new(StringArray::from(vec![text]))
    } else {
        let n = value.extract::<i64>()?;
        if let Ok(n) = i32::try_from(n) {
            Arc::new(Int32Array::from(vec![n]))
        } else {
            Arc::new(Int64Array::from(vec![n]))
        }
    };
    let target = match (&source, literal.data_type()) {
        (DataType::Null, t) => t.clone(),
        (t, u) if t == u => source,
        (
            DataType::Int32
            | DataType::Int64
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float64,
            DataType::Float64,
        ) => DataType::Float64,
        (DataType::Int32, DataType::Int64) => DataType::Int64,
        (DataType::Boolean, DataType::Int32 | DataType::Int64) => literal.data_type().clone(),
        (
            DataType::Int32
            | DataType::Int64
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float64,
            DataType::Boolean | DataType::Int32 | DataType::Int64,
        ) => source,
        _ => {
            return Err(PyNotImplementedError::new_err(
                "unsupported Series and fill value types",
            ))
        }
    };
    let scalar = arrow::compute::cast(&literal, &target)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    if scalar.null_count() != 0 {
        return Err(PyValueError::new_err(
            "fill value is outside the Series dtype range",
        ));
    }
    Ok((target, arrow::array::Scalar::new(scalar)))
}

#[pymethods]
impl PySeries {
    #[new]
    #[pyo3(signature = (name = None, values = None, dtype = None, *, strict = true, nan_to_null = false))]
    fn py_new(
        py: Python<'_>,
        name: Option<&Bound<'_, PyAny>>,
        values: Option<&Bound<'_, PyAny>>,
        dtype: Option<&Bound<'_, PyAny>>,
        strict: bool,
        nan_to_null: bool,
    ) -> PyResult<Self> {
        reject_non_default(!strict, "strict=False")?;
        reject_non_default(nan_to_null, "nan_to_null=True")?;
        let (name, values) = match name {
            Some(arg) => match arg.extract::<String>() {
                Ok(name) => (Some(name), values),
                Err(_) if values.is_none() => (None, Some(arg)),
                Err(_) => return Err(PyTypeError::new_err("Series name must be a string")),
            },
            None => (None, values),
        };
        if let Some(source) = values.and_then(|v| v.extract::<PyRef<'_, PySeries>>().ok()) {
            source.control.ensure_open()?;
            let series_name = name.as_deref().unwrap_or(source.inner.name());
            let inner =
                Series::from_arrow(series_name, source.inner.to_arrow()).map_err(dataframe_err)?;
            if let Some(dtype) = dtype {
                let expected = column_kind(dtype, series_name)?;
                let empty = PyList::empty(py);
                if series_from_py(series_name, empty.as_any(), expected)?.dtype() != inner.dtype() {
                    return Err(PyNotImplementedError::new_err(
                        "casting existing Series is unsupported",
                    ));
                }
            }
            return Ok(Self {
                inner,
                control: source.control.clone(),
            });
        }
        let name = name.as_deref().unwrap_or("");
        let values = match values {
            Some(values) if values.is_instance_of::<PyDict>() => {
                return Err(PyTypeError::new_err("Series values cannot be a mapping"));
            }
            Some(values)
                if values.is_instance_of::<PyList>() || values.is_instance_of::<PyTuple>() =>
            {
                values.clone()
            }
            Some(values) => {
                PyList::new(py, values.try_iter()?.collect::<PyResult<Vec<_>>>()?)?.into_any()
            }
            None => PyList::empty(py).into_any(),
        };
        let kind = match dtype {
            Some(dtype) => column_kind(dtype, name)?,
            None => infer_kind(&values)?,
        };
        Ok(Self {
            inner: series_from_py(name, &values, kind)?,
            control: Arc::new(DatabaseControl::new(ThreadMode::Multi)),
        })
    }

    fn __add__(&self, other: i64) -> PyResult<Self> {
        self.integer_scalar(other, SeriesScalarOp::Add)
    }

    fn __sub__(&self, other: i64) -> PyResult<Self> {
        self.integer_scalar(other, SeriesScalarOp::Subtract)
    }

    fn __mul__(&self, other: i64) -> PyResult<Self> {
        self.integer_scalar(other, SeriesScalarOp::Multiply)
    }

    fn __truediv__(&self, other: i64) -> PyResult<Self> {
        self.integer_scalar(other, SeriesScalarOp::Divide)
    }

    fn __gt__(&self, other: i64) -> PyResult<Self> {
        self.integer_scalar(other, SeriesScalarOp::Greater)
    }

    fn sum(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        use arrow::datatypes::{Float64Type, Int32Type, Int64Type, UInt32Type, UInt64Type};
        use pyo3::IntoPyObjectExt;
        self.control.ensure_open()?;
        let chunks = self.inner.to_arrow();
        match self.inner.dtype() {
            DataType::Null => Ok(py.None()),
            DataType::Int64 => sum_chunks::<Int64Type>(&chunks)?.into_py_any(py),
            DataType::Int32 => sum_chunks::<Int32Type>(&chunks)?.into_py_any(py),
            DataType::UInt32 => sum_chunks::<UInt32Type>(&chunks)?.into_py_any(py),
            DataType::UInt64 => sum_chunks::<UInt64Type>(&chunks)?.into_py_any(py),
            DataType::Float64 => sum_chunks::<Float64Type>(&chunks)?.into_py_any(py),
            DataType::Boolean => {
                let mut count = 0;
                for chunk in &chunks {
                    count += downcast_array::<BooleanArray>(chunk, "Boolean")?.true_count();
                }
                count.into_py_any(py)
            }
            _ => Err(PyTypeError::new_err(
                "sum requires a numeric or Boolean Series",
            )),
        }
    }

    fn mean(&self) -> PyResult<Option<f64>> {
        self.control.ensure_open()?;
        match self.inner.dtype() {
            DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::List(_) => {
                return Ok(None)
            }
            DataType::Float64
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Boolean => {}
            _ => {
                return Err(PyNotImplementedError::new_err(
                    "mean for this dtype is unsupported",
                ))
            }
        }
        let mut total = 0.0;
        let mut count = 0;
        for chunk in self.inner.to_arrow() {
            let floats = arrow::compute::cast(&chunk, &DataType::Float64)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            let values = downcast_array::<Float64Array>(&floats, "Float64")?;
            total += arrow::compute::sum(values).unwrap_or_default();
            count += values.len() - values.null_count();
        }
        if count == 0 {
            return Ok(None);
        }
        Ok(Some(total / count as f64))
    }

    #[pyo3(signature = (value=None, strategy=None, limit=None))]
    fn fill_null(
        &self,
        value: Option<&Bound<'_, PyAny>>,
        strategy: Option<&str>,
        limit: Option<usize>,
    ) -> PyResult<Self> {
        self.control.ensure_open()?;
        if strategy.is_some() && value.is_some() {
            return Err(PyValueError::new_err(
                "cannot specify both value and strategy",
            ));
        }
        if limit.is_some() && !matches!(strategy, Some("forward" | "backward")) {
            return Err(PyValueError::new_err(
                "limit requires forward or backward filling",
            ));
        }
        reject_non_default(strategy.is_some(), "fill strategies")?;
        let value =
            value.ok_or_else(|| PyValueError::new_err("must specify a fill value or strategy"))?;
        let (dtype, replacement) = fill_scalar(value, self.inner.dtype())?;
        let mut chunks = Vec::new();
        for chunk in self.inner.to_arrow() {
            let cast = arrow::compute::cast(&chunk, &dtype)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            let missing =
                arrow::compute::is_null(&cast).map_err(|e| PyValueError::new_err(e.to_string()))?;
            chunks.push(
                arrow::compute::kernels::zip::zip(&missing, &replacement, &cast)
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            );
        }
        Ok(Self {
            inner: Series::from_arrow(self.inner.name(), chunks).map_err(dataframe_err)?,
            control: self.control.clone(),
        })
    }

    #[getter]
    fn name(&self) -> PyResult<&str> {
        self.control.ensure_open()?;
        Ok(self.inner.name())
    }

    #[getter]
    fn dtype<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.control.ensure_open()?;
        logical_dtype(&py.import("alopex.datatypes")?, &self.inner.dtype())
    }

    fn to_list(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        self.control.ensure_open()?;
        series_to_py_list(py, &self.inner)
    }
}

#[pymethods]
impl PyDataFrame {
    #[new]
    #[pyo3(signature = (data = None, schema = None, *, schema_overrides = None, strict = true, orient = None, infer_schema_length = 100, nan_to_null = false, height = None))]
    #[allow(clippy::too_many_arguments)] // Mirrors the Polars 1.43.2 constructor.
    fn py_new(
        data: Option<&Bound<'_, PyAny>>,
        schema: Option<&Bound<'_, PyDict>>,
        schema_overrides: Option<&Bound<'_, PyAny>>,
        strict: bool,
        orient: Option<&Bound<'_, PyAny>>,
        infer_schema_length: Option<usize>,
        nan_to_null: bool,
        height: Option<usize>,
    ) -> PyResult<Self> {
        reject_non_default(schema_overrides.is_some(), "schema_overrides")?;
        reject_non_default(
            !strict && schema.is_some(),
            "strict=False with an explicit schema",
        )?;
        reject_non_default(orient.is_some(), "orient")?;
        reject_non_default(infer_schema_length != Some(100), "infer_schema_length")?;
        reject_non_default(nan_to_null, "nan_to_null=True")?;
        reject_non_default(height.is_some(), "height")?;
        let Some(data) = data else {
            if let Some(schema) = schema {
                let empty = PyDict::new(schema.py());
                for (name, _) in schema.iter() {
                    empty.set_item(name, PyList::empty(schema.py()))?;
                }
                return dataframe_from_py(&empty, Some(schema), strict).map(Self::new);
            }
            return DataFrame::new(Vec::new())
                .map(Self::new)
                .map_err(dataframe_err);
        };
        let columns = data.cast::<PyDict>().map_err(|_| {
            PyNotImplementedError::new_err(
                "DataFrame data currently supports mappings of column names to values",
            )
        })?;
        dataframe_from_py(columns, schema, strict).map(Self::new)
    }

    #[staticmethod]
    #[pyo3(signature = (columns, schema = None))]
    fn from_columns(
        columns: &Bound<'_, PyDict>,
        schema: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        dataframe_from_py(columns, schema, true).map(Self::new)
    }

    #[pyo3(signature = (on=None, *, index=None, variable_name=None, value_name=None))]
    fn unpivot(
        &self,
        on: Option<&Bound<'_, PyAny>>,
        index: Option<&Bound<'_, PyAny>>,
        variable_name: Option<&str>,
        value_name: Option<&str>,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        super::dataframe_unpivot::unpivot(
            &self.inner,
            on,
            index,
            variable_name.unwrap_or("variable"),
            value_name.unwrap_or("value"),
        )
        .map(|frame| Self::with_control(frame, self.control.clone()))
    }

    #[getter]
    fn height(&self) -> PyResult<usize> {
        self.ensure_access()?;
        Ok(self.inner.height())
    }

    #[pyo3(signature = (on, *, index, values, aggregate_function=None, maintain_order=true, sort_columns=false))]
    fn pivot(
        &self,
        on: &str,
        index: &str,
        values: &str,
        aggregate_function: Option<&str>,
        maintain_order: bool,
        sort_columns: bool,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        reject_non_default(
            aggregate_function != Some("sum"),
            "pivot aggregation other than sum",
        )?;
        reject_non_default(!maintain_order, "pivot maintain_order=False")?;
        super::dataframe_pivot::pivot_sum(&self.inner, on, index, values, sort_columns)
            .map(|frame| Self::with_control(frame, self.control.clone()))
    }

    #[getter]
    fn width(&self) -> PyResult<usize> {
        self.ensure_access()?;
        Ok(self.inner.width())
    }

    fn fill_nan(&self, value: f64) -> PyResult<Self> {
        self.ensure_access()?;
        self.inner
            .fill_nan(value)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    fn write_csv(&self, file: PathBuf) -> PyResult<()> {
        self.ensure_access()?;
        alopex_dataframe::write_csv(file, &self.inner).map_err(dataframe_err)
    }

    fn write_parquet(&self, file: PathBuf) -> PyResult<()> {
        self.ensure_access()?;
        alopex_dataframe::write_parquet(file, &self.inner).map_err(dataframe_err)
    }

    #[pyo3(signature = (n=5))]
    fn head(&self, #[pyo3(from_py_with = take_argument)] n: i128) -> PyResult<Self> {
        self.ensure_access()?;
        let length = take_rows(self.inner.height(), n)?;
        Ok(Self::with_control(
            self.inner.slice(0, length),
            self.control.clone(),
        ))
    }

    #[pyo3(signature = (n=5))]
    fn tail(&self, #[pyo3(from_py_with = take_argument)] n: i128) -> PyResult<Self> {
        self.ensure_access()?;
        let height = self.inner.height();
        let length = take_rows(height, n)?;
        Ok(Self::with_control(
            self.inner.slice(height - length, length),
            self.control.clone(),
        ))
    }

    #[pyo3(signature = (offset, length=None))]
    fn slice(&self, offset: i64, length: Option<i128>) -> PyResult<Self> {
        self.ensure_access()?;
        let height = self.inner.height() as i128;
        let offset = i128::from(offset);
        let start = if offset < 0 { height + offset } else { offset };
        // Polars computes a negative length from the original signed offset,
        // then intersects the resulting interval with the available rows.
        let length = match length {
            Some(n) if n < 0 => row_count((height - offset).saturating_add(n))?,
            Some(n) => row_count(n)?,
            None => usize::MAX,
        };
        let end = (start + length as i128).clamp(0, height);
        let start = start.clamp(0, height);
        Ok(Self::with_control(
            self.inner.slice(start as usize, (end - start) as usize),
            self.control.clone(),
        ))
    }

    #[pyo3(signature = (subset=None))]
    fn drop_nulls(&self, subset: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        self.ensure_access()?;
        let columns = subset
            .map(|value| {
                if let Ok(name) = value.extract::<String>() {
                    Ok(vec![name])
                } else {
                    value.extract::<Vec<String>>()
                }
            })
            .transpose()?;
        if let Some(names) = &columns {
            let schema = self.inner.schema();
            for name in names {
                schema
                    .field_with_name(name)
                    .map_err(|_| PyValueError::new_err(format!("column not found: {name}")))?;
            }
            if names.is_empty() {
                return Ok(self.clone());
            }
        }
        self.inner
            .drop_nulls(columns)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*columns, strict=true))]
    fn drop(&self, columns: &Bound<'_, PyTuple>, strict: bool) -> PyResult<Self> {
        self.ensure_access()?;
        let schema = self.inner.schema();
        let mut omitted = std::collections::HashSet::new();
        for column in columns.iter() {
            if let Ok(name) = column.extract::<String>() {
                omitted.insert(name);
            } else {
                for value in column.try_iter()? {
                    omitted.insert(value?.extract::<String>()?);
                }
            }
        }
        if strict {
            for name in &omitted {
                schema
                    .field_with_name(name)
                    .map_err(|_| PyValueError::new_err(format!("column not found: {name}")))?;
            }
        }
        let expressions = schema
            .fields()
            .iter()
            .filter(|f| !omitted.contains(f.name()))
            .map(|f| col(f.name()))
            .collect();
        self.project_columns(expressions)
    }

    #[pyo3(signature = (mapping, *, strict=true))]
    fn rename(&self, mapping: &Bound<'_, PyAny>, strict: bool) -> PyResult<Self> {
        self.ensure_access()?;
        let schema = self.inner.schema();
        let mut expressions = Vec::with_capacity(schema.fields().len());
        let mut names = std::collections::HashSet::new();
        let replacements = if mapping.is_callable() {
            None
        } else {
            Some(mapping.extract::<std::collections::BTreeMap<String, String>>()?)
        };
        if strict {
            if let Some(map) = &replacements {
                for source in map.keys() {
                    schema.field_with_name(source).map_err(|_| {
                        PyValueError::new_err(format!("column not found: {source}"))
                    })?;
                }
            }
        }
        for field in schema.fields() {
            let source = field.name();
            let target = match &replacements {
                Some(map) => map.get(source).unwrap_or(source).clone(),
                None => mapping.call1((source,))?.extract::<String>()?,
            };
            if !names.insert(target.clone()) {
                return Err(PyValueError::new_err(format!(
                    "duplicate column name: {target}"
                )));
            }
            expressions.push(col(source).alias(target));
        }
        self.project_columns(expressions)
    }

    /// Return the row and column counts in Polars order.
    #[getter]
    fn shape(&self) -> PyResult<(usize, usize)> {
        self.ensure_access()?;
        Ok((self.inner.height(), self.inner.width()))
    }

    /// Stable eager sorting by a named column; NULL placement is independent of direction.
    #[pyo3(signature = (by, *, descending=false, nulls_last=false, maintain_order=false))]
    fn sort(
        &self,
        by: String,
        descending: bool,
        nulls_last: bool,
        maintain_order: bool,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        self.inner.schema().index_of(&by).map_err(|_| {
            dataframe_err(alopex_dataframe::DataFrameError::column_not_found(
                by.clone(),
            ))
        })?;
        let options = alopex_dataframe::SortOptions {
            by: vec![by],
            descending: vec![descending],
            nulls_last,
            stable: maintain_order,
        };
        alopex_dataframe::ops::sort::sort_polars_batches(self.inner.to_arrow(), &options)
            .and_then(DataFrame::from_batches)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (value=None, strategy=None, limit=None, *, matches_supertype=true))]
    fn fill_null(
        &self,
        value: Option<&Bound<'_, PyAny>>,
        strategy: Option<&str>,
        limit: Option<usize>,
        matches_supertype: bool,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        if strategy.is_some() && value.is_some() {
            return Err(PyValueError::new_err(
                "cannot specify both value and strategy",
            ));
        }
        if limit.is_some() && !matches!(strategy, Some("forward" | "backward")) {
            return Err(PyValueError::new_err(
                "limit requires forward or backward filling",
            ));
        }
        reject_non_default(strategy.is_some(), "frame fill strategies")?;
        let value =
            value.ok_or_else(|| PyValueError::new_err("must specify a fill value or strategy"))?;
        if value.is_instance_of::<PyBool>() || !value.is_instance_of::<pyo3::types::PyInt>() {
            return Err(PyNotImplementedError::new_err(
                "frame scalar fill requires an integer",
            ));
        }
        super::dataframe_fill::fill_integer(&self.inner, value.extract()?, matches_supertype)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    /// Return whether the frame contains no rows, irrespective of its schema width.
    fn is_empty(&self) -> PyResult<bool> {
        self.ensure_access()?;
        Ok(self.inner.height() == 0)
    }

    #[getter]
    fn schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.ensure_access()?;
        python_schema(py, &self.inner.schema())
    }

    #[getter]
    fn dtypes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.schema(py)?.call_method0("dtypes")
    }

    #[pyo3(signature = (*, as_series = true))]
    fn to_dict(&self, py: Python<'_>, as_series: bool) -> PyResult<Py<PyDict>> {
        self.ensure_access()?;
        if as_series {
            dataframe_to_py_series_dict(py, &self.inner, self.control.clone())
        } else {
            dataframe_to_py_dict(py, &self.inner)
        }
    }

    /// Return a named column as a Series sharing this frame's access policy.
    fn __getitem__(&self, name: &str) -> PyResult<PySeries> {
        self.ensure_access()?;
        Ok(PySeries {
            inner: self.inner.column(name).map_err(dataframe_err)?,
            control: self.control.clone(),
        })
    }

    fn str(&self, column: &str) -> PyResult<PyStringNamespace> {
        self.ensure_access()?;
        Ok(PyStringNamespace {
            df: self.inner.clone(),
            column: column.to_string(),
            control: self.control.clone(),
        })
    }

    fn dt(&self, column: &str) -> PyResult<PyDatetimeNamespace> {
        self.ensure_access()?;
        Ok(PyDatetimeNamespace {
            df: self.inner.clone(),
            column: column.to_string(),
            control: self.control.clone(),
        })
    }

    fn list(&self, column: &str) -> PyResult<PyListNamespace> {
        self.ensure_access()?;
        Ok(PyListNamespace {
            df: self.inner.clone(),
            column: column.to_string(),
            control: self.control.clone(),
        })
    }

    #[pyo3(signature = (columns, *more_columns, empty_as_null = None, keep_nulls = true))]
    fn explode(
        &self,
        columns: &Bound<'_, PyAny>,
        more_columns: &Bound<'_, PyTuple>,
        empty_as_null: Option<bool>,
        keep_nulls: bool,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        reject_non_default(!more_columns.is_empty(), "multiple explode columns")?;
        let column = columns.extract::<String>().map_err(|_| {
            PyNotImplementedError::new_err("explode currently supports one column name")
        })?;
        if empty_as_null.is_some() || !keep_nulls {
            // These options extend List<Utf8> only. Preserve the published
            // unsupported-option exception for calls outside that input domain.
            let schema = self.inner.schema();
            let supports_options = schema.field_with_name(&column).is_ok_and(|field| {
                matches!(field.data_type(), DataType::List(item) if item.data_type() == &DataType::Utf8)
            });
            if !supports_options {
                reject_non_default(empty_as_null.is_some(), "empty_as_null")?;
                reject_non_default(!keep_nulls, "keep_nulls=False")?;
            }
        }
        self.inner
            .clone()
            .lazy()
            .explode_with_options(
                column,
                alopex_dataframe::ExplodeOptions {
                    empty_as_null: empty_as_null.unwrap_or(true),
                    keep_nulls,
                },
            )
            .collect()
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (subset=None, *, keep="any", maintain_order=false))]
    fn unique(
        &self,
        subset: Option<&Bound<'_, PyAny>>,
        keep: &str,
        maintain_order: bool,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        reject_non_default(!matches!(keep, "first" | "any"), "unique keep policy")?;
        // First-seen order also satisfies the unspecified-order contract.
        let _ = maintain_order;
        let subset = subset
            .map(|value| {
                if let Ok(name) = value.extract::<String>() {
                    Ok(vec![name])
                } else {
                    value.extract::<Vec<String>>()
                }
            })
            .transpose()?;
        self.inner
            .unique(subset)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    fn null_count(&self) -> PyResult<Self> {
        self.ensure_access()?;
        if self.inner.width() == 0 {
            use arrow::record_batch::{RecordBatch, RecordBatchOptions};
            let options = RecordBatchOptions::new().with_row_count(Some(1));
            let batch = RecordBatch::try_new_with_options(self.inner.schema(), vec![], &options)
                .map_err(|source| {
                    dataframe_err(alopex_dataframe::DataFrameError::Arrow { source })
                })?;
            let result = DataFrame::from_batches(vec![batch]).map_err(dataframe_err)?;
            return Ok(Self::with_control(result, self.control.clone()));
        }
        let expressions = self
            .inner
            .schema()
            .fields()
            .iter()
            .map(|field| col(field.name()).null_count())
            .collect();
        self.inner
            .select(expressions)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*exprs, **named_exprs))]
    fn select(
        &self,
        exprs: &Bound<'_, PyTuple>,
        named_exprs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        let expressions = projection_expressions_from_args(exprs, named_exprs)?;
        if expressions.is_empty() {
            return Ok(Self::with_control(DataFrame::empty(), self.control.clone()));
        }
        self.inner
            .select(expressions)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*exprs, **named_exprs))]
    fn with_columns(
        &self,
        exprs: &Bound<'_, PyTuple>,
        named_exprs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        self.inner
            .with_columns(projection_expressions_from_args(exprs, named_exprs)?)
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*predicates, **constraints))]
    fn filter(
        &self,
        predicates: &Bound<'_, PyTuple>,
        constraints: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.ensure_access()?;
        let mut expressions = Vec::new();
        let mut masks = Vec::new();
        for predicate in predicates.iter() {
            if predicate.is_instance_of::<PyBool>() {
                if !predicate.extract::<bool>()? {
                    let empty = self.inner.head(0).map_err(dataframe_err)?;
                    return Ok(Self::with_control(empty, self.control.clone()));
                }
                continue;
            }
            let mask_values = (predicate.is_instance_of::<PyList>()
                || predicate.is_instance_of::<PyTuple>())
            .then(|| predicate.extract::<Vec<bool>>().ok())
            .flatten();
            if let Some(values) = mask_values {
                if values.len() == 1 {
                    expressions.push(lit(values[0]));
                    continue;
                }
                masks.push(BooleanArray::from(values));
            } else {
                append_expression_args(&predicate, &mut expressions)?;
            }
        }
        let mut mask: Option<BooleanArray> = None;
        for values in masks {
            if values.len() != self.inner.height() {
                return Err(PyValueError::new_err(
                    "filter mask length must match frame height",
                ));
            }
            mask = Some(match mask {
                Some(previous) => arrow::compute::and(&previous, &values)
                    .map_err(|e| error::to_py_err(e.to_string()))?,
                None => values,
            });
        }
        let mut predicate = filter_expression(expressions, constraints)?;
        let mut frame = self.inner.clone();
        if let Some(mut mask) = mask {
            if let Some(expr) = predicate.take() {
                // Position masks and expressions both refer to the original input rows.
                let evaluated = frame.select(vec![expr]).map_err(dataframe_err)?;
                let column = evaluated.columns().into_iter().next().ok_or_else(|| {
                    PyValueError::new_err("filter expression must produce one boolean column")
                })?;
                let chunks = column.to_arrow();
                let mut values = Vec::with_capacity(column.len());
                for chunk in chunks {
                    values.extend(downcast_array::<BooleanArray>(&chunk, "BooleanArray")?.iter());
                }
                if values.len() == 1 {
                    values.resize(mask.len(), values[0]);
                }
                mask = arrow::compute::and(&mask, &BooleanArray::from(values))
                    .map_err(|e| error::to_py_err(e.to_string()))?;
            }
            let mut offset = 0;
            let batches = frame
                .to_arrow()
                .into_iter()
                .map(|batch| {
                    let rows = batch.num_rows();
                    let selected =
                        arrow::compute::filter_record_batch(&batch, &mask.slice(offset, rows));
                    offset += rows;
                    selected.map_err(|e| error::to_py_err(e.to_string()))
                })
                .collect::<PyResult<Vec<_>>>()?;
            frame = DataFrame::from_batches(batches).map_err(dataframe_err)?;
        }
        if let Some(predicate) = predicate {
            frame = frame.filter(predicate).map_err(dataframe_err)?;
        }
        Ok(Self::with_control(frame, self.control.clone()))
    }

    fn implode(&self) -> PyResult<Self> {
        self.ensure_access()?;
        self.inner
            .implode()
            .map(|frame| Self::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*by, maintain_order=false, **named_by))]
    fn group_by(
        &self,
        by: &Bound<'_, PyTuple>,
        maintain_order: bool,
        named_by: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyGroupBy> {
        Ok(PyGroupBy(self.lazy()?.group_by(
            by,
            maintain_order,
            named_by,
        )?))
    }

    #[pyo3(signature = (other, on, how="inner", *, nulls_equal=false, maintain_order=None))]
    fn join(
        &self,
        other: &PyDataFrame,
        on: &Bound<'_, PyAny>,
        how: &str,
        nulls_equal: bool,
        maintain_order: Option<&str>,
    ) -> PyResult<Self> {
        use alopex_dataframe::{ops::join::join_shared_keys, JoinType};
        self.ensure_access()?;
        other.ensure_access()?;
        let keys = match on.extract::<String>() {
            Ok(name) => vec![name],
            Err(_) => on.extract::<Vec<String>>()?,
        };
        let kind = match how {
            "inner" => JoinType::Inner,
            "left" => JoinType::Left,
            "right" => JoinType::Right,
            "full" => JoinType::Full,
            "semi" => JoinType::Semi,
            "anti" => JoinType::Anti,
            _ => return Err(PyNotImplementedError::new_err("unsupported join strategy")),
        };
        if !matches!(maintain_order, None | Some("none" | "left" | "left_right")) {
            return Err(PyNotImplementedError::new_err("unsupported join order"));
        }
        join_shared_keys(
            self.inner.to_arrow(),
            other.inner.to_arrow(),
            keys,
            kind,
            nulls_equal,
        )
        .and_then(DataFrame::from_batches)
        .map(|frame| Self::with_control(frame, self.control.clone()))
        .map_err(dataframe_err)
    }

    /// Create a lazy plan while retaining this DataFrame's thread/close policy.
    fn lazy(&self) -> PyResult<PyLazyFrame> {
        self.ensure_access()?;
        Ok(PyLazyFrame::with_control(
            LazyFrame::from_dataframe(self.inner.clone()),
            self.control.clone(),
        ))
    }
}

/// Python expression wrapper used only to construct Phase 3 lazy plans.
#[pyclass(name = "Expr", frozen, skip_from_py_object)]
#[derive(Clone)]
pub struct PyExpr {
    inner: Expr,
    control: Arc<DatabaseControl>,
}

impl PyExpr {
    fn new(inner: Expr) -> Self {
        Self {
            inner,
            control: Arc::new(DatabaseControl::new(ThreadMode::Multi)),
        }
    }

    fn clone_inner(&self) -> PyResult<Expr> {
        self.control.ensure_open()?;
        Ok(self.inner.clone())
    }

    fn binary(
        &self,
        other: &Bound<'_, PyAny>,
        build: impl FnOnce(Expr, Expr) -> Expr,
    ) -> PyResult<Self> {
        Ok(Self {
            inner: build(self.clone_inner()?, expression_from_operand(other)?),
            control: self.control.clone(),
        })
    }

    fn variadic_binary(
        &self,
        others: &Bound<'_, PyTuple>,
        build: impl Fn(Expr, Expr) -> Expr,
    ) -> PyResult<Self> {
        let mut expression = self.clone_inner()?;
        for other in others.iter() {
            expression = build(expression, expression_from_operand(&other)?);
        }
        Ok(Self {
            inner: expression,
            control: self.control.clone(),
        })
    }
}

#[pymethods]
impl PyExpr {
    #[pyo3(signature = (dtype, *, strict=true))]
    fn cast(&self, dtype: &Bound<'_, PyAny>, strict: bool) -> PyResult<Self> {
        let input = Box::new(self.clone_inner()?);
        let types = dtype.py().import("alopex.datatypes")?;
        for (name, target) in [("Int64", DataType::Int64), ("Float64", DataType::Float64)] {
            let class = types.getattr(name)?;
            if dtype.is(&class) || dtype.is_instance(&class)? {
                return Ok(Self {
                    inner: Expr::Function {
                        input,
                        function: alopex_dataframe::expr::ExprFunction::Cast {
                            dtype: target,
                            strict,
                        },
                    },
                    control: self.control.clone(),
                });
            }
        }
        Err(PyNotImplementedError::new_err(
            "cast supports Int64 and Float64 targets",
        ))
    }

    fn __add__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::add)
    }

    fn __radd__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.add(right))
    }

    fn __sub__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::sub)
    }

    fn __rsub__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.sub(right))
    }

    fn __mul__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::mul)
    }

    fn __rmul__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.mul(right))
    }

    fn __truediv__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::true_div)
    }

    fn __rtruediv__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.true_div(right))
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::eq)
    }

    fn __ne__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::neq)
    }

    fn __gt__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::gt)
    }

    fn __ge__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::ge)
    }

    fn __lt__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::lt)
    }

    fn __le__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::le)
    }

    fn __and__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::and_)
    }

    fn __rand__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.and_(right))
    }

    fn __or__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::or_)
    }

    fn __ror__(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, |right, left| left.or_(right))
    }

    fn __invert__(&self) -> PyResult<Self> {
        self.not_()
    }

    fn __bool__(&self) -> PyResult<bool> {
        Err(PyTypeError::new_err(
            "the truth value of an Expr is ambiguous",
        ))
    }

    #[getter]
    fn list(&self) -> PyExprListNamespace {
        PyExprListNamespace(self.clone())
    }

    #[getter]
    fn dt(&self) -> PyExprDatetimeNamespace {
        PyExprDatetimeNamespace(self.clone())
    }

    #[getter]
    fn str(&self) -> PyExprStringNamespace {
        PyExprStringNamespace(self.clone())
    }

    fn alias(&self, name: String) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.alias(name),
            control: self.control.clone(),
        })
    }

    fn add(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::add)
    }

    fn sub(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::sub)
    }

    fn mul(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::mul)
    }

    fn div(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::div)
    }

    fn eq(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::eq)
    }

    fn neq(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::neq)
    }

    fn gt(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::gt)
    }

    fn lt(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::lt)
    }

    fn ge(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::ge)
    }

    fn le(&self, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        self.binary(other, Expr::le)
    }

    #[pyo3(signature = (*others))]
    fn and_(&self, others: &Bound<'_, PyTuple>) -> PyResult<Self> {
        self.variadic_binary(others, Expr::and_)
    }

    #[pyo3(signature = (*others))]
    fn or_(&self, others: &Bound<'_, PyTuple>) -> PyResult<Self> {
        self.variadic_binary(others, Expr::or_)
    }

    fn implode(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.implode(),
            control: self.control.clone(),
        })
    }

    fn min(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.min(),
            control: self.control.clone(),
        })
    }

    fn max(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.max(),
            control: self.control.clone(),
        })
    }

    fn sum(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.sum(),
            control: self.control.clone(),
        })
    }

    fn mean(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.mean(),
            control: self.control.clone(),
        })
    }

    fn null_count(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.null_count(),
            control: self.control.clone(),
        })
    }

    fn n_unique(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.n_unique(),
            control: self.control.clone(),
        })
    }

    #[pyo3(signature = (n=1, *, fill_value=None))]
    fn shift(&self, n: i64, fill_value: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        reject_non_default(fill_value.is_some(), "shift fill_value")?;
        Ok(Self {
            inner: self.clone_inner()?.shift(n),
            control: self.control.clone(),
        })
    }

    #[pyo3(signature = (window_size, weights=None, *, min_samples=None, center=false))]
    fn rolling_mean(
        &self,
        window_size: usize,
        weights: Option<&Bound<'_, PyAny>>,
        min_samples: Option<usize>,
        center: bool,
    ) -> PyResult<Self> {
        reject_non_default(
            weights.is_some() || center,
            "weighted or centered rolling_mean",
        )?;
        let inner = self
            .clone_inner()?
            .rolling_mean(window_size, min_samples.unwrap_or(window_size))
            .map_err(dataframe_err)?;
        Ok(Self {
            inner,
            control: self.control.clone(),
        })
    }

    fn over(&self, partition_by: String) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .clone_inner()?
                .over(partition_by)
                .map_err(dataframe_err)?,
            control: self.control.clone(),
        })
    }

    fn count(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.count(),
            control: self.control.clone(),
        })
    }

    fn not_(&self) -> PyResult<Self> {
        Ok(Self {
            inner: self.clone_inner()?.not_(),
            control: self.control.clone(),
        })
    }
}

#[pyclass(name = "ExprDatetimeNamespace", frozen, skip_from_py_object)]
pub struct PyExprDatetimeNamespace(PyExpr);

#[pymethods]
impl PyExprDatetimeNamespace {
    fn year(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|e| e.dt().calendar_year())
    }
    fn to_string(&self, format: String) -> PyResult<PyExpr> {
        self.0.map_expression(|e| e.dt().format(format))
    }
    fn convert_time_zone(&self, time_zone: String) -> PyResult<PyExpr> {
        self.0.map_expression(|e| e.dt().in_time_zone(time_zone))
    }
}

/// List operations on a string-list expression.
#[pyclass(name = "ExprListNamespace", frozen, skip_from_py_object)]
pub struct PyExprListNamespace(PyExpr);

#[pymethods]
impl PyExprListNamespace {
    fn len(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.list().len_u32())
    }

    #[pyo3(signature = (item, *, nulls_equal=true))]
    fn contains(&self, item: Option<String>, nulls_equal: bool) -> PyResult<PyExpr> {
        self.0
            .map_expression(|expr| expr.list().contains_nullable(item, nulls_equal))
    }

    #[pyo3(signature = (separator, *, ignore_nulls=true))]
    fn join(&self, separator: String, ignore_nulls: bool) -> PyResult<PyExpr> {
        self.0
            .map_expression(|expr| expr.list().join_nullable(separator, ignore_nulls))
    }

    #[pyo3(signature = (index, *, null_on_oob=false))]
    fn get(&self, index: i64, null_on_oob: bool) -> PyResult<PyExpr> {
        self.0
            .map_expression(|expr| expr.list().get(index, null_on_oob))
    }
}

/// String operations on an expression in a lazy plan.
#[pyclass(name = "ExprStringNamespace", frozen, skip_from_py_object)]
pub struct PyExprStringNamespace(PyExpr);

#[pymethods]
impl PyExprStringNamespace {
    fn to_datetime(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|e| e.str().to_datetime())
    }

    fn replace(&self, pattern: String, value: String) -> PyResult<PyExpr> {
        self.0
            .map_expression(|expr| expr.str().replace_first(pattern, value))
    }

    fn split(&self, by: String) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.str().split(by))
    }

    fn len_chars(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.str().len_chars_u32())
    }

    fn to_lowercase(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.str().to_lowercase())
    }

    fn to_uppercase(&self) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.str().to_uppercase())
    }

    fn contains(&self, pattern: String) -> PyResult<PyExpr> {
        self.0.map_expression(|expr| expr.str().contains(pattern))
    }
}

impl PyExpr {
    fn map_expression(&self, build: impl FnOnce(Expr) -> Expr) -> PyResult<PyExpr> {
        Ok(PyExpr {
            inner: build(self.clone_inner()?),
            control: self.control.clone(),
        })
    }
}

/// Python lazy DataFrame facade over Phase 3's compiler and batch sources.
#[pyclass(name = "LazyFrame", skip_from_py_object)]
#[derive(Clone)]
pub struct PyLazyFrame {
    inner: LazyFrame,
    control: Arc<DatabaseControl>,
}

impl PyLazyFrame {
    pub(crate) fn with_control(inner: LazyFrame, control: Arc<DatabaseControl>) -> Self {
        Self { inner, control }
    }

    pub(crate) fn clone_inner(&self) -> PyResult<LazyFrame> {
        self.control.ensure_open()?;
        Ok(self.inner.clone())
    }

    pub(crate) fn options(
        memory_limit_bytes: Option<u64>,
        batch_rows: Option<usize>,
    ) -> PyResult<StreamOptions> {
        let memory_limit_bytes = memory_limit_bytes.unwrap_or(64 * 1024 * 1024);
        let batch_rows = batch_rows.unwrap_or(8_192);
        let max_batches = NonZeroUsize::new(1).expect("one is non-zero");
        let batch_rows = NonZeroUsize::new(batch_rows).ok_or_else(|| {
            error::stream_error("stream_resource_limit", "batch_rows must be positive")
        })?;
        if memory_limit_bytes == 0 {
            return Err(error::stream_error(
                "stream_resource_limit",
                "resource_limit_bytes must be positive",
            ));
        }
        Ok(StreamOptions::new(
            memory_limit_bytes,
            max_batches,
            batch_rows,
        ))
    }
}

#[pymethods]
impl PyLazyFrame {
    #[pyo3(signature = (*by, maintain_order=false, **named_by))]
    fn group_by(
        &self,
        by: &Bound<'_, PyTuple>,
        maintain_order: bool,
        named_by: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyLazyGroupBy> {
        // First-seen order also satisfies the unspecified-order contract.
        let _ = maintain_order;
        self.control.ensure_open()?;
        Ok(PyLazyGroupBy {
            frame: self.clone(),
            keys: expressions_from_args(by, named_by)?,
        })
    }

    #[new]
    #[pyo3(signature = (data = None, schema = None, *, schema_overrides = None, strict = true, orient = None, infer_schema_length = 100, nan_to_null = false, height = None))]
    #[allow(clippy::too_many_arguments)] // Mirrors the Polars 1.43.2 constructor.
    fn py_new(
        data: Option<&Bound<'_, PyAny>>,
        schema: Option<&Bound<'_, PyDict>>,
        schema_overrides: Option<&Bound<'_, PyAny>>,
        strict: bool,
        orient: Option<&Bound<'_, PyAny>>,
        infer_schema_length: Option<usize>,
        nan_to_null: bool,
        height: Option<usize>,
    ) -> PyResult<Self> {
        PyDataFrame::py_new(
            data,
            schema,
            schema_overrides,
            strict,
            orient,
            infer_schema_length,
            nan_to_null,
            height,
        )?
        .lazy()
    }

    #[staticmethod]
    fn scan_csv(path: PathBuf) -> PyResult<Self> {
        LazyFrame::scan_csv(path)
            .map(|inner| {
                Self::with_control(inner, Arc::new(DatabaseControl::new(ThreadMode::Multi)))
            })
            .map_err(dataframe_err)
    }

    #[staticmethod]
    fn scan_parquet(path: PathBuf) -> PyResult<Self> {
        LazyFrame::scan_parquet(path)
            .map(|inner| {
                Self::with_control(inner, Arc::new(DatabaseControl::new(ThreadMode::Multi)))
            })
            .map_err(dataframe_err)
    }

    #[staticmethod]
    fn from_dataframe(dataframe: &PyDataFrame) -> PyResult<Self> {
        dataframe.ensure_access()?;
        Ok(Self::with_control(
            LazyFrame::from_dataframe(dataframe.inner.clone()),
            dataframe.control.clone(),
        ))
    }

    /// Construct strict vertical lazy concatenation with Phase 3's schema and row-order rules.
    #[staticmethod]
    fn concat(inputs: Vec<PyRef<'_, PyLazyFrame>>) -> PyResult<Self> {
        if inputs.len() < 2 {
            return Err(dataframe_err(
                alopex_dataframe::DataFrameError::invalid_operation(
                    "concat requires at least two LazyFrame inputs",
                ),
            ));
        }
        let control = inputs[0].control.clone();
        control.ensure_open()?;
        let plans = inputs
            .iter()
            .map(|input| input.clone_inner())
            .collect::<PyResult<Vec<_>>>()?;
        LazyFrame::concat(plans)
            .map(|inner| Self::with_control(inner, control))
            .map_err(dataframe_err)
    }

    #[pyo3(signature = (*exprs, **named_exprs))]
    fn select(
        &self,
        exprs: &Bound<'_, PyTuple>,
        named_exprs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.control.ensure_open()?;
        let exprs = projection_expressions_from_args(exprs, named_exprs)?;
        Ok(Self::with_control(
            self.inner.clone().select(exprs),
            self.control.clone(),
        ))
    }

    #[pyo3(signature = (*predicates, **constraints))]
    fn filter(
        &self,
        predicates: &Bound<'_, PyTuple>,
        constraints: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.control.ensure_open()?;
        let mut expressions = Vec::new();
        for predicate in predicates.iter() {
            if predicate.is_instance_of::<PyBool>() {
                if !predicate.extract::<bool>()? {
                    return Ok(Self::with_control(
                        self.inner.clone().head(0),
                        self.control.clone(),
                    ));
                }
            } else {
                append_expression_args(&predicate, &mut expressions)?;
            }
        }
        let plan = match filter_expression(expressions, constraints)? {
            Some(predicate) => self.inner.clone().filter(predicate),
            None => self.inner.clone(),
        };
        Ok(Self::with_control(plan, self.control.clone()))
    }

    #[pyo3(signature = (*exprs, **named_exprs))]
    fn with_columns(
        &self,
        exprs: &Bound<'_, PyTuple>,
        named_exprs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        self.control.ensure_open()?;
        let exprs = projection_expressions_from_args(exprs, named_exprs)?;
        Ok(Self::with_control(
            self.inner.clone().with_columns(exprs),
            self.control.clone(),
        ))
    }

    #[pyo3(signature = (*, type_coercion = true, predicate_pushdown = true, projection_pushdown = true, simplify_expression = true, slice_pushdown = true, comm_subplan_elim = true, comm_subexpr_elim = true, cluster_with_columns = true, collapse_joins = true, no_optimization = false, engine = "auto", background = false, optimizations = None, **_kwargs))]
    #[allow(clippy::too_many_arguments)] // Mirrors the Polars 1.43.2 collect signature.
    fn collect(
        &self,
        type_coercion: bool,
        predicate_pushdown: bool,
        projection_pushdown: bool,
        simplify_expression: bool,
        slice_pushdown: bool,
        comm_subplan_elim: bool,
        comm_subexpr_elim: bool,
        cluster_with_columns: bool,
        collapse_joins: bool,
        no_optimization: bool,
        engine: &str,
        background: bool,
        optimizations: Option<&Bound<'_, PyAny>>,
        _kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyDataFrame> {
        self.control.ensure_open()?;
        reject_non_default(!type_coercion, "type_coercion=False")?;
        reject_non_default(!predicate_pushdown, "predicate_pushdown=False")?;
        reject_non_default(!projection_pushdown, "projection_pushdown=False")?;
        reject_non_default(!simplify_expression, "simplify_expression=False")?;
        reject_non_default(!slice_pushdown, "slice_pushdown=False")?;
        reject_non_default(!comm_subplan_elim, "comm_subplan_elim=False")?;
        reject_non_default(!comm_subexpr_elim, "comm_subexpr_elim=False")?;
        reject_non_default(!cluster_with_columns, "cluster_with_columns=False")?;
        reject_non_default(!collapse_joins, "collapse_joins=False")?;
        reject_non_default(no_optimization, "no_optimization=True")?;
        reject_non_default(!matches!(engine, "auto" | "streaming"), "collect engine")?;
        reject_non_default(background, "background=True")?;
        reject_non_default(optimizations.is_some(), "optimizations")?;
        reject_non_default(
            _kwargs.is_some_and(|kwargs| !kwargs.is_empty()),
            "collect keyword",
        )?;
        let plan = self.inner.clone();
        let result = if engine == "streaming" {
            // Materialization retains earlier batches while the next batch is produced.
            // The shared byte budget bounds both retained output and active operators.
            let options = StreamOptions::default();
            let batch_slots = options.memory_limit_bytes as usize
                / std::mem::size_of::<arrow::record_batch::RecordBatch>();
            plan.collect_with_options(StreamOptions {
                max_in_flight_batches: NonZeroUsize::new(batch_slots).unwrap_or(NonZeroUsize::MIN),
                ..options
            })
        } else {
            plan.collect()
        };
        result
            .map(|frame| PyDataFrame::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }

    fn collect_schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.control.ensure_open()?;
        let schema = self.inner.collect_schema().map_err(dataframe_err)?;
        python_schema(py, &schema)
    }

    #[pyo3(signature = (*, chunk_size = None, maintain_order = true, lazy = false, engine = "auto", optimizations = None))]
    fn collect_batches(
        &self,
        chunk_size: Option<usize>,
        maintain_order: bool,
        lazy: bool,
        engine: &str,
        optimizations: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyDataFrameStream> {
        self.control.ensure_open()?;
        reject_non_default(!maintain_order, "maintain_order=False")?;
        reject_non_default(lazy, "lazy=True")?;
        reject_non_default(engine != "auto", "non-default collect_batches engine")?;
        reject_non_default(optimizations.is_some(), "optimizations")?;
        self.inner
            .clone()
            .collect_streaming(Self::options(None, chunk_size)?)
            .map(|stream| PyDataFrameStream::with_control(stream, self.control.clone()))
            .map_err(dataframe_err)
    }
}

/// Lazily scan a single local CSV path using the default reader options.
#[pyfunction(name = "read_csv", signature = (source, *, separator=",", null_values=None, schema_overrides=None))]
pub(crate) fn py_read_csv(
    source: PathBuf,
    separator: &str,
    null_values: Option<&Bound<'_, PyAny>>,
    schema_overrides: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyDataFrame> {
    let [delimiter] = separator.as_bytes() else {
        return Err(PyValueError::new_err("separator must be a single byte"));
    };
    let mut options = alopex_dataframe::io::CsvReadOptions::default().with_delimiter(*delimiter);
    if let Some(values) = null_values {
        let tokens = match values.extract::<String>() {
            Ok(value) => vec![value],
            Err(_) => values.extract::<Vec<String>>()?,
        };
        options = options.with_null_values(tokens);
    }
    let mut overrides = std::collections::HashMap::new();
    if let Some(schema) = schema_overrides {
        for (name, dtype) in schema.iter() {
            let name = name.extract::<String>()?;
            let kind = column_kind(&dtype, &name)?;
            let empty = PyList::empty(schema.py());
            overrides.insert(
                name.clone(),
                series_from_py(&name, empty.as_any(), kind)?.dtype(),
            );
        }
    }
    alopex_dataframe::io::read_csv_with_schema_overrides(source, &options, &overrides)
        .map(PyDataFrame::new)
        .map_err(dataframe_err)
}

#[pyfunction(name = "read_parquet", signature = (source, *, columns=None))]
pub(crate) fn py_read_parquet(
    source: PathBuf,
    columns: Option<Vec<String>>,
) -> PyResult<PyDataFrame> {
    let options = alopex_dataframe::io::ParquetReadOptions {
        columns,
        ..Default::default()
    };
    alopex_dataframe::io::read_parquet_with_options(source, &options)
        .map(PyDataFrame::new)
        .map_err(dataframe_err)
}

#[pyfunction(name = "scan_csv")]
pub(crate) fn py_scan_csv(source: PathBuf) -> PyResult<PyLazyFrame> {
    PyLazyFrame::scan_csv(source)
}

/// Lazily scan a single local Parquet path using the default reader options.
#[pyfunction(name = "scan_parquet")]
pub(crate) fn py_scan_parquet(source: PathBuf) -> PyResult<PyLazyFrame> {
    PyLazyFrame::scan_parquet(source)
}

/// Construct a column-reference expression for lazy DataFrame plans.
#[pyfunction(name = "col")]
pub(crate) fn py_col(name: String) -> PyExpr {
    PyExpr::new(column_selector(&name))
}

fn column_selector(name: &str) -> Expr {
    if name == "*" {
        alopex_dataframe::all()
    } else {
        col(name)
    }
}

/// Expand every input column in schema order.
#[pyfunction(name = "all")]
#[pyo3(signature = (*names, ignore_nulls=true))]
pub(crate) fn py_all(names: &Bound<'_, PyTuple>, ignore_nulls: bool) -> PyResult<PyExpr> {
    // ignore_nulls applies to named boolean reductions, not wildcard projection.
    let _ = ignore_nulls;
    reject_non_default(!names.is_empty(), "named boolean all reduction")?;
    Ok(PyExpr::new(alopex_dataframe::all()))
}

/// Construct a supported scalar literal expression for lazy DataFrame plans.
#[pyfunction(name = "lit")]
#[pyo3(signature = (value, dtype = None, *, allow_object = false))]
pub(crate) fn py_lit(
    value: Bound<'_, PyAny>,
    dtype: Option<&Bound<'_, PyAny>>,
    allow_object: bool,
) -> PyResult<PyExpr> {
    reject_non_default(allow_object, "allow_object=True")?;
    let expr = PyExpr::new(lit(py_scalar(&value)?));
    match dtype {
        Some(target) => expr.cast(target, true),
        None => Ok(expr),
    }
}

/// Evaluate a scalar projection against one row with no input columns.
#[pyfunction(name = "select")]
#[pyo3(signature = (*exprs, **named_exprs))]
pub(crate) fn py_select(
    exprs: &Bound<'_, PyTuple>,
    named_exprs: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyDataFrame> {
    use arrow::datatypes::Schema;
    use arrow::record_batch::{RecordBatch, RecordBatchOptions};

    // A standalone materialized Series already determines the result height.
    let named_count = named_exprs.map_or(0, |names| names.len());
    if exprs.len() + named_count == 1 {
        let (arg, name) = if exprs.len() == 1 {
            (exprs.get_item(0)?, None)
        } else {
            let (key, value) = named_exprs
                .and_then(|names| names.iter().next())
                .ok_or_else(|| PyTypeError::new_err("expected a named expression"))?;
            (value, Some(key.extract::<String>()?))
        };
        if let Ok(series) = arg.extract::<PyRef<'_, PySeries>>() {
            series.control.ensure_open()?;
            let column = match name {
                Some(name) => {
                    Series::from_arrow(&name, series.inner.to_arrow()).map_err(dataframe_err)?
                }
                None => series.inner.clone(),
            };
            let frame = DataFrame::new(vec![column]).map_err(dataframe_err)?;
            return Ok(PyDataFrame::with_control(frame, series.control.clone()));
        }
    }
    let expressions = projection_expressions_from_args(exprs, named_exprs)?;
    if expressions.is_empty() {
        return Ok(PyDataFrame::new(DataFrame::empty()));
    }
    let one_row = RecordBatchOptions::new().with_row_count(Some(1));
    let input = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &one_row)
        .map_err(|source| dataframe_err(alopex_dataframe::DataFrameError::Arrow { source }))?;
    let frame = DataFrame::from_batches(vec![input])
        .and_then(|input| input.select(expressions))
        .map_err(dataframe_err)?;
    Ok(PyDataFrame::new(frame))
}

/// Strict vertical eager concatenation using Phase 3's schema/null/row-order semantics.
#[pyfunction(name = "concat")]
#[pyo3(signature = (items, *, how = "vertical", rechunk = false, parallel = true, strict = None))]
pub(crate) fn py_concat(
    items: Vec<PyRef<'_, PyDataFrame>>,
    how: &str,
    rechunk: bool,
    parallel: bool,
    strict: Option<bool>,
) -> PyResult<PyDataFrame> {
    reject_non_default(
        !matches!(how, "vertical" | "horizontal" | "diagonal"),
        "concat strategy",
    )?;
    reject_non_default(rechunk, "rechunk=True")?;
    reject_non_default(!parallel, "parallel=False")?;
    reject_non_default(strict.is_some(), "strict")?;
    if items.is_empty() {
        return Err(dataframe_err(
            alopex_dataframe::DataFrameError::invalid_operation(
                "concat requires at least one DataFrame input",
            ),
        ));
    }
    let control = items[0].control.clone();
    control.ensure_open()?;
    if items.len() == 1 {
        items[0].ensure_access()?;
        return Ok(PyDataFrame::with_control(items[0].inner.clone(), control));
    }
    let frames = items
        .iter()
        .map(|input| {
            input.ensure_access()?;
            Ok(input.inner.clone())
        })
        .collect::<PyResult<Vec<_>>>()?;
    match how {
        "horizontal" => DataFrame::concat_horizontal(frames),
        "diagonal" => DataFrame::concat_diagonal(frames),
        _ => DataFrame::concat_with_null_columns(frames),
    }
    .map(|inner| PyDataFrame::with_control(inner, control))
    .map_err(dataframe_err)
}

/// Construct a Phase 3 row-wise string concatenation expression.
#[pyfunction(name = "concat_str")]
#[pyo3(signature = (exprs, *more_exprs, separator = "", ignore_nulls = false))]
pub(crate) fn py_concat_str(
    exprs: &Bound<'_, PyAny>,
    more_exprs: &Bound<'_, PyTuple>,
    separator: &str,
    ignore_nulls: bool,
) -> PyResult<PyExpr> {
    let mut expressions = Vec::new();
    append_expression_args(exprs, &mut expressions)?;
    for expression in more_exprs.iter() {
        append_expression_args(&expression, &mut expressions)?;
    }
    if expressions.len() < 2 {
        return Err(dataframe_err(
            alopex_dataframe::DataFrameError::invalid_operation(
                "concat_str requires at least two Expr inputs",
            ),
        ));
    }
    let control = Arc::new(DatabaseControl::new(ThreadMode::Multi));
    let null_behavior = if ignore_nulls {
        ConcatStrNullBehavior::IgnoreWithEmpty
    } else {
        ConcatStrNullBehavior::Propagate
    };
    dataframe_concat_str(expressions, separator, null_behavior)
        .map(|inner| PyExpr { inner, control })
        .map_err(dataframe_err)
}

#[pyclass(name = "LazyGroupBy", frozen)]
pub struct PyLazyGroupBy {
    frame: PyLazyFrame,
    keys: Vec<Expr>,
}

#[pymethods]
impl PyLazyGroupBy {
    #[pyo3(signature = (*aggs, **named_aggs))]
    fn agg(
        &self,
        aggs: &Bound<'_, PyTuple>,
        named_aggs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyLazyFrame> {
        let plan = self
            .frame
            .clone_inner()?
            .group_by(self.keys.clone())
            .agg_reductions(expressions_from_args(aggs, named_aggs)?);
        Ok(PyLazyFrame::with_control(plan, self.frame.control.clone()))
    }
}

#[pyclass(name = "GroupBy", frozen)]
pub struct PyGroupBy(PyLazyGroupBy);

#[pymethods]
impl PyGroupBy {
    #[pyo3(signature = (*aggs, **named_aggs))]
    fn agg(
        &self,
        aggs: &Bound<'_, PyTuple>,
        named_aggs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<PyDataFrame> {
        let plan = self.0.agg(aggs, named_aggs)?;
        let result = plan.inner.collect().map_err(dataframe_err)?;
        Ok(PyDataFrame::with_control(result, plan.control))
    }
}

fn expression_from_any(value: &Bound<'_, PyAny>) -> PyResult<Expr> {
    if let Ok(expression) = value.extract::<PyRef<'_, PyExpr>>() {
        return expression.clone_inner();
    }
    if let Ok(name) = value.extract::<String>() {
        return Ok(column_selector(&name));
    }
    py_scalar(value).map(lit)
}

fn expression_from_operand(value: &Bound<'_, PyAny>) -> PyResult<Expr> {
    if let Ok(expression) = value.extract::<PyRef<'_, PyExpr>>() {
        expression.clone_inner()
    } else {
        py_scalar(value).map(lit)
    }
}

fn take_argument(value: &Bound<'_, PyAny>) -> PyResult<i128> {
    match value.extract::<i128>() {
        Err(error)
            if error.is_instance_of::<pyo3::exceptions::PyOverflowError>(value.py())
                && value.lt(0)? =>
        {
            Ok(i128::MIN)
        }
        result => result,
    }
}

fn row_count(n: i128) -> PyResult<usize> {
    usize::try_from(n).map_err(|e| pyo3::exceptions::PyOverflowError::new_err(e.to_string()))
}

fn take_rows(height: usize, n: i128) -> PyResult<usize> {
    if n < 0 {
        return Ok((height as i128 + n).max(0) as usize);
    }
    Ok(row_count(n)?.min(height))
}

fn reject_non_default(condition: bool, option: &str) -> PyResult<()> {
    if condition {
        Err(PyNotImplementedError::new_err(format!(
            "Alopex does not yet implement Polars option {option}"
        )))
    } else {
        Ok(())
    }
}

fn append_expression_args(value: &Bound<'_, PyAny>, output: &mut Vec<Expr>) -> PyResult<()> {
    if let Ok(items) = value.cast::<PyList>() {
        for item in items.iter() {
            append_expression_args(&item, output)?;
        }
    } else if let Ok(items) = value.cast::<PyTuple>() {
        for item in items.iter() {
            append_expression_args(&item, output)?;
        }
    } else {
        output.push(expression_from_any(value)?);
    }
    Ok(())
}

fn filter_expression(
    mut predicates: Vec<Expr>,
    constraints: Option<&Bound<'_, PyDict>>,
) -> PyResult<Option<Expr>> {
    if let Some(constraints) = constraints {
        for (name, value) in constraints.iter() {
            predicates.push(col(&name.extract::<String>()?).eq(lit(py_scalar(&value)?)));
        }
    }
    Ok(predicates.into_iter().reduce(Expr::and_))
}

fn expressions_from_args(
    args: &Bound<'_, PyTuple>,
    named: Option<&Bound<'_, PyDict>>,
) -> PyResult<Vec<Expr>> {
    let mut expressions = Vec::new();
    for value in args.iter() {
        append_expression_args(&value, &mut expressions)?;
    }
    if let Some(named) = named {
        for (name, value) in named.iter() {
            expressions.push(expression_from_any(&value)?.alias(name.extract::<String>()?));
        }
    }
    Ok(expressions)
}

/// Projection outputs with Polars' materialized type for untyped Python integer literals.
fn projection_expressions_from_args(
    args: &Bound<'_, PyTuple>,
    named: Option<&Bound<'_, PyDict>>,
) -> PyResult<Vec<Expr>> {
    Ok(expressions_from_args(args, named)?
        .into_iter()
        .map(materialize_dynamic_integer)
        .collect())
}

/// Polars keeps an untyped integer literal, and +, - and * over only such literals, dynamic
/// until projection. The exact value then materializes as Int32 when it fits and as Int64
/// otherwise. Python `lit(value)` without a dtype is the only binding that produces a bare
/// Int64 literal; `lit(value, dtype=...)` wraps it in a cast, which keeps its explicit type.
/// Expressions that reference columns keep the column-driven result type.
fn materialize_dynamic_integer(expression: Expr) -> Expr {
    fn fold(expression: &Expr) -> Option<i64> {
        match expression {
            Expr::Literal(Scalar::Int64(value)) => Some(*value),
            Expr::Alias { expr, .. } => fold(expr),
            Expr::BinaryOp { left, op, right } => {
                let (left, right) = (fold(left)?, fold(right)?);
                match op {
                    Operator::Add => left.checked_add(right),
                    Operator::Sub => left.checked_sub(right),
                    Operator::Mul => left.checked_mul(right),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    if fold(&expression).is_none_or(|value| i32::try_from(value).is_err()) {
        return expression;
    }
    let int32 = |expr: Expr| Expr::Function {
        input: Box::new(expr),
        function: ExprFunction::Cast {
            dtype: DataType::Int32,
            strict: true,
        },
    };
    match expression {
        Expr::Alias { expr, name } => Expr::Alias {
            expr: Box::new(int32(*expr)),
            name,
        },
        expression => int32(expression),
    }
}

fn py_scalar(value: &Bound<'_, PyAny>) -> PyResult<Scalar> {
    if value.is_none() {
        return Ok(Scalar::Null);
    }
    if let Ok(value) = value.extract::<bool>() {
        return Ok(Scalar::Boolean(value));
    }
    if let Ok(value) = value.extract::<i64>() {
        return Ok(Scalar::Int64(value));
    }
    if let Ok(value) = value.extract::<f64>() {
        return Ok(Scalar::Float64(value));
    }
    if let Ok(value) = value.extract::<String>() {
        return Ok(Scalar::Utf8(value));
    }
    Err(PyTypeError::new_err(
        "lit accepts None, bool, int, float, or str",
    ))
}

/// Python-visible terminal state, kept independently from the Phase 3 stream so a database
/// close can record its effect even after the source handle has been released.
#[derive(Clone, Debug, PartialEq, Eq)]
enum PyDataFrameTerminal {
    Open,
    Exhausted,
    Closed,
    Cancelled,
    TimedOut,
    Failed { code: &'static str, message: String },
}

impl PyDataFrameTerminal {
    fn name(&self) -> String {
        match self {
            Self::Open => "open".to_string(),
            Self::Exhausted => "exhausted".to_string(),
            Self::Closed => "closed".to_string(),
            Self::Cancelled => "cancelled".to_string(),
            Self::TimedOut => "timed_out".to_string(),
            Self::Failed { code, .. } => format!("failed:{code}"),
        }
    }

    fn result(&self) -> PyResult<()> {
        match self {
            Self::Open => Ok(()),
            Self::Exhausted => Err(pyo3::exceptions::PyStopIteration::new_err(())),
            Self::Closed => Err(error::stream_error("stream_closed", "stream is closed")),
            Self::Cancelled => Err(error::stream_error(
                "stream_cancelled",
                "stream was cancelled",
            )),
            Self::TimedOut => Err(error::stream_error("stream_timeout", "stream timed out")),
            Self::Failed { code, message } => Err(error::stream_error(code, message)),
        }
    }
}

struct PyDataFrameStreamState {
    stream: DataFrameStream,
    terminal: PyDataFrameTerminal,
    batches_delivered: usize,
}

struct PyDataFrameStreamInner {
    state: Mutex<PyDataFrameStreamState>,
}

/// Database-owned weak registry for Phase 3 sources that are exposed through Python.
///
/// The registry deliberately tracks only database-derived streams. Standalone `LazyFrame`
/// values have no database lifetime to inherit and are cleaned up by their own drop path.
#[derive(Default)]
pub(crate) struct DataFrameStreamRegistry {
    streams: Mutex<Vec<Weak<PyDataFrameStreamInner>>>,
}

impl DataFrameStreamRegistry {
    fn register(&self, stream: &Arc<PyDataFrameStreamInner>) {
        let mut streams = self
            .streams
            .lock()
            .expect("DataFrame stream registry lock poisoned");
        streams.retain(|weak| weak.strong_count() > 0);
        streams.push(Arc::downgrade(stream));
    }

    /// Close every live source while `DatabaseControl` is in `Closing`, bypassing the public
    /// access gate but retaining the exact terminal effect for later observation.
    pub(crate) fn close_all(&self) -> PyResult<()> {
        let streams = {
            let mut guard = self
                .streams
                .lock()
                .map_err(|_| error::to_py_err("DataFrame stream registry lock poisoned"))?;
            let streams = guard.iter().filter_map(Weak::upgrade).collect::<Vec<_>>();
            guard.retain(|weak| weak.strong_count() > 0);
            streams
        };
        for stream in streams {
            close_dataframe_stream(&stream)?;
        }
        Ok(())
    }
}

fn dataframe_failure(error: &alopex_dataframe::DataFrameError) -> PyDataFrameTerminal {
    let code = match error {
        alopex_dataframe::DataFrameError::ResourceLimitExceeded { .. }
        | alopex_dataframe::DataFrameError::StreamFailed {
            code: "resource_limit_exceeded",
            ..
        } => "stream_resource_limit",
        alopex_dataframe::DataFrameError::StreamClosed
        | alopex_dataframe::DataFrameError::StreamFailed {
            code: "stream_closed",
            ..
        } => "stream_closed",
        alopex_dataframe::DataFrameError::StreamCancelled
        | alopex_dataframe::DataFrameError::StreamFailed {
            code: "stream_cancelled",
            ..
        } => "stream_cancelled",
        _ => "stream_failure",
    };
    PyDataFrameTerminal::Failed {
        code,
        message: error.to_string(),
    }
}

/// Convert a Phase 3 preflight/open error into the stable Python stream envelope.
pub(crate) fn streaming_dataframe_err(error: alopex_dataframe::DataFrameError) -> PyErr {
    let terminal = dataframe_failure(&error);
    match terminal {
        PyDataFrameTerminal::Failed { code, message } => {
            if matches!(
                error,
                alopex_dataframe::DataFrameError::StreamingUnsupported { .. }
                    | alopex_dataframe::DataFrameError::StreamingRequiresMaterialization { .. }
            ) {
                error::stream_error("unsupported_streaming_scan", message)
            } else {
                error::stream_error(code, message)
            }
        }
        _ => unreachable!("DataFrame failures always produce a failure terminal"),
    }
}

fn close_dataframe_stream(inner: &Arc<PyDataFrameStreamInner>) -> PyResult<()> {
    let mut state = inner
        .state
        .lock()
        .map_err(|_| error::to_py_err("DataFrame stream state lock poisoned"))?;
    if state.terminal != PyDataFrameTerminal::Open {
        return Ok(());
    }
    match state.stream.close() {
        Ok(()) => {
            state.terminal = PyDataFrameTerminal::Closed;
            Ok(())
        }
        Err(source) => {
            state.terminal = dataframe_failure(&source);
            state.terminal.result()
        }
    }
}

/// Incremental Python adapter for Phase 3's bounded `DataFrameStream`.
#[pyclass(name = "DataFrameStream", skip_from_py_object)]
pub struct PyDataFrameStream {
    inner: Arc<PyDataFrameStreamInner>,
    control: Arc<DatabaseControl>,
    deadline: Option<Instant>,
}

impl PyDataFrameStream {
    pub(crate) fn with_control(inner: DataFrameStream, control: Arc<DatabaseControl>) -> Self {
        Self::new(inner, control, None, None)
    }

    pub(crate) fn with_control_and_registry(
        inner: DataFrameStream,
        control: Arc<DatabaseControl>,
        registry: &DataFrameStreamRegistry,
        timeout_seconds: Option<f64>,
    ) -> PyResult<Self> {
        let deadline = match timeout_seconds {
            Some(seconds) if !seconds.is_finite() || seconds < 0.0 => {
                return Err(error::stream_error(
                    "stream_timeout",
                    "timeout must be a finite non-negative number of seconds",
                ));
            }
            Some(seconds) => Some(
                Instant::now()
                    .checked_add(Duration::from_secs_f64(seconds))
                    .ok_or_else(|| error::stream_error("stream_timeout", "timeout is too large"))?,
            ),
            None => None,
        };
        Ok(Self::new(inner, control, Some(registry), deadline))
    }

    fn new(
        stream: DataFrameStream,
        control: Arc<DatabaseControl>,
        registry: Option<&DataFrameStreamRegistry>,
        deadline: Option<Instant>,
    ) -> Self {
        let inner = Arc::new(PyDataFrameStreamInner {
            state: Mutex::new(PyDataFrameStreamState {
                stream,
                terminal: PyDataFrameTerminal::Open,
                batches_delivered: 0,
            }),
        });
        if let Some(registry) = registry {
            registry.register(&inner);
        }
        Self {
            inner,
            control,
            deadline,
        }
    }

    fn timed_out(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    fn terminal_result(&self) -> PyResult<()> {
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| error::to_py_err("DataFrame stream state lock poisoned"))?;
        state.terminal.result()
    }

    fn timeout_locked(state: &mut PyDataFrameStreamState) -> PyResult<()> {
        if state.terminal == PyDataFrameTerminal::Open {
            if let Err(source) = state.stream.cancel() {
                state.terminal = dataframe_failure(&source);
            } else {
                state.terminal = PyDataFrameTerminal::TimedOut;
            }
        }
        state.terminal.result()
    }

    fn native_terminal_result(terminal: &PyDataFrameTerminal) -> Result<bool, NativeStreamError> {
        match terminal {
            PyDataFrameTerminal::Open => Ok(false),
            PyDataFrameTerminal::Exhausted => Ok(true),
            PyDataFrameTerminal::Closed => Err(NativeStreamError {
                code: "stream_closed",
                message: "stream is closed".to_string(),
            }),
            PyDataFrameTerminal::Cancelled => Err(NativeStreamError {
                code: "stream_cancelled",
                message: "stream was cancelled".to_string(),
            }),
            PyDataFrameTerminal::TimedOut => Err(NativeStreamError {
                code: "stream_timeout",
                message: "stream timed out".to_string(),
            }),
            PyDataFrameTerminal::Failed { code, message } => Err(NativeStreamError {
                code,
                message: message.clone(),
            }),
        }
    }

    /// Advance one Phase 3 batch without holding or creating a Python object.
    ///
    /// This is consumed only by the native async bridge.  The returned `DataFrame` remains a
    /// Rust value until the asyncio consumer receives it, so the worker never needs the GIL.
    pub(crate) fn next_native_frame(&self) -> Result<Option<DataFrame>, NativeStreamError> {
        self.control
            .ensure_open_for_native_worker()
            .map_err(|code| NativeStreamError {
                code,
                message: match code {
                    "thread_mode_violation" => {
                        "database is restricted to its creating thread".to_string()
                    }
                    "stream_closed" => "stream is closed".to_string(),
                    _ => "DataFrame stream control is unavailable".to_string(),
                },
            })?;
        let mut state = self.inner.state.lock().map_err(|_| NativeStreamError {
            code: "stream_failure",
            message: "DataFrame stream state lock poisoned".to_string(),
        })?;
        if Self::native_terminal_result(&state.terminal)? {
            return Ok(None);
        }
        if self.timed_out() {
            if let Err(source) = state.stream.cancel() {
                state.terminal = dataframe_failure(&source);
            } else {
                state.terminal = PyDataFrameTerminal::TimedOut;
            }
            return Self::native_terminal_result(&state.terminal).map(|_| None);
        }
        match state.stream.next_batch() {
            Ok(Some(frame)) if self.timed_out() => {
                drop(frame);
                if let Err(source) = state.stream.cancel() {
                    state.terminal = dataframe_failure(&source);
                } else {
                    state.terminal = PyDataFrameTerminal::TimedOut;
                }
                Self::native_terminal_result(&state.terminal).map(|_| None)
            }
            Ok(Some(frame)) => {
                state.batches_delivered += 1;
                Ok(Some(frame))
            }
            Ok(None) => {
                state.terminal = PyDataFrameTerminal::Exhausted;
                Ok(None)
            }
            Err(source) => {
                state.terminal = dataframe_failure(&source);
                Self::native_terminal_result(&state.terminal).map(|_| None)
            }
        }
    }

    pub(crate) fn close_native(&self) -> Result<(), NativeStreamError> {
        let mut state = self.inner.state.lock().map_err(|_| NativeStreamError {
            code: "stream_failure",
            message: "DataFrame stream state lock poisoned".to_string(),
        })?;
        if state.terminal != PyDataFrameTerminal::Open {
            return Ok(());
        }
        match state.stream.close() {
            Ok(()) => {
                state.terminal = PyDataFrameTerminal::Closed;
                Ok(())
            }
            Err(source) => {
                state.terminal = dataframe_failure(&source);
                Self::native_terminal_result(&state.terminal).map(|_| ())
            }
        }
    }

    pub(crate) fn cancel_native(&self) -> Result<(), NativeStreamError> {
        let mut state = self.inner.state.lock().map_err(|_| NativeStreamError {
            code: "stream_failure",
            message: "DataFrame stream state lock poisoned".to_string(),
        })?;
        if state.terminal != PyDataFrameTerminal::Open {
            return Ok(());
        }
        match state.stream.cancel() {
            Ok(()) => {
                state.terminal = PyDataFrameTerminal::Cancelled;
                Ok(())
            }
            Err(source) => {
                state.terminal = dataframe_failure(&source);
                Self::native_terminal_result(&state.terminal).map(|_| ())
            }
        }
    }

    pub(crate) fn status_mapping(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        self.status(py)
    }

    pub(crate) fn control(&self) -> Arc<DatabaseControl> {
        self.control.clone()
    }
}

#[pymethods]
impl PyDataFrameStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self) -> PyResult<PyDataFrame> {
        self.control.check_thread()?;
        self.terminal_result()?;
        self.control.ensure_open()?;
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| error::to_py_err("DataFrame stream state lock poisoned"))?;
        state.terminal.result()?;
        if self.timed_out() {
            return Self::timeout_locked(&mut state).and_then(|_| unreachable!());
        }
        match state.stream.next_batch() {
            Ok(Some(frame)) if self.timed_out() => {
                drop(frame);
                Self::timeout_locked(&mut state).and_then(|_| unreachable!())
            }
            Ok(Some(frame)) => {
                state.batches_delivered += 1;
                Ok(PyDataFrame::with_control(frame, self.control.clone()))
            }
            Ok(None) => {
                state.terminal = PyDataFrameTerminal::Exhausted;
                Err(pyo3::exceptions::PyStopIteration::new_err(()))
            }
            Err(source) => {
                state.terminal = dataframe_failure(&source);
                state.terminal.result().and_then(|_| unreachable!())
            }
        }
    }

    fn close(&self) -> PyResult<()> {
        self.control.check_thread()?;
        if self.terminal_result().is_err() {
            return Ok(());
        }
        self.control.ensure_open()?;
        close_dataframe_stream(&self.inner)
    }

    fn cancel(&self) -> PyResult<()> {
        self.control.check_thread()?;
        if self.terminal_result().is_err() {
            return Ok(());
        }
        self.control.ensure_open()?;
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| error::to_py_err("DataFrame stream state lock poisoned"))?;
        match state.stream.cancel() {
            Ok(()) => {
                state.terminal = PyDataFrameTerminal::Cancelled;
                Ok(())
            }
            Err(source) => {
                state.terminal = dataframe_failure(&source);
                state.terminal.result()
            }
        }
    }

    #[getter]
    fn status(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        self.control.check_thread()?;
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| error::to_py_err("DataFrame stream state lock poisoned"))?;
        let status = PyDict::new(py);
        status.set_item("terminal", state.terminal.name())?;
        status.set_item("batches_delivered", state.batches_delivered)?;
        status.set_item(
            "resource_limit_bytes",
            state.stream.budget().memory_limit_bytes(),
        )?;
        status.set_item("resource_scope", "dataframe_batch")?;
        status.set_item("transaction_effect", "none")?;
        Ok(status.unbind())
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &self,
        _exc_type: Option<Py<PyAny>>,
        _exc_value: Option<Py<PyAny>>,
        _traceback: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        if self.terminal_result().is_ok() {
            self.close()?;
        }
        Ok(false)
    }
}

#[pyclass(name = "StringNamespace", skip_from_py_object)]
#[derive(Clone)]
pub struct PyStringNamespace {
    df: DataFrame,
    column: String,
    control: Arc<DatabaseControl>,
}

#[pymethods]
impl PyStringNamespace {
    #[pyo3(signature = (output = None))]
    fn to_lowercase(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().to_lowercase(), output)
    }

    #[pyo3(signature = (output = None))]
    fn to_uppercase(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().to_uppercase(), output)
    }

    #[pyo3(signature = (pattern, output = None))]
    fn contains(&self, pattern: &str, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().contains(pattern), output)
    }

    #[pyo3(signature = (pattern, replacement, output = None))]
    fn replace(
        &self,
        pattern: &str,
        replacement: &str,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.with_expr(
            col(&self.column).str().replace(pattern, replacement),
            output,
        )
    }

    #[pyo3(signature = (chars = None, output = None))]
    fn strip_chars(&self, chars: Option<&str>, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().strip_chars(chars), output)
    }

    #[pyo3(signature = (separator, output = None))]
    fn split(&self, separator: &str, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().split(separator), output)
    }

    #[pyo3(signature = (output = None))]
    fn len_chars(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).str().len_chars(), output)
    }

    #[pyo3(signature = (pattern, capture_group = 1, output = None))]
    fn extract(
        &self,
        pattern: &str,
        capture_group: usize,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.with_expr(
            col(&self.column).str().extract(pattern, capture_group),
            output,
        )
    }
}

impl PyStringNamespace {
    fn with_expr(
        &self,
        expr: alopex_dataframe::Expr,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.control.ensure_open()?;
        let name = output.unwrap_or(&self.column);
        self.df
            .with_columns(vec![expr.alias(name)])
            .map(|frame| PyDataFrame::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }
}

#[pyclass(name = "DatetimeNamespace", skip_from_py_object)]
#[derive(Clone)]
pub struct PyDatetimeNamespace {
    df: DataFrame,
    column: String,
    control: Arc<DatabaseControl>,
}

#[pymethods]
impl PyDatetimeNamespace {
    #[pyo3(signature = (output = None))]
    fn year(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).dt().year(), output)
    }

    #[pyo3(signature = (output = None))]
    fn month(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).dt().month(), output)
    }

    #[pyo3(signature = (output = None))]
    fn day(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).dt().day(), output)
    }

    #[pyo3(signature = (output = None))]
    fn weekday(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).dt().weekday(), output)
    }

    #[pyo3(signature = (output = None))]
    fn to_string(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).dt().to_string(), output)
    }

    #[pyo3(signature = (from_offset, to_offset, output = None))]
    fn convert_time_zone(
        &self,
        from_offset: &str,
        to_offset: &str,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.with_expr(
            col(&self.column)
                .dt()
                .convert_time_zone(from_offset, to_offset),
            output,
        )
    }
}

impl PyDatetimeNamespace {
    fn with_expr(
        &self,
        expr: alopex_dataframe::Expr,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.control.ensure_open()?;
        let name = output.unwrap_or(&self.column);
        self.df
            .with_columns(vec![expr.alias(name)])
            .map(|frame| PyDataFrame::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }
}

#[pyclass(name = "ListNamespace", skip_from_py_object)]
#[derive(Clone)]
pub struct PyListNamespace {
    df: DataFrame,
    column: String,
    control: Arc<DatabaseControl>,
}

#[pymethods]
impl PyListNamespace {
    #[pyo3(signature = (separator, null_value = None, output = None))]
    fn join(
        &self,
        separator: &str,
        null_value: Option<&str>,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).list().join(separator, null_value), output)
    }

    #[pyo3(signature = (output = None))]
    fn len(&self, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).list().len(), output)
    }

    #[pyo3(signature = (value, output = None))]
    fn contains(&self, value: &str, output: Option<&str>) -> PyResult<PyDataFrame> {
        self.with_expr(col(&self.column).list().contains(value), output)
    }
}

impl PyListNamespace {
    fn with_expr(
        &self,
        expr: alopex_dataframe::Expr,
        output: Option<&str>,
    ) -> PyResult<PyDataFrame> {
        self.control.ensure_open()?;
        let name = output.unwrap_or(&self.column);
        self.df
            .with_columns(vec![expr.alias(name)])
            .map(|frame| PyDataFrame::with_control(frame, self.control.clone()))
            .map_err(dataframe_err)
    }
}

fn dataframe_from_py(
    columns: &Bound<'_, PyDict>,
    schema: Option<&Bound<'_, PyDict>>,
    strict: bool,
) -> PyResult<DataFrame> {
    let mut series: Vec<Series> = Vec::with_capacity(columns.len());
    for (name, values) in columns.iter() {
        let name = name.extract::<String>()?;
        let kind = if strict {
            match schema_kind(schema, &name)? {
                Some(kind) => kind,
                None => infer_kind(&values)?,
            }
        } else {
            nonstrict_numeric_kind(&values)?
        };
        let column = series_from_py(&name, &values, kind)?;
        if let Some(first) = series.first() {
            if first.len() != column.len() {
                return Err(error::with_code(
                    error::ShapeError::new_err(format!(
                        "column '{name}' has length {}, expected {}",
                        column.len(),
                        first.len()
                    )),
                    error::GENERIC_ERROR_CODE,
                ));
            }
        }
        series.push(column);
    }
    DataFrame::new(series).map_err(dataframe_err)
}

fn python_schema<'py>(
    py: Python<'py>,
    arrow_schema: &arrow::datatypes::Schema,
) -> PyResult<Bound<'py, PyAny>> {
    let types = py.import("alopex.datatypes")?;
    let schema = types.getattr("Schema")?.call0()?;
    for field in arrow_schema.fields() {
        schema.set_item(field.name(), logical_dtype(&types, field.data_type())?)?;
    }
    Ok(schema)
}

fn logical_dtype<'py>(
    types: &Bound<'py, PyModule>,
    dtype: &DataType,
) -> PyResult<Bound<'py, PyAny>> {
    let name = match dtype {
        DataType::Null => "Null",
        DataType::Date32 => "Date",
        DataType::Boolean => "Boolean",
        DataType::Int32 => "Int32",
        DataType::Int64 => "Int64",
        DataType::UInt32 => "UInt32",
        DataType::UInt64 => "UInt64",
        DataType::Float64 => "Float64",
        DataType::Utf8 | DataType::LargeUtf8 => "String",
        DataType::List(field) | DataType::LargeList(field) => {
            return types
                .getattr("List")?
                .call1((logical_dtype(types, field.data_type())?,));
        }
        DataType::Timestamp(unit, zone) => {
            let unit = timestamp_unit(unit)?;
            return types.getattr("Datetime")?.call1((unit, zone.as_deref()));
        }
        other => {
            return Err(PyNotImplementedError::new_err(format!(
                "unsupported logical dtype: {other}"
            )))
        }
    };
    types.getattr(name)?.call0()
}

fn schema_kind(schema: Option<&Bound<'_, PyDict>>, name: &str) -> PyResult<Option<ColumnKind>> {
    let Some(schema) = schema else {
        return Ok(None);
    };
    let Some(value) = schema.get_item(name)? else {
        return Ok(None);
    };
    column_kind(&value, name).map(Some)
}

fn column_kind(value: &Bound<'_, PyAny>, name: &str) -> PyResult<ColumnKind> {
    let value = if let Ok(name) = value.extract::<String>() {
        name
    } else {
        let types = value.py().import("alopex.datatypes")?;
        if value.is_instance(&types.getattr("Datetime")?)? {
            let unit = match value.getattr("time_unit")?.extract::<String>()?.as_str() {
                "ms" => TimeUnit::Millisecond,
                "ns" => TimeUnit::Nanosecond,
                _ => TimeUnit::Microsecond,
            };
            let zone = value
                .getattr("time_zone")?
                .extract::<Option<String>>()?
                .map(Arc::from);
            return Ok(ColumnKind::Timestamp(unit, zone));
        }
        types
            .getattr("_constructor_kind")?
            .call1((value,))?
            .extract::<String>()?
    };
    match value.as_str() {
        "bool" | "boolean" => Ok(ColumnKind::Boolean),
        "utf8" | "str" | "string" => Ok(ColumnKind::Utf8),
        "int64" | "int" => Ok(ColumnKind::Int64),
        "timestamp_micros" | "datetime" => Ok(ColumnKind::Timestamp(TimeUnit::Microsecond, None)),
        "list_utf8" | "list[str]" | "list" => Ok(ColumnKind::ListUtf8),
        "null" => Ok(ColumnKind::Null),
        "float64" => Ok(ColumnKind::Float64),
        "int32" => Ok(ColumnKind::Int32),
        "uint32" => Ok(ColumnKind::UInt32),
        "uint64" => Ok(ColumnKind::UInt64),
        "date" => Ok(ColumnKind::Date),
        other => Err(PyValueError::new_err(format!(
            "unsupported DataFrame schema for column '{name}': {other}"
        ))),
    }
}

/// Find a common type across every non-null numeric value in a reusable sequence.
fn nonstrict_numeric_kind(values: &Bound<'_, PyAny>) -> PyResult<ColumnKind> {
    if !(values.is_instance_of::<PyList>() || values.is_instance_of::<PyTuple>()) {
        return Err(PyNotImplementedError::new_err(
            "strict=False requires numeric list or tuple columns",
        ));
    }
    let mut kind = ColumnKind::Null;
    for item in values.try_iter()? {
        let item = item?;
        if item.is_none() {
            continue;
        }
        if item.is_instance_of::<pyo3::types::PyFloat>() {
            kind = ColumnKind::Float64;
        } else if item.is_instance_of::<PyBool>() {
            if kind == ColumnKind::Null {
                kind = ColumnKind::Boolean;
            }
        } else if item.extract::<i64>().is_ok() {
            if kind != ColumnKind::Float64 {
                kind = ColumnKind::Int64;
            }
        } else {
            return Err(PyNotImplementedError::new_err(
                "strict=False supports Boolean, Int64, Float64 and null values",
            ));
        }
    }
    Ok(kind)
}

fn infer_kind(values: &Bound<'_, PyAny>) -> PyResult<ColumnKind> {
    let Ok(iter) = values.try_iter() else {
        return Ok(ColumnKind::Utf8);
    };
    for item in iter.flatten() {
        if item.is_none() {
            continue;
        }
        if item.cast::<PyList>().is_ok() || item.cast::<PyTuple>().is_ok() {
            return Ok(ColumnKind::ListUtf8);
        }
        if item.is_instance_of::<PyBool>() {
            return Ok(ColumnKind::Boolean);
        }
        if item.extract::<i64>().is_ok() {
            return Ok(ColumnKind::Int64);
        }
        if item.is_instance_of::<pyo3::types::PyFloat>() {
            return Ok(ColumnKind::Float64);
        }
        if item.is_instance(&item.py().import("datetime")?.getattr("datetime")?)? {
            let tz = item.getattr("tzinfo")?;
            let zone = if item.call_method0("utcoffset")?.is_none() {
                None
            } else {
                Some(Arc::from(
                    tz.getattr("key")
                        .and_then(|name| name.extract::<String>())
                        .unwrap_or_else(|_| "UTC".into()),
                ))
            };
            return Ok(ColumnKind::Timestamp(TimeUnit::Microsecond, zone));
        }
        if item.is_instance(&item.py().import("datetime")?.getattr("date")?)? {
            return Ok(ColumnKind::Date);
        }
        return Ok(ColumnKind::Utf8);
    }
    Ok(ColumnKind::Null)
}

fn series_from_py(name: &str, values: &Bound<'_, PyAny>, kind: ColumnKind) -> PyResult<Series> {
    let array: ArrayRef = match kind {
        ColumnKind::Boolean => {
            let values = values
                .try_iter()?
                .map(|item| item?.extract::<Option<bool>>());
            Arc::new(BooleanArray::from(values.collect::<PyResult<Vec<_>>>()?))
        }
        ColumnKind::Utf8 => Arc::new(StringArray::from(py_utf8_values(values)?)),
        ColumnKind::Int64 => Arc::new(Int64Array::from(py_i64_values(values)?)),
        ColumnKind::Date => {
            let days = values
                .py()
                .import("alopex._temporal")?
                .getattr("date_days")?
                .call1((values,))?
                .extract::<Vec<Option<i32>>>()?;
            Arc::new(Date32Array::from(days))
        }
        ColumnKind::Timestamp(unit, zone) => {
            let ticks = values
                .py()
                .import("alopex._temporal")?
                .getattr("timestamp_ticks")?
                .call1((values, timestamp_unit(&unit)?))?
                .extract::<Vec<Option<i64>>>()?;
            match unit {
                TimeUnit::Millisecond => {
                    Arc::new(TimestampMillisecondArray::from(ticks).with_timezone_opt(zone))
                }
                TimeUnit::Microsecond => {
                    Arc::new(TimestampMicrosecondArray::from(ticks).with_timezone_opt(zone))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(TimestampNanosecondArray::from(ticks).with_timezone_opt(zone))
                }
                TimeUnit::Second => unreachable!(),
            }
        }
        ColumnKind::Null => {
            let mut len = 0;
            for item in values.try_iter()? {
                if !item?.is_none() {
                    return Err(PyTypeError::new_err("non-null value in a Null column"));
                }
                len += 1;
            }
            Arc::new(NullArray::new(len))
        }
        ColumnKind::Int32 => Arc::new(Int32Array::from(values.extract::<Vec<Option<i32>>>()?)),
        ColumnKind::UInt32 => Arc::new(UInt32Array::from(values.extract::<Vec<Option<u32>>>()?)),
        ColumnKind::UInt64 => Arc::new(UInt64Array::from(values.extract::<Vec<Option<u64>>>()?)),
        ColumnKind::Float64 => Arc::new(Float64Array::from(values.extract::<Vec<Option<f64>>>()?)),
        ColumnKind::ListUtf8 => list_utf8_from_py(values)?,
    };
    Series::from_arrow(name, vec![array]).map_err(dataframe_err)
}

fn py_utf8_values(values: &Bound<'_, PyAny>) -> PyResult<Vec<Option<String>>> {
    let mut out = Vec::new();
    for item in values.try_iter()? {
        let item = item?;
        if item.is_none() {
            out.push(None);
        } else {
            out.push(Some(item.extract::<String>()?));
        }
    }
    Ok(out)
}

fn py_i64_values(values: &Bound<'_, PyAny>) -> PyResult<Vec<Option<i64>>> {
    let mut out = Vec::new();
    for item in values.try_iter()? {
        let item = item?;
        if item.is_none() {
            out.push(None);
        } else {
            out.push(Some(item.extract::<i64>()?));
        }
    }
    Ok(out)
}

fn list_utf8_from_py(values: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let mut builder = ListBuilder::new(StringBuilder::new());
    for item in values.try_iter()? {
        let item = item?;
        if item.is_none() {
            builder.append(false);
            continue;
        }
        for value in item.try_iter()? {
            let value = value?;
            if value.is_none() {
                builder.values().append_null();
            } else {
                builder.values().append_value(value.extract::<String>()?);
            }
        }
        builder.append(true);
    }
    Ok(Arc::new(builder.finish()))
}

fn dataframe_to_py_dict(py: Python<'_>, df: &DataFrame) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    for series in df.columns() {
        let values = PyList::empty(py);
        for array in series.to_arrow() {
            values.call_method1("extend", (array_to_py_list(py, &array)?,))?;
        }
        out.set_item(series.name(), values)?;
    }
    Ok(out.unbind())
}

fn dataframe_to_py_series_dict(
    py: Python<'_>,
    df: &DataFrame,
    control: Arc<DatabaseControl>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    for series in df.columns() {
        let name = series.name().to_string();
        out.set_item(
            name,
            Py::new(
                py,
                PySeries {
                    inner: series,
                    control: control.clone(),
                },
            )?,
        )?;
    }
    Ok(out.unbind())
}

fn series_to_py_list(py: Python<'_>, series: &Series) -> PyResult<Py<PyList>> {
    let values = PyList::empty(py);
    for array in series.to_arrow() {
        values.call_method1("extend", (array_to_py_list(py, &array)?,))?;
    }
    Ok(values.unbind())
}

fn array_to_py_list(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    match array.data_type() {
        DataType::Null => Ok(PyList::new(py, (0..array.len()).map(|_| py.None()))?.unbind()),
        DataType::Float64 => {
            let values = downcast_array::<Float64Array>(array, "Float64Array")?;
            Ok(PyList::new(py, values.iter())?.unbind())
        }
        DataType::Utf8 => utf8_array_to_py(py, array),
        DataType::LargeUtf8 => large_utf8_array_to_py(py, array),
        DataType::Boolean => bool_array_to_py(py, array),
        DataType::Int32 => int32_array_to_py(py, array),
        DataType::Int64 => int64_array_to_py(py, array),
        DataType::UInt32 => {
            let values = downcast_array::<UInt32Array>(array, "UInt32Array")?;
            Ok(PyList::new(py, values.iter())?.unbind())
        }
        DataType::UInt64 => uint64_array_to_py(py, array),
        DataType::Date32 => {
            let days = downcast_array::<Date32Array>(array, "Date32Array")?;
            Ok(py
                .import("alopex._temporal")?
                .getattr("date_values")?
                .call1((PyList::new(py, days.iter())?,))?
                .cast_into::<PyList>()?
                .unbind())
        }
        DataType::Timestamp(unit, zone) => timestamp_array_to_py(py, array, unit, zone.as_deref()),
        DataType::LargeList(_) => {
            let array = downcast_array::<arrow::array::LargeListArray>(array, "LargeListArray")?;
            let values = PyList::empty(py);
            for item in array.iter() {
                match item {
                    Some(child) => values.append(array_to_py_list(py, &child)?)?,
                    None => values.append(py.None())?,
                }
            }
            Ok(values.unbind())
        }
        DataType::List(field) if field.data_type() == &DataType::Utf8 => {
            list_utf8_array_to_py(py, array)
        }
        other => Err(error::to_py_err(format!(
            "unsupported DataFrame column type for Python conversion: {other}"
        ))),
    }
}

fn large_utf8_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<LargeStringArray>(array, "LargeStringArray")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn utf8_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<StringArray>(array, "StringArray")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn bool_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<BooleanArray>(array, "BooleanArray")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn int32_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<Int32Array>(array, "Int32Array")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn int64_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<Int64Array>(array, "Int64Array")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn uint64_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<UInt64Array>(array, "UInt64Array")?;
    let values = PyList::empty(py);
    for idx in 0..array.len() {
        if array.is_null(idx) {
            values.append(py.None())?;
        } else {
            values.append(array.value(idx))?;
        }
    }
    Ok(values.unbind())
}

fn timestamp_unit(unit: &TimeUnit) -> PyResult<&'static str> {
    match unit {
        TimeUnit::Millisecond => Ok("ms"),
        TimeUnit::Microsecond => Ok("us"),
        TimeUnit::Nanosecond => Ok("ns"),
        TimeUnit::Second => Err(PyNotImplementedError::new_err("second-resolution Datetime")),
    }
}

fn timestamp_array_to_py(
    py: Python<'_>,
    array: &ArrayRef,
    unit: &TimeUnit,
    zone: Option<&str>,
) -> PyResult<Py<PyList>> {
    let ticks = arrow::compute::cast(array, &DataType::Int64)
        .map_err(|err| error::to_py_err(err.to_string()))?;
    let values = downcast_array::<Int64Array>(&ticks, "Int64Array")?;
    py.import("alopex._temporal")?
        .getattr("timestamp_values")?
        .call1((PyList::new(py, values.iter())?, timestamp_unit(unit)?, zone))?
        .cast_into::<PyList>()
        .map(|list| list.unbind())
        .map_err(Into::into)
}

fn list_utf8_array_to_py(py: Python<'_>, array: &ArrayRef) -> PyResult<Py<PyList>> {
    let array = downcast_array::<ListArray>(array, "ListArray")?;
    let values = PyList::empty(py);
    for row in 0..array.len() {
        if array.is_null(row) {
            values.append(py.None())?;
            continue;
        }
        let item_array = array.value(row);
        values.append(utf8_array_to_py(py, &item_array)?.bind(py))?;
    }
    Ok(values.unbind())
}

fn downcast_array<'a, T: 'static>(array: &'a ArrayRef, expected: &str) -> PyResult<&'a T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        error::to_py_err(format!(
            "internal DataFrame conversion error: expected {expected}, got {}",
            array.data_type()
        ))
    })
}

pub(super) fn dataframe_err(err: alopex_dataframe::DataFrameError) -> PyErr {
    match err {
        alopex_dataframe::DataFrameError::ColumnNotFound { .. } => error::with_code(
            error::ColumnNotFoundError::new_err(err.to_string()),
            error::GENERIC_ERROR_CODE,
        ),
        alopex_dataframe::DataFrameError::InvalidOperation { .. } => {
            error::invalid_operation_err(err)
        }
        alopex_dataframe::DataFrameError::SchemaMismatch { .. }
        | alopex_dataframe::DataFrameError::TypeMismatch { .. } => error::schema_error(err),
        other => error::to_py_err(other),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use alopex_dataframe::{DataFrame, LazyFrame, Series, StreamOptions};
    use arrow::array::{ArrayRef, Int64Array, LargeStringArray, StringArray};
    use pyo3::types::{PyAnyMethods, PyDict, PyDictMethods, PyList, PyModule};
    use pyo3::{Py, Python};

    use super::{
        array_to_py_list, DataFrameStreamRegistry, DatabaseControl, PyDataFrame, PyDataFrameStream,
        ThreadMode,
    };

    #[test]
    fn boolean_schema_preserves_arrow_dtype_for_all_nulls() {
        Python::initialize();
        Python::attach(|py| {
            let columns = PyDict::new(py);
            columns.set_item("flag", [None::<bool>]).unwrap();
            let schema = PyDict::new(py);
            schema.set_item("flag", "boolean").unwrap();
            let frame = super::dataframe_from_py(&columns, Some(&schema), true).unwrap();
            assert_eq!(
                frame.schema().field(0).data_type(),
                &arrow::datatypes::DataType::Boolean
            );
        });
    }

    #[test]
    fn dataframe_is_empty_uses_rows_and_checks_lifecycle() {
        pyo3::Python::initialize();
        Python::attach(|_| {
            let control = Arc::new(DatabaseControl::new(ThreadMode::Multi));
            let typed_empty = DataFrame::new(vec![Series::from_arrow(
                "a",
                vec![Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef],
            )
            .unwrap()])
            .unwrap();
            let frame = PyDataFrame::with_control(typed_empty, control.clone());
            assert_eq!(frame.width().unwrap(), 1);
            assert_eq!(frame.shape().unwrap(), (0, 1));
            assert!(frame.is_empty().unwrap());
            let nonempty = PyDataFrame::new(expression_dataframe(vec![1], vec!["x"]));
            assert!(!nonempty.is_empty().unwrap());
            assert!(control.begin_close().unwrap());
            assert!(frame.is_empty().is_err());
            assert!(frame.shape().is_err());
            control.finish_close().unwrap();
            assert!(frame.is_empty().is_err());
            assert!(frame.shape().is_err());
        });
    }

    #[test]
    fn shape_checks_single_thread_ownership() {
        Python::initialize();
        let frame = PyDataFrame::with_control(
            expression_dataframe(vec![1], vec!["x"]),
            Arc::new(DatabaseControl::new(ThreadMode::Single)),
        );
        assert_eq!(frame.shape().unwrap(), (1, 3));
        std::thread::spawn(move || {
            Python::attach(|_| assert!(frame.shape().is_err()));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn eager_transform_results_retain_the_database_lifetime() {
        Python::initialize();
        Python::attach(|py| {
            let control = Arc::new(DatabaseControl::new(ThreadMode::Multi));
            let frame = PyDataFrame::with_control(
                expression_dataframe(vec![1], vec!["x"]),
                control.clone(),
            );
            let names = pyo3::types::PyTuple::new(py, ["a"]).unwrap();
            let empty = pyo3::types::PyTuple::empty(py);
            let selected = frame.select(&names, None).unwrap();
            let added = frame.with_columns(&empty, None).unwrap();
            let filtered = frame.filter(&empty, None).unwrap();
            let first = frame.head(1).unwrap();
            let last = frame.tail(1).unwrap();
            let range = frame.slice(0, Some(1)).unwrap();
            control.begin_close().unwrap();
            for result in [selected, added, filtered, first, last, range] {
                assert!(result.height().is_err());
            }
            assert!(frame.select(&empty, None).is_err());
            assert!(frame.with_columns(&empty, None).is_err());
            assert!(frame.filter(&empty, None).is_err());
        });
    }

    #[test]
    fn large_utf8_arrow_values_convert_to_python_lists() {
        pyo3::Python::initialize();
        Python::attach(|py| {
            let array: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("a"), None]));
            let values = array_to_py_list(py, &array).unwrap();
            assert_eq!(
                values.bind(py).extract::<Vec<Option<String>>>().unwrap(),
                vec![Some("a".into()), None]
            );
        });
    }

    fn expression_dataframe(values: Vec<i64>, labels: Vec<&str>) -> DataFrame {
        DataFrame::new(vec![
            Series::from_arrow("a", vec![Arc::new(Int64Array::from(values)) as ArrayRef]).unwrap(),
            Series::from_arrow(
                "left",
                vec![Arc::new(StringArray::from(labels.clone())) as ArrayRef],
            )
            .unwrap(),
            Series::from_arrow(
                "right",
                vec![Arc::new(StringArray::from(labels)) as ArrayRef],
            )
            .unwrap(),
        ])
        .unwrap()
    }

    #[test]
    fn schema_access_rejects_closed_database_handles() {
        Python::initialize();
        Python::attach(|py| {
            let control = Arc::new(DatabaseControl::new(ThreadMode::Multi));
            let frame = PyDataFrame::with_control(
                expression_dataframe(vec![1], vec!["x"]),
                control.clone(),
            );
            let series = super::PySeries {
                inner: frame.inner.column("a").unwrap(),
                control: control.clone(),
            };
            control.begin_close().unwrap();
            for result in [frame.schema(py), frame.dtypes(py), series.dtype(py)] {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("database is closing"));
            }
            control.finish_close().unwrap();
            for result in [frame.schema(py), frame.dtypes(py), series.dtype(py)] {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("database is closed"));
            }
        });
    }

    fn error_code(py: Python<'_>, error: pyo3::PyErr) -> String {
        error
            .value(py)
            .getattr("code")
            .unwrap()
            .extract::<String>()
            .unwrap()
    }

    #[test]
    fn lazyframe_streams_csv_as_finite_python_dataframes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dataframe-stream.csv");
        std::fs::write(&path, "value\n1\n2\n").unwrap();

        pyo3::Python::initialize();
        Python::attach(|py| {
            let options = StreamOptions::new(
                64 * 1024,
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            );
            let stream = LazyFrame::scan_csv(&path)
                .unwrap()
                .collect_streaming(options)
                .unwrap();
            let stream = PyDataFrameStream::with_control(
                stream,
                Arc::new(DatabaseControl::new(ThreadMode::Multi)),
            );
            assert_eq!(stream.__next__().unwrap().height().unwrap(), 1);
            assert_eq!(stream.__next__().unwrap().height().unwrap(), 1);
            assert!(stream.__next__().is_err());
            let status = stream.status(py).unwrap();
            let status = status.bind(py);
            assert_eq!(
                status
                    .get_item("terminal")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "exhausted"
            );
            assert_eq!(
                status
                    .get_item("batches_delivered")
                    .unwrap()
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                2
            );
            stream.close().unwrap();
        });
    }

    #[test]
    fn database_close_registry_closes_a_dataframe_source_and_preserves_terminal_effect() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("close-registry.csv");
        std::fs::write(&path, "value\n1\n2\n").unwrap();

        pyo3::Python::initialize();
        Python::attach(|py| {
            let stream = LazyFrame::scan_csv(&path)
                .unwrap()
                .collect_streaming(StreamOptions::new(
                    64 * 1024,
                    NonZeroUsize::new(1).unwrap(),
                    NonZeroUsize::new(1).unwrap(),
                ))
                .unwrap();
            let control = Arc::new(DatabaseControl::new(ThreadMode::Multi));
            let registry = DataFrameStreamRegistry::default();
            let stream = PyDataFrameStream::with_control_and_registry(
                stream,
                control.clone(),
                &registry,
                None,
            )
            .unwrap();

            assert_eq!(stream.__next__().unwrap().height().unwrap(), 1);
            assert!(control.begin_close().unwrap());
            registry.close_all().unwrap();
            control.finish_close().unwrap();

            let status = stream.status(py).unwrap();
            assert_eq!(
                status
                    .bind(py)
                    .get_item("terminal")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "closed"
            );
            assert_eq!(
                error_code(py, stream.__next__().err().expect("closed stream")),
                "stream_closed"
            );
            assert_eq!(
                error_code(py, stream.__next__().err().expect("repeat closed stream")),
                "stream_closed"
            );
            stream.close().unwrap();
            stream.cancel().unwrap();
        });
    }

    #[test]
    fn dataframe_stream_timeout_is_terminal_and_repeatable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("timeout.csv");
        std::fs::write(&path, "value\n1\n").unwrap();

        pyo3::Python::initialize();
        Python::attach(|py| {
            let stream = LazyFrame::scan_csv(&path)
                .unwrap()
                .collect_streaming(StreamOptions::default())
                .unwrap();
            let stream = PyDataFrameStream::with_control_and_registry(
                stream,
                Arc::new(DatabaseControl::new(ThreadMode::Multi)),
                &DataFrameStreamRegistry::default(),
                Some(0.0),
            )
            .unwrap();

            assert_eq!(
                error_code(py, stream.__next__().err().expect("timed out stream")),
                "stream_timeout"
            );
            let status = stream.status(py).unwrap();
            assert_eq!(
                status
                    .bind(py)
                    .get_item("terminal")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "timed_out"
            );
            assert_eq!(
                error_code(
                    py,
                    stream.__next__().err().expect("repeat timed out stream")
                ),
                "stream_timeout"
            );
        });
    }

    #[test]
    fn dataframe_expression_bindings_use_phase_three_semantics() {
        pyo3::Python::initialize();
        Python::attach(|py| {
            let module = PyModule::new(py, "_alopex_dataframe_test").unwrap();
            crate::types::register(py, &module).unwrap();

            let dataframe = Py::new(
                py,
                PyDataFrame::new(expression_dataframe(vec![1, 2, 3], vec!["x", "m", "p"])),
            )
            .unwrap();
            let col = module.getattr("col").unwrap();
            let lit = module.getattr("lit").unwrap();
            let a = col.call1(("a",)).unwrap();
            let one = lit.call1((1_i64,)).unwrap();
            let predicate = a.call_method1("gt", (one.clone(),)).unwrap();
            let next = a
                .call_method1("add", (one,))
                .unwrap()
                .call_method1("alias", ("next",))
                .unwrap();
            let left = col.call1(("left",)).unwrap();
            let right = col.call1(("right",)).unwrap();
            let concat_str_kwargs = PyDict::new(py);
            concat_str_kwargs.set_item("separator", "-").unwrap();
            let label = module
                .getattr("concat_str")
                .unwrap()
                .call(
                    (PyList::new(py, [&left, &right]).unwrap(),),
                    Some(&concat_str_kwargs),
                )
                .unwrap()
                .call_method1("alias", ("label",))
                .unwrap();

            let lazy = dataframe.bind(py).call_method0("lazy").unwrap();
            let result = lazy
                .call_method1("filter", (predicate,))
                .unwrap()
                .call_method1("select", (PyList::new(py, [&next, &label]).unwrap(),))
                .unwrap()
                .call_method0("collect")
                .unwrap();
            let to_dict_kwargs = PyDict::new(py);
            to_dict_kwargs.set_item("as_series", false).unwrap();
            let rows = result
                .call_method("to_dict", (), Some(&to_dict_kwargs))
                .unwrap()
                .cast_into::<pyo3::types::PyDict>()
                .unwrap();
            assert_eq!(
                rows.get_item("next")
                    .unwrap()
                    .unwrap()
                    .extract::<Vec<i64>>()
                    .unwrap(),
                vec![3, 4]
            );
            assert_eq!(
                rows.get_item("label")
                    .unwrap()
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap(),
                vec!["m-m", "p-p"]
            );

            let second = Py::new(
                py,
                PyDataFrame::new(expression_dataframe(vec![4], vec!["q"])),
            )
            .unwrap();
            let combined = module
                .getattr("concat")
                .unwrap()
                .call1((PyList::new(py, [&dataframe, &second]).unwrap(),))
                .unwrap();
            assert_eq!(
                combined
                    .getattr("height")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                4
            );
        });
    }
}
