use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;

use crate::ops::{FillNull, JoinKeys, JoinType, SortOptions};
use crate::{DataFrameError, Expr, Result, Series};

/// An eager table backed by one or more Arrow `RecordBatch` values.
#[derive(Debug, Clone)]
pub struct DataFrame {
    schema: SchemaRef,
    batches: Arc<[RecordBatch]>,
}

impl From<RecordBatch> for DataFrame {
    fn from(batch: RecordBatch) -> Self {
        Self {
            schema: batch.schema(),
            batches: Arc::from([batch]),
        }
    }
}

impl DataFrame {
    /// Construct a `DataFrame` from a list of `Series`.
    ///
    /// Chunk boundaries do not need to align across series as long as total lengths match.
    pub fn new(columns: Vec<Series>) -> Result<Self> {
        if columns.is_empty() {
            return Ok(Self::empty());
        }

        let mut seen_names = HashSet::with_capacity(columns.len());
        for c in &columns {
            if !seen_names.insert(c.name().to_string()) {
                return Err(DataFrameError::schema_mismatch(format!(
                    "duplicate column name '{}'",
                    c.name()
                )));
            }
        }

        let expected_len = columns[0].len();
        for c in &columns[1..] {
            if c.len() != expected_len {
                return Err(DataFrameError::schema_mismatch(format!(
                    "column length mismatch: '{}' has length {}, expected {}",
                    c.name(),
                    c.len(),
                    expected_len
                )));
            }
        }

        let fields: Vec<Field> = columns
            .iter()
            .map(|c| Field::new(c.name(), c.dtype(), true))
            .collect();
        let schema: SchemaRef = Arc::new(Schema::new(fields));

        let arrays = columns
            .iter()
            .map(|c| {
                if c.chunks().is_empty() {
                    Ok(arrow::array::new_empty_array(&c.dtype()))
                } else if c.chunks().len() == 1 {
                    Ok(c.chunks()[0].clone())
                } else {
                    let arrays = c
                        .chunks()
                        .iter()
                        .map(|a| a.as_ref() as &dyn arrow::array::Array)
                        .collect::<Vec<_>>();
                    arrow::compute::concat(&arrays)
                        .map_err(|source| DataFrameError::Arrow { source })
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|e| {
            DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}"))
        })?;

        Ok(Self {
            schema,
            batches: Arc::from([batch]),
        })
    }

    /// Construct a `DataFrame` from Arrow record batches (all batches must share the same schema).
    pub fn from_batches(batches: Vec<RecordBatch>) -> Result<Self> {
        if batches.is_empty() {
            return Ok(Self::empty());
        }

        let schema = batches[0].schema();
        for (i, b) in batches.iter().enumerate().skip(1) {
            if b.schema().as_ref() != schema.as_ref() {
                return Err(DataFrameError::schema_mismatch(format!(
                    "schema mismatch between batches: batch 0 != batch {i}"
                )));
            }
        }

        Ok(Self {
            schema,
            batches: batches.into(),
        })
    }

    /// Strict vertical concatenation of two or more eager frames.
    ///
    /// Column name/order/type/nullability must match exactly. The result keeps every batch from
    /// input one before every batch from input two, and so on; no implicit coercion is performed.
    pub fn concat(inputs: Vec<DataFrame>) -> Result<Self> {
        let lazy_inputs = inputs
            .into_iter()
            .map(crate::LazyFrame::from_dataframe)
            .collect();
        crate::LazyFrame::concat(lazy_inputs)?.collect()
    }

    /// Concatenate columns in input order, padding shorter frames with typed nulls.
    pub fn concat_horizontal(inputs: Vec<Self>) -> Result<Self> {
        let height = inputs.iter().map(Self::height).max().unwrap_or(0);
        let mut columns = Vec::new();
        for frame in inputs {
            let padding = height - frame.height();
            for column in frame.columns() {
                let mut chunks = column.to_arrow();
                if padding > 0 {
                    chunks.push(arrow::array::new_null_array(&column.dtype(), padding));
                }
                columns.push(Series::from_arrow(column.name(), chunks)?);
            }
        }
        Self::new(columns)
    }

    /// Stack rows by column name, filling absent fields with typed null arrays.
    pub fn concat_diagonal(inputs: Vec<Self>) -> Result<Self> {
        let mut seen = HashSet::new();
        let mut fields = Vec::new();
        for frame in &inputs {
            for field in frame.schema.fields() {
                if seen.insert(field.name().clone()) {
                    fields.push(field);
                }
            }
        }
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let mut dtype = field.data_type();
            if dtype == &DataType::Utf8
                && inputs.iter().any(|frame| {
                    frame
                        .schema
                        .field_with_name(field.name())
                        .is_ok_and(|other| other.data_type() == &DataType::LargeUtf8)
                })
            {
                dtype = &DataType::LargeUtf8;
            }
            let mut chunks = Vec::new();
            for frame in &inputs {
                if let Ok(index) = frame.schema.index_of(field.name()) {
                    let source = frame.schema.field(index).data_type();
                    if source == &DataType::Utf8 && dtype == &DataType::LargeUtf8 {
                        for batch in frame.batches.iter() {
                            chunks.push(
                                arrow::compute::cast(batch.column(index), dtype)
                                    .map_err(|source| DataFrameError::Arrow { source })?,
                            );
                        }
                        continue;
                    }
                    if source != dtype {
                        return Err(DataFrameError::type_mismatch(
                            Some(field.name().clone()),
                            dtype.to_string(),
                            source.to_string(),
                        ));
                    }
                    chunks.extend(
                        frame
                            .batches
                            .iter()
                            .map(|batch| batch.column(index).clone()),
                    );
                } else {
                    chunks.push(arrow::array::new_null_array(dtype, frame.height()));
                }
            }
            columns.push(Series::from_arrow(field.name(), chunks)?);
        }
        Self::new(columns)
    }

    /// Resolve untyped null columns in appended frames against the first input.
    /// Utf8 and LargeUtf8 represent one logical string type; widen offsets when needed.
    /// Other typed columns and field names must still satisfy the strict concat contract.
    pub fn concat_with_null_columns(mut inputs: Vec<Self>) -> Result<Self> {
        let Some(first) = inputs.first() else {
            return Self::concat(inputs);
        };
        let first_schema = first.schema();
        let target_fields = first_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, field)| {
                let widen = field.data_type() == &DataType::Utf8
                    && inputs.iter().skip(1).any(|input| {
                        input.schema.fields().get(idx).is_some_and(|other| {
                            field.name() == other.name()
                                && other.data_type() == &DataType::LargeUtf8
                        })
                    });
                if widen {
                    Arc::new(field.as_ref().clone().with_data_type(DataType::LargeUtf8))
                } else {
                    field.clone()
                }
            })
            .collect::<Vec<_>>();
        let target = Arc::new(Schema::new_with_metadata(
            target_fields,
            first_schema.metadata().clone(),
        ));
        for frame in &mut inputs {
            if frame.schema == target || frame.width() != target.fields().len() {
                continue;
            }
            let compatible = frame
                .schema
                .fields()
                .iter()
                .zip(target.fields())
                .all(|(src, dst)| {
                    src == dst
                        || (src.name() == dst.name()
                            && ((src.data_type() == &DataType::Null && dst.is_nullable())
                                || (src.data_type() == &DataType::Utf8
                                    && dst.data_type() == &DataType::LargeUtf8
                                    && src.as_ref().clone().with_data_type(DataType::LargeUtf8)
                                        == **dst)))
                });
            if !compatible {
                continue;
            }
            for batch in Arc::make_mut(&mut frame.batches) {
                let columns = batch
                    .columns()
                    .iter()
                    .zip(target.fields())
                    .map(|(array, field)| {
                        if array.data_type() == field.data_type() {
                            Ok(array.clone())
                        } else if array.data_type() == &DataType::Null {
                            Ok(arrow::array::new_null_array(field.data_type(), array.len()))
                        } else {
                            arrow::compute::cast(array, field.data_type())
                                .map_err(|source| DataFrameError::Arrow { source })
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                *batch = RecordBatch::try_new(target.clone(), columns)
                    .map_err(|source| DataFrameError::Arrow { source })?;
            }
            frame.schema = target.clone();
        }
        Self::concat(inputs)
    }

    /// Alias for `DataFrame::new`.
    pub fn from_series(series: Vec<Series>) -> Result<Self> {
        Self::new(series)
    }

    /// Return an empty `DataFrame` (no columns, no rows).
    pub fn empty() -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
            batches: Arc::from([]),
        }
    }

    /// Replace NaNs in floating-point columns, preserving NULLs and other columns.
    pub fn fill_nan(&self, value: f64) -> Result<Self> {
        use arrow::array::{ArrayRef, AsArray};
        use arrow::datatypes::{DataType, Float32Type, Float64Type};

        let mut batches = Vec::with_capacity(self.batches.len());
        for batch in self.batches.iter() {
            let columns = batch
                .columns()
                .iter()
                .map(|column| -> ArrayRef {
                    match column.data_type() {
                        DataType::Float64 => Arc::new(
                            column
                                .as_primitive::<Float64Type>()
                                .unary::<_, Float64Type>(|v| if v.is_nan() { value } else { v }),
                        ),
                        DataType::Float32 => Arc::new(
                            column
                                .as_primitive::<Float32Type>()
                                .unary::<_, Float32Type>(
                                    |v| if v.is_nan() { value as f32 } else { v },
                                ),
                        ),
                        _ => column.clone(),
                    }
                })
                .collect();
            batches.push(
                RecordBatch::try_new_with_options(
                    batch.schema(),
                    columns,
                    &arrow::record_batch::RecordBatchOptions::new()
                        .with_row_count(Some(batch.num_rows())),
                )
                .map_err(|source| DataFrameError::Arrow { source })?,
            );
        }
        Ok(Self {
            schema: self.schema.clone(),
            batches: batches.into(),
        })
    }

    /// Return the number of rows.
    pub fn height(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }

    /// Return the number of columns.
    pub fn width(&self) -> usize {
        self.schema.fields().len()
    }

    /// Return the Arrow schema.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Get a column by name (case-sensitive).
    pub fn column(&self, name: &str) -> Result<Series> {
        let idx = self
            .schema
            .fields()
            .iter()
            .position(|f| f.name() == name)
            .ok_or_else(|| DataFrameError::column_not_found(name.to_string()))?;

        let chunks = self
            .batches
            .iter()
            .map(|b| b.column(idx).clone())
            .collect::<Vec<_>>();
        Ok(Series::from_arrow_unchecked(name, chunks))
    }

    /// Return all columns in construction order.
    pub fn columns(&self) -> Vec<Series> {
        self.schema
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, f)| {
                let chunks = self
                    .batches
                    .iter()
                    .map(|b| b.column(idx).clone())
                    .collect::<Vec<_>>();
                Series::from_arrow_unchecked(f.name(), chunks)
            })
            .collect()
    }

    /// Return the underlying Arrow batches.
    pub fn to_arrow(&self) -> Vec<RecordBatch> {
        self.batches.to_vec()
    }

    pub(crate) fn into_batches(self) -> Arc<[RecordBatch]> {
        self.batches
    }

    /// Convert this eager `DataFrame` to a `LazyFrame` for query planning/execution.
    pub fn lazy(&self) -> crate::LazyFrame {
        crate::LazyFrame::from_dataframe(self.clone())
    }

    /// Eager `select`, implemented by delegating to `LazyFrame`.
    pub fn select(&self, exprs: Vec<Expr>) -> Result<Self> {
        self.clone().lazy().select(exprs).collect()
    }

    /// Eager `filter`, implemented by delegating to `LazyFrame`.
    pub fn filter(&self, predicate: Expr) -> Result<Self> {
        self.clone().lazy().filter(predicate).collect()
    }

    /// Eager `with_columns`, implemented by delegating to `LazyFrame`.
    pub fn with_columns(&self, exprs: Vec<Expr>) -> Result<Self> {
        self.clone().lazy().with_columns(exprs).collect()
    }

    /// Start a group-by aggregation (eager API).
    pub fn group_by(&self, by: Vec<Expr>) -> GroupBy {
        GroupBy {
            df: self.clone(),
            by,
        }
    }

    /// Join with another `DataFrame` using provided join keys.
    pub fn join<K: Into<JoinKeys>>(
        &self,
        other: &DataFrame,
        keys: K,
        how: JoinType,
    ) -> Result<Self> {
        self.clone()
            .lazy()
            .join(other.clone().lazy(), keys, how)
            .collect()
    }

    /// Sort by one or more columns.
    pub fn sort(&self, by: Vec<String>, descending: Vec<bool>) -> Result<Self> {
        let options = SortOptions {
            by,
            descending,
            nulls_last: true,
            stable: true,
        };
        self.clone().lazy().sort(options).collect()
    }

    /// Return the first `n` rows.
    pub fn head(&self, n: usize) -> Result<Self> {
        Ok(self.slice(0, n))
    }

    /// Return the last `n` rows.
    pub fn tail(&self, n: usize) -> Result<Self> {
        Ok(self.slice(self.height().saturating_sub(n), n))
    }

    /// Select a contiguous row range, retaining Arrow buffers and the input schema.
    pub fn slice(&self, mut offset: usize, mut length: usize) -> Self {
        let mut selected = Vec::new();
        for batch in self.batches.iter() {
            if length == 0 {
                break;
            }
            if offset >= batch.num_rows() {
                offset -= batch.num_rows();
                continue;
            }
            let take = length.min(batch.num_rows() - offset);
            selected.push(batch.slice(offset, take));
            length -= take;
            offset = 0;
        }
        if selected.is_empty() {
            selected.push(RecordBatch::new_empty(self.schema.clone()));
        }
        Self {
            schema: self.schema.clone(),
            batches: selected.into(),
        }
    }

    /// Remove duplicate rows.
    pub fn unique(&self, subset: Option<Vec<String>>) -> Result<Self> {
        self.clone().lazy().unique(subset).collect()
    }

    /// Fill null values using a scalar or strategy.
    pub fn fill_null<T: Into<FillNull>>(&self, fill: T) -> Result<Self> {
        self.clone().lazy().fill_null(fill).collect()
    }

    /// Drop rows containing null values.
    pub fn drop_nulls(&self, subset: Option<Vec<String>>) -> Result<Self> {
        self.clone().lazy().drop_nulls(subset).collect()
    }

    /// Count null values per column.
    pub fn null_count(&self) -> Result<Self> {
        self.clone().lazy().null_count().collect()
    }

    /// Explode one `List<Utf8>` column into multiple rows.
    pub fn explode(&self, column: impl Into<String>) -> Result<Self> {
        self.clone().lazy().explode(column).collect()
    }

    /// Implode UTF-8 columns into one row of `List<Utf8>` columns.
    pub fn implode(&self) -> Result<Self> {
        self.clone().lazy().implode().collect()
    }
}

/// Eager group-by handle that delegates execution to `LazyFrame`.
#[derive(Debug, Clone)]
pub struct GroupBy {
    df: DataFrame,
    by: Vec<Expr>,
}

impl GroupBy {
    /// Perform aggregations for this group-by.
    pub fn agg(self, aggs: Vec<Expr>) -> Result<DataFrame> {
        self.df.lazy().group_by(self.by).agg(aggs).collect()
    }

    /// Return the underlying `DataFrame`.
    pub fn into_df(self) -> DataFrame {
        self.df
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    use super::DataFrame;
    use crate::{DataFrameError, Series};

    fn s_i32(name: &str, chunks: Vec<Vec<i32>>) -> Series {
        let arrays: Vec<ArrayRef> = chunks
            .into_iter()
            .map(|v| Arc::new(Int32Array::from(v)) as ArrayRef)
            .collect();
        Series::from_arrow(name, arrays).unwrap()
    }

    #[test]
    fn diagonal_concat_widens_string_offsets() {
        use arrow::array::LargeStringArray;

        let narrow: ArrayRef = Arc::new(StringArray::from(vec!["first"]));
        let wide: ArrayRef = Arc::new(LargeStringArray::from(vec!["second"]));
        let frames = [narrow, wide]
            .into_iter()
            .map(|array| {
                DataFrame::new(vec![Series::from_arrow("s", vec![array]).unwrap()]).unwrap()
            })
            .collect();
        let result = DataFrame::concat_diagonal(frames).unwrap();
        let batches = result.to_arrow();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .unwrap()
                    .iter()
            })
            .collect();
        assert_eq!(values, [Some("first"), Some("second")]);
    }

    #[test]
    fn row_slice_crosses_arrow_batches_and_preserves_typed_empty_results() {
        let batch = |values| {
            DataFrame::new(vec![s_i32("a", vec![values])])
                .unwrap()
                .to_arrow()
                .remove(0)
        };
        let frame =
            DataFrame::from_batches(vec![batch(vec![1, 2]), batch(vec![]), batch(vec![3, 4, 5])])
                .unwrap();
        let result = frame.slice(1, 3);
        let rows: Vec<_> = result
            .to_arrow()
            .iter()
            .map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(rows, [vec![2], vec![3, 4]]);
        let empty = frame.slice(usize::MAX, usize::MAX);
        assert_eq!(empty.schema(), frame.schema());
        assert_eq!(empty.height(), 0);
        assert_eq!(frame.tail(usize::MAX).unwrap().height(), 5);
    }

    #[test]
    fn dataframe_new_accepts_misaligned_chunks_by_normalizing() {
        let a = s_i32("a", vec![vec![1, 2], vec![3]]);
        let b = s_i32("b", vec![vec![10], vec![20, 30]]);

        let df = DataFrame::new(vec![a, b]).unwrap();
        assert_eq!(df.height(), 3);
        assert_eq!(df.width(), 2);
        assert_eq!(df.schema().fields()[0].name(), "a");
        assert_eq!(df.schema().fields()[1].name(), "b");

        let batches = df.to_arrow();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[test]
    fn dataframe_new_rejects_duplicate_column_names() {
        let a1 = s_i32("a", vec![vec![1]]);
        let a2 = s_i32("a", vec![vec![2]]);
        let err = DataFrame::new(vec![a1, a2]).unwrap_err();
        assert!(matches!(err, DataFrameError::SchemaMismatch { .. }));
    }

    #[test]
    fn dataframe_new_rejects_length_mismatch() {
        let a = s_i32("a", vec![vec![1, 2]]);
        let b = s_i32("b", vec![vec![10]]);
        let err = DataFrame::new(vec![a, b]).unwrap_err();
        assert!(matches!(err, DataFrameError::SchemaMismatch { .. }));
    }

    #[test]
    fn dataframe_new_accepts_different_chunk_counts() {
        let a = s_i32("a", vec![vec![1], vec![2], vec![3]]);
        let b = s_i32("b", vec![vec![10, 20, 30]]);
        let df = DataFrame::new(vec![a, b]).unwrap();
        assert_eq!(df.height(), 3);
        assert_eq!(df.to_arrow().len(), 1);
    }

    #[test]
    fn dataframe_column_is_case_sensitive() {
        let a = s_i32("a", vec![vec![1]]);
        let df = DataFrame::new(vec![a]).unwrap();
        assert!(matches!(
            df.column("A").unwrap_err(),
            DataFrameError::ColumnNotFound { .. }
        ));
    }

    #[test]
    fn dataframe_from_batches_rejects_schema_mismatch() {
        let a1: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let a2: ArrayRef = Arc::new(StringArray::from(vec!["x"]));

        let s1 = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let s2 = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, true)]));

        let b1 = RecordBatch::try_new(s1, vec![a1]).unwrap();
        let b2 = RecordBatch::try_new(s2, vec![a2]).unwrap();

        let err = DataFrame::from_batches(vec![b1, b2]).unwrap_err();
        assert!(matches!(err, DataFrameError::SchemaMismatch { .. }));
    }

    #[test]
    fn dataframe_columns_preserves_schema_order() {
        let a = s_i32("a", vec![vec![1], vec![2]]);
        let b = s_i32("b", vec![vec![10], vec![20]]);
        let df = DataFrame::new(vec![b.clone(), a.clone()]).unwrap();

        let cols = df.columns();
        assert_eq!(cols[0].name(), "b");
        assert_eq!(cols[1].name(), "a");
        assert_eq!(cols[0].len(), 2);
        assert_eq!(cols[1].len(), 2);
    }

    #[test]
    fn eager_concat_preserves_input_order_and_rejects_mismatched_schema() {
        let first = DataFrame::new(vec![Series::from_arrow(
            "value",
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
        )
        .unwrap()])
        .unwrap();
        let second = DataFrame::new(vec![Series::from_arrow(
            "value",
            vec![Arc::new(Int32Array::from(vec![2])) as ArrayRef],
        )
        .unwrap()])
        .unwrap();
        let output = DataFrame::concat(vec![first.clone(), second]).unwrap();
        let values = output
            .to_arrow()
            .into_iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![1, 2]);

        let incompatible = DataFrame::new(vec![Series::from_arrow(
            "other",
            vec![Arc::new(Int32Array::from(vec![3])) as ArrayRef],
        )
        .unwrap()])
        .unwrap();
        let err = DataFrame::concat(vec![first, incompatible]).unwrap_err();
        assert!(err.to_string().contains("concat_schema_mismatch"));
    }
}
