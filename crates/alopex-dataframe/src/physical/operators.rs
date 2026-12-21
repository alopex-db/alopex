use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use alopex_core::dataframe as core_df;
use arrow::array::{
    Array, ArrayRef, BooleanArray, ListArray, StringArray, StringBuilder, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::expr::{Expr as E, Scalar};
use crate::lazy::ProjectionKind;
use crate::ops::{FillNull, JoinKeys, JoinType, SortOptions};
use crate::physical::expr_eval::ExprEval;
use crate::physical::plan::ScanSource;
use crate::{DataFrame, DataFrameError, Expr, Result};

/// Scan operator that reads from an in-memory DataFrame, CSV, or Parquet source.
pub fn scan_source(source: &ScanSource) -> Result<Vec<RecordBatch>> {
    match source {
        ScanSource::DataFrame(df) => Ok(scan_dataframe(df)),
        ScanSource::Csv {
            path,
            predicate,
            projection,
        } => {
            let mut opts = crate::io::CsvReadOptions::default();
            if let Some(cols) = projection {
                opts = opts.with_projection(cols.clone());
            }
            if let Some(pred) = predicate {
                opts = opts.with_predicate(pred.clone());
            }
            let df = crate::io::read_csv_with_options(path, &opts)?;
            Ok(df.to_arrow())
        }
        ScanSource::Parquet {
            path,
            predicate,
            projection,
        } => {
            let mut opts = crate::io::ParquetReadOptions::default();
            if let Some(cols) = projection {
                opts = opts.with_columns(cols.clone());
            }
            if let Some(pred) = predicate {
                opts = opts.with_predicate(pred.clone());
            }
            let df = crate::io::read_parquet_with_options(path, &opts)?;
            Ok(df.to_arrow())
        }
    }
}

/// Scan an in-memory `DataFrame` into Arrow record batches.
pub fn scan_dataframe(df: &DataFrame) -> Vec<RecordBatch> {
    df.to_arrow()
}

/// Filter record batches using the provided boolean predicate expression.
pub fn filter_batches(batches: Vec<RecordBatch>, predicate: &Expr) -> Result<Vec<RecordBatch>> {
    let batches = row_context_batches(batches, std::slice::from_ref(predicate))?;
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let pred = ExprEval::evaluate(predicate, &batch)?;
        if pred.data_type() != &DataType::Boolean {
            return Err(DataFrameError::type_mismatch(
                None::<String>,
                DataType::Boolean.to_string(),
                pred.data_type().to_string(),
            ));
        }
        let pred = pred
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    "BooleanArray".to_string(),
                    format!("{:?}", pred.data_type()),
                )
            })?;
        out.push(
            arrow::compute::filter_record_batch(&batch, pred)
                .map_err(|source| DataFrameError::Arrow { source })?,
        );
    }
    Ok(out)
}

/// Apply a projection (`select` or `with_columns`) to record batches.
pub fn project_batches(
    batches: Vec<RecordBatch>,
    exprs: &[Expr],
    kind: ProjectionKind,
) -> Result<Vec<RecordBatch>> {
    let batches = row_context_batches(batches, exprs)?;
    if matches!(kind, ProjectionKind::Select) && super::reduction::is_reduction_projection(exprs) {
        return Ok(vec![super::reduction::reduce_projection(&batches, exprs)?]);
    }
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        match kind {
            ProjectionKind::Select => out.push(project_one_batch(&batch, exprs)?),
            ProjectionKind::WithColumns => out.push(with_columns_one_batch(&batch, exprs)?),
        }
    }
    Ok(out)
}

fn row_context_batches(batches: Vec<RecordBatch>, exprs: &[Expr]) -> Result<Vec<RecordBatch>> {
    if batches.len() > 1 && exprs.iter().any(Expr::needs_row_context) {
        let whole = arrow::compute::concat_batches(&batches[0].schema(), &batches)
            .map_err(|source| DataFrameError::Arrow { source })?;
        return Ok(vec![whole]);
    }
    Ok(batches)
}

fn project_one_batch(batch: &RecordBatch, exprs: &[Expr]) -> Result<RecordBatch> {
    let expanded = expand_projection_exprs(exprs, batch.schema().as_ref())?;
    let mut arrays = Vec::with_capacity(expanded.len());
    let mut fields = Vec::with_capacity(expanded.len());
    let expressions = expanded
        .iter()
        .map(|(_, expression)| expression)
        .collect::<Vec<_>>();
    let mut evaluator = ExprEval::for_expressions(batch, &expressions);

    for (name, expr) in expanded {
        let a = evaluator.evaluate(&expr)?;
        fields.push(Field::new(name, a.data_type().clone(), true));
        arrays.push(a);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}")))
}

pub(super) fn unique_projection_names<'a>(names: impl Iterator<Item = &'a str>) -> Result<()> {
    let mut seen = HashSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(DataFrameError::schema_mismatch(format!(
                "duplicate output name '{name}'"
            )));
        }
    }
    Ok(())
}

pub(super) fn unique_assignment_names(expressions: &[Expr]) -> Result<()> {
    unique_projection_names(
        expressions
            .iter()
            .filter_map(|expr| expr.projection_binding().map(|(name, _)| name)),
    )
}

fn with_columns_one_batch(batch: &RecordBatch, exprs: &[Expr]) -> Result<RecordBatch> {
    unique_assignment_names(exprs)?;
    let mut arrays = batch.columns().to_vec();
    let mut fields = batch.schema().fields().to_vec();
    let expressions = exprs
        .iter()
        .map(|expr| match expr {
            E::Alias { expr, .. } => expr.as_ref(),
            other => other,
        })
        .collect::<Vec<_>>();
    let mut evaluator = ExprEval::for_expressions(batch, &expressions);

    for expr in exprs {
        let (name, inner) = expr.projection_binding().ok_or_else(|| {
            DataFrameError::invalid_operation(
                "with_columns requires alias for non-column expressions",
            )
        })?;
        let a = evaluator.evaluate(inner)?;
        if let Some(idx) = fields.iter().position(|f| f.name() == name) {
            fields[idx] = Arc::new(Field::new(name, a.data_type().clone(), true));
            arrays[idx] = a;
        } else {
            fields.push(Arc::new(Field::new(name, a.data_type().clone(), true)));
            arrays.push(a);
        }
    }

    let schema = Arc::new(Schema::new(
        fields
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>(),
    ));
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}")))
}

fn expand_projection_exprs(exprs: &[Expr], schema: &Schema) -> Result<Vec<(String, Expr)>> {
    let mut out = Vec::new();
    for expr in exprs {
        match expr {
            E::Wildcard => {
                for f in schema.fields() {
                    out.push((f.name().to_string(), E::Column(f.name().to_string())));
                }
            }
            other => out.push((other.select_name(), other.clone())),
        }
    }
    unique_projection_names(out.iter().map(|(name, _)| name.as_str()))?;
    Ok(out)
}

/// Reduce row groups in first-seen order with projection naming and dtype semantics.
pub(crate) fn grouped_reductions(
    input: Vec<RecordBatch>,
    keys: &[Expr],
    aggs: &[Expr],
) -> Result<Vec<RecordBatch>> {
    use super::reduction::reduce_projection;
    use arrow::array::UInt64Array;
    let first = input
        .first()
        .ok_or_else(|| DataFrameError::invalid_operation("grouping requires input schema"))?;
    if keys.is_empty() || aggs.is_empty() {
        return Err(DataFrameError::invalid_operation(
            "expected keys and aggregation expressions",
        ));
    }
    let arrow_error = |source| DataFrameError::Arrow { source };
    let schema = first.schema();
    let batch = arrow::compute::concat_batches(&schema, &input).map_err(arrow_error)?;
    let specs = keys
        .iter()
        .map(|key| resolve_column_expr(key, &schema))
        .collect::<Result<Vec<_>>>()?;
    let mut lookup = HashMap::new();
    let mut groups: Vec<Vec<u64>> = Vec::new();
    for row in 0..batch.num_rows() {
        let key = specs
            .iter()
            .map(|s| key_value_from_array(batch.column(s.index).as_ref(), row))
            .collect::<Result<Vec<_>>>()?;
        let index = *lookup.entry(GroupKey(key)).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[index].push(row as u64);
    }
    let encode = |rows: &[u64]| -> Result<RecordBatch> {
        let selected = arrow::compute::take_record_batch(&batch, &UInt64Array::from(rows.to_vec()))
            .map_err(arrow_error)?;
        let reduced = reduce_projection(std::slice::from_ref(&selected), aggs)?;
        let height = usize::from(!rows.is_empty());
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for spec in &specs {
            fields.push(Field::new(&spec.name, spec.dtype.clone(), true));
            arrays.push(selected.column(spec.index).slice(0, height));
        }
        fields.extend(reduced.schema().fields().iter().map(|f| f.as_ref().clone()));
        arrays.extend(reduced.columns().iter().map(|c| c.slice(0, height)));
        unique_projection_names(fields.iter().map(|f| f.name().as_str()))?;
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(arrow_error)
    };
    if groups.is_empty() {
        return Ok(vec![encode(&[])?]);
    }
    groups.iter().map(|rows| encode(rows)).collect()
}

/// Compute each partition once and gather its scalar back in input row order.
pub(super) fn partition_sum(values: &ArrayRef, keys: &ArrayRef) -> Result<ArrayRef> {
    use super::reduction::reduce;
    use crate::expr::AggFunc;
    use arrow::array::UInt64Array;

    let arrow_error = |source| DataFrameError::Arrow { source };
    let mut indices = HashMap::new();
    let mut groups: Vec<Vec<u64>> = Vec::new();
    let mut membership = Vec::with_capacity(keys.len());
    for row in 0..keys.len() {
        let key = key_value_from_array(keys.as_ref(), row)?;
        let key = match key {
            // All NaNs form one group, as do both representations of zero.
            KeyValue::Float64(bits) if f64::from_bits(bits).is_nan() => {
                KeyValue::Float64(f64::NAN.to_bits())
            }
            KeyValue::Float64(bits) if f64::from_bits(bits) == 0.0 => KeyValue::Float64(0),
            other => other,
        };
        let group = *indices.entry(key).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[group].push(row as u64);
        membership.push(group as u64);
    }
    if groups.is_empty() {
        return Ok(reduce(AggFunc::Sum, std::slice::from_ref(values))?.slice(0, 0));
    }
    let sums = groups
        .into_iter()
        .map(|rows| {
            let members = arrow::compute::take(values, &UInt64Array::from(rows), None)
                .map_err(arrow_error)?;
            reduce(AggFunc::Sum, &[members])
        })
        .collect::<Result<Vec<_>>>()?;
    let sums = sums.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
    let totals = arrow::compute::concat(&sums).map_err(arrow_error)?;
    arrow::compute::take(&totals, &UInt64Array::from(membership), None).map_err(arrow_error)
}

/// Aggregate record batches using group keys and aggregation expressions.
pub fn aggregate_batches(
    input: Vec<RecordBatch>,
    group_by: &[Expr],
    aggs: &[Expr],
) -> Result<Vec<RecordBatch>> {
    if group_by.is_empty() {
        return Err(DataFrameError::invalid_operation(
            "group_by expressions must be non-empty",
        ));
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }

    let schema = input[0].schema();
    let group_specs = group_by
        .iter()
        .map(|e| resolve_column_expr(e, schema.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let agg_specs = aggs
        .iter()
        .map(|e| resolve_agg_expr(e, schema.as_ref()))
        .collect::<Result<Vec<_>>>()?;

    let mut index = HashMap::<GroupKey, usize>::new();
    let mut groups: Vec<GroupAccum> = Vec::new();

    for batch in input {
        for row in 0..batch.num_rows() {
            let key_items = group_specs
                .iter()
                .map(|s| key_value_from_array(batch.column(s.index).as_ref(), row))
                .collect::<Result<Vec<_>>>()?;
            let key = GroupKey(key_items);

            let entry = index.get(&key).copied();
            let group_idx = match entry {
                Some(i) => i,
                None => {
                    let i = groups.len();
                    groups.push(GroupAccum::new(&key, &agg_specs)?);
                    index.insert(key, i);
                    i
                }
            };

            groups[group_idx].update(&batch, row, &agg_specs)?;
        }
    }

    let batch = build_grouped_batch(groups, &group_specs, &agg_specs)?;
    Ok(vec![batch])
}

/// Join two record batch streams.
pub fn join_batches(
    left: Vec<RecordBatch>,
    right: Vec<RecordBatch>,
    keys: &JoinKeys,
    how: &JoinType,
) -> Result<Vec<RecordBatch>> {
    crate::ops::join::join_batches(left, right, keys, how)
}

/// Sort record batches.
pub fn sort_batches(input: Vec<RecordBatch>, options: &SortOptions) -> Result<Vec<RecordBatch>> {
    crate::ops::sort::sort_batches(input, options)
}

/// Slice record batches.
pub fn slice_batches(
    input: Vec<RecordBatch>,
    offset: usize,
    len: usize,
    from_end: bool,
) -> Result<Vec<RecordBatch>> {
    crate::ops::sort::slice_batches(input, offset, len, from_end)
}

/// Remove duplicate rows.
pub fn unique_batches(
    input: Vec<RecordBatch>,
    subset: Option<&[String]>,
) -> Result<Vec<RecordBatch>> {
    crate::ops::unique::unique_batches(input, subset)
}

/// Fill null values.
pub fn fill_null_batches(input: Vec<RecordBatch>, fill: &FillNull) -> Result<Vec<RecordBatch>> {
    crate::ops::nulls::fill_null_batches(input, fill)
}

/// Drop rows containing nulls.
pub fn drop_nulls_batches(
    input: Vec<RecordBatch>,
    subset: Option<&[String]>,
) -> Result<Vec<RecordBatch>> {
    crate::ops::nulls::drop_nulls_batches(input, subset)
}

/// Count null values per column.
pub fn null_count_batches(input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    crate::ops::nulls::null_count_batches(input)
}

/// Explode one `List<Utf8>` column and duplicate all other column values per source row.
pub fn explode_batches(
    input: Vec<RecordBatch>,
    column: &str,
    options: crate::ExplodeOptions,
) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::with_capacity(input.len());
    for batch in input {
        let idx = batch
            .schema()
            .fields()
            .iter()
            .position(|field| field.name() == column)
            .ok_or_else(|| DataFrameError::column_not_found(column.to_string()))?;
        let lists = list_utf8_to_core(batch.column(idx))?;
        let exploded = core_df::explode_list_with_options(&lists, options);
        let indices = source_rows_to_indices(&exploded.source_rows)?;
        let values = Arc::new(StringArray::from(exploded.values)) as ArrayRef;

        let mut arrays = Vec::with_capacity(batch.num_columns());
        let mut fields = Vec::with_capacity(batch.num_columns());
        for (col_idx, field) in batch.schema().fields().iter().enumerate() {
            if col_idx == idx {
                fields.push(Field::new(field.name(), DataType::Utf8, true));
                arrays.push(values.clone());
            } else {
                fields.push(field.as_ref().clone());
                arrays.push(
                    arrow::compute::take(batch.column(col_idx).as_ref(), &indices, None)
                        .map_err(|source| DataFrameError::Arrow { source })?,
                );
            }
        }
        let schema = Arc::new(Schema::new(fields));
        out.push(RecordBatch::try_new(schema, arrays).map_err(|e| {
            DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}"))
        })?);
    }
    Ok(out)
}

/// Implode UTF-8 columns into a single row of `List<Utf8>` columns.
pub fn implode_batches(input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let schema = input[0].schema();
    for (idx, batch) in input.iter().enumerate().skip(1) {
        if batch.schema().as_ref() != schema.as_ref() {
            return Err(DataFrameError::schema_mismatch(format!(
                "schema mismatch between batches: batch 0 != batch {idx}"
            )));
        }
    }

    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut arrays = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let chunks = input
            .iter()
            .map(|batch| batch.column(col_idx).as_ref() as &dyn Array)
            .collect::<Vec<_>>();
        let array =
            arrow::compute::concat(&chunks).map_err(|source| DataFrameError::Arrow { source })?;
        let values = utf8_to_core(&array)?;
        let list_values =
            core_to_df_result(core_df::implode_by_group_lengths(&values, &[values.len()]))?;
        fields.push(Field::new(
            field.name(),
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ));
        arrays.push(list_utf8_from_core(list_values));
    }

    let schema = Arc::new(Schema::new(fields));
    Ok(vec![RecordBatch::try_new(schema, arrays).map_err(|e| {
        DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}"))
    })?])
}

fn source_rows_to_indices(source_rows: &[usize]) -> Result<UInt32Array> {
    let values = source_rows
        .iter()
        .map(|idx| {
            u32::try_from(*idx).map_err(|_| {
                DataFrameError::invalid_operation("explode source row index exceeds u32 range")
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(UInt32Array::from(values))
}

fn utf8_to_core(input: &ArrayRef) -> Result<Vec<Option<String>>> {
    let array = input
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFrameError::type_mismatch(
                None::<String>,
                DataType::Utf8.to_string(),
                input.data_type().to_string(),
            )
        })?;
    Ok((0..array.len())
        .map(|idx| {
            if array.is_null(idx) {
                None
            } else {
                Some(array.value(idx).to_string())
            }
        })
        .collect())
}

fn list_utf8_to_core(input: &ArrayRef) -> Result<Vec<Option<Vec<Option<String>>>>> {
    let array = input.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFrameError::type_mismatch(
            None::<String>,
            "List<Utf8>".to_string(),
            input.data_type().to_string(),
        )
    })?;
    let DataType::List(field) = input.data_type() else {
        return Err(DataFrameError::type_mismatch(
            None::<String>,
            "List<Utf8>".to_string(),
            input.data_type().to_string(),
        ));
    };
    if field.data_type() != &DataType::Utf8 {
        return Err(DataFrameError::type_mismatch(
            None::<String>,
            "List<Utf8>".to_string(),
            input.data_type().to_string(),
        ));
    }

    let mut out = Vec::with_capacity(array.len());
    for row in 0..array.len() {
        if array.is_null(row) {
            out.push(None);
            continue;
        }
        let values = array.value(row);
        let values = values
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    "StringArray".to_string(),
                    values.data_type().to_string(),
                )
            })?;
        out.push(Some(
            (0..values.len())
                .map(|idx| {
                    if values.is_null(idx) {
                        None
                    } else {
                        Some(values.value(idx).to_string())
                    }
                })
                .collect(),
        ));
    }
    Ok(out)
}

fn list_utf8_from_core(values: Vec<Option<Vec<Option<String>>>>) -> ArrayRef {
    let mut builder = arrow::array::ListBuilder::new(StringBuilder::new());
    for list in values {
        match list {
            Some(items) => {
                for item in items {
                    match item {
                        Some(value) => builder.values().append_value(value),
                        None => builder.values().append_null(),
                    }
                }
                builder.append(true);
            }
            None => builder.append(false),
        }
    }
    Arc::new(builder.finish())
}

fn core_to_df_result<T>(result: alopex_core::Result<T>) -> Result<T> {
    result.map_err(|err| DataFrameError::invalid_operation(err.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GroupKey(Vec<KeyValue>);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum KeyValue {
    Null { dtype: DataType },
    Boolean(bool),
    Signed(i128),
    Unsigned(u128),
    Float64(u64),
    Utf8(String),
}

fn key_value_from_array(array: &dyn arrow::array::Array, row: usize) -> Result<KeyValue> {
    if array.is_null(row) {
        return Ok(KeyValue::Null {
            dtype: array.data_type().clone(),
        });
    }

    use arrow::datatypes::DataType::*;
    match array.data_type() {
        Boolean => Ok(KeyValue::Boolean(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad BooleanArray downcast"))?
                .value(row),
        )),
        Int8 => Ok(KeyValue::Signed(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int8Array downcast"))?
                .value(row) as i128,
        )),
        Int16 => Ok(KeyValue::Signed(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int16Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int16Array downcast"))?
                .value(row) as i128,
        )),
        Int32 => Ok(KeyValue::Signed(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int32Array downcast"))?
                .value(row) as i128,
        )),
        Int64 => Ok(KeyValue::Signed(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int64Array downcast"))?
                .value(row) as i128,
        )),
        UInt8 => Ok(KeyValue::Unsigned(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt8Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt8Array downcast"))?
                .value(row) as u128,
        )),
        UInt16 => Ok(KeyValue::Unsigned(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt16Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt16Array downcast"))?
                .value(row) as u128,
        )),
        UInt32 => Ok(KeyValue::Unsigned(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt32Array downcast"))?
                .value(row) as u128,
        )),
        UInt64 => Ok(KeyValue::Unsigned(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt64Array downcast"))?
                .value(row) as u128,
        )),
        Float32 => Ok(KeyValue::Float64(
            (array
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Float32Array downcast"))?
                .value(row) as f64)
                .to_bits(),
        )),
        Float64 => Ok(KeyValue::Float64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Float64Array downcast"))?
                .value(row)
                .to_bits(),
        )),
        LargeUtf8 => Ok(KeyValue::Utf8(
            array
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad LargeStringArray downcast"))?
                .value(row)
                .to_owned(),
        )),
        Utf8 => Ok(KeyValue::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad StringArray downcast"))?
                .value(row)
                .to_string(),
        )),
        other => Err(DataFrameError::type_mismatch(
            None::<String>,
            "group-by key type supported".to_string(),
            other.to_string(),
        )),
    }
}

#[derive(Debug, Clone)]
struct ColumnSpec {
    name: String,
    index: usize,
    dtype: DataType,
}

fn resolve_column_expr(expr: &Expr, schema: &Schema) -> Result<ColumnSpec> {
    match expr {
        E::Alias { expr, name } => {
            let mut s = resolve_column_expr(expr, schema)?;
            s.name = name.clone();
            Ok(s)
        }
        E::Column(name) => {
            let idx = schema
                .fields()
                .iter()
                .position(|f| f.name() == name)
                .ok_or_else(|| DataFrameError::column_not_found(name.clone()))?;
            Ok(ColumnSpec {
                name: name.clone(),
                index: idx,
                dtype: schema.fields()[idx].data_type().clone(),
            })
        }
        _ => Err(DataFrameError::invalid_operation(
            "group_by only supports column expressions (with optional alias)",
        )),
    }
}

#[derive(Debug, Clone)]
struct AggSpec {
    name: String,
    func: crate::expr::AggFunc,
    input: Expr,
    dtype: DataType,
}

fn resolve_agg_expr(expr: &Expr, schema: &Schema) -> Result<AggSpec> {
    match expr {
        E::Alias { expr, name } => {
            let mut s = resolve_agg_expr(expr, schema)?;
            s.name = name.clone();
            Ok(s)
        }
        E::Agg { func, expr } => {
            let (input, dtype) = match expr.as_ref() {
                E::Column(name) => {
                    let idx = schema
                        .fields()
                        .iter()
                        .position(|f| f.name() == name)
                        .ok_or_else(|| DataFrameError::column_not_found(name.clone()))?;
                    (
                        E::Column(name.clone()),
                        schema.fields()[idx].data_type().clone(),
                    )
                }
                E::Literal(s) => (E::Literal(s.clone()), scalar_dtype(s)),
                _ => {
                    return Err(DataFrameError::invalid_operation(
                        "aggregation input must be a column or literal (optionally aliased)",
                    ))
                }
            };

            Ok(AggSpec {
                name: format!("{:?}({:?})", func, input),
                func: *func,
                input,
                dtype,
            })
        }
        _ => Err(DataFrameError::invalid_operation(
            "aggregation expression must be Agg or Alias(Agg)",
        )),
    }
}

fn scalar_dtype(s: &Scalar) -> DataType {
    match s {
        Scalar::Null => DataType::Null,
        Scalar::Boolean(_) => DataType::Boolean,
        Scalar::Int64(_) => DataType::Int64,
        Scalar::Float64(_) => DataType::Float64,
        Scalar::Utf8(_) => DataType::Utf8,
    }
}

#[derive(Debug, Clone)]
struct GroupAccum {
    keys: Vec<KeyValue>,
    aggs: Vec<AggState>,
}

impl GroupAccum {
    fn new(key: &GroupKey, aggs: &[AggSpec]) -> Result<Self> {
        Ok(Self {
            keys: key.0.clone(),
            aggs: aggs.iter().map(AggState::new).collect::<Result<_>>()?,
        })
    }

    fn update(&mut self, batch: &RecordBatch, row: usize, aggs: &[AggSpec]) -> Result<()> {
        for (i, spec) in aggs.iter().enumerate() {
            let val = match &spec.input {
                E::Column(name) => {
                    let idx = batch
                        .schema()
                        .fields()
                        .iter()
                        .position(|f| f.name() == name)
                        .ok_or_else(|| DataFrameError::column_not_found(name.clone()))?;
                    array_scalar_at(batch.column(idx).as_ref(), row)?
                }
                E::Literal(s) => s.clone(),
                _ => unreachable!("validated in resolve_agg_expr"),
            };
            self.aggs[i].update(&spec.func, &val, &spec.dtype)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
enum AggState {
    Sum { sum: f64, count: i64 },
    Min { v: f64, seen: bool },
    Max { v: f64, seen: bool },
    Count { count: i64 },
    NullCount { count: u32 },
    Mean { sum: f64, count: i64 },
}

impl AggState {
    fn new(spec: &AggSpec) -> Result<Self> {
        use crate::expr::AggFunc;
        match spec.func {
            AggFunc::Implode => Err(DataFrameError::invalid_operation(
                "grouped implode is unsupported",
            )),
            AggFunc::Count => Ok(AggState::Count { count: 0 }),
            AggFunc::NUnique => Err(DataFrameError::invalid_operation(
                "n_unique requires typed reductions",
            )),
            AggFunc::NullCount => Ok(AggState::NullCount { count: 0 }),
            AggFunc::Mean => Ok(AggState::Mean { sum: 0.0, count: 0 }),
            AggFunc::Sum => {
                numeric_kind(&spec.dtype)?;
                Ok(AggState::Sum { sum: 0.0, count: 0 })
            }
            AggFunc::Min => {
                numeric_kind(&spec.dtype)?;
                Ok(AggState::Min {
                    v: 0.0,
                    seen: false,
                })
            }
            AggFunc::Max => {
                numeric_kind(&spec.dtype)?;
                Ok(AggState::Max {
                    v: 0.0,
                    seen: false,
                })
            }
        }
    }

    fn update(&mut self, func: &crate::expr::AggFunc, v: &Scalar, dtype: &DataType) -> Result<()> {
        use crate::expr::AggFunc;
        match func {
            AggFunc::NUnique => Err(DataFrameError::invalid_operation(
                "n_unique requires typed reductions",
            )),
            AggFunc::NullCount => {
                if let AggState::NullCount { count } = self {
                    if matches!(v, Scalar::Null) {
                        *count = count.checked_add(1).ok_or_else(|| {
                            DataFrameError::invalid_operation("null count exceeds UInt32")
                        })?;
                    }
                }
                Ok(())
            }
            AggFunc::Implode => Err(DataFrameError::invalid_operation(
                "grouped implode is unsupported",
            )),
            AggFunc::Count => {
                if !matches!(v, Scalar::Null) {
                    if let AggState::Count { count } = self {
                        *count += 1;
                    }
                }
                Ok(())
            }
            AggFunc::Mean => {
                if matches!(v, Scalar::Null) {
                    return Ok(());
                }
                let fv = scalar_as_f64(v, dtype)?;
                if let AggState::Mean { sum, count } = self {
                    *sum += fv;
                    *count += 1;
                    Ok(())
                } else {
                    Err(DataFrameError::invalid_operation("invalid mean state"))
                }
            }
            AggFunc::Sum => {
                if matches!(v, Scalar::Null) {
                    return Ok(());
                }
                let fv = scalar_as_f64(v, dtype)?;
                if let AggState::Sum { sum, count } = self {
                    *sum += fv;
                    *count += 1;
                    Ok(())
                } else {
                    Err(DataFrameError::invalid_operation("invalid sum state"))
                }
            }
            AggFunc::Min => {
                if matches!(v, Scalar::Null) {
                    return Ok(());
                }
                let fv = scalar_as_f64(v, dtype)?;
                if let AggState::Min { v, seen } = self {
                    if !*seen || fv < *v {
                        *v = fv;
                        *seen = true;
                    }
                    Ok(())
                } else {
                    Err(DataFrameError::invalid_operation("invalid min state"))
                }
            }
            AggFunc::Max => {
                if matches!(v, Scalar::Null) {
                    return Ok(());
                }
                let fv = scalar_as_f64(v, dtype)?;
                if let AggState::Max { v, seen } = self {
                    if !*seen || fv > *v {
                        *v = fv;
                        *seen = true;
                    }
                    Ok(())
                } else {
                    Err(DataFrameError::invalid_operation("invalid max state"))
                }
            }
        }
    }
}

fn numeric_kind(dtype: &DataType) -> Result<()> {
    use arrow::datatypes::DataType::*;
    match dtype {
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float32 | Float64 => {
            Ok(())
        }
        other => Err(DataFrameError::type_mismatch(
            None::<String>,
            "numeric type".to_string(),
            other.to_string(),
        )),
    }
}

fn array_scalar_at(array: &dyn arrow::array::Array, row: usize) -> Result<Scalar> {
    if array.is_null(row) {
        return Ok(Scalar::Null);
    }
    match array.data_type() {
        DataType::Int8 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int8Array downcast"))?
                .value(row) as i64,
        )),
        DataType::Int16 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int16Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int16Array downcast"))?
                .value(row) as i64,
        )),
        DataType::Int32 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int32Array downcast"))?
                .value(row) as i64,
        )),
        DataType::Int64 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Int64Array downcast"))?
                .value(row),
        )),
        DataType::UInt8 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt8Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt8Array downcast"))?
                .value(row) as i64,
        )),
        DataType::UInt16 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt16Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt16Array downcast"))?
                .value(row) as i64,
        )),
        DataType::UInt32 => Ok(Scalar::Int64(
            array
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt32Array downcast"))?
                .value(row) as i64,
        )),
        DataType::UInt64 => {
            let v = array
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad UInt64Array downcast"))?
                .value(row);
            let v = i64::try_from(v).map_err(|_| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    "UInt64 within i64 range".to_string(),
                    v.to_string(),
                )
            })?;
            Ok(Scalar::Int64(v))
        }
        DataType::Float32 => Ok(Scalar::Float64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Float32Array downcast"))?
                .value(row) as f64,
        )),
        DataType::Float64 => Ok(Scalar::Float64(
            array
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad Float64Array downcast"))?
                .value(row),
        )),
        DataType::Utf8 => Ok(Scalar::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad StringArray downcast"))?
                .value(row)
                .to_string(),
        )),
        DataType::Boolean => Ok(Scalar::Boolean(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| DataFrameError::invalid_operation("bad BooleanArray downcast"))?
                .value(row),
        )),
        other => Err(DataFrameError::type_mismatch(
            None::<String>,
            "scalar extraction supported type".to_string(),
            other.to_string(),
        )),
    }
}

fn scalar_as_f64(v: &Scalar, dtype: &DataType) -> Result<f64> {
    match (v, dtype) {
        (Scalar::Int64(i), _) => Ok(*i as f64),
        (Scalar::Float64(f), _) => Ok(*f),
        _ => Err(DataFrameError::type_mismatch(
            None::<String>,
            "numeric".to_string(),
            dtype.to_string(),
        )),
    }
}

fn build_grouped_batch(
    groups: Vec<GroupAccum>,
    keys: &[ColumnSpec],
    aggs: &[AggSpec],
) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(keys.len() + aggs.len());
    let mut arrays = Vec::with_capacity(keys.len() + aggs.len());

    for (key_idx, k) in keys.iter().enumerate() {
        fields.push(Field::new(&k.name, k.dtype.clone(), true));
        arrays.push(build_key_array(&k.dtype, &groups, key_idx)?);
    }

    for (agg_idx, a) in aggs.iter().enumerate() {
        let out_dtype = match a.func {
            crate::expr::AggFunc::Implode => {
                return Err(DataFrameError::invalid_operation(
                    "grouped implode is unsupported",
                ))
            }
            crate::expr::AggFunc::Count => DataType::Int64,
            crate::expr::AggFunc::NUnique | crate::expr::AggFunc::NullCount => DataType::UInt32,
            crate::expr::AggFunc::Mean => DataType::Float64,
            crate::expr::AggFunc::Sum | crate::expr::AggFunc::Min | crate::expr::AggFunc::Max => {
                a.dtype.clone()
            }
        };
        fields.push(Field::new(&a.name, out_dtype.clone(), true));
        arrays.push(build_agg_array(&out_dtype, &groups, agg_idx, &a.dtype)?);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| DataFrameError::schema_mismatch(format!("failed to build RecordBatch: {e}")))
}

fn build_key_array(dtype: &DataType, groups: &[GroupAccum], key_idx: usize) -> Result<ArrayRef> {
    match dtype {
        DataType::Utf8 => Ok(Arc::new(StringArray::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Utf8(v) => Some(v.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Boolean => Ok(Arc::new(BooleanArray::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Boolean(v) => Some(*v),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int8 => Ok(Arc::new(arrow::array::Int8Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Signed(v) => Some(*v as i8),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int16 => Ok(Arc::new(arrow::array::Int16Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Signed(v) => Some(*v as i16),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int32 => Ok(Arc::new(arrow::array::Int32Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Signed(v) => Some(*v as i32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int64 => Ok(Arc::new(arrow::array::Int64Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Signed(v) => Some(*v as i64),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt8 => Ok(Arc::new(arrow::array::UInt8Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Unsigned(v) => Some(*v as u8),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt16 => Ok(Arc::new(arrow::array::UInt16Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Unsigned(v) => Some(*v as u16),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt32 => Ok(Arc::new(arrow::array::UInt32Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Unsigned(v) => Some(*v as u32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt64 => Ok(Arc::new(arrow::array::UInt64Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Unsigned(v) => Some(*v as u64),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float32 => Ok(Arc::new(arrow::array::Float32Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Float64(bits) => Some(f64::from_bits(*bits) as f32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float64 => Ok(Arc::new(arrow::array::Float64Array::from(
            groups
                .iter()
                .map(|g| match &g.keys[key_idx] {
                    KeyValue::Null { .. } => None,
                    KeyValue::Float64(bits) => Some(f64::from_bits(*bits)),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        other => Err(DataFrameError::type_mismatch(
            None::<String>,
            "group-by key output supported type".to_string(),
            other.to_string(),
        )),
    }
}

fn build_agg_array(
    dtype: &DataType,
    groups: &[GroupAccum],
    agg_idx: usize,
    input_dtype: &DataType,
) -> Result<ArrayRef> {
    match dtype {
        DataType::Int64 => Ok(Arc::new(arrow::array::Int64Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Count { count } => Some(*count),
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as i64),
                    AggState::Min { v, seen } => (*seen).then_some(*v as i64),
                    AggState::Max { v, seen } => (*seen).then_some(*v as i64),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int8 => Ok(Arc::new(arrow::array::Int8Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as i8),
                    AggState::Min { v, seen } => (*seen).then_some(*v as i8),
                    AggState::Max { v, seen } => (*seen).then_some(*v as i8),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int16 => Ok(Arc::new(arrow::array::Int16Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as i16),
                    AggState::Min { v, seen } => (*seen).then_some(*v as i16),
                    AggState::Max { v, seen } => (*seen).then_some(*v as i16),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int32 => Ok(Arc::new(arrow::array::Int32Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as i32),
                    AggState::Min { v, seen } => (*seen).then_some(*v as i32),
                    AggState::Max { v, seen } => (*seen).then_some(*v as i32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt8 => Ok(Arc::new(arrow::array::UInt8Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as u8),
                    AggState::Min { v, seen } => (*seen).then_some(*v as u8),
                    AggState::Max { v, seen } => (*seen).then_some(*v as u8),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt16 => Ok(Arc::new(arrow::array::UInt16Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as u16),
                    AggState::Min { v, seen } => (*seen).then_some(*v as u16),
                    AggState::Max { v, seen } => (*seen).then_some(*v as u16),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt32 => Ok(Arc::new(arrow::array::UInt32Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::NullCount { count } => Some(*count),
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as u32),
                    AggState::Min { v, seen } => (*seen).then_some(*v as u32),
                    AggState::Max { v, seen } => (*seen).then_some(*v as u32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt64 => Ok(Arc::new(arrow::array::UInt64Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as u64),
                    AggState::Min { v, seen } => (*seen).then_some(*v as u64),
                    AggState::Max { v, seen } => (*seen).then_some(*v as u64),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float64 => Ok(Arc::new(arrow::array::Float64Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Mean { sum, count } => {
                        if *count == 0 {
                            None
                        } else {
                            Some(*sum / (*count as f64))
                        }
                    }
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum),
                    AggState::Min { v, seen } => (*seen).then_some(*v),
                    AggState::Max { v, seen } => (*seen).then_some(*v),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float32 => Ok(Arc::new(arrow::array::Float32Array::from(
            groups
                .iter()
                .map(|g| match &g.aggs[agg_idx] {
                    AggState::Mean { sum, count } => {
                        if *count == 0 {
                            None
                        } else {
                            Some((*sum / (*count as f64)) as f32)
                        }
                    }
                    AggState::Sum { sum, count } => (*count > 0).then_some(*sum as f32),
                    AggState::Min { v, seen } => (*seen).then_some(*v as f32),
                    AggState::Max { v, seen } => (*seen).then_some(*v as f32),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        ))),
        other => Err(DataFrameError::type_mismatch(
            None::<String>,
            format!("aggregation output supported type (input dtype {input_dtype:?})"),
            other.to_string(),
        )),
    }
}
