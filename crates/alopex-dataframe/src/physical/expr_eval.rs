use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use alopex_core::dataframe as core_df;
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, LargeListArray,
    LargeStringArray, ListArray, NullArray, StringArray, StringBuilder, TimestampMicrosecondArray,
    UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::expr::{
    ConcatStrNullBehavior, DatetimeFunction, Expr as E, ExprFunction, ListFunction, Scalar,
    StringFunction,
};
use crate::{DataFrameError, Expr, Result};

/// Evaluates `Expr` values over Arrow `RecordBatch` inputs.
pub struct ExprEval;

impl ExprEval {
    /// Evaluate `expr` for every row in `batch` and return the resulting Arrow array.
    pub fn evaluate(expr: &Expr, batch: &RecordBatch) -> Result<ArrayRef> {
        let mut evaluator = BatchExprEvaluator::for_expressions(batch, &[expr]);
        evaluator.evaluate(expr)
    }

    /// Construct a batch-scoped evaluator shared by one projection or operator invocation.
    ///
    /// Its cache owns only `ArrayRef`s derived from this batch and is dropped with the evaluator.
    /// Expression fingerprints remain internal implementation details.
    pub(crate) fn for_expressions<'a>(
        batch: &'a RecordBatch,
        expressions: &[&Expr],
    ) -> BatchExprEvaluator<'a> {
        BatchExprEvaluator::for_expressions(batch, expressions)
    }
}

/// Reuse plan for deterministic calculations within exactly one input batch.
///
/// Only expressions that occur more than once are retained. Aliases are intentionally omitted
/// from the fingerprint so two aliases of the same calculation share the computation. There are
/// no UDF or volatile expression variants in the v0.8 AST; unclassifiable forms (`Agg` and
/// `Wildcard`) are excluded rather than guessed.
#[derive(Debug, Clone)]
pub(crate) struct ExpressionReusePlan {
    reusable: HashSet<ExprFingerprint>,
}

impl ExpressionReusePlan {
    fn for_expressions(batch: &RecordBatch, expressions: &[&Expr]) -> Self {
        let mut counts = HashMap::new();
        for expression in expressions {
            collect_fingerprints(expression, batch.schema().as_ref(), &mut counts);
        }
        let mut reusable = HashSet::new();
        for expression in expressions {
            collect_maximal_reusable_fingerprints(
                expression,
                batch.schema().as_ref(),
                &counts,
                &mut reusable,
            );
        }
        Self { reusable }
    }

    fn fingerprint(&self, expression: &Expr, schema: &Schema) -> Option<ExprFingerprint> {
        expression_fingerprint(expression, schema)
    }

    fn should_reuse(&self, fingerprint: &ExprFingerprint) -> bool {
        self.reusable.contains(fingerprint)
    }
}

/// Evaluator and temporary cache for one `RecordBatch` only.
pub(crate) struct BatchExprEvaluator<'a> {
    batch: &'a RecordBatch,
    reuse_plan: ExpressionReusePlan,
    cache: HashMap<ExprFingerprint, ArrayRef>,
}

impl<'a> BatchExprEvaluator<'a> {
    fn for_expressions(batch: &'a RecordBatch, expressions: &[&Expr]) -> Self {
        Self {
            batch,
            reuse_plan: ExpressionReusePlan::for_expressions(batch, expressions),
            cache: HashMap::new(),
        }
    }

    /// Evaluate one expression, reusing only deterministic values retained for this batch.
    pub(crate) fn evaluate(&mut self, expression: &Expr) -> Result<ArrayRef> {
        let fingerprint = self
            .reuse_plan
            .fingerprint(expression, self.batch.schema().as_ref());
        if let Some(fingerprint) = &fingerprint {
            if self.reuse_plan.should_reuse(fingerprint) {
                if let Some(cached) = self.cache.get(fingerprint) {
                    return Ok(cached.clone());
                }
                let output = self.evaluate_uncached(expression)?;
                self.cache.insert(fingerprint.clone(), output.clone());
                return Ok(output);
            }
        }
        self.evaluate_uncached(expression)
    }

    #[cfg(test)]
    fn cache_len(&self) -> usize {
        self.cache.len()
    }

    fn evaluate_uncached(&mut self, expr: &Expr) -> Result<ArrayRef> {
        match expr {
            E::Column(name) => {
                let idx = self
                    .batch
                    .schema()
                    .fields()
                    .iter()
                    .position(|f| f.name() == name)
                    .ok_or_else(|| DataFrameError::column_not_found(name.clone()))?;
                Ok(self.batch.column(idx).clone())
            }
            E::Literal(s) => scalar_to_array(s, self.batch.num_rows()),
            E::Alias { expr, .. } => self.evaluate(expr),
            E::Wildcard => Err(DataFrameError::invalid_operation(
                "wildcard cannot be evaluated as a standalone expression",
            )),
            E::UnaryOp { op, expr } => {
                let v = self.evaluate(expr)?;
                match op {
                    crate::expr::UnaryOperator::Not => {
                        if v.data_type() != &DataType::Boolean {
                            return Err(DataFrameError::type_mismatch(
                                None::<String>,
                                DataType::Boolean.to_string(),
                                v.data_type().to_string(),
                            ));
                        }
                        let b = v.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                            DataFrameError::type_mismatch(
                                None::<String>,
                                "BooleanArray".to_string(),
                                format!("{:?}", v.data_type()),
                            )
                        })?;
                        Ok(Arc::new(
                            arrow::compute::not(b)
                                .map_err(|source| DataFrameError::Arrow { source })?,
                        ))
                    }
                }
            }
            E::BinaryOp { left, op, right } => {
                let l = self.evaluate(left)?;
                let r = self.evaluate(right)?;
                eval_binary(op, &l, &r)
            }
            E::Function { input, function } => {
                let input = self.evaluate(input)?;
                eval_function(&input, function, self.batch)
            }
            E::ConcatStr {
                inputs,
                separator,
                null_behavior,
            } => self.eval_concat_str(inputs, separator, null_behavior),
            E::Agg { .. } => Err(DataFrameError::invalid_operation(
                "aggregation expressions must be evaluated by aggregate operator",
            )),
        }
    }

    fn eval_concat_str(
        &mut self,
        inputs: &[Expr],
        separator: &str,
        null_behavior: &ConcatStrNullBehavior,
    ) -> Result<ArrayRef> {
        if inputs.len() < 2 {
            return Err(DataFrameError::invalid_operation(
                "concat_str requires at least two input expressions",
            ));
        }

        let arrays = inputs
            .iter()
            .map(|input| self.evaluate(input))
            .collect::<Result<Vec<_>>>()?;
        let strings = arrays
            .iter()
            .map(StringColumn::concat_input)
            .collect::<Result<Vec<_>>>()?;

        let rows = self.batch.num_rows();
        // Match the retained Arrow capacities to this batch. The default builder
        // reserves 1,024 offsets, and geometric value growth can exceed the
        // preflight reservation even for a few rows with a long separator.
        let bytes = if arrays.iter().all(|array| array.null_count() == 0) {
            let separators = rows
                .saturating_mul(strings.len() - 1)
                .saturating_mul(separator.len());
            strings.iter().fold(separators, |total, array| {
                total.saturating_add(array.byte_len(rows))
            })
        } else {
            (0..rows).fold(0usize, |total, row| {
                let mut bytes = 0usize;
                if concat_row_parts(&strings, row, separator, null_behavior, |part| {
                    bytes = bytes.saturating_add(part.len());
                }) {
                    total.saturating_add(bytes)
                } else {
                    total
                }
            })
        };
        if bytes > i32::MAX as usize {
            return Err(DataFrameError::invalid_operation(
                "concat_str result exceeds UTF-8 offset limit",
            ));
        }
        let mut builder = StringBuilder::with_capacity(rows, bytes);
        let mut output = String::new();
        for row in 0..rows {
            output.clear();
            if concat_row_parts(&strings, row, separator, null_behavior, |part| {
                output.push_str(part)
            }) {
                builder.append_value(&output);
            } else {
                builder.append_null();
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

fn concat_row_parts(
    inputs: &[StringColumn<'_>],
    row: usize,
    separator: &str,
    null_behavior: &ConcatStrNullBehavior,
    mut append: impl FnMut(&str),
) -> bool {
    let mut included = false;
    for input in inputs {
        let value = if let Some(value) = input.get(row) {
            value
        } else {
            match null_behavior {
                ConcatStrNullBehavior::Propagate => return false,
                ConcatStrNullBehavior::Ignore | ConcatStrNullBehavior::IgnoreWithEmpty => continue,
                ConcatStrNullBehavior::Replace(value) => value.as_str(),
            }
        };
        if included {
            append(separator);
        }
        append(value);
        included = true;
    }
    included || *null_behavior == ConcatStrNullBehavior::IgnoreWithEmpty
}

/// Borrow either Arrow string offset width without copying the input buffers.
pub(super) enum StringColumn<'a> {
    Null,
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
}

impl<'a> TryFrom<&'a ArrayRef> for StringColumn<'a> {
    type Error = DataFrameError;

    fn try_from(array: &'a ArrayRef) -> Result<Self> {
        if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
            Ok(Self::Utf8(values))
        } else if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
            Ok(Self::LargeUtf8(values))
        } else {
            Err(DataFrameError::type_mismatch(
                None::<String>,
                "Utf8 or LargeUtf8",
                array.data_type().to_string(),
            ))
        }
    }
}

impl<'a> StringColumn<'a> {
    pub(super) fn concat_input(array: &'a ArrayRef) -> Result<Self> {
        if array.data_type() == &DataType::Null {
            Ok(Self::Null)
        } else {
            Self::try_from(array)
        }
    }

    fn byte_len(&self, rows: usize) -> usize {
        match self {
            Self::Null => 0,
            Self::Utf8(array) => (array.value_offsets()[rows] - array.value_offsets()[0]) as usize,
            Self::LargeUtf8(array) => {
                (array.value_offsets()[rows] - array.value_offsets()[0]) as usize
            }
        }
    }

    pub(super) fn get(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Null => None,
            Self::Utf8(values) => values.is_valid(row).then(|| values.value(row)),
            Self::LargeUtf8(values) => values.is_valid(row).then(|| values.value(row)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExprFingerprint(String);

fn collect_fingerprints(
    expression: &Expr,
    schema: &Schema,
    counts: &mut HashMap<ExprFingerprint, usize>,
) {
    if let E::Alias { expr, .. } = expression {
        collect_fingerprints(expr, schema, counts);
        return;
    }

    if let Some(fingerprint) = expression_fingerprint(expression, schema) {
        *counts.entry(fingerprint).or_default() += 1;
    }
    match expression {
        E::UnaryOp { expr, .. } | E::Function { input: expr, .. } => {
            collect_fingerprints(expr, schema, counts)
        }
        E::BinaryOp { left, right, .. } => {
            collect_fingerprints(left, schema, counts);
            collect_fingerprints(right, schema, counts);
        }
        E::ConcatStr { inputs, .. } => {
            for input in inputs {
                collect_fingerprints(input, schema, counts);
            }
        }
        E::Column(_) | E::Literal(_) | E::Wildcard | E::Agg { .. } | E::Alias { .. } => {}
    }
}

/// Retain only maximal repeated calculations. Once a repeated parent is cached, evaluating its
/// second occurrence cannot reach its children, so caching those descendants would retain extra
/// Arrow arrays without saving work. This gives the same retained intermediate as explicitly
/// naming the repeated parent.
fn collect_maximal_reusable_fingerprints(
    expression: &Expr,
    schema: &Schema,
    counts: &HashMap<ExprFingerprint, usize>,
    reusable: &mut HashSet<ExprFingerprint>,
) {
    if let E::Alias { expr, .. } = expression {
        collect_maximal_reusable_fingerprints(expr, schema, counts, reusable);
        return;
    }

    if let Some(fingerprint) = expression_fingerprint(expression, schema) {
        if counts.get(&fingerprint).copied().unwrap_or_default() > 1 {
            reusable.insert(fingerprint);
            return;
        }
    }

    match expression {
        E::UnaryOp { expr, .. } | E::Function { input: expr, .. } => {
            collect_maximal_reusable_fingerprints(expr, schema, counts, reusable)
        }
        E::BinaryOp { left, right, .. } => {
            collect_maximal_reusable_fingerprints(left, schema, counts, reusable);
            collect_maximal_reusable_fingerprints(right, schema, counts, reusable);
        }
        E::ConcatStr { inputs, .. } => {
            for input in inputs {
                collect_maximal_reusable_fingerprints(input, schema, counts, reusable);
            }
        }
        E::Column(_) | E::Literal(_) | E::Wildcard | E::Agg { .. } | E::Alias { .. } => {}
    }
}

fn expression_fingerprint(expression: &Expr, schema: &Schema) -> Option<ExprFingerprint> {
    let fingerprint = match expression {
        E::Column(name) => {
            let field = schema.fields().iter().find(|field| field.name() == name)?;
            format!(
                "column(name={name:?},type={:?},nullable={})",
                field.data_type(),
                field.is_nullable()
            )
        }
        E::Literal(Scalar::Null) => "literal(null)".to_string(),
        E::Literal(Scalar::Boolean(value)) => format!("literal(bool={value})"),
        E::Literal(Scalar::Int64(value)) => format!("literal(i64={value})"),
        E::Literal(Scalar::Float64(value)) => format!("literal(f64={:x})", value.to_bits()),
        E::Literal(Scalar::Utf8(value)) => format!("literal(utf8={value:?})"),
        E::UnaryOp { op, expr } => {
            format!("unary({op:?},{})", expression_fingerprint(expr, schema)?.0)
        }
        E::BinaryOp { left, op, right } => format!(
            "binary({op:?},{},{})",
            expression_fingerprint(left, schema)?.0,
            expression_fingerprint(right, schema)?.0
        ),
        E::Function { input, function } => format!(
            "function({function:?},{})",
            expression_fingerprint(input, schema)?.0
        ),
        E::ConcatStr {
            inputs,
            separator,
            null_behavior,
        } => {
            let inputs = inputs
                .iter()
                .map(|input| expression_fingerprint(input, schema).map(|fingerprint| fingerprint.0))
                .collect::<Option<Vec<_>>>()?;
            format!("concat_str({separator:?},{null_behavior:?},{inputs:?})")
        }
        E::Alias { expr, .. } => return expression_fingerprint(expr, schema),
        E::Wildcard | E::Agg { .. } => return None,
    };
    Some(ExprFingerprint(fingerprint))
}

fn scalar_to_array(s: &Scalar, len: usize) -> Result<ArrayRef> {
    match s {
        Scalar::Null => Ok(Arc::new(NullArray::new(len))),
        Scalar::Boolean(v) => Ok(Arc::new(BooleanArray::from(vec![Some(*v); len]))),
        Scalar::Int64(v) => Ok(Arc::new(Int64Array::from(vec![Some(*v); len]))),
        Scalar::Float64(v) => Ok(Arc::new(Float64Array::from(vec![Some(*v); len]))),
        Scalar::Utf8(v) => Ok(Arc::new(StringArray::from(vec![Some(v.as_str()); len]))),
    }
}

fn eval_binary(op: &crate::expr::Operator, lhs: &ArrayRef, rhs: &ArrayRef) -> Result<ArrayRef> {
    use crate::expr::Operator;

    if matches!(
        op,
        Operator::Eq | Operator::Neq | Operator::Lt | Operator::Le | Operator::Gt | Operator::Ge
    ) && (lhs.data_type() == &DataType::Null || rhs.data_type() == &DataType::Null)
    {
        return Ok(Arc::new(BooleanArray::new_null(lhs.len())));
    }
    let l = lhs.as_ref();
    let r = rhs.as_ref();

    match op {
        Operator::Add => arrow::compute::kernels::numeric::add(&l, &r)
            .map_err(|source| DataFrameError::Arrow { source }),
        Operator::Sub => arrow::compute::kernels::numeric::sub(&l, &r)
            .map_err(|source| DataFrameError::Arrow { source }),
        Operator::Mul => arrow::compute::kernels::numeric::mul(&l, &r)
            .map_err(|source| DataFrameError::Arrow { source }),
        Operator::TrueDiv => {
            if !lhs.data_type().is_numeric() || !rhs.data_type().is_numeric() {
                return Err(DataFrameError::type_mismatch(
                    None::<String>,
                    "numeric operands",
                    format!("{} and {}", lhs.data_type(), rhs.data_type()),
                ));
            }
            let left = arrow::compute::cast(lhs, &DataType::Float64)
                .map_err(|source| DataFrameError::Arrow { source })?;
            let right = arrow::compute::cast(rhs, &DataType::Float64)
                .map_err(|source| DataFrameError::Arrow { source })?;
            arrow::compute::kernels::numeric::div(&left, &right)
                .map_err(|source| DataFrameError::Arrow { source })
        }
        Operator::Div => arrow::compute::kernels::numeric::div(&l, &r)
            .map_err(|source| DataFrameError::Arrow { source }),
        Operator::Eq => Ok(Arc::new(
            arrow::compute::kernels::cmp::eq(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::Neq => Ok(Arc::new(
            arrow::compute::kernels::cmp::neq(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::Gt => Ok(Arc::new(
            arrow::compute::kernels::cmp::gt(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::Lt => Ok(Arc::new(
            arrow::compute::kernels::cmp::lt(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::Ge => Ok(Arc::new(
            arrow::compute::kernels::cmp::gt_eq(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::Le => Ok(Arc::new(
            arrow::compute::kernels::cmp::lt_eq(&l, &r)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        Operator::And => {
            let l = lhs.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    DataType::Boolean.to_string(),
                    lhs.data_type().to_string(),
                )
            })?;
            let r = rhs.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    DataType::Boolean.to_string(),
                    rhs.data_type().to_string(),
                )
            })?;
            Ok(Arc::new(
                arrow::compute::kernels::boolean::and_kleene(l, r)
                    .map_err(|source| DataFrameError::Arrow { source })?,
            ))
        }
        Operator::Or => {
            let l = lhs.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    DataType::Boolean.to_string(),
                    lhs.data_type().to_string(),
                )
            })?;
            let r = rhs.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                DataFrameError::type_mismatch(
                    None::<String>,
                    DataType::Boolean.to_string(),
                    rhs.data_type().to_string(),
                )
            })?;
            Ok(Arc::new(
                arrow::compute::kernels::boolean::or_kleene(l, r)
                    .map_err(|source| DataFrameError::Arrow { source })?,
            ))
        }
    }
}

fn eval_function(
    input: &ArrayRef,
    function: &ExprFunction,
    batch: &RecordBatch,
) -> Result<ArrayRef> {
    match function {
        ExprFunction::PartitionSum(key) => {
            let key = batch
                .column_by_name(key)
                .ok_or_else(|| DataFrameError::column_not_found(key.clone()))?;
            super::operators::partition_sum(input, key)
        }
        ExprFunction::Shift(n) => arrow::compute::shift(input.as_ref(), *n)
            .map_err(|source| DataFrameError::Arrow { source }),
        ExprFunction::RollingMean {
            window,
            min_samples,
        } => rolling_integer_mean(input, *window, *min_samples),
        ExprFunction::Cast { dtype, strict } => {
            let options = arrow::compute::CastOptions {
                safe: !strict,
                ..Default::default()
            };
            // Arrow accepts padded numeric strings. Polars treats them as failed conversions.
            let cleaned;
            let input = if matches!(
                input.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && matches!(dtype, DataType::Int64 | DataType::Float64)
            {
                use arrow::array::AsArray;
                let views = arrow::compute::cast(input, &DataType::Utf8View)
                    .map_err(|source| DataFrameError::Arrow { source })?;
                let invalid = BooleanArray::from_iter(
                    views
                        .as_string_view()
                        .iter()
                        .map(|value| value.map(|text| text.trim().len() != text.len())),
                );
                if *strict && invalid.true_count() > 0 {
                    return Err(DataFrameError::invalid_operation(
                        "cast failed on whitespace-padded numeric string",
                    ));
                }
                if invalid.true_count() > 0 {
                    cleaned = arrow::compute::nullif(input, &invalid)
                        .map_err(|source| DataFrameError::Arrow { source })?;
                    &cleaned
                } else {
                    input
                }
            } else {
                input
            };
            arrow::compute::cast_with_options(input, dtype, &options).map_err(|source| {
                if *strict {
                    DataFrameError::invalid_operation(source.to_string())
                } else {
                    DataFrameError::Arrow { source }
                }
            })
        }
        ExprFunction::String(function) => eval_string_function(input, function),
        ExprFunction::Datetime(function) => eval_datetime_function(input, function),
        ExprFunction::List(function) => eval_list_function(input, function),
    }
}

fn rolling_integer_mean(input: &ArrayRef, window: usize, min_samples: usize) -> Result<ArrayRef> {
    // Widen before addition so an Int64 window sum cannot wrap or lose integer precision.
    let values = match input.data_type() {
        DataType::Int64 | DataType::Int32 | DataType::UInt32 | DataType::Null => {
            arrow::compute::cast(input, &DataType::Int64)
                .map_err(|source| DataFrameError::Arrow { source })?
        }
        other => {
            return Err(DataFrameError::invalid_operation(format!(
                "rolling_mean unsupported for {other}"
            )))
        }
    };
    let values = values
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("cast to Int64");
    let mut sum = 0i128;
    let mut count = 0usize;
    let result = (0..values.len()).map(|row| {
        if row >= window && values.is_valid(row - window) {
            sum -= i128::from(values.value(row - window));
            count -= 1;
        }
        if values.is_valid(row) {
            sum += i128::from(values.value(row));
            count += 1;
        }
        if count > 0 && count >= min_samples {
            Some(sum as f64 / count as f64)
        } else {
            None
        }
    });
    Ok(Arc::new(Float64Array::from_iter(result)))
}

fn eval_string_function(input: &ArrayRef, function: &StringFunction) -> Result<ArrayRef> {
    let values = utf8_to_core(input)?;
    match function {
        StringFunction::ParseDatetime => {
            use chrono::{NaiveDate, NaiveDateTime};
            let ticks = values
                .iter()
                .map(|value| {
                    value
                        .as_ref()
                        .map(|text| {
                            NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                                .or_else(|_| {
                                    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                                })
                                .or_else(|_| {
                                    NaiveDate::parse_from_str(text, "%Y-%m-%d")
                                        .map(|d| d.and_time(chrono::NaiveTime::MIN))
                                })
                                .map(|dt| dt.and_utc().timestamp_micros())
                                .map_err(|_| {
                                    DataFrameError::invalid_operation(
                                        "expected a naive ISO date or timestamp",
                                    )
                                })
                        })
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(TimestampMicrosecondArray::from(ticks)))
        }
        StringFunction::ToLowercase => Ok(utf8_from_core(core_df::str_to_lowercase(&values))),
        StringFunction::ToUppercase => Ok(utf8_from_core(core_df::str_to_uppercase(&values))),
        StringFunction::Contains { pattern } => Ok(bool_from_core(core_to_df_result(
            core_df::str_contains(&values, pattern),
        )?)),
        StringFunction::Replace {
            pattern,
            replacement,
        } => Ok(utf8_from_core(core_to_df_result(core_df::str_replace(
            &values,
            pattern,
            replacement,
        ))?)),
        StringFunction::ReplaceFirst {
            pattern,
            replacement,
        } => Ok(utf8_from_core(core_to_df_result(
            core_df::str_replace_first(&values, pattern, replacement),
        )?)),
        StringFunction::LenCharsU32 => {
            let lengths = core_df::str_len_chars(&values)
                .into_iter()
                .map(|n| n.map(u32::try_from).transpose())
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DataFrameError::invalid_operation("string length exceeds UInt32"))?;
            Ok(Arc::new(UInt32Array::from(lengths)))
        }
        StringFunction::StripChars { chars } => Ok(utf8_from_core(core_df::str_strip_chars(
            &values,
            chars.as_deref(),
        ))),
        StringFunction::Split { separator } => {
            Ok(list_utf8_from_core(core_df::str_split(&values, separator)))
        }
        StringFunction::LenChars => Ok(uint_from_core(core_df::str_len_chars(&values))),
        StringFunction::Extract {
            pattern,
            capture_group,
        } => Ok(utf8_from_core(core_to_df_result(core_df::str_extract(
            &values,
            pattern,
            *capture_group,
        ))?)),
    }
}

fn format_timestamp(input: &ArrayRef, pattern: &str) -> Result<ArrayRef> {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    if chrono::format::StrftimeItems::new(pattern).any(|i| i == chrono::format::Item::Error) {
        return Err(DataFrameError::invalid_operation(
            "invalid timestamp format",
        ));
    }
    let options = FormatOptions::default()
        .with_timestamp_format(Some(pattern))
        .with_timestamp_tz_format(Some(pattern));
    let formatter = ArrayFormatter::try_new(input.as_ref(), &options)
        .map_err(|source| DataFrameError::Arrow { source })?;
    let mut builder = StringBuilder::new();
    for i in 0..input.len() {
        if input.is_null(i) {
            builder.append_null();
        } else {
            let mut value = String::new();
            formatter
                .value(i)
                .write(&mut value)
                .map_err(|source| DataFrameError::Arrow { source })?;
            builder.append_value(value);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn eval_datetime_function(input: &ArrayRef, function: &DatetimeFunction) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, _) = input.data_type() else {
        return Err(DataFrameError::invalid_operation("expected a timestamp"));
    };
    match function {
        DatetimeFunction::Format(pattern) => format_timestamp(input, pattern),
        DatetimeFunction::InTimeZone(zone) => {
            zone.parse::<arrow::array::timezone::Tz>()
                .map_err(|source| DataFrameError::Arrow { source })?;
            let dtype = DataType::Timestamp(*unit, Some(zone.as_str().into()));
            let data = input
                .to_data()
                .into_builder()
                .data_type(dtype)
                .build()
                .map_err(|source| DataFrameError::Arrow { source })?;
            Ok(arrow::array::make_array(data))
        }
        DatetimeFunction::CalendarYear => Ok(Arc::new(
            arrow::compute::date_part(input.as_ref(), arrow::compute::DatePart::Year)
                .map_err(|source| DataFrameError::Arrow { source })?,
        )),
        DatetimeFunction::Year => Ok(int32_from_core(core_df::dt_year(
            &timestamp_micros_to_core(input)?,
        ))),
        DatetimeFunction::Month => Ok(uint_from_core(
            core_df::dt_month(&timestamp_micros_to_core(input)?)
                .into_iter()
                .map(|v| v.map(|v| v as usize))
                .collect(),
        )),
        DatetimeFunction::Day => Ok(uint_from_core(
            core_df::dt_day(&timestamp_micros_to_core(input)?)
                .into_iter()
                .map(|v| v.map(|v| v as usize))
                .collect(),
        )),
        DatetimeFunction::Weekday => Ok(uint_from_core(
            core_df::dt_weekday(&timestamp_micros_to_core(input)?)
                .into_iter()
                .map(|v| v.map(|v| v as usize))
                .collect(),
        )),
        DatetimeFunction::ToString => Ok(utf8_from_core(core_df::dt_to_string(
            &timestamp_micros_to_core(input)?,
        ))),
        DatetimeFunction::ConvertTimeZone {
            from_offset,
            to_offset,
        } => Ok(timestamp_micros_from_core(core_to_df_result(
            core_df::dt_convert_time_zone(
                &timestamp_micros_to_core(input)?,
                from_offset,
                to_offset,
            ),
        )?)),
    }
}

fn eval_list_function(input: &ArrayRef, function: &ListFunction) -> Result<ArrayRef> {
    if matches!(function, ListFunction::LenU32) {
        let lengths = if let Some(array) = input.as_any().downcast_ref::<ListArray>() {
            UInt32Array::from_iter(
                (0..array.len())
                    .map(|row| array.is_valid(row).then(|| array.value_length(row) as u32)),
            )
        } else if let Some(array) = input.as_any().downcast_ref::<LargeListArray>() {
            let lengths = (0..array.len())
                .map(|row| {
                    array
                        .is_valid(row)
                        .then(|| u32::try_from(array.value_length(row)))
                        .transpose()
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| DataFrameError::invalid_operation("list length exceeds UInt32"))?;
            UInt32Array::from(lengths)
        } else {
            return Err(DataFrameError::type_mismatch(
                None::<String>,
                "List or LargeList",
                input.data_type().to_string(),
            ));
        };
        return Ok(Arc::new(lengths));
    }
    let values = list_utf8_to_core(input)?;
    match function {
        ListFunction::Get { index, null_on_oob } => {
            let mut selected = Vec::with_capacity(values.len());
            for list in values {
                let Some(items) = list else {
                    selected.push(None);
                    continue;
                };
                let position = if *index < 0 {
                    (items.len() as i64).checked_add(*index)
                } else {
                    Some(*index)
                };
                let item = position
                    .and_then(|n| usize::try_from(n).ok())
                    .and_then(|n| items.get(n));
                if item.is_none() && !null_on_oob {
                    return Err(DataFrameError::invalid_operation(
                        "list index out of bounds",
                    ));
                }
                selected.push(item.cloned().flatten());
            }
            Ok(utf8_from_core(selected))
        }
        ListFunction::JoinNonNull { separator } => Ok(utf8_from_core(
            values
                .iter()
                .map(|list| {
                    list.as_ref().map(|items| {
                        items
                            .iter()
                            .filter_map(Option::as_deref)
                            .collect::<Vec<_>>()
                            .join(separator)
                    })
                })
                .collect(),
        )),
        ListFunction::ContainsNull { nulls_equal } => Ok(bool_from_core(
            values
                .iter()
                .map(|list| {
                    if *nulls_equal {
                        list.as_ref().map(|items| items.iter().any(Option::is_none))
                    } else {
                        None
                    }
                })
                .collect(),
        )),
        ListFunction::LenU32 => unreachable!("handled before converting list elements"),
        ListFunction::Join {
            separator,
            null_value,
        } => Ok(utf8_from_core(core_df::list_join(
            &values,
            separator,
            null_value.as_deref(),
        ))),
        ListFunction::Len => Ok(uint_from_core(core_df::list_len(&values))),
        ListFunction::Contains { value } => {
            Ok(bool_from_core(core_df::list_contains(&values, value)))
        }
    }
}

fn utf8_to_core(input: &ArrayRef) -> Result<Vec<Option<String>>> {
    let column = StringColumn::try_from(input)?;
    Ok((0..input.len())
        .map(|row| column.get(row).map(str::to_owned))
        .collect())
}

fn timestamp_micros_to_core(input: &ArrayRef) -> Result<Vec<Option<i64>>> {
    if !matches!(
        input.data_type(),
        DataType::Timestamp(TimeUnit::Microsecond, _)
    ) {
        return Err(DataFrameError::type_mismatch(
            None::<String>,
            "Timestamp(Microsecond, _)".to_string(),
            input.data_type().to_string(),
        ));
    }
    let array = input
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| {
            DataFrameError::type_mismatch(
                None::<String>,
                "TimestampMicrosecondArray".to_string(),
                input.data_type().to_string(),
            )
        })?;
    Ok((0..array.len())
        .map(|idx| {
            if array.is_null(idx) {
                None
            } else {
                Some(array.value(idx))
            }
        })
        .collect())
}

fn list_utf8_to_core(input: &ArrayRef) -> Result<Vec<Option<Vec<Option<String>>>>> {
    fn read<O: arrow::array::OffsetSizeTrait>(
        array: &arrow::array::GenericListArray<O>,
    ) -> Result<Vec<Option<Vec<Option<String>>>>> {
        let strings = StringColumn::try_from(array.values())?;
        Ok((0..array.len())
            .map(|row| {
                array.is_valid(row).then(|| {
                    let offsets = array.value_offsets();
                    (offsets[row].as_usize()..offsets[row + 1].as_usize())
                        .map(|index| strings.get(index).map(str::to_owned))
                        .collect()
                })
            })
            .collect())
    }
    if let Some(array) = input.as_any().downcast_ref::<ListArray>() {
        read(array)
    } else if let Some(array) = input.as_any().downcast_ref::<LargeListArray>() {
        read(array)
    } else {
        Err(DataFrameError::type_mismatch(
            None::<String>,
            "list of strings",
            input.data_type().to_string(),
        ))
    }
}

fn utf8_from_core(values: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn bool_from_core(values: Vec<Option<bool>>) -> ArrayRef {
    Arc::new(BooleanArray::from(values))
}

fn int32_from_core(values: Vec<Option<i32>>) -> ArrayRef {
    Arc::new(Int32Array::from(values))
}

fn uint_from_core(values: Vec<Option<usize>>) -> ArrayRef {
    Arc::new(UInt64Array::from(
        values
            .into_iter()
            .map(|value| value.map(|value| value as u64))
            .collect::<Vec<_>>(),
    ))
}

fn timestamp_micros_from_core(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(values))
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    use super::{ExprEval, ExpressionReusePlan};
    use crate::expr::{col, concat_str, lit, ConcatStrNullBehavior, Expr};
    use crate::DataFrameError;

    fn strings_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Utf8, true),
            Field::new("second", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None, None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("b"), Some("c"), None])) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn concat_values(null_behavior: ConcatStrNullBehavior) -> Vec<Option<String>> {
        let batch = strings_batch();
        let expression = concat_str(vec![col("first"), col("second")], "-", null_behavior).unwrap();
        let output = ExprEval::evaluate(&expression, &batch).unwrap();
        let output = output.as_any().downcast_ref::<StringArray>().unwrap();
        (0..output.len())
            .map(|index| (!output.is_null(index)).then(|| output.value(index).to_string()))
            .collect()
    }

    #[test]
    fn concat_str_applies_all_declared_null_policies() {
        assert_eq!(
            concat_values(ConcatStrNullBehavior::Propagate),
            vec![Some("a-b".into()), None, None]
        );
        assert_eq!(
            concat_values(ConcatStrNullBehavior::Ignore),
            vec![Some("a-b".into()), Some("c".into()), None]
        );
        assert_eq!(
            concat_values(ConcatStrNullBehavior::Replace("?".into())),
            vec![Some("a-b".into()), Some("?-c".into()), Some("?-?".into()),]
        );
    }

    #[test]
    fn concat_str_keeps_rows_independent_across_lengths_nulls_and_unicode() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "first",
                Arc::new(StringArray::from(vec![
                    Some("longer first row"),
                    Some(""),
                    Some("x"),
                    None,
                    Some("after"),
                    Some(""),
                    Some("q"),
                ])) as ArrayRef,
            ),
            (
                "second",
                Arc::new(StringArray::from(vec![
                    Some("界"),
                    Some(""),
                    None,
                    None,
                    Some(""),
                    None,
                    Some("r"),
                ])) as ArrayRef,
            ),
            (
                "third",
                Arc::new(StringArray::from(vec![
                    Some("🙂"),
                    Some(""),
                    Some("z"),
                    None,
                    None,
                    Some("tail"),
                    Some("s"),
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        for (mode, expected) in [
            (
                ConcatStrNullBehavior::Propagate,
                vec![
                    Some("longer first row🔹界🔹🙂"),
                    Some("🔹🔹"),
                    None,
                    None,
                    None,
                    None,
                    Some("q🔹r🔹s"),
                ],
            ),
            (
                ConcatStrNullBehavior::Ignore,
                vec![
                    Some("longer first row🔹界🔹🙂"),
                    Some("🔹🔹"),
                    Some("x🔹z"),
                    None,
                    Some("after🔹"),
                    Some("🔹tail"),
                    Some("q🔹r🔹s"),
                ],
            ),
            (
                ConcatStrNullBehavior::Replace("?".into()),
                vec![
                    Some("longer first row🔹界🔹🙂"),
                    Some("🔹🔹"),
                    Some("x🔹?🔹z"),
                    Some("?🔹?🔹?"),
                    Some("after🔹🔹?"),
                    Some("🔹?🔹tail"),
                    Some("q🔹r🔹s"),
                ],
            ),
            (
                ConcatStrNullBehavior::Replace(String::new()),
                vec![
                    Some("longer first row🔹界🔹🙂"),
                    Some("🔹🔹"),
                    Some("x🔹🔹z"),
                    Some("🔹🔹"),
                    Some("after🔹🔹"),
                    Some("🔹🔹tail"),
                    Some("q🔹r🔹s"),
                ],
            ),
        ] {
            let expression = concat_str(
                vec![col("first"), col("second"), col("third")],
                "🔹",
                mode.clone(),
            )
            .unwrap();
            let output = ExprEval::evaluate(&expression, &batch).unwrap();
            let actual = output.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(actual.iter().collect::<Vec<_>>(), expected, "{mode:?}");
        }
    }

    #[test]
    fn concat_str_handles_empty_separator_and_empty_batch() {
        for values in [vec![], vec![Some("ab"), None, Some(""), Some("界")]] {
            let batch = RecordBatch::try_from_iter(vec![(
                "text",
                Arc::new(StringArray::from(values.clone())) as ArrayRef,
            )])
            .unwrap();
            for mode in [
                ConcatStrNullBehavior::Propagate,
                ConcatStrNullBehavior::Ignore,
                ConcatStrNullBehavior::Replace(String::new()),
            ] {
                let expression = concat_str(vec![col("text"), lit("")], "", mode.clone()).unwrap();
                let output = ExprEval::evaluate(&expression, &batch).unwrap();
                let actual = output.as_any().downcast_ref::<StringArray>().unwrap();
                let expected = values
                    .iter()
                    .map(|value| match mode {
                        ConcatStrNullBehavior::Propagate => *value,
                        _ => Some(value.unwrap_or("")),
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual.iter().collect::<Vec<_>>(), expected, "{mode:?}");
            }
        }
    }

    #[test]
    fn concat_str_rejects_non_utf8_input_before_projecting_output() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("number", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef,
            ],
        )
        .unwrap();
        let expression = concat_str(
            vec![col("text"), col("number")],
            "-",
            ConcatStrNullBehavior::Propagate,
        )
        .unwrap();

        assert!(matches!(
            ExprEval::evaluate(&expression, &batch),
            Err(DataFrameError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn deterministic_duplicate_subexpressions_share_only_the_current_batch_cache() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
        )
        .unwrap();
        let calculation = col("value").add(lit(1_i64));
        let first = calculation.clone().alias("first");
        let second = calculation.alias("second");
        let expressions = [&first, &second];

        let mut evaluator = ExprEval::for_expressions(&batch, &expressions);
        let first_output = evaluator.evaluate(&first).unwrap();
        let second_output = evaluator.evaluate(&second).unwrap();
        assert!(Arc::ptr_eq(&first_output, &second_output));
        assert_eq!(evaluator.cache_len(), 1);

        let fresh = ExprEval::for_expressions(&batch, &expressions);
        assert_eq!(fresh.cache_len(), 0);
    }

    #[test]
    fn unclassifiable_expressions_are_not_added_to_a_reuse_plan() {
        let batch = strings_batch();
        let plan = ExpressionReusePlan::for_expressions(&batch, &[&Expr::Wildcard]);
        assert!(plan.reusable.is_empty());
    }
}
