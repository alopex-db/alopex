use std::path::PathBuf;

use arrow::datatypes::SchemaRef;

use crate::ops::{FillNull, JoinKeys, JoinType, SortOptions};
use crate::{DataFrame, DataFrameError, Expr, Result};

/// How a projection node should be interpreted.
#[derive(Debug, Clone)]
pub enum ProjectionKind {
    /// Select columns/expressions, producing a new schema.
    Select,
    /// Add or overwrite columns, preserving existing columns.
    WithColumns,
}

/// Logical query plan nodes for `LazyFrame`.
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    /// Scan an in-memory `DataFrame`.
    DataFrameScan { df: DataFrame },
    /// Scan a CSV file (predicate/projection may be pushed down).
    CsvScan {
        path: PathBuf,
        predicate: Option<Expr>,
        projection: Option<Vec<String>>,
    },
    /// Scan a Parquet file (predicate/projection may be pushed down).
    ParquetScan {
        path: PathBuf,
        predicate: Option<Expr>,
        projection: Option<Vec<String>>,
    },
    /// Strict vertical concatenation of two or more compatible inputs.
    Concat {
        /// Inputs in declared output order.
        inputs: Vec<LogicalPlan>,
        /// Validated common schema, or deferred until bounded source preflight for lazy scans.
        schema: Option<SchemaRef>,
    },
    /// Projection node (select or with_columns).
    Projection {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
        kind: ProjectionKind,
    },
    /// Filter node.
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    /// Aggregate node (group keys and aggregations).
    Aggregate {
        typed_reductions: bool,
        input: Box<LogicalPlan>,
        group_by: Vec<Expr>,
        aggs: Vec<Expr>,
    },
    /// Join two inputs.
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        keys: JoinKeys,
        how: JoinType,
    },
    /// Sort input rows.
    Sort {
        input: Box<LogicalPlan>,
        options: SortOptions,
    },
    /// Slice rows (used for head/tail).
    Slice {
        input: Box<LogicalPlan>,
        offset: usize,
        len: usize,
        from_end: bool,
    },
    /// Remove duplicate rows.
    Unique {
        input: Box<LogicalPlan>,
        subset: Option<Vec<String>>,
    },
    /// Fill nulls using a scalar or strategy.
    FillNull {
        input: Box<LogicalPlan>,
        fill: FillNull,
    },
    /// Drop rows containing nulls.
    DropNulls {
        input: Box<LogicalPlan>,
        subset: Option<Vec<String>>,
    },
    /// Count nulls per column.
    NullCount { input: Box<LogicalPlan> },
    /// Explode one list column.
    Explode {
        input: Box<LogicalPlan>,
        column: String,
        options: crate::ExplodeOptions,
    },
    /// Implode columns into one row of list columns.
    Implode { input: Box<LogicalPlan> },
}

impl LogicalPlan {
    /// Construct a strict vertical concat plan from schema-known inputs.
    ///
    /// All input schemas must have identical field names, order, data types,
    /// and nullability.  The check happens before execution and no implicit
    /// coercion is attempted.
    pub fn concat(inputs: Vec<(LogicalPlan, SchemaRef)>) -> Result<Self> {
        if inputs.len() < 2 {
            return Err(DataFrameError::invalid_operation(
                "concat requires at least two inputs",
            ));
        }
        let schema = inputs[0].1.clone();
        for (index, (_, input_schema)) in inputs.iter().enumerate().skip(1) {
            if input_schema.as_ref() != schema.as_ref() {
                return Err(DataFrameError::schema_mismatch(format!(
                    "concat_schema_mismatch: input 0 != input {index}"
                )));
            }
        }
        Ok(Self::Concat {
            inputs: inputs.into_iter().map(|(plan, _)| plan).collect(),
            schema: Some(schema),
        })
    }

    /// Construct a concat whose source schemas are intentionally unavailable until bounded open.
    ///
    /// The streaming executor preflights every child schema before publishing its first result.
    pub fn concat_deferred(inputs: Vec<LogicalPlan>) -> Result<Self> {
        if inputs.len() < 2 {
            return Err(DataFrameError::invalid_operation(
                "concat requires at least two inputs",
            ));
        }
        Ok(Self::Concat {
            inputs,
            schema: None,
        })
    }

    /// Render this plan as a readable string (used by `explain()` and tests).
    pub fn display(&self) -> String {
        let mut out = String::new();
        self.fmt_into(&mut out, 0);
        out
    }

    fn fmt_into(&self, out: &mut String, indent: usize) {
        let pad = "  ".repeat(indent);
        match self {
            LogicalPlan::DataFrameScan { .. } => {
                out.push_str(&format!("{pad}scan[dataframe]\n"));
            }
            LogicalPlan::CsvScan {
                path,
                predicate,
                projection,
            } => {
                out.push_str(&format!("{pad}scan[csv path='{}']", path.display()));
                if let Some(projection) = projection {
                    out.push_str(&format!(" projection={:?}", projection));
                }
                if let Some(predicate) = predicate {
                    out.push_str(&format!(" filters=[{}]", fmt_expr(predicate)));
                }
                out.push('\n');
            }
            LogicalPlan::ParquetScan {
                path,
                predicate,
                projection,
            } => {
                out.push_str(&format!("{pad}scan[parquet path='{}']", path.display()));
                if let Some(projection) = projection {
                    out.push_str(&format!(" projection={:?}", projection));
                }
                if let Some(predicate) = predicate {
                    out.push_str(&format!(" filters=[{}]", fmt_expr(predicate)));
                }
                out.push('\n');
            }
            LogicalPlan::Concat { inputs, .. } => {
                out.push_str(&format!("{pad}concat inputs={}\n", inputs.len()));
                for input in inputs {
                    input.fmt_into(out, indent + 1);
                }
            }
            LogicalPlan::Projection { input, exprs, kind } => {
                let label = match kind {
                    ProjectionKind::Select => "project",
                    ProjectionKind::WithColumns => "with_columns",
                };
                out.push_str(&format!(
                    "{pad}{label} [{}]\n",
                    exprs.iter().map(fmt_expr).collect::<Vec<_>>().join(", ")
                ));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Filter { input, predicate } => {
                out.push_str(&format!("{pad}filter [{}]\n", fmt_expr(predicate)));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Aggregate {
                typed_reductions: _,
                input,
                group_by,
                aggs,
            } => {
                out.push_str(&format!(
                    "{pad}aggregate by=[{}] aggs=[{}]\n",
                    group_by.iter().map(fmt_expr).collect::<Vec<_>>().join(", "),
                    aggs.iter().map(fmt_expr).collect::<Vec<_>>().join(", ")
                ));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Join {
                left,
                right,
                keys,
                how,
            } => {
                out.push_str(&format!(
                    "{pad}join how={how:?} keys={}\n",
                    fmt_join_keys(keys)
                ));
                left.fmt_into(out, indent + 1);
                right.fmt_into(out, indent + 1);
            }
            LogicalPlan::Sort { input, options } => {
                out.push_str(&format!(
                    "{pad}sort by={:?} desc={:?} nulls_last={} stable={}\n",
                    options.by, options.descending, options.nulls_last, options.stable
                ));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Slice {
                input,
                offset,
                len,
                from_end,
            } => {
                out.push_str(&format!(
                    "{pad}slice offset={offset} len={len} from_end={from_end}\n"
                ));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Unique { input, subset } => {
                out.push_str(&format!("{pad}unique subset={subset:?}\n"));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::FillNull { input, fill } => {
                out.push_str(&format!("{pad}fill_null {}\n", fmt_fill_null(fill)));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::DropNulls { input, subset } => {
                out.push_str(&format!("{pad}drop_nulls subset={subset:?}\n"));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::NullCount { input } => {
                out.push_str(&format!("{pad}null_count\n"));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Explode {
                input,
                column,
                options,
            } => {
                out.push_str(&format!(
                    "{pad}explode column={column} empty_as_null={} keep_nulls={}\n",
                    options.empty_as_null, options.keep_nulls
                ));
                input.fmt_into(out, indent + 1);
            }
            LogicalPlan::Implode { input } => {
                out.push_str(&format!("{pad}implode\n"));
                input.fmt_into(out, indent + 1);
            }
        }
    }
}

fn fmt_join_keys(keys: &JoinKeys) -> String {
    match keys {
        JoinKeys::On(cols) => format!("on={cols:?}"),
        JoinKeys::LeftRight { left_on, right_on } => {
            format!("left_on={left_on:?} right_on={right_on:?}")
        }
    }
}

fn fmt_fill_null(fill: &FillNull) -> String {
    match fill {
        FillNull::Value(value) => format!("value={value:?}"),
        FillNull::Strategy(strategy) => format!("strategy={strategy:?}"),
    }
}

fn fmt_expr(expr: &Expr) -> String {
    use crate::expr::{
        AggFunc, DatetimeFunction, Expr as E, ExprFunction, ListFunction, Operator, Scalar,
        StringFunction, UnaryOperator,
    };

    match expr {
        E::Column(name) => format!("col({name})"),
        E::Literal(Scalar::Null) => "lit(null)".to_string(),
        E::Literal(Scalar::Boolean(v)) => format!("lit({v})"),
        E::Literal(Scalar::Int64(v)) => format!("lit({v})"),
        E::Literal(Scalar::Float64(v)) => format!("lit({v})"),
        E::Literal(Scalar::Utf8(v)) => format!("lit({v:?})"),
        E::Wildcard => "*".to_string(),
        E::Alias { expr, name } => format!("{} as {name}", fmt_expr(expr)),
        E::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => format!("not({})", fmt_expr(expr)),
        E::BinaryOp { left, op, right } => {
            let op_s = match op {
                Operator::Add => "+",
                Operator::Sub => "-",
                Operator::Mul => "*",
                Operator::Div => "/",
                Operator::TrueDiv => "true_div",
                Operator::Eq => "==",
                Operator::Neq => "!=",
                Operator::Gt => ">",
                Operator::Lt => "<",
                Operator::Ge => ">=",
                Operator::Le => "<=",
                Operator::And => "and",
                Operator::Or => "or",
            };
            format!("({} {op_s} {})", fmt_expr(left), fmt_expr(right))
        }
        E::Agg { func, expr } => {
            let f = match func {
                AggFunc::Sum => "sum",
                AggFunc::Mean => "mean",
                AggFunc::Count => "count",
                AggFunc::NullCount => "null_count",
                AggFunc::NUnique => "n_unique",
                AggFunc::Implode => "implode",
                AggFunc::Min => "min",
                AggFunc::Max => "max",
            };
            format!("{f}({})", fmt_expr(expr))
        }
        E::Function { input, function } => {
            let f = match function {
                ExprFunction::Cast { dtype, strict } => format!("cast({dtype}, strict={strict})"),
                ExprFunction::String(function) => match function {
                    StringFunction::ParseDatetime => "str.to_datetime".into(),
                    StringFunction::ToLowercase => "str.to_lowercase".to_string(),
                    StringFunction::ToUppercase => "str.to_uppercase".to_string(),
                    StringFunction::Contains { pattern } => {
                        format!("str.contains({pattern:?})")
                    }
                    StringFunction::Replace {
                        pattern,
                        replacement,
                    } => format!("str.replace({pattern:?}, {replacement:?})"),
                    StringFunction::ReplaceFirst {
                        pattern,
                        replacement,
                    } => format!("str.replace_first({pattern:?}, {replacement:?})"),
                    StringFunction::LenCharsU32 => "str.len_chars_u32".to_string(),
                    StringFunction::StripChars { chars } => {
                        format!("str.strip_chars({chars:?})")
                    }
                    StringFunction::Split { separator } => {
                        format!("str.split({separator:?})")
                    }
                    StringFunction::LenChars => "str.len_chars".to_string(),
                    StringFunction::Extract {
                        pattern,
                        capture_group,
                    } => format!("str.extract({pattern:?}, {capture_group})"),
                },
                ExprFunction::PartitionSum(key) => format!("sum.over({key:?})"),
                ExprFunction::Shift(n) => format!("shift({n})"),
                ExprFunction::RollingMean {
                    window,
                    min_samples,
                } => format!("rolling_mean({window}, {min_samples})"),
                ExprFunction::Datetime(function) => match function {
                    DatetimeFunction::Format(pattern) => format!("dt.to_string({pattern:?})"),
                    DatetimeFunction::InTimeZone(zone) => format!("dt.convert_time_zone({zone:?})"),
                    DatetimeFunction::CalendarYear => "dt.year".into(),
                    DatetimeFunction::Year => "dt.year".to_string(),
                    DatetimeFunction::Month => "dt.month".to_string(),
                    DatetimeFunction::Day => "dt.day".to_string(),
                    DatetimeFunction::Weekday => "dt.weekday".to_string(),
                    DatetimeFunction::ToString => "dt.to_string".to_string(),
                    DatetimeFunction::ConvertTimeZone {
                        from_offset,
                        to_offset,
                    } => format!("dt.convert_time_zone({from_offset:?}, {to_offset:?})"),
                },
                ExprFunction::List(function) => match function {
                    ListFunction::Get { index, null_on_oob } => {
                        format!("list.get({index}, null_on_oob={null_on_oob})")
                    }
                    ListFunction::JoinNonNull { separator } => {
                        format!("list.join({separator:?}, ignore_nulls=true)")
                    }
                    ListFunction::ContainsNull { nulls_equal } => {
                        format!("list.contains(null, nulls_equal={nulls_equal})")
                    }
                    ListFunction::LenU32 => "list.len_u32".to_string(),
                    ListFunction::Join {
                        separator,
                        null_value,
                    } => format!("list.join({separator:?}, {null_value:?})"),
                    ListFunction::Len => "list.len".to_string(),
                    ListFunction::Contains { value } => {
                        format!("list.contains({value:?})")
                    }
                },
            };
            format!("{f}({})", fmt_expr(input))
        }
        E::ConcatStr {
            inputs,
            separator,
            null_behavior,
        } => format!(
            "concat_str([{}], separator={separator:?}, null_behavior={null_behavior:?})",
            inputs.iter().map(fmt_expr).collect::<Vec<_>>().join(", ")
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};

    use super::{LogicalPlan, ProjectionKind};
    use crate::expr::{col, lit};

    fn int_schema(nullable: bool) -> arrow::datatypes::SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            nullable,
        )]))
    }

    #[test]
    fn display_is_readable_and_stable() {
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Projection {
                input: Box::new(LogicalPlan::CsvScan {
                    path: "data.csv".into(),
                    predicate: None,
                    projection: Some(vec!["a".to_string(), "b".to_string()]),
                }),
                exprs: vec![col("a"), col("b").alias("bb")],
                kind: ProjectionKind::Select,
            }),
            predicate: col("a").gt(lit(1_i64)),
        };

        let s = plan.display();
        assert!(s.contains("scan[csv"));
        assert!(s.contains("project"));
        assert!(s.contains("filter"));
        assert!(s.contains("col(a)"));
    }

    #[test]
    fn concat_rejects_schema_mismatch_at_plan_build_time() {
        let err = LogicalPlan::concat(vec![
            (
                LogicalPlan::CsvScan {
                    path: "first.csv".into(),
                    predicate: None,
                    projection: None,
                },
                int_schema(true),
            ),
            (
                LogicalPlan::CsvScan {
                    path: "second.csv".into(),
                    predicate: None,
                    projection: None,
                },
                int_schema(false),
            ),
        ])
        .unwrap_err();

        assert!(err.to_string().contains("concat_schema_mismatch"));
    }

    #[test]
    fn concat_display_preserves_declared_input_order() {
        let schema = int_schema(true);
        let plan = LogicalPlan::concat(vec![
            (
                LogicalPlan::CsvScan {
                    path: "first.csv".into(),
                    predicate: None,
                    projection: None,
                },
                schema.clone(),
            ),
            (
                LogicalPlan::CsvScan {
                    path: "second.csv".into(),
                    predicate: None,
                    projection: None,
                },
                schema,
            ),
        ])
        .unwrap();

        let display = plan.display();
        assert!(display.find("first.csv").unwrap() < display.find("second.csv").unwrap());
    }
}
