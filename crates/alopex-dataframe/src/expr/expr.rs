use crate::{DataFrameError, Result};

/// Expression AST used by `DataFrame` and `LazyFrame`.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Column reference.
    Column(String),
    /// Literal scalar value.
    Literal(Scalar),
    /// Binary operator expression.
    BinaryOp {
        left: Box<Expr>,
        op: Operator,
        right: Box<Expr>,
    },
    /// Unary operator expression.
    UnaryOp { op: UnaryOperator, expr: Box<Expr> },
    /// Aggregation expression (only valid under `group_by().agg()`).
    Agg { func: AggFunc, expr: Box<Expr> },
    /// Namespace function expression.
    Function {
        input: Box<Expr>,
        function: ExprFunction,
    },
    /// Row-wise concatenation of two or more UTF-8 expressions.
    ConcatStr {
        /// Inputs in concatenation order.
        inputs: Vec<Expr>,
        /// Text placed between adjacent included inputs.
        separator: String,
        /// Declared treatment of null input values.
        null_behavior: ConcatStrNullBehavior,
    },
    /// Expression alias (renames the resulting column).
    Alias { expr: Box<Expr>, name: String },
    /// Wildcard (`*`) that expands to all columns in projections.
    Wildcard,
}

/// Supported namespace expression functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExprFunction {
    /// Convert values to an Arrow logical type, optionally rejecting failed conversions.
    Cast {
        dtype: arrow::datatypes::DataType,
        strict: bool,
    },
    /// Broadcast a sum to each row sharing one named partition key.
    PartitionSum(String),
    /// Shift rows across the complete input, padding with nulls.
    Shift(i64),
    /// Trailing integer mean with a minimum number of non-null observations.
    RollingMean { window: usize, min_samples: usize },
    /// String namespace function.
    String(StringFunction),
    /// Datetime namespace function.
    Datetime(DatetimeFunction),
    /// List namespace function.
    List(ListFunction),
}

/// Supported `str.*` functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StringFunction {
    /// Parse ISO calendar text into naive microsecond timestamps.
    ParseDatetime,
    /// Convert UTF-8 strings to lowercase.
    ToLowercase,
    /// Convert UTF-8 strings to uppercase.
    ToUppercase,
    /// Regex contains.
    Contains { pattern: String },
    /// Regex replacement.
    Replace {
        pattern: String,
        replacement: String,
    },
    /// Replace the first regex match in each value.
    ReplaceFirst {
        pattern: String,
        replacement: String,
    },
    /// Strip whitespace or the provided characters.
    StripChars { chars: Option<String> },
    /// Split by a literal separator.
    Split { separator: String },
    /// Count Unicode scalar values.
    LenChars,
    /// Count Unicode scalars using checked UInt32 offsets.
    LenCharsU32,
    /// Extract a regex capture group.
    Extract {
        pattern: String,
        capture_group: usize,
    },
}

/// Supported `dt.*` functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatetimeFunction {
    /// Format a timestamp in its logical time zone.
    Format(String),
    /// Preserve instants while converting the display time zone.
    InTimeZone(String),
    /// Read the year in the logical time zone.
    CalendarYear,
    /// Extract UTC year.
    Year,
    /// Extract UTC month.
    Month,
    /// Extract UTC day of month.
    Day,
    /// Extract ISO weekday.
    Weekday,
    /// Format as UTC text.
    ToString,
    /// Convert between fixed-offset time zones.
    ConvertTimeZone {
        from_offset: String,
        to_offset: String,
    },
}

/// Supported `list.*` functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListFunction {
    /// Join non-null string elements.
    JoinNonNull { separator: String },
    /// Checked UInt32 list lengths.
    LenU32,
    /// Test membership of a null item.
    ContainsNull { nulls_equal: bool },
    /// Select a string element by signed index.
    Get { index: i64, null_on_oob: bool },
    /// Join string list elements.
    Join {
        separator: String,
        null_value: Option<String>,
    },
    /// Return list length.
    Len,
    /// Test whether a list contains a non-null string value.
    Contains { value: String },
}

/// Supported binary operators.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Operator {
    /// Addition.
    Add,
    /// Subtraction.
    Sub,
    /// Multiplication.
    Mul,
    /// Division.
    Div,
    /// Floating-point division of numeric operands.
    TrueDiv,
    /// Equality.
    Eq,
    /// Inequality.
    Neq,
    /// Greater-than.
    Gt,
    /// Less-than.
    Lt,
    /// Greater-than-or-equal.
    Ge,
    /// Less-than-or-equal.
    Le,
    /// Boolean AND.
    And,
    /// Boolean OR.
    Or,
}

/// Supported unary operators.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum UnaryOperator {
    /// Boolean NOT.
    Not,
}

/// Supported aggregation functions.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AggFunc {
    /// Collect input rows into one list, including nulls.
    Implode,
    /// Sum of non-null values.
    Sum,
    /// Mean of non-null values.
    Mean,
    /// Count of non-null values.
    Count,
    /// Number of distinct values, including null.
    NUnique,
    /// Count of null values.
    NullCount,
    /// Minimum of non-null values.
    Min,
    /// Maximum of non-null values.
    Max,
}

/// Scalar literal values.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    /// Null literal.
    Null,
    /// Boolean literal.
    Boolean(bool),
    /// 64-bit integer literal.
    Int64(i64),
    /// 64-bit float literal.
    Float64(f64),
    /// UTF-8 string literal.
    Utf8(String),
}

/// Null treatment for [`Expr::ConcatStr`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConcatStrNullBehavior {
    /// A null in any input produces a null output for that row.
    Propagate,
    /// Omit null inputs; a row whose inputs are all null remains null.
    Ignore,
    /// Omit null inputs, yielding an empty string when no input remains.
    IgnoreWithEmpty,
    /// Replace every null input with this string before concatenation.
    Replace(String),
}

impl From<()> for Scalar {
    fn from(_: ()) -> Self {
        Scalar::Null
    }
}

impl From<bool> for Scalar {
    fn from(v: bool) -> Self {
        Scalar::Boolean(v)
    }
}

impl From<i64> for Scalar {
    fn from(v: i64) -> Self {
        Scalar::Int64(v)
    }
}

impl From<f64> for Scalar {
    fn from(v: f64) -> Self {
        Scalar::Float64(v)
    }
}

impl From<String> for Scalar {
    fn from(v: String) -> Self {
        Scalar::Utf8(v)
    }
}

impl From<&str> for Scalar {
    fn from(v: &str) -> Self {
        Scalar::Utf8(v.to_string())
    }
}

impl Expr {
    pub(crate) fn needs_row_context(&self) -> bool {
        match self {
            Self::Function {
                function:
                    ExprFunction::PartitionSum(_)
                    | ExprFunction::Shift(_)
                    | ExprFunction::RollingMean { .. },
                ..
            } => true,
            Self::Function { input, .. }
            | Self::Alias { expr: input, .. }
            | Self::UnaryOp { expr: input, .. }
            | Self::Agg { expr: input, .. } => input.needs_row_context(),
            Self::BinaryOp { left, right, .. } => {
                left.needs_row_context() || right.needs_row_context()
            }
            Self::ConcatStr { inputs, .. } => inputs.iter().any(Self::needs_row_context),
            Self::Column(_) | Self::Literal(_) | Self::Wildcard => false,
        }
    }

    /// Broadcast a sum over a named partition to its original rows.
    pub fn over(self, key: String) -> Result<Self> {
        match self {
            Self::Agg {
                func: AggFunc::Sum,
                expr,
            } => Ok(Self::Function {
                input: expr,
                function: ExprFunction::PartitionSum(key),
            }),
            _ => Err(DataFrameError::invalid_operation(
                "over currently requires a sum expression",
            )),
        }
    }

    /// Shift a column by a signed row offset.
    pub fn shift(self, n: i64) -> Self {
        Self::Function {
            input: Box::new(self),
            function: ExprFunction::Shift(n),
        }
    }

    /// Build a trailing rolling mean for integer inputs.
    pub fn rolling_mean(self, window: usize, min_samples: usize) -> Result<Self> {
        if window == 0 || min_samples > window {
            return Err(DataFrameError::invalid_operation(
                "rolling mean requires a positive window and min_samples <= window_size",
            ));
        }
        Ok(Self::Function {
            input: Box::new(self),
            function: ExprFunction::RollingMean {
                window,
                min_samples,
            },
        })
    }

    /// Name and value used by select and with_columns for named expressions.
    pub(crate) fn projection_binding(&self) -> Option<(&str, &Expr)> {
        match self {
            Self::Column(name) => Some((name, self)),
            Self::Literal(_) => Some(("literal", self)),
            Self::Alias { name, expr } => Some((name, expr)),
            Self::Agg { expr, .. } => Some((expr.root_name()?, self)),
            Self::BinaryOp { left, .. } | Self::UnaryOp { expr: left, .. } => {
                Some((left.root_name()?, self))
            }
            Self::Function {
                input,
                function: ExprFunction::Cast { .. },
            } => Some((input.root_name()?, self)),
            Self::ConcatStr { inputs, .. } => Some((inputs.first()?.root_name()?, self)),
            Self::Function {
                input,
                function:
                    ExprFunction::String(_)
                    | ExprFunction::List(_)
                    | ExprFunction::PartitionSum(_)
                    | ExprFunction::Shift(_)
                    | ExprFunction::RollingMean { .. }
                    | ExprFunction::Datetime(
                        DatetimeFunction::Format(_)
                        | DatetimeFunction::InTimeZone(_)
                        | DatetimeFunction::CalendarYear,
                    ),
                ..
            } => Some((input.root_name()?, self)),
            _ => None,
        }
    }

    pub(crate) fn select_name(&self) -> String {
        self.projection_binding()
            .map_or_else(|| format!("{self:?}"), |(name, _)| name.to_owned())
    }

    fn root_name(&self) -> Option<&str> {
        match self {
            Self::Column(name) | Self::Alias { name, .. } => Some(name),
            Self::Literal(_) => Some("literal"),
            Self::BinaryOp { left, .. } => left.root_name(),
            Self::UnaryOp { expr, .. } | Self::Agg { expr, .. } => expr.root_name(),
            Self::Function { input, .. } => input.root_name(),
            Self::ConcatStr { inputs, .. } => inputs.first()?.root_name(),
            Self::Wildcard => None,
        }
    }

    /// Construct a `concat_str` expression from two or more UTF-8 expressions.
    ///
    /// Input arity is validated while the expression is built. Input type validation is performed
    /// against the source batch schema before any output batch is constructed.
    pub fn concat_str(
        inputs: Vec<Expr>,
        separator: impl Into<String>,
        null_behavior: ConcatStrNullBehavior,
    ) -> Result<Expr> {
        if inputs.len() < 2 {
            return Err(DataFrameError::invalid_operation(
                "concat_str requires at least two input expressions",
            ));
        }
        Ok(Expr::ConcatStr {
            inputs,
            separator: separator.into(),
            null_behavior,
        })
    }

    /// Alias this expression (used to name output columns).
    pub fn alias(self, name: impl Into<String>) -> Expr {
        Expr::Alias {
            expr: Box::new(self),
            name: name.into(),
        }
    }

    /// Build an addition expression.
    #[allow(clippy::should_implement_trait)]
    pub fn add(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Add,
            right: Box::new(rhs),
        }
    }

    /// Build a subtraction expression.
    #[allow(clippy::should_implement_trait)]
    pub fn sub(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Sub,
            right: Box::new(rhs),
        }
    }

    /// Build a multiplication expression.
    #[allow(clippy::should_implement_trait)]
    pub fn mul(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Mul,
            right: Box::new(rhs),
        }
    }

    /// Build a division expression.
    #[allow(clippy::should_implement_trait)]
    pub fn div(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Div,
            right: Box::new(rhs),
        }
    }

    /// Build a floating-point division expression.
    pub fn true_div(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::TrueDiv,
            right: Box::new(rhs),
        }
    }

    /// Build an equality predicate.
    pub fn eq(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Eq,
            right: Box::new(rhs),
        }
    }

    /// Build an inequality predicate.
    pub fn neq(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Neq,
            right: Box::new(rhs),
        }
    }

    /// Build a greater-than predicate.
    pub fn gt(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Gt,
            right: Box::new(rhs),
        }
    }

    /// Build a less-than predicate.
    pub fn lt(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Lt,
            right: Box::new(rhs),
        }
    }

    /// Build a greater-than-or-equal predicate.
    pub fn ge(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Ge,
            right: Box::new(rhs),
        }
    }

    /// Build a less-than-or-equal predicate.
    pub fn le(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Le,
            right: Box::new(rhs),
        }
    }

    /// Build a boolean AND predicate.
    pub fn and_(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::And,
            right: Box::new(rhs),
        }
    }

    /// Build a boolean OR predicate.
    pub fn or_(self, rhs: Expr) -> Expr {
        Expr::BinaryOp {
            left: Box::new(self),
            op: Operator::Or,
            right: Box::new(rhs),
        }
    }

    /// Build a boolean NOT predicate.
    pub fn not_(self) -> Expr {
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(self),
        }
    }

    /// Build a `sum` aggregation.
    pub fn sum(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Sum,
            expr: Box::new(self),
        }
    }

    /// Build a `mean` aggregation.
    pub fn mean(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Mean,
            expr: Box::new(self),
        }
    }

    /// Build a `count` aggregation (nulls excluded).
    pub fn count(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Count,
            expr: Box::new(self),
        }
    }

    /// Count distinct values including a single null category.
    pub fn n_unique(self) -> Expr {
        Expr::Agg {
            func: AggFunc::NUnique,
            expr: Box::new(self),
        }
    }

    /// Count logically null values in the input expression.
    pub fn null_count(self) -> Expr {
        Expr::Agg {
            func: AggFunc::NullCount,
            expr: Box::new(self),
        }
    }

    /// Build a `min` aggregation.
    pub fn min(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Min,
            expr: Box::new(self),
        }
    }

    /// Collect values in input order into a single list.
    pub fn implode(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Implode,
            expr: Box::new(self),
        }
    }

    /// Build a `max` aggregation.
    pub fn max(self) -> Expr {
        Expr::Agg {
            func: AggFunc::Max,
            expr: Box::new(self),
        }
    }

    /// Enter the `str.*` expression namespace.
    pub fn str(self) -> StringExpr {
        StringExpr { input: self }
    }

    /// Enter the `dt.*` expression namespace.
    pub fn dt(self) -> DatetimeExpr {
        DatetimeExpr { input: self }
    }

    /// Enter the `list.*` expression namespace.
    pub fn list(self) -> ListExpr {
        ListExpr { input: self }
    }
}

/// Construct a `concat_str` expression from two or more UTF-8 expressions.
pub fn concat_str(
    inputs: Vec<Expr>,
    separator: impl Into<String>,
    null_behavior: ConcatStrNullBehavior,
) -> Result<Expr> {
    Expr::concat_str(inputs, separator, null_behavior)
}

/// Builder for `str.*` expression functions.
#[derive(Debug, Clone, PartialEq)]
pub struct StringExpr {
    input: Expr,
}

impl StringExpr {
    /// Parse naive ISO date/time strings.
    pub fn to_datetime(self) -> Expr {
        self.function(StringFunction::ParseDatetime)
    }

    fn function(self, function: StringFunction) -> Expr {
        Expr::Function {
            input: Box::new(self.input),
            function: ExprFunction::String(function),
        }
    }

    /// Convert UTF-8 strings to lowercase.
    pub fn to_lowercase(self) -> Expr {
        self.function(StringFunction::ToLowercase)
    }

    /// Convert UTF-8 strings to uppercase.
    pub fn to_uppercase(self) -> Expr {
        self.function(StringFunction::ToUppercase)
    }

    /// Return whether each string matches a regex pattern.
    pub fn contains(self, pattern: impl Into<String>) -> Expr {
        self.function(StringFunction::Contains {
            pattern: pattern.into(),
        })
    }

    /// Replace regex matches.
    pub fn replace(self, pattern: impl Into<String>, replacement: impl Into<String>) -> Expr {
        self.function(StringFunction::Replace {
            pattern: pattern.into(),
            replacement: replacement.into(),
        })
    }

    /// Replace the first match in each value.
    pub fn replace_first(self, pattern: String, replacement: String) -> Expr {
        self.function(StringFunction::ReplaceFirst {
            pattern,
            replacement,
        })
    }

    /// Strip whitespace from both ends.
    pub fn strip_chars(self, chars: Option<impl Into<String>>) -> Expr {
        self.function(StringFunction::StripChars {
            chars: chars.map(Into::into),
        })
    }

    /// Split by a literal separator.
    pub fn split(self, separator: impl Into<String>) -> Expr {
        self.function(StringFunction::Split {
            separator: separator.into(),
        })
    }

    /// Count Unicode scalar values.
    pub fn len_chars(self) -> Expr {
        self.function(StringFunction::LenChars)
    }

    /// Count Unicode scalars and return UInt32.
    pub fn len_chars_u32(self) -> Expr {
        self.function(StringFunction::LenCharsU32)
    }

    /// Extract a regex capture group.
    pub fn extract(self, pattern: impl Into<String>, capture_group: usize) -> Expr {
        self.function(StringFunction::Extract {
            pattern: pattern.into(),
            capture_group,
        })
    }
}

/// Builder for `dt.*` expression functions.
#[derive(Debug, Clone, PartialEq)]
pub struct DatetimeExpr {
    input: Expr,
}

impl DatetimeExpr {
    /// Read the year in the logical time zone.
    pub fn calendar_year(self) -> Expr {
        self.function(DatetimeFunction::CalendarYear)
    }

    /// Format a timestamp using a strftime pattern.
    pub fn format(self, pattern: String) -> Expr {
        self.function(DatetimeFunction::Format(pattern))
    }

    /// Preserve instants and select a named output time zone.
    pub fn in_time_zone(self, zone: String) -> Expr {
        self.function(DatetimeFunction::InTimeZone(zone))
    }

    fn function(self, function: DatetimeFunction) -> Expr {
        Expr::Function {
            input: Box::new(self.input),
            function: ExprFunction::Datetime(function),
        }
    }

    /// Extract UTC year.
    pub fn year(self) -> Expr {
        self.function(DatetimeFunction::Year)
    }

    /// Extract UTC month.
    pub fn month(self) -> Expr {
        self.function(DatetimeFunction::Month)
    }

    /// Extract UTC day of month.
    pub fn day(self) -> Expr {
        self.function(DatetimeFunction::Day)
    }

    /// Extract ISO weekday.
    pub fn weekday(self) -> Expr {
        self.function(DatetimeFunction::Weekday)
    }

    /// Format timestamps as UTC text.
    #[allow(clippy::inherent_to_string)]
    pub fn to_string(self) -> Expr {
        self.function(DatetimeFunction::ToString)
    }

    /// Convert between fixed-offset time zones.
    pub fn convert_time_zone(
        self,
        from_offset: impl Into<String>,
        to_offset: impl Into<String>,
    ) -> Expr {
        self.function(DatetimeFunction::ConvertTimeZone {
            from_offset: from_offset.into(),
            to_offset: to_offset.into(),
        })
    }
}

/// Builder for `list.*` expression functions.
#[derive(Debug, Clone, PartialEq)]
pub struct ListExpr {
    input: Expr,
}

impl ListExpr {
    fn function(self, function: ListFunction) -> Expr {
        Expr::Function {
            input: Box::new(self.input),
            function: ExprFunction::List(function),
        }
    }

    /// Join string elements, optionally ignoring missing elements.
    pub fn join_nullable(self, separator: String, ignore_nulls: bool) -> Expr {
        if ignore_nulls {
            self.function(ListFunction::JoinNonNull { separator })
        } else {
            self.join(separator, None::<String>)
        }
    }

    /// Return UInt32 lengths including null elements.
    pub fn len_u32(self) -> Expr {
        self.function(ListFunction::LenU32)
    }

    /// Match a string or null item.
    pub fn contains_nullable(self, item: Option<String>, nulls_equal: bool) -> Expr {
        match item {
            Some(value) => self.contains(value),
            None => self.function(ListFunction::ContainsNull { nulls_equal }),
        }
    }

    /// Select by signed index and choose the out-of-bounds behavior.
    pub fn get(self, index: i64, null_on_oob: bool) -> Expr {
        self.function(ListFunction::Get { index, null_on_oob })
    }

    /// Join string list elements with a separator.
    pub fn join(self, separator: impl Into<String>, null_value: Option<impl Into<String>>) -> Expr {
        self.function(ListFunction::Join {
            separator: separator.into(),
            null_value: null_value.map(Into::into),
        })
    }

    /// Return list lengths.
    pub fn len(self) -> Expr {
        self.function(ListFunction::Len)
    }

    /// Return whether a string list contains `value`.
    pub fn contains(self, value: impl Into<String>) -> Expr {
        self.function(ListFunction::Contains {
            value: value.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        concat_str, AggFunc, ConcatStrNullBehavior, Expr, ExprFunction, Operator, Scalar,
        StringFunction, UnaryOperator,
    };
    use crate::expr::{col, lit};

    #[test]
    fn builder_and_chaining_works() {
        let expr = col("a").add(lit(1_i64)).alias("b");
        assert_eq!(
            expr,
            Expr::Alias {
                expr: Box::new(Expr::BinaryOp {
                    left: Box::new(Expr::Column("a".to_string())),
                    op: Operator::Add,
                    right: Box::new(Expr::Literal(Scalar::Int64(1))),
                }),
                name: "b".to_string(),
            }
        );
    }

    #[test]
    fn logical_and_agg_works() {
        let expr = col("x")
            .gt(lit(1_i64))
            .and_(col("y").lt(lit(10_i64)).not_())
            .alias("p");

        assert!(matches!(
            expr,
            Expr::Alias {
                expr: _,
                name
            } if name == "p"
        ));

        let agg = col("v").sum();
        assert_eq!(
            agg,
            Expr::Agg {
                func: AggFunc::Sum,
                expr: Box::new(Expr::Column("v".to_string()))
            }
        );

        let u = Expr::Column("a".to_string()).not_();
        assert_eq!(
            u,
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: Box::new(Expr::Column("a".to_string()))
            }
        );
    }

    #[test]
    fn namespace_builders_create_function_exprs() {
        let expr = col("name").str().to_lowercase().alias("name_lower");
        assert_eq!(
            expr,
            Expr::Alias {
                expr: Box::new(Expr::Function {
                    input: Box::new(Expr::Column("name".to_string())),
                    function: ExprFunction::String(StringFunction::ToLowercase),
                }),
                name: "name_lower".to_string(),
            }
        );
    }

    #[test]
    fn concat_str_requires_two_or_more_inputs() {
        let err =
            concat_str(vec![col("first")], "-", ConcatStrNullBehavior::Propagate).unwrap_err();
        assert!(err.to_string().contains("at least two"));
    }

    #[test]
    fn concat_str_builder_keeps_separator_and_null_policy() {
        let expr = concat_str(
            vec![col("first"), col("second")],
            "-",
            ConcatStrNullBehavior::Replace("?".into()),
        )
        .unwrap();
        assert!(matches!(
            expr,
            Expr::ConcatStr { separator, null_behavior: ConcatStrNullBehavior::Replace(value), .. }
                if separator == "-" && value == "?"
        ));
    }
}
