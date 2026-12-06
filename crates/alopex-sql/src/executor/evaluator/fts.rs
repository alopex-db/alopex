use crate::executor::{EvaluationError, ExecutorError, Result};
use crate::fts;
use crate::storage::SqlValue;

use super::registry::EvalFn;

fn invalid(function: &str, reason: impl Into<String>) -> ExecutorError {
    EvaluationError::InvalidArgument {
        function: function.into(),
        reason: reason.into(),
    }
    .into()
}

fn text<'a>(function: &str, value: &'a SqlValue) -> Result<Option<&'a str>> {
    match value {
        SqlValue::Null => Ok(None),
        SqlValue::Text(value) => Ok(Some(value)),
        other => Err(invalid(
            function,
            format!("expected TEXT, found {}", other.type_name()),
        )),
    }
}

fn configured<'a>(function: &str, values: &'a [SqlValue]) -> Result<Option<(&'a str, &'a str)>> {
    let (config, input) = if values.len() == 1 {
        ("simple", &values[0])
    } else {
        let Some(config) = text(function, &values[0])? else {
            return Ok(None);
        };
        (config, &values[1])
    };
    Ok(text(function, input)?.map(|input| (config, input)))
}

fn eval_to_tsvector(values: &[SqlValue]) -> Result<SqlValue> {
    let Some((config, input)) = configured("TO_TSVECTOR", values)? else {
        return Ok(SqlValue::Null);
    };
    fts::to_tsvector(config, input)
        .map(SqlValue::Text)
        .map_err(|error| invalid("TO_TSVECTOR", error))
}

fn query_value(function: &str, values: &[SqlValue], web: bool, plain: bool) -> Result<SqlValue> {
    let Some((config, input)) = configured(function, values)? else {
        return Ok(SqlValue::Null);
    };
    let query = if web {
        fts::websearch_to_tsquery(config, input)
    } else if plain {
        fts::plainto_tsquery(config, input)
    } else {
        fts::parse_tsquery(config, input)
    }
    .map_err(|error| invalid(function, error))?;
    Ok(SqlValue::Text(fts::format_query(&query)))
}

fn eval_to_tsquery(values: &[SqlValue]) -> Result<SqlValue> {
    query_value("TO_TSQUERY", values, false, false)
}

fn eval_plainto_tsquery(values: &[SqlValue]) -> Result<SqlValue> {
    query_value("PLAINTO_TSQUERY", values, false, true)
}

fn eval_websearch_to_tsquery(values: &[SqlValue]) -> Result<SqlValue> {
    query_value("WEBSEARCH_TO_TSQUERY", values, true, false)
}

fn eval_ts_rank(values: &[SqlValue]) -> Result<SqlValue> {
    let Some(vector) = text("TS_RANK", &values[0])? else {
        return Ok(SqlValue::Null);
    };
    let Some(query) = text("TS_RANK", &values[1])? else {
        return Ok(SqlValue::Null);
    };
    let tokens = fts::parse_tsvector(vector).map_err(|error| invalid("TS_RANK", error))?;
    let query = fts::parse_tsquery("simple", query).map_err(|error| invalid("TS_RANK", error))?;
    Ok(SqlValue::Double(fts::rank(&tokens, &query)))
}

pub(crate) fn eval_ts_match(left: &SqlValue, right: &SqlValue) -> Result<SqlValue> {
    let Some(vector) = text("@@", left)? else {
        return Ok(SqlValue::Null);
    };
    let Some(query) = text("@@", right)? else {
        return Ok(SqlValue::Null);
    };
    let tokens = fts::parse_tsvector(vector).map_err(|error| invalid("@@", error))?;
    let query = fts::parse_tsquery("simple", query).map_err(|error| invalid("@@", error))?;
    Ok(SqlValue::Boolean(fts::matches_query(&tokens, &query)))
}

fn eval_ts_headline(values: &[SqlValue]) -> Result<SqlValue> {
    let (config, document, query) = if values.len() == 2 {
        ("simple", &values[0], &values[1])
    } else {
        let Some(config) = text("TS_HEADLINE", &values[0])? else {
            return Ok(SqlValue::Null);
        };
        (config, &values[1], &values[2])
    };
    let Some(document) = text("TS_HEADLINE", document)? else {
        return Ok(SqlValue::Null);
    };
    let Some(query) = text("TS_HEADLINE", query)? else {
        return Ok(SqlValue::Null);
    };
    let query = fts::parse_tsquery(config, query).map_err(|error| invalid("TS_HEADLINE", error))?;
    fts::headline(config, document, &query)
        .map(SqlValue::Text)
        .map_err(|error| invalid("TS_HEADLINE", error))
}

pub(crate) fn eval_for(name: &str) -> Option<EvalFn> {
    Some(match name {
        "to_tsvector" => eval_to_tsvector,
        "to_tsquery" => eval_to_tsquery,
        "plainto_tsquery" => eval_plainto_tsquery,
        "websearch_to_tsquery" => eval_websearch_to_tsquery,
        "ts_rank" => eval_ts_rank,
        "ts_headline" => eval_ts_headline,
        _ => return None,
    })
}

pub(crate) fn builtin_vector_column(
    left: &crate::planner::typed_expr::TypedExpr,
) -> Option<(usize, &str)> {
    use crate::planner::typed_expr::{TypedExpr, TypedExprKind};
    let TypedExprKind::FunctionCall { name, args, .. } = &left.kind else {
        return None;
    };
    if !name.eq_ignore_ascii_case("to_tsvector") {
        return None;
    }
    let (config, column) = match args.as_slice() {
        [column] => ("simple", column),
        [
            TypedExpr {
                kind: TypedExprKind::Literal(crate::ast::expr::Literal::String(config)),
                ..
            },
            column,
        ] if config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english") => {
            (config.as_str(), column)
        }
        _ => return None,
    };
    let TypedExprKind::ColumnRef { column_index, .. } = column.kind else {
        return None;
    };
    Some((column_index, config))
}

pub(crate) fn eval_builtin_match(
    column: usize,
    config: &str,
    right: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
    source: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
) -> Result<SqlValue> {
    let document = text("TO_TSVECTOR", ctx.get(column)?)?;
    let plan = document
        .map(|doc| fts::BuiltinTokenPlan::new(config, doc))
        .transpose()
        .map_err(|err| invalid("TO_TSVECTOR", err.to_string()))?;
    let value = super::evaluate(right, ctx)?;
    let (Some(plan), Some(query)) = (plan, text("@@", &value)?) else {
        return Ok(SqlValue::Null);
    };
    let query = fts::parse_tsquery("simple", query).map_err(|reason| invalid("@@", reason))?;
    drop(value);
    Ok(SqlValue::Boolean(
        admitted_score(&mut source.borrow_mut(), plan, &query, true)?.is_some(),
    ))
}

fn admitted_score(
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
    plan: fts::BuiltinTokenPlan<'_>,
    query: &fts::Query,
    validate_vector: bool,
) -> Result<Option<f64>> {
    let scratch = plan.match_scratch_bytes(query);
    let token_bytes = plan.bytes();
    let bytes = token_bytes + scratch as u64;
    budget.try_reserve(bytes)?;
    let score = {
        let mut tokens = plan.allocate();
        let validation = if validate_vector {
            fts::validate_builtin_vector_size(&mut tokens, token_bytes)
        } else {
            Ok(())
        };
        validation.map(|()| fts::builtin_score(&tokens, query, &mut vec![0; scratch]))
    };
    budget.release(bytes)?;
    score.map_err(|reason| invalid("@@", reason))
}

pub(crate) fn document_score(
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
    config: &str,
    document: &str,
    query: &fts::Query,
) -> Result<Option<f64>> {
    let score = if config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english") {
        let plan = fts::BuiltinTokenPlan::new(config, document).map_err(|err| {
            ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: err.to_string(),
            }
        })?;
        admitted_score(budget, plan, query, false)?
    } else {
        let plugin =
            fts::tokenize(config, document).map_err(|reason| ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason,
            })?;
        fts::matches_query(&plugin, query).then(|| fts::rank(&plugin, query))
    };
    Ok(score)
}
