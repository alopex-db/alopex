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

pub(crate) fn vector_arguments(
    vector: &crate::planner::typed_expr::TypedExpr,
) -> Option<&[crate::planner::typed_expr::TypedExpr]> {
    let crate::planner::typed_expr::TypedExprKind::FunctionCall { name, args, .. } = &vector.kind
    else {
        return None;
    };
    (name.eq_ignore_ascii_case("to_tsvector") && matches!(args.len(), 1 | 2)).then_some(args)
}

pub(crate) fn eval_builtin_vector_query(
    rank: bool,
    args: &[crate::planner::typed_expr::TypedExpr],
    right: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
    source: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
) -> Result<SqlValue> {
    let score = |config: Option<&str>| {
        with_text_arg("TO_TSVECTOR", args.last().unwrap(), ctx, |document| {
            let Some(config) = config else {
                return super::evaluate(right, ctx).map(|_| SqlValue::Null);
            };
            if !config.eq_ignore_ascii_case("simple") && !config.eq_ignore_ascii_case("english") {
                let vector = document
                    .map(|d| fts::to_tsvector(config, d))
                    .transpose()
                    .map_err(|e| invalid("TO_TSVECTOR", e))?
                    .map_or(SqlValue::Null, SqlValue::Text);
                let query = super::evaluate(right, ctx)?;
                return if rank {
                    eval_ts_rank(&[vector, query])
                } else {
                    eval_ts_match(&vector, &query)
                };
            }
            builtin_document_query(rank, config, document, right, ctx, source)
        })
    };
    if args.len() == 1 {
        score(Some("simple"))
    } else {
        with_text_arg("TO_TSVECTOR", &args[0], ctx, score)
    }
}

pub(crate) fn eval_vector_text(
    rank: bool,
    left: &crate::planner::typed_expr::TypedExpr,
    right: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
    owner: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
) -> Result<SqlValue> {
    let function = if rank { "TS_RANK" } else { "@@" };
    with_text_arg(function, left, ctx, |vector| {
        with_text_arg(function, right, ctx, |query| {
            let (Some(vector), Some(query)) = (vector, query) else {
                return Ok(SqlValue::Null);
            };
            let plan = fts::VectorPlan::new(vector).map_err(|e| invalid(function, e))?;
            with_builtin_query(
                function,
                "simple",
                query,
                &mut owner.borrow_mut(),
                |budget, tree| {
                    let scratch = plan.scratch(tree);
                    let bytes = plan.bytes + scratch as u64;
                    budget.try_reserve(bytes)?;
                    let score = fts::vector_score(&plan.allocate(), tree, &mut vec![0; scratch]);
                    budget.release(bytes)?;
                    Ok(if rank {
                        SqlValue::Double(score.unwrap_or(0.0))
                    } else {
                        SqlValue::Boolean(score.is_some())
                    })
                },
            )
        })
    })
}

fn builtin_document_query(
    rank: bool,
    config: &str,
    document: Option<&str>,
    right: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
    source: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
) -> Result<SqlValue> {
    let plan = document
        .map(|doc| fts::BuiltinTokenPlan::new(config, doc))
        .transpose()
        .map_err(|err| invalid("TO_TSVECTOR", err.to_string()))?;
    let function = if rank { "TS_RANK" } else { "@@" };
    with_text_arg(function, right, ctx, |query| {
        let (Some(plan), Some(query)) = (plan, query) else {
            return Ok(SqlValue::Null);
        };
        let mut budget = source.borrow_mut();
        with_builtin_query(function, "simple", query, &mut budget, |budget, tree| {
            admitted_score(budget, plan, tree, Some(function)).map(|score| {
                if rank {
                    SqlValue::Double(score.unwrap_or(0.0))
                } else {
                    SqlValue::Boolean(score.is_some())
                }
            })
        })
    })
}

pub(crate) fn with_text_arg<T>(
    function: &str,
    expr: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
    use_arg: impl FnOnce(Option<&str>) -> Result<T>,
) -> Result<T> {
    use crate::ast::expr::Literal;
    use crate::planner::typed_expr::TypedExprKind;
    if let TypedExprKind::FunctionCall { name, args, .. } = &expr.kind
        && is_query_constructor(name)
        && let Some(owner) = &ctx.source
        && matches!(args.len(), 1 | 2)
    {
        let value = prepare_query_argument(name, args, ctx, owner)?;
        let capacity = value.as_ref().map_or(0, String::capacity);
        let result = use_arg(value.as_deref());
        drop(value);
        owner.borrow_mut().release(capacity as u64)?;
        return result;
    }
    match &expr.kind {
        TypedExprKind::ColumnRef { column_index, .. } => {
            use_arg(text(function, ctx.get(*column_index)?)?)
        }
        TypedExprKind::Literal(Literal::String(value)) => use_arg(Some(value)),
        TypedExprKind::Literal(Literal::Null) => use_arg(None),
        _ => {
            let value = owned_argument(expr, ctx)?;
            let bytes = value.owned_heap_bytes();
            let result = text(function, &value).and_then(use_arg);
            drop(value);
            ctx.source
                .as_ref()
                .unwrap()
                .borrow_mut()
                .release(bytes as u64)?;
            result
        }
    }
}

/// Return an owned argument whose heap charge transfers to the caller.
pub(crate) fn owned_argument(
    expr: &crate::planner::typed_expr::TypedExpr,
    ctx: &super::EvalContext<'_>,
) -> Result<SqlValue> {
    use crate::ast::expr::Literal;
    use crate::planner::typed_expr::TypedExprKind;
    let owner = ctx
        .source
        .as_ref()
        .expect("FTS argument requires its operator budget");
    match &expr.kind {
        TypedExprKind::Literal(Literal::String(value)) => {
            owner.borrow_mut().try_reserve(value.len() as u64)?;
            Ok(SqlValue::Text(value.clone()))
        }
        TypedExprKind::ColumnRef { column_index, .. }
            if matches!(ctx.get(*column_index)?, SqlValue::Text(_)) =>
        {
            let SqlValue::Text(value) = ctx.get(*column_index)? else {
                unreachable!()
            };
            owner.borrow_mut().try_reserve(value.len() as u64)?;
            Ok(SqlValue::Text(value.clone()))
        }
        TypedExprKind::FunctionCall { name, args, .. }
            if (name.eq_ignore_ascii_case("lower") || name.eq_ignore_ascii_case("upper"))
                && args.len() == 1 =>
        {
            with_text_arg(name, &args[0], ctx, |value| {
                let Some(value) = value else {
                    return Ok(SqlValue::Null);
                };
                if name.eq_ignore_ascii_case("lower") {
                    owner
                        .borrow_mut()
                        .try_reserve(fts::normalized_len(value) as u64)?;
                    Ok(SqlValue::Text(fts::admitted_lowercase(value)))
                } else {
                    let len = value
                        .chars()
                        .flat_map(char::to_uppercase)
                        .map(char::len_utf8)
                        .sum::<usize>();
                    owner.borrow_mut().try_reserve(len as u64)?;
                    let mut output = String::with_capacity(len);
                    output.extend(value.chars().flat_map(char::to_uppercase));
                    Ok(SqlValue::Text(output))
                }
            })
        }
        TypedExprKind::FunctionCall { name, args, .. }
            if name.eq_ignore_ascii_case("ts_headline") && matches!(args.len(), 2 | 3) =>
        {
            scalar_headline(args, ctx, owner, true)
        }
        TypedExprKind::FunctionCall { name, args, .. }
            if name.eq_ignore_ascii_case("repeat") && args.len() == 2 =>
        {
            with_text_arg("repeat", &args[0], ctx, |value| {
                let n = super::evaluate(&args[1], ctx)?;
                let Some(value) = value.filter(|_| !n.is_null()) else {
                    return Ok(SqlValue::Null);
                };
                let count = super::string::numeric_i64(Some(&n))?.max(0) as usize;
                let bytes = value
                    .len()
                    .checked_mul(count)
                    .ok_or(EvaluationError::Overflow)?;
                owner.borrow_mut().try_reserve(bytes as u64)?;
                Ok(SqlValue::Text(value.repeat(count)))
            })
        }
        TypedExprKind::FunctionCall { name, args, .. }
            if is_query_constructor(name) && matches!(args.len(), 1 | 2) =>
        {
            Ok(prepare_query_argument(name, args, ctx, owner)?
                .map_or(SqlValue::Null, SqlValue::Text))
        }
        TypedExprKind::BinaryOp {
            op: crate::ast::expr::BinaryOp::StringConcat,
            left,
            right,
        } if matches!(left.resolved_type, crate::planner::ResolvedType::Text)
            && matches!(right.resolved_type, crate::planner::ResolvedType::Text) =>
        {
            with_text_arg("concatenation", left, ctx, |left| {
                with_text_arg("concatenation", right, ctx, |right| {
                    let (Some(left), Some(right)) = (left, right) else {
                        return Ok(SqlValue::Null);
                    };
                    let len = left.len() + right.len();
                    owner.borrow_mut().try_reserve(len as u64)?;
                    let mut out = String::with_capacity(len);
                    out.push_str(left);
                    out.push_str(right);
                    Ok(SqlValue::Text(out))
                })
            })
        }
        _ => {
            let value = super::evaluate(expr, ctx)?;
            owner
                .borrow_mut()
                .try_reserve(value.owned_heap_bytes() as u64)?;
            Ok(value)
        }
    }
}

fn is_query_constructor(name: &str) -> bool {
    ["to_tsquery", "plainto_tsquery", "websearch_to_tsquery"]
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate))
}

fn prepare_query_argument(
    name: &str,
    args: &[crate::planner::typed_expr::TypedExpr],
    ctx: &super::EvalContext<'_>,
    owner: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
) -> Result<Option<String>> {
    let plain = name.eq_ignore_ascii_case("plainto_tsquery");
    let web = name.eq_ignore_ascii_case("websearch_to_tsquery");
    let function = if web {
        "WEBSEARCH_TO_TSQUERY"
    } else if plain {
        "PLAINTO_TSQUERY"
    } else {
        "TO_TSQUERY"
    };
    let run = |config: Option<&str>| {
        with_text_arg(function, args.last().unwrap(), ctx, |input| {
            let (Some(config), Some(input)) = (config, input) else {
                return Ok(None);
            };
            let mut budget = owner.borrow_mut();
            if !config.eq_ignore_ascii_case("simple") && !config.eq_ignore_ascii_case("english") {
                let query = if web {
                    fts::websearch_to_tsquery(config, input)
                } else if plain {
                    fts::plainto_tsquery(config, input)
                } else {
                    fts::parse_tsquery(config, input)
                }
                .map_err(|e| invalid(function, e))?;
                let value = fts::format_query(&query);
                budget.try_reserve(value.capacity() as u64)?;
                return Ok(Some(value));
            }
            let parser = if web {
                fts::BuiltinQueryPlan::web(input)
            } else if plain {
                fts::BuiltinQueryPlan::plain(input)
            } else {
                fts::BuiltinQueryPlan::new(input)
            }
            .map_err(|e| invalid(function, e))?;
            let tree = parser.tree_bytes;
            let slots = parser.token_bytes();
            budget.try_reserve(tree + slots)?;
            let query = if web {
                parser.parse_web(config)
            } else if plain {
                parser.parse_plain(config)
            } else {
                parser.parse(config)
            };
            budget.release(slots)?;
            let result = query.map_err(|e| invalid(function, e)).and_then(|query| {
                let len = fts::query_format_len(&query);
                budget.try_reserve(len as u64)?;
                let mut output = String::with_capacity(len);
                fts::write_query(&query, &mut output);
                Ok(Some(output))
            });
            budget.release(tree)?;
            result
        })
    };
    if args.len() == 1 {
        run(Some("simple"))
    } else {
        with_text_arg(function, &args[0], ctx, run)
    }
}

pub(crate) fn with_builtin_query<T>(
    function: &str,
    config: &str,
    input: &str,
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
    use_query: impl FnOnce(&mut crate::executor::memory::CheckedMemoryBudget, &fts::Query) -> Result<T>,
) -> Result<T> {
    let parser = fts::BuiltinQueryPlan::new(input).map_err(|reason| invalid(function, reason))?;
    let tree_bytes = parser.tree_bytes;
    let token_bytes = parser.token_bytes();
    budget.try_reserve(tree_bytes + token_bytes)?;
    let parsed = parser.parse(config);
    budget.release(token_bytes)?;
    let result = parsed
        .map_err(|reason| invalid(function, reason))
        .and_then(|query| use_query(budget, &query));
    budget.release(tree_bytes)?;
    result
}

pub(crate) fn scalar_headline(
    args: &[crate::planner::typed_expr::TypedExpr],
    ctx: &super::EvalContext<'_>,
    owner: &std::cell::RefCell<&mut crate::executor::memory::CheckedMemoryBudget>,
    transfer: bool,
) -> Result<SqlValue> {
    let render = |config: Option<&str>| {
        let [document, query] = &args[args.len() - 2..] else {
            unreachable!()
        };
        with_text_arg("TS_HEADLINE", document, ctx, |document| {
            with_text_arg("TS_HEADLINE", query, ctx, |query| {
                let (Some(config), Some(document), Some(query)) = (config, document, query) else {
                    return Ok(SqlValue::Null);
                };
                if !config.eq_ignore_ascii_case("simple") && !config.eq_ignore_ascii_case("english")
                {
                    let query =
                        fts::parse_tsquery(config, query).map_err(|e| invalid("TS_HEADLINE", e))?;
                    let output = fts::headline(config, document, &query)
                        .map_err(|e| invalid("TS_HEADLINE", e))?;
                    if transfer {
                        owner.borrow_mut().try_reserve(output.capacity() as u64)?;
                    }
                    return Ok(SqlValue::Text(output));
                }
                with_builtin_query(
                    "TS_HEADLINE",
                    config,
                    query,
                    &mut owner.borrow_mut(),
                    |budget, tree| {
                        let output = crate::executor::query::admitted_headline(
                            budget, config, document, tree,
                        )
                        .map_err(|err| match err {
                            ExecutorError::InvalidOperation { reason, .. } => {
                                invalid("TS_HEADLINE", reason)
                            }
                            other => other,
                        })?;
                        if !transfer {
                            budget.release(output.capacity() as u64)?;
                        }
                        Ok(SqlValue::Text(output))
                    },
                )
            })
        })
    };
    if args.len() == 2 {
        render(Some("simple"))
    } else {
        with_text_arg("TS_HEADLINE", &args[0], ctx, render)
    }
}

fn admitted_score(
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
    plan: fts::BuiltinTokenPlan<'_>,
    query: &fts::Query,
    vector_function: Option<&str>,
) -> Result<Option<f64>> {
    let scratch = plan.match_scratch_bytes(query);
    let token_bytes = plan.bytes();
    let bytes = token_bytes + scratch as u64;
    budget.try_reserve(bytes)?;
    let score = {
        let mut tokens = plan.allocate();
        let validation = if vector_function.is_some() {
            fts::validate_builtin_vector_size(&mut tokens, token_bytes)
        } else {
            Ok(())
        };
        validation.map(|()| fts::builtin_score(&tokens, query, &mut vec![0; scratch]))
    };
    budget.release(bytes)?;
    score.map_err(|reason| invalid(vector_function.unwrap_or("FTS_SEARCH"), reason))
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
        admitted_score(budget, plan, query, None)?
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
