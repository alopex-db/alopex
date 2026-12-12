use alopex_core::kv::{KVStore, RuntimeStats};

use crate::ast::dml::LITERAL_TABLE;
use crate::ast::expr::Literal;
use crate::executor::ddl::sequence;
use crate::executor::{ColumnInfo, ExecutionResult, ExecutorError, QueryResult, Result};
use crate::planner::ResolvedType;
use crate::planner::logical_plan::LogicalPlan;
use crate::planner::typed_expr::{Projection, TypedExpr, TypedExprKind};
use crate::storage::{SqlTxn, SqlValue, TxnBridge};

/// PRAGMA cache sizes are expressed in 4096-byte pages.
const CACHE_PAGE_SIZE: usize = 4096;

pub(crate) fn try_execute<S: KVStore>(
    bridge: &TxnBridge<S>,
    plan: &LogicalPlan,
) -> Result<Option<ExecutionResult>> {
    let Some(call) = direct_call(plan, false) else {
        return Ok(None);
    };
    let result = if call.empty {
        call.result(None)
    } else if call.sequence.is_some() {
        let mut txn = bridge.begin_write().map_err(ExecutorError::from)?;
        let result = call.execute_sequence(&mut txn)?;
        txn.commit().map_err(ExecutorError::from)?;
        result
    } else {
        let value = match call.name {
            "memory_stats" => memory_stats(bridge)?,
            "io_stats" => io_stats(bridge)?,
            "clear_cache" => SqlValue::BigInt(bridge.clear_cache()? as i64),
            _ => unreachable!("direct_call validated the system function"),
        };
        call.result(Some(value))
    };
    Ok(Some(ExecutionResult::Query(result)))
}

/// Evaluate a standalone sequence call using the caller's transaction.
pub(crate) fn execute_sequence<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    plan: &LogicalPlan,
) -> Result<Option<QueryResult>> {
    let Some(call) = direct_call(plan, false) else {
        return Ok(None);
    };
    if call.empty {
        return Ok(Some(call.result(None)));
    }
    if call.sequence.is_some() {
        return call.execute_sequence(txn).map(Some);
    }
    Ok(None)
}

struct DirectCall<'a> {
    name: &'a str,
    sequence: Option<&'a str>,
    alias: Option<&'a str>,
    return_type: &'a ResolvedType,
    empty: bool,
}

impl DirectCall<'_> {
    fn result(&self, value: Option<SqlValue>) -> QueryResult {
        QueryResult::new(
            vec![ColumnInfo::new(
                self.alias.unwrap_or(self.name),
                self.return_type.clone(),
            )],
            value.into_iter().map(|value| vec![value]).collect(),
        )
    }

    fn execute_sequence<'txn, S: KVStore + 'txn>(
        &self,
        txn: &mut impl SqlTxn<'txn, S>,
    ) -> Result<QueryResult> {
        let sequence_name = self.sequence.expect("validated sequence call");
        let value = if self.name.eq_ignore_ascii_case("nextval") {
            if txn.mode() != alopex_core::types::TxnMode::ReadWrite {
                return Err(ExecutorError::ReadOnlyTransaction {
                    operation: "nextval".into(),
                });
            }
            sequence::next_value(txn, sequence_name)?
        } else {
            sequence::current_value(txn, sequence_name)?
        };
        Ok(self.result(Some(SqlValue::BigInt(value))))
    }
}

// A projection over a real table may contain zero, one or many rows. Only
// route it directly when a constant predicate or LIMIT 0 proves it empty.
fn direct_call(plan: &LogicalPlan, empty: bool) -> Option<DirectCall<'_>> {
    let (expression, alias) = match plan {
        LogicalPlan::Filter { input, predicate } => {
            let TypedExprKind::Literal(Literal::Boolean(pass)) = predicate.kind else {
                return None;
            };
            return direct_call(input, empty || !pass);
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
            ties: None,
            ..
        } => {
            let mut call = direct_call(input, empty || *limit == Some(0))?;
            // A positive offset can only empty an already validated scalar input.
            call.empty |= offset.unwrap_or(0) > 0;
            return Some(call);
        }
        LogicalPlan::Scan { table, projection } if empty || table == LITERAL_TABLE => {
            let Projection::Columns(columns) = projection else {
                return None;
            };
            let [column] = columns.as_slice() else {
                return None;
            };
            (&column.expr, column.alias.as_deref())
        }
        LogicalPlan::Values { rows, .. } => {
            let [row] = rows.as_slice() else { return None };
            let [expr] = row.as_slice() else { return None };
            (expr, None)
        }
        _ => return None,
    };
    let TypedExprKind::FunctionCall {
        name,
        args,
        distinct: false,
        star: false,
        filter: None,
        order_by,
        over: None,
    } = &expression.kind
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    let name = canonical_store_function(name)?;
    let sequence = match (name, args.as_slice()) {
        (
            "nextval" | "currval",
            [
                TypedExpr {
                    kind: TypedExprKind::Literal(Literal::String(seq)),
                    ..
                },
            ],
        ) => Some(seq.as_str()),
        ("memory_stats" | "io_stats" | "clear_cache", []) => None,
        _ => return None,
    };
    Some(DirectCall {
        name,
        alias,
        sequence,
        empty,
        return_type: &expression.resolved_type,
    })
}

pub(crate) fn canonical_store_function(name: &str) -> Option<&'static str> {
    [
        "nextval",
        "currval",
        "memory_stats",
        "io_stats",
        "clear_cache",
    ]
    .into_iter()
    .find(|supported| name.eq_ignore_ascii_case(supported))
}

pub fn is_store_direct_plan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Explain {
            analyze: true,
            input,
            ..
        } => is_store_direct_plan(input),
        _ => direct_call(plan, false).is_some(),
    }
}

fn memory_stats<S: KVStore>(bridge: &TxnBridge<S>) -> Result<SqlValue> {
    let Some(RuntimeStats::Memory(stats)) = bridge.runtime_stats() else {
        return Ok(SqlValue::Null);
    };
    Ok(SqlValue::Text(format!(
        "{{\"total_bytes\":{},\"kv_bytes\":{},\"index_bytes\":{}}}",
        stats.total_bytes, stats.kv_bytes, stats.index_bytes
    )))
}

fn io_stats<S: KVStore>(bridge: &TxnBridge<S>) -> Result<SqlValue> {
    let Some(RuntimeStats::Lsm(stats)) = bridge.runtime_stats() else {
        return Ok(SqlValue::Null);
    };
    Ok(SqlValue::Text(format!(
        "{{\"wal_write_bytes\":{},\"sstable_read_bytes\":{},\"buffer_pool_hit_rate\":{},\"buffer_pool_size_bytes\":{},\"memtable_size_bytes\":{},\"compaction_bytes_written\":{}}}",
        stats.wal_write_bytes,
        stats.sstable_read_bytes,
        stats.buffer_pool_hit_rate,
        stats.buffer_pool_size_bytes,
        stats.memtable_size_bytes,
        stats.compaction_bytes_written
    )))
}

pub(crate) fn execute_pragma<S: KVStore>(
    bridge: &TxnBridge<S>,
    name: &str,
    value: Option<&crate::ast::PragmaValue>,
) -> Result<ExecutionResult> {
    match name {
        "cache_size" => {
            let Some(crate::ast::PragmaValue::Int(pages)) = value else {
                return Err(ExecutorError::UnsupportedOperation(
                    "cache_size requires an integer page count".to_string(),
                ));
            };
            let pages = usize::try_from(*pages).map_err(|_| {
                ExecutorError::UnsupportedOperation("cache_size is out of range".to_string())
            })?;
            let capacity = pages.checked_mul(CACHE_PAGE_SIZE).ok_or_else(|| {
                ExecutorError::UnsupportedOperation("cache_size is out of range".to_string())
            })?;
            bridge.set_cache_capacity_bytes(capacity)?;
            Ok(ExecutionResult::Success)
        }
        "memory_limit" => {
            let limit = value.map(parse_memory_limit).transpose()?;
            bridge.set_memory_limit_bytes(limit)?;
            Ok(ExecutionResult::Success)
        }
        "io_stats" => {
            let value = io_stats(bridge)?;
            Ok(ExecutionResult::Query(QueryResult::new(
                vec![ColumnInfo::new("io_stats", ResolvedType::Text)],
                vec![vec![value]],
            )))
        }
        _ => Err(ExecutorError::UnsupportedOperation(format!(
            "PRAGMA {name}"
        ))),
    }
}

fn parse_memory_limit(value: &crate::ast::PragmaValue) -> Result<usize> {
    let text = match value {
        crate::ast::PragmaValue::Int(value) => value.to_string(),
        crate::ast::PragmaValue::Text(value) => value.trim().to_ascii_lowercase(),
    };
    let (number, multiplier) = if let Some(value) = text.strip_suffix("kib") {
        (value, 1024usize)
    } else if let Some(value) = text.strip_suffix("mib") {
        (value, 1024usize.pow(2))
    } else if let Some(value) = text.strip_suffix("gib") {
        (value, 1024usize.pow(3))
    } else if let Some(value) = text.strip_suffix("kb") {
        (value, 1000usize)
    } else if let Some(value) = text.strip_suffix("mb") {
        (value, 1000usize.pow(2))
    } else if let Some(value) = text.strip_suffix("gb") {
        (value, 1000usize.pow(3))
    } else {
        (text.as_str(), 1)
    };
    let number = number.trim().parse::<usize>().map_err(|_| {
        ExecutorError::UnsupportedOperation("invalid memory_limit value".to_string())
    })?;
    number.checked_mul(multiplier).ok_or_else(|| {
        ExecutorError::UnsupportedOperation("memory_limit is out of range".to_string())
    })
}
