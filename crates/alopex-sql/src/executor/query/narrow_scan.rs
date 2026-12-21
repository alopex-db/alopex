//! Row-store scans that only need a boolean column test.
//!
//! `COUNT(*)` and a projection of plain columns do not need a decoded
//! `SqlValue` for every unselected field. The storage bytes stay unchanged.

use alopex_core::kv::KVStore;

use super::iterator::VecIterator;
use crate::ast::expr::{BinaryOp, Literal};
use crate::catalog::{Catalog, ColumnMetadata, StorageType};
use crate::executor::{Result, Row};
use crate::planner::logical_plan::LogicalPlan;
use crate::planner::typed_expr::{Projection, TypedExpr, TypedExprKind};
use crate::planner::{AggregateExpr, AggregateFunction, ResolvedType};
use crate::storage::{SqlTxn, SqlValue};

use super::Pipeline;

pub(super) fn try_count_star<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    input: &LogicalPlan,
    group_keys: &[TypedExpr],
    aggregates: &[AggregateExpr],
    having: Option<&TypedExpr>,
    grouped: bool,
) -> Result<Option<Box<dyn super::RowIterator + 'static>>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    if grouped || having.is_some() || !group_keys.is_empty() {
        return Ok(None);
    }
    let [aggregate] = aggregates else {
        return Ok(None);
    };
    if !matches!(aggregate.function, AggregateFunction::Count)
        || aggregate.arg.is_some()
        || aggregate.distinct
        || aggregate.filter.is_some()
        || !aggregate.extra_args.is_empty()
        || !aggregate.order_by.is_empty()
    {
        return Ok(None);
    }
    let Some(scan) = boolean_scan(catalog, input)? else {
        return Ok(None);
    };
    let mut storage = txn.table_storage(scan.table);
    let count = storage.count_where_boolean(scan.filter)?;
    let schema = vec![ColumnMetadata::new("count_0", ResolvedType::BigInt)];
    let rows = vec![Row::new(0, vec![SqlValue::BigInt(count)])];
    Ok(Some(Box::new(VecIterator::new(rows, schema))))
}

pub(super) fn try_boolean_projection<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    input: &LogicalPlan,
    projection: &Projection,
) -> Result<Option<Pipeline<'static>>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    let Some(scan) = boolean_scan(catalog, input)? else {
        return Ok(None);
    };
    let Some(filter) = scan.filter else {
        return Ok(None);
    };
    project_matching_columns(txn, scan.table, filter, projection)
}

/// A base-table `SELECT` keeps its column list on the scan and puts `WHERE`
/// on the parent filter. That shape has no `Project` node.
pub(super) fn try_row_filter_projection<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &str,
    predicate: &TypedExpr,
    projection: &Projection,
) -> Result<Option<Pipeline<'static>>>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    let Some(table_meta) = catalog.get_table(table) else {
        return Ok(None);
    };
    if table_meta.storage_options.storage_type != StorageType::Row {
        return Ok(None);
    }
    if table_meta
        .columns
        .iter()
        .any(|column| matches!(column.data_type, ResolvedType::Json))
    {
        return Ok(None);
    }
    let Some(filter) = boolean_equality(table_meta, predicate) else {
        return Ok(None);
    };
    project_matching_columns(txn, table_meta, filter, projection)
}

fn project_matching_columns<'txn, S, T>(
    txn: &mut T,
    table_meta: &crate::catalog::TableMetadata,
    filter: (usize, bool),
    projection: &Projection,
) -> Result<Option<Pipeline<'static>>>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    let Projection::Columns(columns) = projection else {
        return Ok(None);
    };
    if columns.is_empty() || super::projection_contains_subquery(projection) {
        return Ok(None);
    }
    let mut ordinals = Vec::with_capacity(columns.len());
    let mut schema = Vec::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        let TypedExprKind::ColumnRef {
            table,
            column_index,
            ..
        } = &column.expr.kind
        else {
            return Ok(None);
        };
        if table != &table_meta.name || *column_index >= table_meta.columns.len() {
            return Ok(None);
        }
        ordinals.push(*column_index);
        schema.push(ColumnMetadata::new(
            super::column_name_from_projection(column, index),
            column.expr.resolved_type.clone(),
        ));
    }
    let mut storage = txn.table_storage(table_meta);
    let collected = storage.collect_where_boolean(filter.0, filter.1, &ordinals)?;
    let rows = collected
        .into_iter()
        .map(|(row_id, values)| Row::new(row_id, values))
        .collect();
    let names = schema.iter().map(|column| column.name.clone()).collect();
    Ok(Some((
        Box::new(VecIterator::new(rows, schema.clone())),
        Projection::All(names),
        schema,
    )))
}

struct BooleanScan<'a> {
    table: &'a crate::catalog::TableMetadata,
    filter: Option<(usize, bool)>,
}

fn boolean_scan<'a, C: Catalog + ?Sized>(
    catalog: &'a C,
    input: &LogicalPlan,
) -> Result<Option<BooleanScan<'a>>> {
    let (scan, predicate) = match input {
        LogicalPlan::Scan { table, .. } => (table.as_str(), None),
        LogicalPlan::Filter { input, predicate }
            if matches!(input.as_ref(), LogicalPlan::Scan { .. }) =>
        {
            let LogicalPlan::Scan { table, .. } = input.as_ref() else {
                return Ok(None);
            };
            (table.as_str(), Some(predicate))
        }
        _ => return Ok(None),
    };
    let Some(table_meta) = catalog.get_table(scan) else {
        return Ok(None);
    };
    if table_meta.storage_options.storage_type != StorageType::Row {
        return Ok(None);
    }
    if table_meta
        .columns
        .iter()
        .any(|column| matches!(column.data_type, ResolvedType::Json))
    {
        return Ok(None);
    }
    let filter = match predicate {
        None => None,
        Some(predicate) => {
            let Some(filter) = boolean_equality(table_meta, predicate) else {
                return Ok(None);
            };
            Some(filter)
        }
    };
    Ok(Some(BooleanScan {
        table: table_meta,
        filter,
    }))
}

fn boolean_equality(
    table: &crate::catalog::TableMetadata,
    predicate: &TypedExpr,
) -> Option<(usize, bool)> {
    let TypedExprKind::BinaryOp { left, op, right } = &predicate.kind else {
        return None;
    };
    if *op != BinaryOp::Eq {
        return None;
    }
    let (column_index, literal) = match (&left.kind, &right.kind) {
        (
            TypedExprKind::ColumnRef {
                table: column_table,
                column_index,
                ..
            },
            TypedExprKind::Literal(literal),
        ) if column_table == &table.name => (*column_index, literal),
        (
            TypedExprKind::Literal(literal),
            TypedExprKind::ColumnRef {
                table: column_table,
                column_index,
                ..
            },
        ) if column_table == &table.name => (*column_index, literal),
        _ => return None,
    };
    let column = table.columns.get(column_index)?;
    if column.data_type != ResolvedType::Boolean {
        return None;
    }
    match literal {
        Literal::Boolean(value) => Some((column_index, *value)),
        _ => None,
    }
}
