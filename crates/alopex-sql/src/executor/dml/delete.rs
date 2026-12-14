#![allow(clippy::while_let_on_iterator)]

use alopex_core::kv::KVStore;

use crate::ast::ddl::IndexMethod;
use crate::catalog::{Catalog, IndexMetadata, TableMetadata};
use crate::executor::Row;
use crate::executor::fts_bridge::FtsBridge;
use crate::executor::hnsw_bridge::HnswBridge;
use crate::executor::query::statement_subqueries::DmlSubqueries;
use crate::executor::query::subquery::contains_subquery;
use crate::executor::query::{project_row_values, projected_columns};
use crate::executor::{ConstraintViolation, ExecutionResult, ExecutorError, Result};
use crate::planner::typed_expr::Projection;
use crate::planner::typed_expr::TypedExpr;
use crate::storage::{SqlTxn, SqlValue, StorageError};

/// Execute DELETE statements.
#[allow(dead_code)]
pub fn execute_delete<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    table_name: &str,
    filter: Option<TypedExpr>,
) -> Result<ExecutionResult> {
    execute_delete_with_returning(txn, catalog, table_name, filter, None, None)
}

pub fn execute_delete_with_returning<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    table_name: &str,
    filter: Option<TypedExpr>,
    _join_source: Option<crate::planner::JoinedDmlSource>,
    returning: Option<Projection>,
) -> Result<ExecutionResult> {
    let table = catalog
        .get_table(table_name)
        .cloned()
        .ok_or_else(|| ExecutorError::TableNotFound(table_name.to_string()))?;
    super::reject_columnar_dml(&table, "DELETE")?;
    let mut rows_affected = 0u64;
    let mut deleted_rows: Vec<(u64, Vec<SqlValue>)> = Vec::new();
    let mut next_row_id = Some(0u64);
    let mut primary_key_rows = match filter.as_ref() {
        Some(predicate) => super::lookup_primary_key_equality(txn, catalog, &table, predicate)?,
        None => None,
    };
    let primary_key_lookup = primary_key_rows.is_some();
    const BATCH: usize = 512;
    let mut staged = (_join_source.is_some() || filter.as_ref().is_some_and(contains_subquery))
        .then(|| super::statement_spool::StatementSpool::new(txn.memory_policy()));
    let subqueries = DmlSubqueries::new(
        txn,
        catalog,
        filter.iter().chain(
            _join_source
                .iter()
                .filter_map(|source| source.condition.as_ref()),
        ),
    );

    while let Some(start_row_id) = next_row_id {
        let batch = if primary_key_lookup {
            primary_key_rows
                .take()
                .unwrap_or_default()
                .into_iter()
                .map(|row| (row.row_id, row.values))
                .collect()
        } else {
            fetch_batch(txn, &table, start_row_id, BATCH)?
        };

        if batch.is_empty() {
            break;
        }

        let mut deletes = Vec::new();

        for (row_id, row) in batch {
            next_row_id = row_id.checked_add(1);
            let joined = if let Some(source) = &_join_source {
                let source_table = catalog
                    .get_table(&source.table)
                    .ok_or_else(|| ExecutorError::TableNotFound(source.table.clone()))?;
                find_join_row(
                    txn,
                    catalog,
                    &subqueries,
                    source_table,
                    source.condition.as_ref(),
                    row_id,
                    &row,
                )?
            } else {
                None
            };
            if _join_source.is_some() && joined.is_none() {
                continue;
            }
            let eval_row = joined.as_ref().map_or_else(
                || row.clone(),
                |source| {
                    let mut values = row.clone();
                    values.extend(source.clone());
                    values
                },
            );
            if !predicate_matches(txn, catalog, &subqueries, &filter, row_id, &eval_row)? {
                continue;
            }

            deletes.push((row_id, row));
        }

        if deletes.is_empty() {
            continue;
        }

        if let Some(spool) = &mut staged {
            for deletion in deletes {
                spool.push(&deletion)?;
            }
            continue;
        }
        apply_validated_deletes(txn, catalog, &table, &deletes)?;

        rows_affected += deletes.len() as u64;
        if returning.is_some() {
            deleted_rows.extend(deletes);
        }
    }

    subqueries.finish()?;
    if let Some(spool) = staged {
        let mut deletes = Vec::with_capacity(BATCH);
        let mut apply = |deletes: &mut Vec<(u64, Vec<SqlValue>)>| -> Result<()> {
            apply_validated_deletes(txn, catalog, &table, deletes)?;
            rows_affected += deletes.len() as u64;
            if returning.is_some() {
                deleted_rows.append(deletes);
            } else {
                deletes.clear();
            }
            Ok(())
        };
        spool.replay(|deletion| {
            deletes.push(deletion);
            if deletes.len() == BATCH {
                apply(&mut deletes)?;
            }
            Ok(())
        })?;
        if !deletes.is_empty() {
            apply(&mut deletes)?;
        }
    }

    if let Some(projection) = returning {
        let columns = projected_columns(&projection, &table.columns)?;
        let rows = deleted_rows
            .iter()
            .map(|(row_id, values)| {
                project_row_values(
                    &Row::new(*row_id, values.clone()),
                    &projection,
                    &table.columns,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ExecutionResult::Query(crate::executor::QueryResult::new(
            columns, rows,
        )))
    } else {
        Ok(ExecutionResult::RowsAffected(rows_affected))
    }
}

fn apply_validated_deletes<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()> {
    for (_, row) in deletes {
        super::constraints::apply_parent_delete::<S, C, T>(txn, catalog, table, row, 0)?;
    }
    apply_deletes(txn, catalog, table, deletes)
}

fn find_join_row<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    subqueries: &DmlSubqueries<'_>,
    source: &TableMetadata,
    condition: Option<&TypedExpr>,
    target_row_id: u64,
    target: &[SqlValue],
) -> Result<Option<Vec<SqlValue>>> {
    let mut start = 0;
    loop {
        // Release the storage iterator's transaction borrow before subquery evaluation.
        let batch = fetch_batch(txn, source, start, 512)?;
        let Some((last_row_id, _)) = batch.last() else {
            return Ok(None);
        };
        let next = last_row_id.checked_add(1);
        for (_, source_row) in batch {
            let mut joined = target.to_vec();
            joined.extend_from_slice(&source_row);
            let matches_condition = match condition {
                None => true,
                Some(expr) => matches!(
                    subqueries.evaluate(txn, catalog, expr, &Row::new(target_row_id, joined))?,
                    SqlValue::Boolean(true)
                ),
            };
            if matches_condition {
                return Ok(Some(source_row));
            }
        }
        let Some(next) = next else {
            return Ok(None);
        };
        start = next;
    }
}

pub(super) fn apply_deletes<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    let indexes: Vec<IndexMetadata> = catalog
        .get_indexes_for_table(&table.name)
        .into_iter()
        .cloned()
        .collect();
    let (hnsw, indexes): (Vec<_>, Vec<_>) = indexes
        .into_iter()
        .partition(|index| matches!(index.method, Some(IndexMethod::Hnsw)));
    let (fts, btree): (Vec<_>, Vec<_>) = indexes
        .into_iter()
        .partition(|index| matches!(index.method, Some(IndexMethod::Fts)));
    remove_indexes_batch(txn, &btree, deletes)?;
    remove_fts_indexes(txn, &fts, deletes)?;
    remove_hnsw_indexes(txn, &hnsw, deletes)?;
    delete_rows(txn, table, deletes)
}

pub(super) fn remove_fts_indexes<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    indexes: &[IndexMetadata],
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        for (row_id, row) in deletes {
            FtsBridge::on_delete(txn, index, *row_id, row)?;
        }
    }
    Ok(())
}

fn fetch_batch<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    table: &TableMetadata,
    start_row_id: u64,
    batch_size: usize,
) -> Result<Vec<(u64, Vec<SqlValue>)>> {
    let mut batch = Vec::with_capacity(batch_size);
    let mut table_storage = txn.table_storage(table);
    let mut iter = table_storage.range_scan(start_row_id, u64::MAX)?;
    for _ in 0..batch_size {
        if let Some(res) = iter.next() {
            let (row_id, row) = res?;
            batch.push((row_id, row));
        } else {
            break;
        }
    }
    Ok(batch)
}

fn predicate_matches<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    subqueries: &DmlSubqueries<'_>,
    filter: &Option<TypedExpr>,
    row_id: u64,
    row: &[SqlValue],
) -> Result<bool> {
    if let Some(expr) = filter {
        let value = subqueries.evaluate(txn, catalog, expr, &Row::new(row_id, row.to_vec()))?;
        Ok(matches!(value, SqlValue::Boolean(true)))
    } else {
        Ok(true)
    }
}

fn map_storage_error(table: &crate::catalog::TableMetadata, err: StorageError) -> ExecutorError {
    match err {
        StorageError::NullConstraintViolation { column } => {
            ConstraintViolation::NotNull { column }.into()
        }
        StorageError::PrimaryKeyViolation { .. } => ConstraintViolation::PrimaryKey {
            columns: table.primary_key.clone().unwrap_or_default(),
            value: None,
        }
        .into(),
        StorageError::TransactionConflict => ExecutorError::TransactionConflict,
        other => ExecutorError::Storage(other),
    }
}

fn map_index_error(index: &IndexMetadata, err: StorageError) -> ExecutorError {
    match err {
        StorageError::UniqueViolation { .. } => {
            if index.name.starts_with("__pk_") {
                ConstraintViolation::PrimaryKey {
                    columns: index.columns.clone(),
                    value: None,
                }
                .into()
            } else {
                ConstraintViolation::Unique {
                    index_name: index.name.clone(),
                    columns: index.columns.clone(),
                    value: None,
                }
                .into()
            }
        }
        StorageError::NullConstraintViolation { column } => {
            ConstraintViolation::NotNull { column }.into()
        }
        StorageError::TransactionConflict => ExecutorError::TransactionConflict,
        other => ExecutorError::Storage(other),
    }
}

fn should_skip_unique_index_for_null(index: &IndexMetadata, row: &[SqlValue]) -> bool {
    index.unique
        && index
            .column_indices
            .iter()
            .any(|&idx| row.get(idx).is_none_or(SqlValue::is_null))
}

pub(super) fn remove_indexes_batch<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    indexes: &[IndexMetadata],
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        let mut storage =
            txn.index_storage(index.index_id, index.unique, index.column_indices.clone());
        for (row_id, row) in deletes {
            if should_skip_unique_index_for_null(index, row) {
                continue;
            }
            storage
                .delete(row, *row_id)
                .map_err(|e| map_index_error(index, e))?;
        }
    }
    Ok(())
}

fn remove_hnsw_indexes<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    indexes: &[IndexMetadata],
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        for (row_id, _) in deletes {
            HnswBridge::on_delete(txn, index, *row_id)?;
        }
    }
    Ok(())
}

pub(super) fn delete_rows<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    table: &TableMetadata,
    deletes: &[(u64, Vec<SqlValue>)],
) -> Result<()> {
    let mut table_storage = txn.table_storage(table);
    for (row_id, _) in deletes {
        table_storage
            .delete(*row_id)
            .map_err(|e| map_storage_error(table, e))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Span;
    use crate::catalog::{ColumnMetadata, MemoryCatalog};
    use crate::executor::ddl::create_table::execute_create_table;
    use crate::planner::typed_expr::TypedExprKind;
    use crate::planner::types::ResolvedType;
    use crate::storage::TxnBridge;
    use alopex_core::kv::memory::MemoryKV;
    use std::sync::Arc;

    fn bridge() -> (TxnBridge<MemoryKV>, MemoryCatalog) {
        (
            TxnBridge::new(Arc::new(MemoryKV::new())),
            MemoryCatalog::new(),
        )
    }

    fn literal(kind: TypedExprKind, ty: ResolvedType) -> TypedExpr {
        TypedExpr {
            kind,
            resolved_type: ty,
            span: Span::default(),
        }
    }

    #[test]
    fn delete_removes_rows_and_indexes() {
        let (bridge, mut catalog) = bridge();
        let table = crate::catalog::TableMetadata::new(
            "users",
            vec![
                ColumnMetadata::new("id", ResolvedType::Integer).with_primary_key(true),
                ColumnMetadata::new("name", ResolvedType::Text),
            ],
        )
        .with_primary_key(vec!["id".into()]);

        // DDL setup
        let mut ddl_txn = bridge.begin_write().unwrap();
        execute_create_table(&mut ddl_txn, &mut catalog, table.clone(), vec![], false).unwrap();
        ddl_txn.commit().unwrap();

        let stored_table = catalog.get_table("users").unwrap().clone();

        // Insert two rows
        {
            let mut txn = bridge.begin_write().unwrap();
            crate::executor::dml::insert::execute_insert(
                &mut txn,
                &catalog,
                "users",
                vec!["id".into(), "name".into()],
                vec![
                    vec![
                        literal(
                            TypedExprKind::Literal(crate::ast::expr::Literal::Number("1".into())),
                            ResolvedType::Integer,
                        ),
                        literal(
                            TypedExprKind::Literal(crate::ast::expr::Literal::String(
                                "alice".into(),
                            )),
                            ResolvedType::Text,
                        ),
                    ],
                    vec![
                        literal(
                            TypedExprKind::Literal(crate::ast::expr::Literal::Number("2".into())),
                            ResolvedType::Integer,
                        ),
                        literal(
                            TypedExprKind::Literal(crate::ast::expr::Literal::String("bob".into())),
                            ResolvedType::Text,
                        ),
                    ],
                ],
            )
            .unwrap();
            txn.commit().unwrap();
        }

        // Delete row with id = 1
        let mut txn = bridge.begin_write().unwrap();
        let predicate = TypedExpr {
            kind: TypedExprKind::BinaryOp {
                left: Box::new(TypedExpr {
                    kind: TypedExprKind::ColumnRef {
                        table: "users".into(),
                        column: "id".into(),
                        column_index: 0,
                    },
                    resolved_type: ResolvedType::Integer,
                    span: Span::default(),
                }),
                op: crate::ast::expr::BinaryOp::Eq,
                right: Box::new(literal(
                    TypedExprKind::Literal(crate::ast::expr::Literal::Number("1".into())),
                    ResolvedType::Integer,
                )),
            },
            resolved_type: ResolvedType::Boolean,
            span: Span::default(),
        };
        let result = execute_delete(&mut txn, &catalog, "users", Some(predicate)).unwrap();
        assert!(matches!(result, ExecutionResult::RowsAffected(1)));

        {
            let mut table_storage = txn.table_storage(&stored_table);
            assert!(
                table_storage
                    .get(crate::catalog::int_pk_handle(&SqlValue::Integer(1)).unwrap())
                    .unwrap()
                    .is_none()
            );
            assert!(
                table_storage
                    .get(crate::catalog::int_pk_handle(&SqlValue::Integer(2)).unwrap())
                    .unwrap()
                    .is_some()
            );
        }
        txn.commit().unwrap();
    }
}
