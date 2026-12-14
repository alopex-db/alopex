#![allow(clippy::while_let_on_iterator)]

use alopex_core::kv::KVStore;

use crate::ast::ddl::IndexMethod;
use crate::catalog::{Catalog, IndexMetadata, StorageType, TableMetadata};
use crate::executor::evaluator::coerce_value;
use crate::executor::fts_bridge::FtsBridge;
use crate::executor::hnsw_bridge::HnswBridge;
use crate::executor::query::columnar_scan::{ColumnarScan, create_columnar_scan_iterator};
use crate::executor::query::statement_subqueries::DmlSubqueries;
use crate::executor::query::subquery::contains_subquery;
use crate::executor::query::{project_row_values, projected_columns};
use crate::executor::{ConstraintViolation, ExecutionResult, ExecutorError, Result};
use crate::executor::{Row, RowIterator};
use crate::planner::typed_expr::Projection;
use crate::planner::typed_expr::{TypedAssignment, TypedExpr};
use crate::planner::types::ResolvedType;
use crate::storage::{SqlTxn, SqlValue, StorageError};

/// Execute UPDATE statements.
#[allow(dead_code)]
pub fn execute_update<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    table_name: &str,
    assignments: Vec<TypedAssignment>,
    filter: Option<TypedExpr>,
) -> Result<ExecutionResult> {
    execute_update_with_returning(txn, catalog, table_name, assignments, filter, None, None)
}

pub fn execute_update_with_returning<
    'txn,
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
>(
    txn: &mut T,
    catalog: &C,
    table_name: &str,
    assignments: Vec<TypedAssignment>,
    filter: Option<TypedExpr>,
    _join_source: Option<crate::planner::JoinedDmlSource>,
    returning: Option<Projection>,
) -> Result<ExecutionResult> {
    let table = catalog
        .get_table(table_name)
        .cloned()
        .ok_or_else(|| ExecutorError::TableNotFound(table_name.to_string()))?;
    super::reject_columnar_dml(&table, "UPDATE")?;
    let mut rows_affected = 0u64;
    let mut updated_rows: Vec<(u64, Vec<SqlValue>)> = Vec::new();
    let mut next_row_id = Some(0u64);
    let mut primary_key_rows = match filter.as_ref() {
        Some(predicate) => super::lookup_primary_key_equality(txn, catalog, &table, predicate)?,
        None => None,
    };
    let primary_key_lookup = primary_key_rows.is_some();
    const BATCH: usize = 512;
    // Subqueries and joined sources can read rows changed by an earlier
    // batch. Evaluate the entire statement before applying those writes.
    // Ordinary row-local UPDATE keeps its existing bounded batch path.
    // A changed primary key moves a row ahead of the scan cursor on tables
    // keyed by it, and a migrating table moves every legacy row it updates,
    // so such statements apply their writes after the scan.
    let moves_rows = table.row_key_migration_pending()
        || table.int_pk_handle_column().is_some_and(|column| {
            assignments
                .iter()
                .any(|assignment| assignment.column_index == column)
        });
    let mut staged = (_join_source.is_some()
        || moves_rows
        || filter.as_ref().is_some_and(contains_subquery)
        || assignments.iter().any(|a| contains_subquery(&a.value)))
    .then(|| super::statement_spool::StatementSpool::new(txn.memory_policy()));
    let subqueries = DmlSubqueries::new(
        txn,
        catalog,
        assignments
            .iter()
            .map(|assignment| &assignment.value)
            .chain(filter.iter())
            .chain(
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

        let mut changes = Vec::new();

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
            let eval_row = joined.as_ref().map_or_else(
                || row.clone(),
                |source| {
                    let mut values = row.clone();
                    values.extend(source.clone());
                    values
                },
            );
            if _join_source.is_some() && joined.is_none() {
                continue;
            }
            if !predicate_matches(txn, catalog, &subqueries, &filter, row_id, &eval_row)? {
                continue;
            }

            let eval_row = Row::new(row_id, eval_row);
            let mut new_row = row.clone();

            for assignment in &assignments {
                let mut value = subqueries.evaluate(txn, catalog, &assignment.value, &eval_row)?;
                let target_type = &table.columns[assignment.column_index].data_type;
                let compatible_vector = matches!(
                    (target_type, &value),
                    (ResolvedType::Vector { dimension, .. }, SqlValue::Vector(values))
                        if *dimension == values.len() as u32
                );
                if !value.is_null() && value.resolved_type() != *target_type && !compatible_vector {
                    value = coerce_value(value, target_type)?;
                }
                enforce_not_null(&table, assignment.column_index, &value)?;
                new_row[assignment.column_index] = value;
            }

            if new_row == row {
                continue;
            }

            super::constraints::validate_row::<S, C, T>(txn, catalog, &table, &new_row, &[])?;

            changes.push((row_id, row, new_row));
        }

        if changes.is_empty() {
            continue;
        }

        if let Some(spool) = &mut staged {
            for change in changes {
                spool.push(&change)?;
            }
            continue;
        }
        apply_validated_changes(txn, catalog, &table, &changes)?;

        rows_affected += changes.len() as u64;
        if returning.is_some() {
            updated_rows.extend(
                changes
                    .into_iter()
                    .map(|(row_id, _, new_row)| (row_id, new_row)),
            );
        }
    }

    subqueries.finish()?;
    if let Some(spool) = staged {
        let mut changes = Vec::with_capacity(BATCH);
        let mut apply = |changes: &mut Vec<(u64, Vec<SqlValue>, Vec<SqlValue>)>| -> Result<()> {
            apply_validated_changes(txn, catalog, &table, changes)?;
            rows_affected += changes.len() as u64;
            if returning.is_some() {
                updated_rows.extend(changes.drain(..).map(|(id, _, row)| (id, row)));
            } else {
                changes.clear();
            }
            Ok(())
        };
        spool.replay(|change| {
            changes.push(change);
            if changes.len() == BATCH {
                apply(&mut changes)?;
            }
            Ok(())
        })?;
        if !changes.is_empty() {
            apply(&mut changes)?;
        }
    }

    if let Some(projection) = returning {
        let columns = projected_columns(&projection, &table.columns)?;
        let rows = updated_rows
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

fn apply_validated_changes<'txn, S: KVStore + 'txn, C: Catalog + ?Sized, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()> {
    for (_, old_row, new_row) in changes {
        super::constraints::apply_parent_update::<S, C, T>(
            txn, catalog, table, old_row, new_row, 0,
        )?;
    }
    apply_changes(txn, catalog, table, changes)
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
    if source.storage_options.storage_type == StorageType::Columnar {
        let scan = ColumnarScan::new(
            source.table_id,
            (0..source.column_count()).collect(),
            None,
            None,
        );
        // Construction releases the transaction borrow before subquery evaluation.
        // The iterator preloads encoded segments, not all decoded rows.
        let mut iterator = create_columnar_scan_iterator(txn, source, &scan)?;
        while let Some(row) = iterator.next_row() {
            let source_row = row?.values;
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
        return Ok(None);
    }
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

pub(super) fn apply_changes<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    // Rows placed by their primary key move when they are not under it:
    // after a primary-key change, and on a table still migrating, any row
    // not yet moved. Remove the old row and its index entries, then insert
    // at the primary-key key.
    let moved = |(row_id, _, new_row): &&(u64, Vec<SqlValue>, Vec<SqlValue>)| {
        table
            .row_placement_handle(new_row)
            .is_some_and(|handle| handle != *row_id)
    };
    let owned_changes;
    let changes = if changes.iter().any(|change| moved(&change)) {
        let (moves, in_place): (Vec<_>, Vec<_>) = changes.iter().partition(|change| moved(change));
        let deletes: Vec<(u64, Vec<SqlValue>)> = moves
            .iter()
            .map(|(row_id, old_row, _)| (*row_id, old_row.clone()))
            .collect();
        super::delete::apply_deletes(txn, catalog, table, &deletes)?;
        let targets: Vec<u64> = moves
            .iter()
            .filter_map(|(_, _, new_row)| table.row_placement_handle(new_row))
            .collect();
        super::row_key_migration::clear_handle_slots(txn, catalog, table, &targets)?;
        let inserts: Vec<(u64, Vec<SqlValue>)> = moves
            .iter()
            .map(|(_, _, new_row)| {
                (
                    table
                        .row_placement_handle(new_row)
                        .expect("moved rows have a handle"),
                    new_row.clone(),
                )
            })
            .collect();
        super::insert::apply_inserts(txn, catalog, table, &inserts)?;
        owned_changes = in_place.into_iter().cloned().collect::<Vec<_>>();
        &owned_changes[..]
    } else {
        changes
    };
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
    update_indexes_batch(txn, &btree, changes)?;
    update_fts_indexes(txn, &fts, changes)?;
    update_hnsw_indexes(txn, table, &hnsw, changes)?;
    apply_table_updates(txn, table, changes)
}

fn update_fts_indexes<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    indexes: &[IndexMetadata],
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        for (row_id, old_row, new_row) in changes {
            FtsBridge::on_update(txn, index, *row_id, old_row, new_row)?;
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

fn enforce_not_null(table: &TableMetadata, column_index: usize, value: &SqlValue) -> Result<()> {
    let column = table
        .columns
        .get(column_index)
        .ok_or_else(|| ExecutorError::ColumnNotFound(format!("index {}", column_index)))?;
    if (column.not_null || column.primary_key) && value.is_null() {
        return Err(ConstraintViolation::NotNull {
            column: column.name.clone(),
        }
        .into());
    }
    Ok(())
}

fn map_storage_error(table: &TableMetadata, err: StorageError) -> ExecutorError {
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

fn map_index_error(index: &IndexMetadata, row: &[SqlValue], err: StorageError) -> ExecutorError {
    match err {
        StorageError::UniqueViolation { .. } => {
            if index.name.starts_with("__pk_") {
                ConstraintViolation::PrimaryKey {
                    columns: index.columns.clone(),
                    value: Some(format!(
                        "{:?}",
                        index
                            .column_indices
                            .iter()
                            .map(|&column| &row[column])
                            .collect::<Vec<_>>()
                    )),
                }
                .into()
            } else {
                ConstraintViolation::Unique {
                    index_name: index.name.clone(),
                    columns: index.columns.clone(),
                    value: Some(format!(
                        "{:?}",
                        index
                            .column_indices
                            .iter()
                            .map(|&column| &row[column])
                            .collect::<Vec<_>>()
                    )),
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

fn update_indexes_batch<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    indexes: &[IndexMetadata],
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        let mut storage =
            txn.index_storage(index.index_id, index.unique, index.column_indices.clone());
        for (row_id, old_row, new_row) in changes {
            let old_skip = should_skip_unique_index_for_null(index, old_row);
            let new_skip = should_skip_unique_index_for_null(index, new_row);
            let changed = index
                .column_indices
                .iter()
                .any(|&idx| old_row[idx] != new_row[idx]);

            if !changed && old_skip == new_skip {
                continue;
            }

            if !old_skip {
                storage
                    .delete(old_row, *row_id)
                    .map_err(|e| map_index_error(index, old_row, e))?;
            }
            if !new_skip {
                storage
                    .insert(new_row, *row_id)
                    .map_err(|e| map_index_error(index, new_row, e))?;
            }
        }
    }
    Ok(())
}

fn apply_table_updates<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    table: &TableMetadata,
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()> {
    let mut table_storage = txn.table_storage(table);
    for (row_id, _, new_row) in changes {
        table_storage
            .update(*row_id, new_row)
            .map_err(|e| map_storage_error(table, e))?;
    }
    Ok(())
}

fn update_hnsw_indexes<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    table: &TableMetadata,
    indexes: &[IndexMetadata],
    changes: &[(u64, Vec<SqlValue>, Vec<SqlValue>)],
) -> Result<()> {
    for index in indexes {
        for (row_id, old_row, new_row) in changes {
            HnswBridge::on_update(txn, table, index, *row_id, old_row, new_row)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Span;
    use crate::catalog::{ColumnMetadata, MemoryCatalog};
    use crate::executor::ddl::create_index::execute_create_index;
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
    fn update_modifies_rows_and_indexes() {
        let (bridge, mut catalog) = bridge();
        let table = TableMetadata::new(
            "users",
            vec![
                ColumnMetadata::new("id", ResolvedType::Integer).with_primary_key(true),
                ColumnMetadata::new("name", ResolvedType::Text),
            ],
        )
        .with_primary_key(vec!["id".into()]);

        // DDL setup: table + pk index
        let mut ddl_txn = bridge.begin_write().unwrap();
        execute_create_table(&mut ddl_txn, &mut catalog, table.clone(), vec![], false).unwrap();
        ddl_txn.commit().unwrap();

        let stored_table = catalog.get_table("users").unwrap().clone();
        {
            let mut write_txn = bridge.begin_write().unwrap();
            // Insert initial row
            crate::executor::dml::insert::execute_insert(
                &mut write_txn,
                &catalog,
                "users",
                vec!["id".into(), "name".into()],
                vec![vec![
                    literal(
                        TypedExprKind::Literal(crate::ast::expr::Literal::Number("1".into())),
                        ResolvedType::Integer,
                    ),
                    literal(
                        TypedExprKind::Literal(crate::ast::expr::Literal::String("alice".into())),
                        ResolvedType::Text,
                    ),
                ]],
            )
            .unwrap();
            write_txn.commit().unwrap();
        }

        // Add secondary unique index on name
        {
            let mut ddl_txn = bridge.begin_write().unwrap();
            let index_meta = crate::catalog::IndexMetadata::new(
                0,
                "idx_users_name",
                "users",
                vec!["name".into()],
            )
            .with_column_indices(vec![1])
            .with_unique(true);
            execute_create_index(&mut ddl_txn, &mut catalog, index_meta, false).unwrap();
            ddl_txn.commit().unwrap();
        }

        let mut write_txn = bridge.begin_write().unwrap();

        // Update row
        let result = execute_update(
            &mut write_txn,
            &catalog,
            "users",
            vec![TypedAssignment {
                column: "name".into(),
                column_index: 1,
                value: literal(
                    TypedExprKind::Literal(crate::ast::expr::Literal::String("bob".into())),
                    ResolvedType::Text,
                ),
            }],
            None,
        )
        .unwrap();

        assert!(matches!(result, ExecutionResult::RowsAffected(1)));

        // Verify storage updated
        {
            let mut table_storage = write_txn.table_storage(&stored_table);
            let row = table_storage
                .get(crate::catalog::int_pk_handle(&SqlValue::Integer(1)).unwrap())
                .unwrap()
                .expect("row exists");
            assert_eq!(
                row,
                vec![SqlValue::Integer(1), SqlValue::Text("bob".into())]
            );
        }

        write_txn.commit().unwrap();
    }

    #[test]
    fn update_enforces_not_null() {
        let (bridge, mut catalog) = bridge();
        let table = TableMetadata::new(
            "items",
            vec![
                ColumnMetadata::new("id", ResolvedType::Integer).with_primary_key(true),
                ColumnMetadata::new("name", ResolvedType::Text).with_not_null(true),
            ],
        )
        .with_primary_key(vec!["id".into()]);

        let mut ddl_txn = bridge.begin_write().unwrap();
        execute_create_table(&mut ddl_txn, &mut catalog, table.clone(), vec![], false).unwrap();
        ddl_txn.commit().unwrap();

        let mut txn = bridge.begin_write().unwrap();
        crate::executor::dml::insert::execute_insert(
            &mut txn,
            &catalog,
            "items",
            vec!["id".into(), "name".into()],
            vec![vec![
                literal(
                    TypedExprKind::Literal(crate::ast::expr::Literal::Number("1".into())),
                    ResolvedType::Integer,
                ),
                literal(
                    TypedExprKind::Literal(crate::ast::expr::Literal::String("widget".into())),
                    ResolvedType::Text,
                ),
            ]],
        )
        .unwrap();

        let err = execute_update(
            &mut txn,
            &catalog,
            "items",
            vec![TypedAssignment {
                column: "name".into(),
                column_index: 1,
                value: literal(
                    TypedExprKind::Literal(crate::ast::expr::Literal::Null),
                    ResolvedType::Null,
                ),
            }],
            None,
        )
        .unwrap_err();

        assert!(matches!(
            err,
            ExecutorError::ConstraintViolation(ConstraintViolation::NotNull { .. })
        ));
        txn.rollback().unwrap();
    }
}
