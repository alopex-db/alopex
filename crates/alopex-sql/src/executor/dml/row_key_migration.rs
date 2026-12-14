//! Incremental move of existing tables to primary-key row keys.
//!
//! Tables created before the primary-key row-key layout keep each row under a
//! sequence RowID, with the primary key only in its implicit unique index.
//! Rewriting such a table is not a local key transform: the RowID also lives
//! in every secondary-index entry, FTS posting and HNSW node. So the move runs
//! here, in the SQL layer, a bounded batch per transaction, and each moved
//! row goes through the same delete and insert paths as a primary-key change,
//! which keep every index in step.
//!
//! While a table migrates (`alopex.row_key_layout = int_pk_migrating`):
//! - reads keep using the primary-key index, which maps every primary key to
//!   the RowID it sits under, moved or not;
//! - new rows, changed primary keys and any update of a row not yet moved
//!   write under the primary-key key;
//! - a batch walks the legacy RowIDs (at or below the sequence value recorded
//!   when the move started) and moves every row not under its own key.
//!
//! Primary keys near `i64::MIN` map to handles in the legacy RowID range, so a
//! handle can be taken by a row not yet moved. Such a row is moved first,
//! following the chain until a free key; a cycle resolves because the whole
//! chain is removed before any row of it is written back.

use std::collections::BTreeMap;

use alopex_core::kv::KVStore;

use crate::ast::ddl::IndexMethod;
use crate::catalog::{
    Catalog, IndexMetadata, ROW_KEY_LAYOUT_INT_PK, ROW_KEY_LAYOUT_INT_PK_MIGRATING,
    ROW_KEY_LAYOUT_PROPERTY, ROW_KEY_LEGACY_MAX_PROPERTY, ROW_KEY_MIGRATION_CURSOR_PROPERTY,
    TableMetadata,
};
use crate::executor::hnsw_bridge::HnswBridge;
use crate::executor::{ExecutorError, Result};
use crate::storage::{SqlTxn, SqlValue};

use super::insert::map_storage_error;

/// Outcome of one migration batch on one table.
#[derive(Debug, Clone)]
pub struct RowKeyMigrationStep {
    /// Table metadata after the batch, to install once the transaction commits.
    pub table: TableMetadata,
    /// Rows moved to their primary-key key in this batch.
    pub rows_moved: u64,
    /// Whether every row of the table is now under its primary key.
    pub finished: bool,
}

/// Metadata for a legacy table that starts migrating in this transaction.
///
/// The highest legacy RowID is taken from the table's sequence, advancing it
/// once so that the write conflicts with any concurrent insert that still
/// allocates from it.
pub(crate) fn begin<'txn, S, T>(txn: &mut T, table: &TableMetadata) -> Result<TableMetadata>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    let legacy_max = txn
        .table_storage(table)
        .next_row_id()
        .map_err(|e| map_storage_error(table, e))?;
    let mut migrating = table.clone();
    migrating.properties.insert(
        ROW_KEY_LAYOUT_PROPERTY.to_string(),
        ROW_KEY_LAYOUT_INT_PK_MIGRATING.to_string(),
    );
    migrating.properties.insert(
        ROW_KEY_LEGACY_MAX_PROPERTY.to_string(),
        legacy_max.to_string(),
    );
    migrating.properties.insert(
        ROW_KEY_MIGRATION_CURSOR_PROPERTY.to_string(),
        "0".to_string(),
    );
    Ok(migrating)
}

/// Move up to `max_rows` legacy RowIDs of a migrating table, and switch it to
/// the primary-key layout once none is left. The caller persists and installs
/// the returned metadata.
pub(crate) fn step<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    max_rows: usize,
) -> Result<RowKeyMigrationStep>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    if !table.row_key_migration_pending() {
        return Err(ExecutorError::InvalidOperation {
            operation: "row key migration".into(),
            reason: format!("table '{}' is not migrating", table.name),
        });
    }
    let legacy_max = table.row_key_legacy_max();
    let cursor = table.row_key_migration_cursor();
    let max_rows = max_rows.max(1);

    let mut misplaced: Vec<(u64, Vec<SqlValue>)> = Vec::new();
    let mut examined = 0usize;
    let mut last = None;
    if cursor <= legacy_max {
        let mut storage = txn.table_storage(table);
        let iter = storage
            .range_scan(cursor, legacy_max)
            .map_err(|e| map_storage_error(table, e))?;
        for entry in iter.take(max_rows) {
            let (row_id, row) = entry.map_err(|e| map_storage_error(table, e))?;
            examined += 1;
            last = Some(row_id);
            if table.row_placement_handle(&row) != Some(row_id) {
                misplaced.push((row_id, row));
            }
        }
    }
    let rows_moved = move_rows(txn, catalog, table, misplaced)?;

    let next_cursor = match last {
        Some(row_id) if examined == max_rows && row_id < legacy_max => Some(row_id + 1),
        _ => None,
    };
    let mut updated = table.clone();
    let finished = next_cursor.is_none();
    match next_cursor {
        Some(next) => {
            updated.properties.insert(
                ROW_KEY_MIGRATION_CURSOR_PROPERTY.to_string(),
                next.to_string(),
            );
        }
        None => {
            updated.properties.insert(
                ROW_KEY_LAYOUT_PROPERTY.to_string(),
                ROW_KEY_LAYOUT_INT_PK.to_string(),
            );
            updated.properties.remove(ROW_KEY_LEGACY_MAX_PROPERTY);
            updated.properties.remove(ROW_KEY_MIGRATION_CURSOR_PROPERTY);
        }
    }
    Ok(RowKeyMigrationStep {
        table: updated,
        rows_moved,
        finished,
    })
}

/// Free the given primary-key keys of a migrating table for new rows: any row
/// not yet moved that sits under one of them moves to its own key first.
/// Keys above the legacy RowID range can only hold rows already placed by
/// their primary key, so only lower keys are looked at.
pub(crate) fn clear_handle_slots<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    handles: &[u64],
) -> Result<()>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    if !table.row_key_migration_pending() {
        return Ok(());
    }
    let legacy_max = table.row_key_legacy_max();
    let mut occupants = Vec::new();
    {
        let mut storage = txn.table_storage(table);
        for &handle in handles.iter().filter(|&&handle| handle <= legacy_max) {
            if let Some(row) = storage
                .get(handle)
                .map_err(|e| map_storage_error(table, e))?
                && table.row_placement_handle(&row) != Some(handle)
            {
                occupants.push((handle, row));
            }
        }
    }
    move_rows(txn, catalog, table, occupants)?;
    Ok(())
}

/// Move `rows` (RowID, values) to their primary-key keys together with every
/// row in the way, keeping all indexes in step. Returns the rows moved.
fn move_rows<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    rows: Vec<(u64, Vec<SqlValue>)>,
) -> Result<u64>
where
    S: KVStore + 'txn,
    C: Catalog + ?Sized,
    T: SqlTxn<'txn, S>,
{
    if rows.is_empty() {
        return Ok(0);
    }
    let mut chain: BTreeMap<u64, Vec<SqlValue>> = BTreeMap::new();
    let mut pending: Vec<(u64, Vec<SqlValue>)> = rows;
    {
        let mut storage = txn.table_storage(table);
        while let Some((row_id, row)) = pending.pop() {
            if chain.contains_key(&row_id) {
                continue;
            }
            let target = handle_of(table, &row)?;
            chain.insert(row_id, row);
            if chain.contains_key(&target) {
                continue;
            }
            if let Some(occupant) = storage
                .get(target)
                .map_err(|e| map_storage_error(table, e))?
            {
                if handle_of(table, &occupant)? == target {
                    return Err(ExecutorError::InvalidOperation {
                        operation: "row key migration".into(),
                        reason: format!(
                            "table '{}' holds two rows with the same primary key",
                            table.name
                        ),
                    });
                }
                pending.push((target, occupant));
            }
        }
    }
    let moves = chain
        .into_iter()
        .map(|(row_id, row)| Ok((row_id, handle_of(table, &row)?, row)))
        .collect::<Result<Vec<_>>>()?;
    apply_moves(txn, catalog, table, &moves)?;
    Ok(moves.len() as u64)
}

/// Re-key rows whose values stay the same: the old rows and their index
/// entries go first (so chains and cycles of keys resolve), then the rows and
/// entries are written under the new keys. HNSW nodes are renamed in place,
/// keeping their vectors and edges instead of being wired into the graph
/// again.
fn apply_moves<'txn, S, C, T>(
    txn: &mut T,
    catalog: &C,
    table: &TableMetadata,
    moves: &[(u64, u64, Vec<SqlValue>)],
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
    let old_rows: Vec<(u64, Vec<SqlValue>)> = moves
        .iter()
        .map(|(old, _, row)| (*old, row.clone()))
        .collect();
    super::delete::remove_indexes_batch(txn, &btree, &old_rows)?;
    super::delete::remove_fts_indexes(txn, &fts, &old_rows)?;
    super::delete::delete_rows(txn, table, &old_rows)?;
    drop(old_rows);
    let new_rows: Vec<(u64, Vec<SqlValue>)> = moves
        .iter()
        .map(|(_, new, row)| (*new, row.clone()))
        .collect();
    {
        let mut storage = txn.table_storage(table);
        for (row_id, row) in &new_rows {
            storage
                .insert(*row_id, row)
                .map_err(|e| map_storage_error(table, e))?;
        }
    }
    super::insert::populate_indexes(txn, &btree, &new_rows)?;
    super::insert::populate_fts_indexes(txn, &fts, &new_rows)?;
    for index in &hnsw {
        HnswBridge::on_move_batch(txn, table, index, moves)?;
    }
    Ok(())
}

fn handle_of(table: &TableMetadata, row: &[SqlValue]) -> Result<u64> {
    table
        .row_placement_handle(row)
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "row key migration".into(),
            reason: format!("table '{}' has a row without a primary key", table.name),
        })
}
