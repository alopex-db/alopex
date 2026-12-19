use std::marker::PhantomData;

use alopex_core::kv::{KVTransaction, OwnedKVScan, VisitError, VisitFlow, VisitSelection};
use alopex_core::types::{Key, Value};

use crate::catalog::TableMetadata;

use super::error::{Result, StorageError};
use super::{KeyEncoder, RowCodec, SqlValue};

/// TableStorage provides CRUD and scan operations over a table backed by a KV store.
///
/// The two lifetime parameters serve distinct purposes:
/// - `'a`: The borrow duration of the transaction reference
/// - `'txn`: The lifetime parameter of the KVTransaction type itself
///
/// This separation is necessary to allow SqlTransaction to return TableStorage
/// instances while maintaining proper lifetime relationships with GATs.
pub struct TableStorage<'a, 'txn, T: KVTransaction<'txn>> {
    txn: &'a mut T,
    table_meta: TableMetadata,
    table_id: u32,
    _txn_lifetime: PhantomData<&'txn ()>,
}

impl<'a, 'txn, T: KVTransaction<'txn>> TableStorage<'a, 'txn, T> {
    /// Create a new TableStorage wrapper for a given table.
    ///
    /// The `table_id` is obtained from `table_meta.table_id`.
    pub fn new(txn: &'a mut T, table_meta: &TableMetadata) -> Self {
        Self {
            txn,
            table_id: table_meta.table_id,
            table_meta: table_meta.clone(),
            _txn_lifetime: PhantomData,
        }
    }

    /// Insert a row by RowID, enforcing primary key and NOT NULL constraints.
    pub fn insert(&mut self, row_id: u64, row: &[SqlValue]) -> Result<()> {
        self.validate_row(row)?;
        let key = self.row_key(row_id);

        if self.txn.get(&key)?.is_some() {
            return Err(StorageError::PrimaryKeyViolation {
                table_id: self.table_id,
                row_id,
            });
        }

        let encoded = RowCodec::encode(row);
        self.txn.put(key, encoded)?;
        Ok(())
    }

    /// Get a row by RowID.
    pub fn get(&mut self, row_id: u64) -> Result<Option<Vec<SqlValue>>> {
        let key = self.row_key(row_id);
        match self.txn.get(&key)? {
            Some(value) => {
                let row = RowCodec::decode(&value)?;
                Ok(Some(row))
            }
            None => Ok(None),
        }
    }

    /// Update an existing row by RowID.
    pub fn update(&mut self, row_id: u64, row: &[SqlValue]) -> Result<()> {
        self.validate_row(row)?;
        let key = self.row_key(row_id);
        if self.txn.get(&key)?.is_none() {
            return Err(StorageError::RowNotFound {
                table_id: self.table_id,
                row_id,
            });
        }
        let encoded = RowCodec::encode(row);
        self.txn.put(key, encoded)?;
        Ok(())
    }

    /// Delete a row by RowID.
    pub fn delete(&mut self, row_id: u64) -> Result<()> {
        let key = self.row_key(row_id);
        self.txn.delete(key)?;
        Ok(())
    }

    /// Count rows, optionally keeping only those whose boolean column matches.
    ///
    /// The predicate is a storage-level boolean test. SQL three-valued logic
    /// for `column = expected` treats NULL as not equal, which this count does.
    pub fn count_where_boolean(&mut self, filter: Option<(usize, bool)>) -> Result<i64> {
        let table_id = self.table_id;
        let mut count = 0i64;
        if self.try_visit_rows(|key, value| {
            Self::ensure_row_key(table_id, key)?;
            let keep = match filter {
                None => true,
                Some((column, expected)) => {
                    RowCodec::boolean_column_equals(value, column, expected)?
                }
            };
            if keep {
                count = count
                    .checked_add(1)
                    .ok_or_else(|| StorageError::CorruptedData {
                        reason: "row count overflow".into(),
                    })?;
            }
            Ok(VisitFlow::Continue(()))
        })? {
            return Ok(count);
        }
        count = 0;

        let prefix = KeyEncoder::table_prefix(table_id);
        for (key, value) in self.txn.scan_prefix(&prefix)? {
            Self::ensure_row_key(table_id, &key)?;
            let keep = match filter {
                None => true,
                Some((column, expected)) => {
                    RowCodec::boolean_column_equals(&value, column, expected)?
                }
            };
            if keep {
                count = count
                    .checked_add(1)
                    .ok_or_else(|| StorageError::CorruptedData {
                        reason: "row count overflow".into(),
                    })?;
            }
        }
        Ok(count)
    }

    /// Keep rows whose boolean column matches and decode only `ordinals`.
    pub fn collect_where_boolean(
        &mut self,
        column: usize,
        expected: bool,
        ordinals: &[usize],
    ) -> Result<Vec<(u64, Vec<SqlValue>)>> {
        let table_id = self.table_id;
        let mut rows = Vec::new();
        if self.try_visit_rows(|key, value| {
            let (_, row_id) = Self::ensure_row_key(table_id, key)?;
            if !RowCodec::boolean_column_equals(value, column, expected)? {
                return Ok(VisitFlow::Continue(()));
            }
            rows.push((row_id, RowCodec::decode_ordinals(value, ordinals)?));
            Ok(VisitFlow::Continue(()))
        })? {
            return Ok(rows);
        }
        rows.clear();

        let prefix = KeyEncoder::table_prefix(table_id);
        for (key, value) in self.txn.scan_prefix(&prefix)? {
            let (_, row_id) = Self::ensure_row_key(table_id, &key)?;
            if !RowCodec::boolean_column_equals(&value, column, expected)? {
                continue;
            }
            rows.push((row_id, RowCodec::decode_ordinals(&value, ordinals)?));
        }
        Ok(rows)
    }

    /// `Ok(true)` when the visitor saw the whole range. `Ok(false)` asks the
    /// caller to use `scan_prefix`, which still applies a write set and records
    /// read-write conflicts. Tombstones never reach `accept`.
    fn try_visit_rows(
        &mut self,
        mut accept: impl FnMut(&[u8], &[u8]) -> Result<VisitFlow>,
    ) -> Result<bool> {
        let prefix = KeyEncoder::table_prefix(self.table_id);
        let end = KeyEncoder::table_prefix_end(self.table_id);
        let mut stored = None;
        let mut visitor = |key: &[u8], value: Option<&[u8]>| {
            let Some(value) = value else {
                return Ok(VisitFlow::Continue(()));
            };
            match accept(key, value) {
                Ok(flow) => Ok(flow),
                Err(err) => {
                    stored = Some(err);
                    Ok(VisitFlow::Break(()))
                }
            }
        };
        match self
            .txn
            .visit_entries(VisitSelection::Range(&prefix, &end), true, &mut visitor)
        {
            Ok(_) => match stored {
                Some(err) => Err(err),
                None => Ok(true),
            },
            Err(
                VisitError::Unsupported
                | VisitError::MemoryDenied
                | VisitError::AdmissionDenied { .. },
            ) => Ok(false),
            Err(VisitError::Storage(err)) => Err(StorageError::from(err)),
            Err(VisitError::Visitor) => {
                Err(stored.unwrap_or_else(|| StorageError::CorruptedData {
                    reason: "row visit failed".into(),
                }))
            }
        }
    }

    fn ensure_row_key(table_id: u32, key: &[u8]) -> Result<(u32, u64)> {
        let (decoded, row_id) = KeyEncoder::decode_row_key(key)?;
        if decoded != table_id {
            return Err(StorageError::InvalidKeyFormat);
        }
        Ok((decoded, row_id))
    }

    /// Scan all rows in the table.
    pub fn scan(&mut self) -> Result<TableScanIterator<'_>> {
        let prefix = KeyEncoder::table_prefix(self.table_id);
        let table_id = self.table_id;
        let inner = self.txn.scan_prefix(&prefix)?;
        Ok(TableScanIterator::new(inner, table_id))
    }

    /// Scan rows in the half-open RowID range [start_row_id, end_row_id].
    pub fn range_scan(
        &mut self,
        start_row_id: u64,
        end_row_id: u64,
    ) -> Result<TableScanIterator<'_>> {
        let start = KeyEncoder::row_key(self.table_id, start_row_id);
        let end = if end_row_id == u64::MAX {
            if self.table_id == u32::MAX {
                // Next prefix after row space is 0x02 (index keyspace).
                vec![0x02]
            } else {
                KeyEncoder::table_prefix(self.table_id.saturating_add(1))
            }
        } else {
            KeyEncoder::row_key(self.table_id, end_row_id.saturating_add(1))
        };
        let table_id = self.table_id;
        let inner = self.txn.scan_range(&start, &end)?;
        Ok(TableScanIterator::new(inner, table_id))
    }

    /// Open an owned snapshot cursor for a half-open RowID range. Unsupported backends return
    /// `None` so streaming callers can retain the borrowed compatibility path.
    pub fn range_scan_cursor(
        &mut self,
        start_row_id: u64,
        end_row_id: u64,
    ) -> Result<Option<TableScanCursor<'txn>>> {
        let start = KeyEncoder::row_key(self.table_id, start_row_id);
        let end = if end_row_id == u64::MAX {
            if self.table_id == u32::MAX {
                vec![0x02]
            } else {
                KeyEncoder::table_prefix(self.table_id.saturating_add(1))
            }
        } else {
            KeyEncoder::row_key(self.table_id, end_row_id.saturating_add(1))
        };
        let inner = self.txn.scan_range_cursor(&start, &end)?;
        Ok(inner.map(|inner| TableScanCursor {
            inner,
            table_id: self.table_id,
        }))
    }

    /// Get the next auto-increment RowID, incrementing the stored sequence.
    pub fn next_row_id(&mut self) -> Result<u64> {
        let seq_key = KeyEncoder::sequence_key(self.table_id);
        let current = self
            .txn
            .get(&seq_key)?
            .map(|bytes| {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&bytes);
                u64::from_be_bytes(arr)
            })
            .unwrap_or(0);
        let next = current.saturating_add(1);
        self.txn.put(seq_key, next.to_be_bytes().to_vec())?;
        Ok(next)
    }

    pub(crate) fn validate_row(&self, row: &[SqlValue]) -> Result<()> {
        validate_row(&self.table_meta, row)
    }

    fn row_key(&self, row_id: u64) -> Key {
        KeyEncoder::row_key(self.table_id, row_id)
    }
}

pub(crate) fn validate_row(table: &TableMetadata, row: &[SqlValue]) -> Result<()> {
    let expected = table.column_count();
    if row.len() != expected {
        return Err(StorageError::TypeMismatch {
            expected: format!("{} columns", expected),
            actual: format!("{} columns", row.len()),
        });
    }

    for (idx, col) in table.columns.iter().enumerate() {
        if (col.not_null || col.primary_key) && row[idx].is_null() {
            return Err(StorageError::NullConstraintViolation {
                column: col.name.clone(),
            });
        }
    }
    Ok(())
}

/// Iterator over table rows that lazily decodes RowCodec.
pub struct TableScanIterator<'a> {
    inner: Box<dyn Iterator<Item = (Key, Value)> + 'a>,
    table_id: u32,
}

/// Owned counterpart to [`TableScanIterator`] for cursors that outlive a transaction borrow.
pub struct TableScanCursor<'txn> {
    inner: Box<dyn OwnedKVScan + 'txn>,
    table_id: u32,
}

impl TableScanCursor<'_> {
    /// Advance to the next row, decoding its storage representation lazily.
    pub fn next_row(&mut self) -> Result<Option<(u64, Vec<SqlValue>)>> {
        let Some((key, value)) = self.inner.next_entry()? else {
            return Ok(None);
        };
        let (table_id, row_id) = KeyEncoder::decode_row_key(&key)?;
        if table_id != self.table_id {
            return Err(StorageError::InvalidKeyFormat);
        }
        Ok(Some((row_id, RowCodec::decode(&value)?)))
    }
}

impl<'a> TableScanIterator<'a> {
    /// Create a new table scan iterator from a KV iterator and table ID.
    pub fn new(inner: Box<dyn Iterator<Item = (Key, Value)> + 'a>, table_id: u32) -> Self {
        Self { inner, table_id }
    }
}

impl<'a> Iterator for TableScanIterator<'a> {
    type Item = Result<(u64, Vec<SqlValue>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|(key, value)| {
            let (table_id, row_id) = KeyEncoder::decode_row_key(&key)?;
            if table_id != self.table_id {
                return Err(StorageError::InvalidKeyFormat);
            }
            let row = RowCodec::decode(&value)?;
            Ok((row_id, row))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::types::ResolvedType;
    use alopex_core::kv::memory::MemoryKV;
    use alopex_core::kv::{KVStore, KVTransaction};
    use alopex_core::types::TxnMode;

    fn sample_table_meta(table_id: u32) -> TableMetadata {
        TableMetadata::new(
            "users",
            vec![
                crate::catalog::ColumnMetadata::new("id", ResolvedType::Integer)
                    .with_primary_key(true)
                    .with_not_null(true),
                crate::catalog::ColumnMetadata::new("name", ResolvedType::Text).with_not_null(true),
                crate::catalog::ColumnMetadata::new("age", ResolvedType::Integer),
            ],
        )
        .with_table_id(table_id)
    }

    fn with_table<F>(store: &MemoryKV, meta: &TableMetadata, f: F)
    where
        F: FnOnce(
            &mut TableStorage<
                'static,
                'static,
                <MemoryKV as alopex_core::kv::KVStore>::Transaction<'static>,
            >,
        ),
    {
        let store_static: &'static MemoryKV = Box::leak(Box::new(store.clone()));
        let txn = store_static.begin(TxnMode::ReadWrite).unwrap();
        let txn_static: &'static mut _ = Box::leak(Box::new(txn));
        let mut table = TableStorage::new(txn_static, meta);
        f(&mut table);
    }

    #[test]
    fn insert_and_get_roundtrip() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row = vec![
                SqlValue::Integer(1),
                SqlValue::Text("alice".into()),
                SqlValue::Integer(20),
            ];
            table.insert(1, &row).unwrap();
            let fetched = table.get(1).unwrap().unwrap();
            assert_eq!(fetched, row);
        });
    }

    #[test]
    fn duplicate_primary_key_is_rejected() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row = vec![
                SqlValue::Integer(1),
                SqlValue::Text("alice".into()),
                SqlValue::Integer(20),
            ];
            table.insert(1, &row).unwrap();
            let err = table.insert(1, &row).unwrap_err();
            matches!(err, StorageError::PrimaryKeyViolation { .. });
        });
    }

    #[test]
    fn not_null_constraint_is_enforced() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row = vec![
                SqlValue::Null,
                SqlValue::Text("bob".into()),
                SqlValue::Integer(30),
            ];
            let err = table.insert(2, &row).unwrap_err();
            matches!(err, StorageError::NullConstraintViolation { .. });
        });
    }

    #[test]
    fn update_overwrites_existing_row() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row1 = vec![
                SqlValue::Integer(1),
                SqlValue::Text("alice".into()),
                SqlValue::Integer(20),
            ];
            table.insert(1, &row1).unwrap();

            let row2 = vec![
                SqlValue::Integer(1),
                SqlValue::Text("alice-updated".into()),
                SqlValue::Integer(25),
            ];
            table.update(1, &row2).unwrap();
            let fetched = table.get(1).unwrap().unwrap();
            assert_eq!(fetched, row2);
        });
    }

    #[test]
    fn update_nonexistent_returns_not_found() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row = vec![
                SqlValue::Integer(99),
                SqlValue::Text("ghost".into()),
                SqlValue::Integer(0),
            ];
            let err = table.update(99, &row).unwrap_err();
            matches!(err, StorageError::RowNotFound { .. });
        });
    }

    #[test]
    fn delete_removes_row() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let row = vec![
                SqlValue::Integer(1),
                SqlValue::Text("alice".into()),
                SqlValue::Integer(20),
            ];
            table.insert(1, &row).unwrap();
            table.delete(1).unwrap();
            assert!(table.get(1).unwrap().is_none());
        });
    }

    #[test]
    fn scan_returns_all_rows_in_order() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            for i in 1..=3 {
                let row = vec![
                    SqlValue::Integer(i as i32),
                    SqlValue::Text(format!("user{i}")),
                    SqlValue::Integer(10 + i as i32),
                ];
                table.insert(i, &row).unwrap();
            }

            let rows: Vec<_> = table.scan().unwrap().map(|res| res.unwrap().0).collect();
            assert_eq!(rows, vec![1, 2, 3]);
        });
    }

    #[test]
    fn range_scan_respects_bounds() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            for i in 1..=5 {
                let row = vec![
                    SqlValue::Integer(i as i32),
                    SqlValue::Text(format!("user{i}")),
                    SqlValue::Integer(10 + i as i32),
                ];
                table.insert(i, &row).unwrap();
            }

            let rows: Vec<_> = table
                .range_scan(2, 4)
                .unwrap()
                .map(|res| res.unwrap().0)
                .collect();
            assert_eq!(rows, vec![2, 3, 4]);
        });
    }

    #[test]
    fn range_scan_handles_max_table_id_end_bound() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(u32::MAX);
        let store_static: &'static MemoryKV = Box::leak(Box::new(store.clone()));
        let txn = store_static.begin(TxnMode::ReadWrite).unwrap();
        let txn_static: &'static mut _ = Box::leak(Box::new(txn));
        let mut table = TableStorage::new(txn_static, &meta);

        let row = vec![
            SqlValue::Integer(1),
            SqlValue::Text("max".into()),
            SqlValue::Integer(1),
        ];
        table.insert(1, &row).unwrap();
        let rows: Vec<_> = table
            .range_scan(1, u64::MAX)
            .unwrap()
            .map(|res| res.unwrap().0)
            .collect();
        assert_eq!(rows, vec![1]);
    }

    fn bench_table_meta(table_id: u32) -> TableMetadata {
        TableMetadata::new(
            "bench",
            vec![
                crate::catalog::ColumnMetadata::new("id", ResolvedType::Integer)
                    .with_primary_key(true)
                    .with_not_null(true),
                crate::catalog::ColumnMetadata::new("value", ResolvedType::Double)
                    .with_not_null(true),
                crate::catalog::ColumnMetadata::new("enabled", ResolvedType::Boolean)
                    .with_not_null(true),
            ],
        )
        .with_table_id(table_id)
    }

    fn bench_row(id: i32, value: f64, enabled: bool) -> Vec<SqlValue> {
        vec![
            SqlValue::Integer(id),
            SqlValue::Double(value),
            SqlValue::Boolean(enabled),
        ]
    }

    #[test]
    fn read_write_boolean_count_uses_the_write_set() {
        let store = MemoryKV::new();
        let meta = bench_table_meta(7);
        let mut txn = store.begin(TxnMode::ReadWrite).unwrap();
        {
            let mut table = TableStorage::new(&mut txn, &meta);
            table.insert(1, &bench_row(1, 1.0, true)).unwrap();
            table.insert(2, &bench_row(2, 2.0, false)).unwrap();
            assert_eq!(table.count_where_boolean(Some((2, true))).unwrap(), 1);
        }
        txn.commit_self().unwrap();
    }

    #[test]
    fn read_only_boolean_visit_keeps_order_and_skips_deleted_rows() {
        let store = MemoryKV::new();
        let meta = bench_table_meta(7);
        let mut writer = store.begin(TxnMode::ReadWrite).unwrap();
        {
            let mut table = TableStorage::new(&mut writer, &meta);
            table.insert(3, &bench_row(3, 3.0, true)).unwrap();
            table.insert(1, &bench_row(1, 1.5, true)).unwrap();
            table.insert(2, &bench_row(2, 2.5, false)).unwrap();
            table.insert(4, &bench_row(4, 4.0, true)).unwrap();
            table.delete(4).unwrap();
        }
        writer.commit_self().unwrap();

        let mut reader = store.begin(TxnMode::ReadOnly).unwrap();
        let mut table = TableStorage::new(&mut reader, &meta);
        assert_eq!(table.count_where_boolean(None).unwrap(), 3);
        assert_eq!(table.count_where_boolean(Some((2, true))).unwrap(), 2);
        assert_eq!(
            table.collect_where_boolean(2, true, &[0, 1]).unwrap(),
            vec![
                (1, vec![SqlValue::Integer(1), SqlValue::Double(1.5)]),
                (3, vec![SqlValue::Integer(3), SqlValue::Double(3.0)]),
            ]
        );
    }

    #[test]
    fn next_row_id_increments_sequence() {
        let store = MemoryKV::new();
        let meta = sample_table_meta(1);
        with_table(&store, &meta, |table| {
            let id1 = table.next_row_id().unwrap();
            let id2 = table.next_row_id().unwrap();
            assert_eq!((id1, id2), (1, 2));
        });
    }
}
