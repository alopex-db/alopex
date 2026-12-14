//! Tables with a single INTEGER/BIGINT primary key store each row under that
//! key (TiDB `PKIsHandle`, SQLite `INTEGER PRIMARY KEY`); tables created
//! before that layout keep their sequence RowIDs and keep working (#920).

use std::sync::{Arc, RwLock};

use alopex_core::kv::memory::MemoryKV;
use alopex_core::kv::{KVStore, KVTransaction};
use alopex_core::types::TxnMode;
use alopex_sql::catalog::{
    Catalog, MemoryCatalog, ROW_KEY_LAYOUT_PROPERTY, TableMetadata, int_pk_handle,
};
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::{ExecutionResult, Executor, QueryResult};
use alopex_sql::parser::Parser;
use alopex_sql::planner::Planner;
use alopex_sql::storage::{KeyEncoder, SqlValue};

struct Harness {
    store: Arc<MemoryKV>,
    executor: Executor<MemoryKV, MemoryCatalog>,
    catalog: Arc<RwLock<MemoryCatalog>>,
}

impl Harness {
    fn new() -> Self {
        let store = Arc::new(MemoryKV::new());
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        let executor = Executor::new(Arc::clone(&store), Arc::clone(&catalog));
        Self {
            store,
            executor,
            catalog,
        }
    }

    fn run(&mut self, sql: &str) -> Result<Option<QueryResult>, String> {
        let statements =
            Parser::parse_sql(&AlopexDialect, sql).map_err(|error| format!("parse: {error}"))?;
        let mut last = None;
        for statement in statements {
            let plan = {
                let catalog = self.catalog.read().expect("catalog read");
                Planner::new(&*catalog)
                    .plan(&statement)
                    .map_err(|error| error.to_string())?
            };
            if let ExecutionResult::Query(result) = self
                .executor
                .execute(plan)
                .map_err(|error| error.to_string())?
            {
                last = Some(result);
            }
        }
        Ok(last)
    }

    fn query(&mut self, sql: &str) -> Vec<Vec<SqlValue>> {
        self.run(sql)
            .unwrap_or_else(|error| panic!("`{sql}` failed: {error}"))
            .unwrap_or_else(|| panic!("`{sql}` returned no rows"))
            .rows
    }

    fn table(&self, name: &str) -> TableMetadata {
        self.catalog
            .read()
            .unwrap()
            .get_table(name)
            .cloned()
            .expect("table")
    }

    /// Row-store keys of `table`, as RowIDs.
    fn row_ids(&self, table: &TableMetadata) -> Vec<u64> {
        let mut txn = self.store.begin(TxnMode::ReadOnly).unwrap();
        let prefix = KeyEncoder::table_prefix(table.table_id);
        let ids = txn
            .scan_prefix(&prefix)
            .unwrap()
            .map(|(key, _)| KeyEncoder::decode_row_key(&key).unwrap().1)
            .collect();
        txn.rollback_self().unwrap();
        ids
    }

    /// Recreate `name`'s metadata as a release before #920 wrote it.
    fn make_legacy(&mut self, name: &str) {
        let mut catalog = self.catalog.write().unwrap();
        let mut table = catalog.get_table(name).cloned().unwrap();
        let indexes: Vec<_> = catalog
            .get_indexes_for_table(name)
            .into_iter()
            .cloned()
            .collect();
        catalog.drop_table(name).unwrap();
        table.properties.remove(ROW_KEY_LAYOUT_PROPERTY);
        catalog.create_table(table).unwrap();
        for index in indexes {
            catalog.create_index(index).unwrap();
        }
    }
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<SqlValue>> {
    rows.iter()
        .map(|row| row.iter().map(|&v| SqlValue::BigInt(v)).collect())
        .collect()
}

fn handle(value: i64) -> u64 {
    int_pk_handle(&SqlValue::BigInt(value)).unwrap()
}

#[test]
fn integer_primary_key_is_the_row_key() {
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); \
         INSERT INTO t VALUES (5, 50), (-3, 30), (9223372036854775807, 1), (-9223372036854775807 - 1, 2)",
    )
    .unwrap();
    let table = h.table("t");
    assert!(table.int_pk_handle_column().is_some());
    assert_eq!(
        h.row_ids(&table),
        vec![handle(i64::MIN), handle(-3), handle(5), handle(i64::MAX)],
        "row keys follow signed primary-key order"
    );
    assert_eq!(
        h.query("SELECT id, v FROM t WHERE id = -3"),
        ints(&[&[-3, 30]])
    );
    assert_eq!(h.query("SELECT v FROM t WHERE id = 4"), ints(&[]));
    assert_eq!(
        h.query("SELECT id FROM t WHERE id > -3 AND id <= 5"),
        ints(&[&[5]])
    );
    assert_eq!(
        h.query("SELECT id FROM t WHERE id >= -3 ORDER BY id"),
        ints(&[&[-3], &[5], &[i64::MAX]])
    );
    assert_eq!(
        h.query("SELECT id FROM t WHERE id < 0 ORDER BY id"),
        ints(&[&[i64::MIN], &[-3]])
    );
    let duplicate = h.run("INSERT INTO t VALUES (5, 0)").unwrap_err();
    assert!(
        duplicate.to_lowercase().contains("unique") || duplicate.to_lowercase().contains("primary"),
        "{duplicate}"
    );
}

#[test]
fn tables_without_an_integer_primary_key_keep_sequence_row_ids() {
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE named (k TEXT PRIMARY KEY, v BIGINT); \
         CREATE TABLE pair (a BIGINT, b BIGINT, PRIMARY KEY (a, b)); \
         CREATE TABLE bare (v BIGINT); \
         INSERT INTO named VALUES ('x', 1); INSERT INTO pair VALUES (1, 2); INSERT INTO bare VALUES (7)",
    )
    .unwrap();
    for name in ["named", "pair", "bare"] {
        let table = h.table(name);
        assert!(table.int_pk_handle_column().is_none(), "{name}");
        assert_eq!(h.row_ids(&table), vec![1], "{name}");
    }
}

#[test]
fn changing_the_primary_key_moves_the_row_and_its_index_entries() {
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); CREATE INDEX t_v ON t(v); \
         INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
    )
    .unwrap();
    // Every row moves past the scan position; each must move exactly once.
    h.run("UPDATE t SET id = id + 10").unwrap();
    assert_eq!(
        h.query("SELECT id, v FROM t ORDER BY id"),
        ints(&[&[11, 10], &[12, 20], &[13, 30]])
    );
    let table = h.table("t");
    assert_eq!(h.row_ids(&table), vec![handle(11), handle(12), handle(13)]);
    assert_eq!(h.query("SELECT id FROM t WHERE v = 20"), ints(&[&[12]]));
    assert_eq!(h.query("SELECT v FROM t WHERE id = 13"), ints(&[&[30]]));
    assert_eq!(h.query("SELECT v FROM t WHERE id = 3"), ints(&[]));

    h.run("UPDATE t SET id = 1, v = 15 WHERE id = 11").unwrap();
    assert_eq!(h.query("SELECT id FROM t WHERE v = 15"), ints(&[&[1]]));
    assert_eq!(h.query("SELECT id FROM t WHERE v = 10"), ints(&[]));
    assert!(h.run("UPDATE t SET id = 12 WHERE id = 13").is_err());
    assert_eq!(h.query("SELECT count(*) FROM t"), ints(&[&[3]]));

    h.run("DELETE FROM t WHERE id = 12").unwrap();
    assert_eq!(h.row_ids(&table), vec![handle(1), handle(13)]);
    assert_eq!(h.query("SELECT id FROM t WHERE v = 20"), ints(&[]));
}

#[test]
fn fts_row_id_is_the_primary_key_value() {
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE docs (k BIGINT PRIMARY KEY, body TEXT); \
         INSERT INTO docs VALUES (-7, 'alpha token'), (40, 'token beta'), (3, 'gamma')",
    )
    .unwrap();
    assert_eq!(
        h.query("SELECT row_id, k FROM FTS_SEARCH('docs', 'body', 'token') ORDER BY row_id"),
        ints(&[&[-7, -7], &[40, 40]])
    );
}

#[test]
fn legacy_tables_keep_working_beside_primary_keyed_tables() {
    let mut h = Harness::new();
    h.run("CREATE TABLE old (id BIGINT PRIMARY KEY, v BIGINT); CREATE INDEX old_v ON old(v)")
        .unwrap();
    h.make_legacy("old");
    h.run("INSERT INTO old VALUES (100, 1), (-5, 2), (7, 3)")
        .unwrap();
    let table = h.table("old");
    assert!(table.int_pk_handle_column().is_none());
    assert_eq!(h.row_ids(&table), vec![1, 2, 3]);
    assert_eq!(h.query("SELECT v FROM old WHERE id = -5"), ints(&[&[2]]));
    assert_eq!(
        h.query("SELECT id FROM old WHERE id >= 7 ORDER BY id"),
        ints(&[&[7], &[100]])
    );
    h.run("UPDATE old SET id = id + 1").unwrap();
    assert_eq!(h.row_ids(&table), vec![1, 2, 3]);
    assert_eq!(
        h.query("SELECT id, v FROM old ORDER BY id"),
        ints(&[&[-4, 2], &[8, 3], &[101, 1]])
    );
    assert_eq!(h.query("SELECT id FROM old WHERE v = 3"), ints(&[&[8]]));
    assert!(h.run("INSERT INTO old VALUES (8, 9)").is_err());
    h.run("DELETE FROM old WHERE id = 101").unwrap();
    assert_eq!(h.row_ids(&table), vec![2, 3]);
}

impl Harness {
    fn migrate(&self, max_rows: usize) -> Option<alopex_sql::RowKeyMigrationProgress> {
        self.executor
            .migrate_row_keys(max_rows)
            .expect("migration batch")
    }

    fn assert_rows_under_their_keys(&self, name: &str) {
        let table = self.table(name);
        let mut expected: Vec<u64> = {
            let mut h = Harness {
                store: Arc::clone(&self.store),
                executor: Executor::new(Arc::clone(&self.store), Arc::clone(&self.catalog)),
                catalog: Arc::clone(&self.catalog),
            };
            h.query(&format!("SELECT id FROM {name}"))
                .into_iter()
                .map(|row| match row[0] {
                    SqlValue::BigInt(id) => handle(id),
                    ref other => panic!("unexpected id {other:?}"),
                })
                .collect()
        };
        expected.sort_unstable();
        assert_eq!(self.row_ids(&table), expected, "every row under its key");
    }
}

#[test]
fn legacy_tables_move_to_primary_key_row_keys_a_batch_at_a_time() {
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE old (id BIGINT PRIMARY KEY, v BIGINT, body TEXT); \
         CREATE INDEX old_v ON old(v)",
    )
    .unwrap();
    h.make_legacy("old");
    for id in [40, -2, 17, 3, 25, -9, 8, 11] {
        h.run(&format!(
            "INSERT INTO old VALUES ({id}, {}, 'doc {}')",
            id * 10,
            if id % 2 == 0 { "even" } else { "odd" }
        ))
        .unwrap();
    }
    assert_eq!(h.row_ids(&h.table("old")), (1..=8).collect::<Vec<u64>>());

    let check = |h: &mut Harness, ids: &[i64]| {
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        assert_eq!(
            h.query("SELECT id FROM old ORDER BY id"),
            sorted
                .iter()
                .map(|&id| vec![SqlValue::BigInt(id)])
                .collect::<Vec<_>>()
        );
        for &id in ids {
            assert_eq!(
                h.query(&format!("SELECT v FROM old WHERE id = {id}")),
                ints(&[&[id * 10]]),
                "point lookup {id}"
            );
            assert_eq!(
                h.query(&format!("SELECT id FROM old WHERE v = {}", id * 10)),
                ints(&[&[id]]),
                "secondary index {id}"
            );
        }
        let in_range: Vec<i64> = sorted
            .iter()
            .copied()
            .filter(|&id| (0..=20).contains(&id))
            .collect();
        assert_eq!(
            h.query("SELECT id FROM old WHERE id >= 0 AND id <= 20 ORDER BY id"),
            in_range
                .iter()
                .map(|&id| vec![SqlValue::BigInt(id)])
                .collect::<Vec<_>>()
        );
        let fts =
            h.query("SELECT row_id, id FROM FTS_SEARCH('old', 'body', 'doc') ORDER BY row_id");
        assert_eq!(fts.len(), ids.len(), "every document found");
        let row_ids: Vec<i64> = fts
            .iter()
            .map(|row| match row[0] {
                SqlValue::BigInt(id) => id,
                ref other => panic!("row_id {other:?}"),
            })
            .collect();
        assert!(
            row_ids.windows(2).all(|w| w[0] < w[1]),
            "row_id ascending: {row_ids:?}"
        );
    };

    let mut ids = vec![40, -2, 17, 3, 25, -9, 8, 11];
    check(&mut h, &ids);

    let first = h.migrate(3).expect("legacy table found");
    assert_eq!(first.table, "old");
    assert_eq!(first.rows_moved, 3);
    assert!(!first.finished);
    let table = h.table("old");
    assert!(table.row_key_migration_pending());
    assert!(
        table.int_pk_handle_column().is_none(),
        "reads stay on the index while migrating"
    );
    check(&mut h, &ids);

    // Writes while migrating land under the primary key.
    h.run("INSERT INTO old VALUES (5, 50, 'doc new')").unwrap();
    ids.push(5);
    h.run("UPDATE old SET body = 'doc touched' WHERE id = 25")
        .unwrap();
    h.run("UPDATE old SET id = 12, v = 120 WHERE id = 11")
        .unwrap();
    ids.retain(|&id| id != 11);
    ids.push(12);
    h.run("DELETE FROM old WHERE id = -9").unwrap();
    ids.retain(|&id| id != -9);
    check(&mut h, &ids);
    let keys = h.row_ids(&h.table("old"));
    for id in [5, 25, 12] {
        assert!(keys.contains(&handle(id)), "{id} written under its key");
    }

    let mut batches = 1;
    loop {
        let step = h.migrate(3).expect("still migrating");
        batches += 1;
        check(&mut h, &ids);
        if step.finished {
            break;
        }
        assert!(batches < 10, "migration makes progress");
    }
    let table = h.table("old");
    assert!(
        table.int_pk_handle_column().is_some(),
        "switched to primary-key row keys"
    );
    assert!(!table.row_key_migration_pending());
    h.assert_rows_under_their_keys("old");
    check(&mut h, &ids);
    let fts = h.query("SELECT row_id, id FROM FTS_SEARCH('old', 'body', 'touched')");
    assert_eq!(
        fts,
        ints(&[&[25, 25]]),
        "row_id is the primary key once moved"
    );
    assert!(h.migrate(3).is_none(), "nothing left to move");
}

#[test]
fn migration_moves_rows_whose_keys_fall_in_the_legacy_range() {
    // i64::MIN + n has handle n, inside the RowIDs a legacy table used.
    let low = |n: i64| format!("(-9223372036854775807 - 1 + {n})");
    let mut h = Harness::new();
    h.run("CREATE TABLE old (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    h.make_legacy("old");
    // RowID 1 holds the key whose handle is 2 and RowID 2 the key whose
    // handle is 1: moving either needs the other out of the way.
    h.run(&format!("INSERT INTO old VALUES ({}, 1)", low(2)))
        .unwrap();
    h.run(&format!("INSERT INTO old VALUES ({}, 2)", low(1)))
        .unwrap();
    h.run("INSERT INTO old VALUES (50, 3)").unwrap();
    assert_eq!(h.row_ids(&h.table("old")), vec![1, 2, 3]);

    let step = h.migrate(1).unwrap();
    assert!(!step.finished);
    assert_eq!(step.rows_moved, 2, "the swapped pair moves together");
    // A new key with handle 3 needs the legacy row at RowID 3 moved first.
    h.run(&format!("INSERT INTO old VALUES ({}, 4)", low(3)))
        .unwrap();
    assert_eq!(
        h.query(&format!("SELECT v FROM old WHERE id = {}", low(3))),
        ints(&[&[4]])
    );
    assert_eq!(h.query("SELECT v FROM old WHERE id = 50"), ints(&[&[3]]));
    while !h.migrate(1).unwrap().finished {}
    assert!(h.table("old").int_pk_handle_column().is_some());
    h.assert_rows_under_their_keys("old");
    assert_eq!(
        h.query("SELECT v FROM old ORDER BY id"),
        ints(&[&[2], &[1], &[4], &[3]])
    );
}

#[test]
fn migration_keeps_vector_search_results() {
    let low = |n: i64| format!("(-9223372036854775807 - 1 + {n})");
    let mut h = Harness::new();
    h.run(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(3, L2)); \
         CREATE INDEX ix_emb ON items(embedding) USING HNSW WITH (m = 8, ef_construction = 32)",
    )
    .unwrap();
    h.make_legacy("items");
    // RowIDs 1 and 2 swap keys; RowID 4 is deleted, so its vector node stays
    // as a tombstone under key 4 that RowID 5 (key handle 4) must replace.
    let rows = [low(2), low(1), "10".to_string(), "99".to_string(), low(4)];
    for (i, id) in rows.iter().enumerate() {
        let i = i as f64;
        h.run(&format!(
            "INSERT INTO items VALUES ({id}, [{}, {}, {}])",
            i,
            i * 0.5,
            1.0 - i * 0.1
        ))
        .unwrap();
    }
    for i in 0..40 {
        let f = i as f64;
        h.run(&format!(
            "INSERT INTO items VALUES ({}, [{}, {}, {}])",
            1000 + i,
            (f * 0.37) % 5.0,
            (f * 0.11) % 3.0,
            (f * 0.53) % 2.0
        ))
        .unwrap();
    }
    h.run("DELETE FROM items WHERE id = 99").unwrap();
    let knn = |h: &mut Harness, q: &str| {
        h.query(&format!(
            "SELECT id FROM items ORDER BY vector_distance(embedding, [{q}], 'l2') ASC LIMIT 8"
        ))
    };
    let probes = ["0, 0, 1", "2, 1, 0.5", "4, 2.5, 1.5", "1, 0.5, 0.9"];
    let before: Vec<_> = probes.iter().map(|q| knn(&mut h, q)).collect();
    while !h.migrate(4).unwrap().finished {
        let mid: Vec<_> = probes.iter().map(|q| knn(&mut h, q)).collect();
        assert_eq!(before, mid, "vector search unchanged mid-migration");
    }
    assert!(h.table("items").int_pk_handle_column().is_some());
    h.assert_rows_under_their_keys("items");
    let after: Vec<_> = probes.iter().map(|q| knn(&mut h, q)).collect();
    assert_eq!(before, after, "vector search unchanged after migration");
    assert_eq!(
        h.query(&format!("SELECT id FROM items WHERE id = {}", low(4))),
        h.query(&format!("SELECT {} AS id", low(4)))
    );
    h.run("DELETE FROM items WHERE id = 10").unwrap();
    let without: Vec<_> = probes.iter().map(|q| knn(&mut h, q)).collect();
    for result in &without {
        assert!(
            !result.contains(&vec![SqlValue::BigInt(10)]),
            "deleted row stays out"
        );
    }
}
