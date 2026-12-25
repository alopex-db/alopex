use std::sync::{Arc, RwLock};

use alopex_core::kv::memory::MemoryKV;
use alopex_sql::catalog::{Catalog, MemoryCatalog};
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::memory::{MemoryPolicy, SpillPolicy};
use alopex_sql::executor::{ExecutionResult, Executor, ExecutorError, QueryResult};
use alopex_sql::parser::Parser;
use alopex_sql::planner::{LogicalPlan, Planner};
use alopex_sql::storage::{SqlValue, TxnBridge};

fn plan_sql(catalog: &Arc<RwLock<MemoryCatalog>>, sql: &str) -> Vec<LogicalPlan> {
    let stmts = Parser::parse_sql(&AlopexDialect, sql).expect("parse sql");
    let guard = catalog.read().expect("catalog read");
    let planner = Planner::new(&*guard);
    stmts
        .into_iter()
        .map(|s| planner.plan(&s).expect("plan statement"))
        .collect()
}

fn run<S: alopex_core::kv::KVStore>(
    executor: &mut Executor<S, MemoryCatalog>,
    catalog: &Arc<RwLock<MemoryCatalog>>,
    sql: &str,
) -> std::result::Result<Option<QueryResult>, ExecutorError> {
    let mut last = None;
    for plan in plan_sql(catalog, sql) {
        if let ExecutionResult::Query(q) = executor.execute(plan)? {
            last = Some(q);
        }
    }
    Ok(last)
}

fn setup() -> (
    Arc<MemoryKV>,
    Arc<RwLock<MemoryCatalog>>,
    Executor<MemoryKV, MemoryCatalog>,
) {
    let store = Arc::new(MemoryKV::new());
    let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
    let exec = Executor::new(Arc::clone(&store), Arc::clone(&catalog));
    (store, catalog, exec)
}

#[test]
fn unindexed_fts_scan_after_disk_reopen_obeys_finite_budget_and_rank() {
    use alopex_core::{StorageFactory, StorageMode, kv::AnyKV};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        StorageFactory::create(StorageMode::Disk {
            path: dir.path().to_owned(),
            config: None,
        })
        .unwrap(),
    );
    let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
    let mut exec = Executor::new(store.clone(), catalog.clone());
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (1,'token other'),(2,'token other'),(3,'token token')",
    )
    .unwrap();
    store.flush().unwrap();
    drop(exec);
    drop(store);

    let reopened = Arc::new(
        StorageFactory::create(StorageMode::Disk {
            path: dir.path().to_owned(),
            config: None,
        })
        .unwrap(),
    );
    let plan = plan_sql(
        &catalog,
        "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC, row_id ASC LIMIT 3",
    )
    .pop()
    .unwrap();
    let bridge = TxnBridge::new(reopened.clone());
    let AnyKV::Lsm(lsm) = &*reopened else {
        panic!("expected reopened disk storage");
    };
    let reopened_sstables: usize = lsm.metrics().sstable_count_per_level.iter().sum();
    assert!(
        reopened_sstables > 0,
        "flush/reopen produced no readable SSTables"
    );
    let mut txn = bridge.begin_read().unwrap();
    let policy = MemoryPolicy::new(Some(16 * 1024), SpillPolicy::FailFast);
    let mut rows = alopex_sql::executor::query::execute_query_streaming_with_policy(
        &mut txn,
        &*catalog.read().unwrap(),
        plan,
        Some(&policy),
    )
    .unwrap();
    let mut actual = Vec::new();
    while let Some(row) = rows.next_row().unwrap() {
        actual.push(row);
    }
    assert_eq!(
        actual,
        vec![
            vec![SqlValue::Integer(3)],
            vec![SqlValue::Integer(1)],
            vec![SqlValue::Integer(2)],
        ]
    );
}

#[test]
fn boolean_filter_scans_one_snapshot_across_batch_boundaries() {
    use alopex_core::{StorageFactory, StorageMode, kv::AnyKV};

    let dir = tempfile::tempdir().unwrap();
    let open = || {
        Arc::new(
            StorageFactory::create(StorageMode::Disk {
                path: dir.path().to_owned(),
                config: None,
            })
            .unwrap(),
        )
    };
    let store = open();
    let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
    let mut exec = Executor::new(store.clone(), catalog.clone());
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE bench(id INTEGER PRIMARY KEY, enabled BOOLEAN)",
    )
    .unwrap();
    let values = (0..513)
        .map(|id| format!("({id}, {})", id % 2 == 0))
        .collect::<Vec<_>>()
        .join(",");
    run(
        &mut exec,
        &catalog,
        &format!("INSERT INTO bench VALUES {values}"),
    )
    .unwrap();
    store.flush().unwrap();
    drop(exec);
    drop(store);
    let store = open();
    let AnyKV::Lsm(lsm) = &*store else {
        panic!("expected LSM store")
    };
    let tables = lsm.metrics().sstable_count_per_level.iter().sum::<usize>();
    assert!(tables > 0);
    let mut exec = Executor::new(store.clone(), catalog.clone());
    for (sql, expected_rows) in [
        ("SELECT COUNT(*) FROM bench WHERE enabled = true", 1),
        ("SELECT id FROM bench WHERE enabled = true", 257),
    ] {
        let plan = plan_sql(&catalog, sql).pop().unwrap();
        lsm.test_reset_sstable_open_count();
        let ExecutionResult::Query(result) = exec.execute(plan).unwrap() else {
            panic!("expected rows")
        };
        assert_eq!(result.rows.len(), expected_rows);
        if expected_rows == 1 {
            assert_eq!(result.rows, vec![vec![SqlValue::BigInt(257)]]);
        }
        assert!(
            lsm.test_sstable_open_count() <= tables,
            "reopened an SSTable during {sql}: {} opens for {tables} tables",
            lsm.test_sstable_open_count()
        );
    }
}

#[test]
fn unindexed_fts_reuses_one_snapshot_cursor_across_limit_refills() {
    use alopex_core::{StorageFactory, StorageMode, kv::AnyKV};

    for row_count in [3usize, 4] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StorageFactory::create(StorageMode::Disk {
                path: dir.path().to_owned(),
                config: None,
            })
            .unwrap(),
        );
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        let mut exec = Executor::new(store.clone(), catalog.clone());
        run(
            &mut exec,
            &catalog,
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        )
        .unwrap();
        for row_id in 1..=row_count {
            run(
                &mut exec,
                &catalog,
                &format!("INSERT INTO docs VALUES ({row_id}, 'token')"),
            )
            .unwrap();
        }
        store.flush().unwrap();
        drop(exec);
        drop(store);

        let reopened = Arc::new(
            StorageFactory::create(StorageMode::Disk {
                path: dir.path().to_owned(),
                config: None,
            })
            .unwrap(),
        );
        let AnyKV::Lsm(lsm) = &*reopened else {
            panic!("expected reopened disk storage");
        };
        assert_eq!(
            lsm.metrics().sstable_count_per_level.iter().sum::<usize>(),
            1,
            "fixture must contain one SSTable"
        );
        let table = catalog.read().unwrap().get_table("docs").unwrap().clone();

        // Reproduce the previous per-refill behavior on this exact flushed fixture. A LIMIT
        // scan with one-row refills makes one range open for every match plus the EOF probe.
        lsm.test_reset_sstable_open_count();
        let bridge = TxnBridge::new(reopened.clone());
        let mut txn = bridge.begin_read().unwrap();
        for _ in 0..=row_count {
            let mut storage = txn.table_storage(&table);
            let mut scan = storage.range_scan(0, u64::MAX).unwrap();
            while scan.next().is_some() {}
        }
        assert_eq!(
            lsm.test_sstable_open_count(),
            row_count + 1,
            "legacy scan reopen count for {row_count} rows"
        );
        drop(txn);

        let sql = "SELECT row_id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 1";
        for limit_bytes in [None, Some(16 * 1024)] {
            let plan = plan_sql(&catalog, sql).pop().unwrap();
            assert!(matches!(
                &plan,
                LogicalPlan::Project { input, .. }
                    if matches!(input.as_ref(), LogicalPlan::Limit { input, .. }
                        if matches!(input.as_ref(), LogicalPlan::Sort { input, .. }
                            if matches!(input.as_ref(), LogicalPlan::TableFunction {
                                function: alopex_sql::planner::TableFunctionKind::FtsSearch,
                                ..
                            })))
            ));
            let mut exec = Executor::new(reopened.clone(), catalog.clone());
            if let Some(limit_bytes) = limit_bytes {
                exec.set_memory_policy(Some(MemoryPolicy::new(
                    Some(limit_bytes),
                    SpillPolicy::FailFast,
                )));
            }
            lsm.test_reset_sstable_open_count();
            let ExecutionResult::Query(result) = exec.execute(plan).unwrap() else {
                panic!("expected query result");
            };
            assert_eq!(result.rows, vec![vec![SqlValue::BigInt(1)]]);
            let opens = lsm.test_sstable_open_count();
            if limit_bytes.is_none() {
                assert_eq!(
                    opens, 1,
                    "unbounded standalone query must reuse one owned cursor for {row_count} rows"
                );
            } else {
                assert!(
                    opens <= 1,
                    "finite-memory path must not reopen a range per refill for {row_count} rows: {opens}"
                );
            }
        }
    }
}

#[test]
fn unindexed_fts_late_winner_100001_has_exact_bounded_rank() {
    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT g.n, 'token other' FROM GENERATE_SERIES(1, 100000) AS g(n)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (100001, 'token token')",
    )
    .unwrap();
    let policy = MemoryPolicy::new(Some(16 * 1024 * 1024), SpillPolicy::FailFast);
    let bridge = TxnBridge::new(store.clone());

    let count_plan = plan_sql(
        &catalog,
        "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','token')",
    )
    .pop()
    .unwrap();
    let mut txn = bridge.begin_read().unwrap();
    let mut count = alopex_sql::executor::query::execute_query_streaming_with_policy(
        &mut txn,
        &*catalog.read().unwrap(),
        count_plan,
        Some(&policy),
    )
    .unwrap();
    assert_eq!(
        count.next_row().unwrap(),
        Some(vec![SqlValue::BigInt(100_001)])
    );
    assert_eq!(count.next_row().unwrap(), None);

    let top_plan = plan_sql(
        &catalog,
        "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC, row_id ASC LIMIT 10",
    )
    .pop()
    .unwrap();
    let mut txn = bridge.begin_read().unwrap();
    let mut top = alopex_sql::executor::query::execute_query_streaming_with_policy(
        &mut txn,
        &*catalog.read().unwrap(),
        top_plan,
        Some(&policy),
    )
    .unwrap();
    let mut actual = Vec::new();
    while let Some(row) = top.next_row().unwrap() {
        actual.push(row);
    }
    let expected = std::iter::once(vec![SqlValue::Integer(100_001)])
        .chain((1..=9).map(|id| vec![SqlValue::Integer(id)]))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);

    for limit_bytes in [None, Some(16 * 1024 * 1024)] {
        let mut query_exec = Executor::new(store.clone(), catalog.clone());
        query_exec.set_memory_policy(
            limit_bytes.map(|bytes| MemoryPolicy::new(Some(bytes), SpillPolicy::FailFast)),
        );
        assert_eq!(
            run(
                &mut query_exec,
                &catalog,
                "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','token')",
            )
            .unwrap()
            .unwrap()
            .rows,
            vec![vec![SqlValue::BigInt(100_001)]]
        );
        assert_eq!(
            run(
                &mut query_exec,
                &catalog,
                "SELECT id, rank FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC, row_id ASC LIMIT 10",
            )
            .unwrap()
            .unwrap()
            .rows,
            expected
                .iter()
                .enumerate()
                .map(|(index, row)| {
                    vec![
                        row[0].clone(),
                        SqlValue::Double(if index == 0 { 1.0 } else { 0.5 }),
                    ]
                })
                .collect::<Vec<_>>()
        );
    }
}

#[test]
#[ignore = "requires the external Japanese FTS plugin and compiled IPADIC"]
fn unindexed_japanese_fts_late_winner_100001_has_exact_bounded_top_ten() {
    let (store, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT '東京都の交通政策' FROM GENERATE_SERIES(1,100000) AS g(n)",
    )
    .unwrap();
    run(&mut exec, &catalog, "INSERT INTO docs VALUES ('交通')").unwrap();

    let policy = MemoryPolicy::new(Some(16 * 1024 * 1024), SpillPolicy::FailFast);
    let bridge = TxnBridge::new(store);
    let count_plan = plan_sql(
        &catalog,
        "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','交通','japanese')",
    )
    .pop()
    .unwrap();
    let mut txn = bridge.begin_read().unwrap();
    let mut count = alopex_sql::executor::query::execute_query_streaming_with_policy(
        &mut txn,
        &*catalog.read().unwrap(),
        count_plan,
        Some(&policy),
    )
    .unwrap();
    assert_eq!(
        count.next_row().unwrap(),
        Some(vec![SqlValue::BigInt(100_001)])
    );
    assert_eq!(count.next_row().unwrap(), None);

    let top_plan = plan_sql(
        &catalog,
        "SELECT row_id, rank FROM FTS_SEARCH('docs','body','交通','japanese') ORDER BY rank DESC, row_id ASC LIMIT 10",
    )
    .pop()
    .unwrap();
    let mut txn = bridge.begin_read().unwrap();
    let mut top = alopex_sql::executor::query::execute_query_streaming_with_policy(
        &mut txn,
        &*catalog.read().unwrap(),
        top_plan,
        Some(&policy),
    )
    .unwrap();
    let mut actual = Vec::new();
    while let Some(row) = top.next_row().unwrap() {
        actual.push(row);
    }
    let expected = std::iter::once(vec![SqlValue::BigInt(100_001), SqlValue::Double(1.0)])
        .chain((1..=9).map(|row_id| vec![SqlValue::BigInt(row_id), SqlValue::Double(0.2)]))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[test]
fn fts_streaming_handles_99999_100000_and_100001_hits_scan_and_index() {
    let (_store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE meta(id INTEGER PRIMARY KEY, tag TEXT);",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT g.n, 'token other' FROM GENERATE_SERIES(1, 99999) AS g(n);
         INSERT INTO meta SELECT g.n, 'm' FROM GENERATE_SERIES(1, 99999) AS g(n);",
    )
    .unwrap();

    let count_sql = "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','token')";
    assert_eq!(
        run(&mut exec, &catalog, count_sql).unwrap().unwrap().rows,
        vec![vec![SqlValue::BigInt(99_999)]]
    );

    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (100000, 'token other');
         INSERT INTO meta VALUES (100000, 'm');",
    )
    .unwrap();
    assert_eq!(
        run(&mut exec, &catalog, count_sql).unwrap().unwrap().rows,
        vec![vec![SqlValue::BigInt(100_000)]]
    );

    // Late 100,001st row has higher rank ('token token').
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (100001, 'token token');
         INSERT INTO meta VALUES (100001, 'late-winner');",
    )
    .unwrap();

    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }

        let late = run(&mut exec, &catalog,
            "SELECT id FROM docs WHERE (TO_TSVECTOR(body) @@ TO_TSQUERY('token | other')) AND id > 100000").unwrap().unwrap();
        assert_eq!(late.rows, vec![vec![SqlValue::Integer(100001)]]);
        let hits = run(
            &mut exec,
            &catalog,
            "SELECT COUNT(*) FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token | other')",
        )
        .unwrap()
        .unwrap();
        assert_eq!(hits.rows, vec![vec![SqlValue::BigInt(100001)]]);
        // COUNT(*)
        assert_eq!(
            run(&mut exec, &catalog, count_sql).unwrap().unwrap().rows,
            vec![vec![SqlValue::BigInt(100_001)]]
        );

        // Late top-rank promotion via general TopN path
        let late_top = run(
            &mut exec,
            &catalog,
            "SELECT id, document FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC, id ASC LIMIT 3",
        )
        .unwrap()
        .unwrap();
        assert_eq!(late_top.rows[0][0], SqlValue::Integer(100_001));
        assert_eq!(late_top.rows[1][0], SqlValue::Integer(1));
        assert_eq!(late_top.rows[2][0], SqlValue::Integer(2));

        // Multi-key ORDER BY ASC ties across 10 rows
        let tie_top = run(
            &mut exec,
            &catalog,
            "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC, row_id ASC LIMIT 11",
        )
        .unwrap()
        .unwrap();
        let expected_ids: Vec<Vec<SqlValue>> = std::iter::once(vec![SqlValue::Integer(100_001)])
            .chain((1..=10).map(|i| vec![SqlValue::Integer(i)]))
            .collect();
        assert_eq!(tie_top.rows, expected_ids);

        // Unranked OFFSET 100000 leaves exact 1 remaining row
        let offset_rem = run(
            &mut exec,
            &catalog,
            "SELECT row_id FROM FTS_SEARCH('docs','body','token') LIMIT 5 OFFSET 100000",
        )
        .unwrap()
        .unwrap();
        assert_eq!(offset_rem.rows.len(), 1);
        assert_eq!(offset_rem.rows[0][0], SqlValue::BigInt(100_001));

        // FETCH FIRST ... WITH TIES
        let ties = run(
            &mut exec,
            &catalog,
            "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC FETCH FIRST 1 ROWS WITH TIES",
        )
        .unwrap()
        .unwrap();
        assert_eq!(ties.rows, vec![vec![SqlValue::Integer(100_001)]]);

        // JOIN + WHERE
        let joined = run(
            &mut exec,
            &catalog,
            "SELECT m.id, m.tag FROM FTS_SEARCH('docs','body','token') AS f JOIN meta AS m ON m.id = f.row_id WHERE f.rank > 0 ORDER BY m.id DESC LIMIT 2",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            joined.rows,
            vec![
                vec![
                    SqlValue::Integer(100_001),
                    SqlValue::Text("late-winner".into())
                ],
                vec![SqlValue::Integer(100_000), SqlValue::Text("m".into())],
            ]
        );
    }
}

#[test]
fn fts_limit_early_stop_does_not_buffer_all_matches() {
    let (store, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT 'alpha beta' FROM GENERATE_SERIES(1, 500)",
    )
    .unwrap();

    // Limit=1 stream consumes only first match without forcing full scan/index drain.
    let plan = plan_sql(
        &catalog,
        "SELECT row_id FROM FTS_SEARCH('docs','body','alpha') LIMIT 1",
    )
    .pop()
    .unwrap();
    let bridge = TxnBridge::new(Arc::clone(&store));
    let mut txn = bridge.begin_read().unwrap();
    let guard = catalog.read().unwrap();
    let mut stream =
        alopex_sql::executor::query::execute_query_streaming(&mut txn, &*guard, plan).unwrap();
    let first = stream.next_row().unwrap().unwrap();
    assert_eq!(first, vec![SqlValue::BigInt(1)]);
    assert!(stream.next_row().unwrap().is_none());
}

#[test]
fn memory_policy_boundaries_and_fail_fast_vs_spill_to_disk() {
    let (_store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE items(id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    let payload = "token ".repeat(20);
    for id in 1..=100 {
        run(
            &mut exec,
            &catalog,
            &format!("INSERT INTO items VALUES ({id}, '{payload}{id}')"),
        )
        .unwrap();
    }
    run(
        &mut exec,
        &catalog,
        "CREATE INDEX items_fts ON items(body) USING FTS",
    )
    .unwrap();

    // Unlimited (`None`) baseline
    exec.set_memory_policy(None);
    let expected = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap()
    .unwrap();
    assert_eq!(expected.rows.len(), 100);

    // Some(0) fails closed cleanly
    exec.set_memory_policy(Some(MemoryPolicy::new(Some(0), SpillPolicy::FailFast)));
    let zero_err = run(
        &mut exec,
        &catalog,
        "SELECT row_id FROM FTS_SEARCH('items','body','token')",
    )
    .unwrap_err();
    assert!(matches!(zero_err, ExecutorError::ResourceExhausted { .. }));

    // Some(0) with SpillToDisk also fails closed cleanly (0-byte budget cannot hold single row)
    let spill_dir = tempfile::tempdir().unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(0),
        SpillPolicy::SpillToDisk {
            directory: spill_dir.path().to_path_buf(),
        },
    )));
    let zero_spill_err = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap_err();
    assert!(matches!(
        zero_spill_err,
        ExecutorError::ResourceExhausted { .. }
    ));
    assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);

    // Tight budget (1,631 B for 21 tokens, decoded row and cursor): un-sorted streaming batch shrink succeeds under FailFast;
    // ORDER BY sort fails under FailFast but succeeds under SpillToDisk with 0 leftover files.
    let tight = MemoryPolicy::new(Some(1642), SpillPolicy::FailFast);
    exec.set_memory_policy(Some(tight));
    let stream_ok = run(
        &mut exec,
        &catalog,
        "SELECT row_id FROM FTS_SEARCH('items','body','token')",
    )
    .unwrap()
    .unwrap();
    assert_eq!(stream_ok.rows.len(), 100);

    let sort_err = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap_err();
    assert!(matches!(sort_err, ExecutorError::ResourceExhausted { .. }));

    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(1642),
        SpillPolicy::SpillToDisk {
            directory: spill_dir.path().to_path_buf(),
        },
    )));
    let spill_sorted = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap()
    .unwrap();
    assert_eq!(spill_sorted.rows, expected.rows);
    assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);

    // Spill I/O failure reports InvalidOperation (not ResourceExhausted) and cleans up
    let bad_spill_file = spill_dir.path().join("file_not_dir");
    std::fs::write(&bad_spill_file, b"x").unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(1642),
        SpillPolicy::SpillToDisk {
            directory: bad_spill_file,
        },
    )));
    let io_err = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap_err();
    assert!(
        matches!(io_err, ExecutorError::InvalidOperation { .. }),
        "expected InvalidOperation on spill I/O error, got {io_err:?}"
    );
    assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 1);
    std::fs::remove_file(spill_dir.path().join("file_not_dir")).unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(1642),
        SpillPolicy::SpillToDisk {
            directory: spill_dir.path().to_path_buf(),
        },
    )));
    let recovered = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap()
    .unwrap();
    assert_eq!(recovered.rows, expected.rows);
    assert_eq!(std::fs::read_dir(spill_dir.path()).unwrap().count(), 0);
}

#[test]
fn late_materialization_defers_headline_across_topn_and_preserves_snapshot() {
    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    let padding = " ".repeat(524_288 - 11);
    run(
        &mut exec,
        &catalog,
        &format!("INSERT INTO docs VALUES (1, 'match other{padding}'), (2, 'match match')"),
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "CREATE INDEX docs_fts ON docs(body) USING FTS",
    )
    .unwrap();

    run(
        &mut exec,
        &catalog,
        &format!(
            "UPDATE docs SET body = body || '{}' WHERE id = 1",
            " ".repeat(524_288)
        ),
    )
    .unwrap();

    // Row 1's headline would exceed 1 MiB, but ORDER BY rank DESC LIMIT 1 only materializes Row 2.
    let res = run(
        &mut exec,
        &catalog,
        "SELECT id, headline FROM FTS_SEARCH('docs','body','match') ORDER BY rank DESC LIMIT 1",
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        res.rows,
        vec![vec![
            SqlValue::Integer(2),
            SqlValue::Text("<b>match</b> <b>match</b>".into()),
        ]]
    );

    // Snapshot isolation across concurrent committed write while streaming with late materialization.
    let plan = plan_sql(
        &catalog,
        "SELECT id, headline FROM FTS_SEARCH('docs','body','match') ORDER BY id DESC LIMIT 1",
    )
    .pop()
    .unwrap();
    let bridge = TxnBridge::new(Arc::clone(&store));
    let mut read_txn = bridge.begin_read().unwrap();
    let guard = catalog.read().unwrap();
    let mut stream =
        alopex_sql::executor::query::execute_query_streaming(&mut read_txn, &*guard, plan).unwrap();
    drop(guard);

    // Concurrent committed write modifies row 2 after read snapshot started.
    run(
        &mut exec,
        &catalog,
        "UPDATE docs SET body = 'updated differently' WHERE id = 2",
    )
    .unwrap();

    let row = stream.next_row().unwrap().unwrap();
    assert_eq!(
        row,
        vec![
            SqlValue::Integer(2),
            SqlValue::Text("<b>match</b> <b>match</b>".into()),
        ]
    );
}

#[test]
fn upper_sql_spill_io_errors_clean_up_and_executor_recovers() {
    use alopex_core::sql::spill::{SpillIoFault, set_spill_io_fault};
    let (_store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE items(id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO items SELECT g.n, 'token' FROM GENERATE_SERIES(1, 25) AS g(n)",
    )
    .unwrap();
    let sql = "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC";
    let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
    let directory = tempfile::tempdir().unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(384),
        SpillPolicy::SpillToDisk {
            directory: directory.path().to_path_buf(),
        },
    )));
    for fault in [
        SpillIoFault::Write,
        SpillIoFault::Reopen,
        SpillIoFault::Read,
    ] {
        set_spill_io_fault(Some(fault));
        let error = run(&mut exec, &catalog, sql).unwrap_err();
        set_spill_io_fault(None);
        assert!(
            matches!(error, ExecutorError::InvalidOperation { .. }),
            "{error:?}"
        );
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}

#[test]
fn sql_window_policy_matrix_preserves_peers_and_partition_boundaries() {
    use alopex_sql::executor::memory::SpillMetricsSink;
    use std::sync::atomic::{AtomicU64, Ordering};
    #[derive(Default)]
    struct Spills(AtomicU64);
    impl SpillMetricsSink for Spills {
        fn record_spill(&self, _bytes: u64, files: u64) {
            self.0.fetch_add(files, Ordering::Relaxed);
        }
    }
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE w(id INT PRIMARY KEY, p INT, k INT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w VALUES (1,1,2),(2,1,1),(3,1,1),(4,2,NULL),(5,2,3),(6,3,1)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w SELECT g.n + 10, 1, 1 FROM GENERATE_SERIES(1, 600) AS g(n)",
    )
    .unwrap();
    let queries = [
        "SELECT id, ROW_NUMBER() OVER(PARTITION BY p ORDER BY k), RANK() OVER(PARTITION BY p ORDER BY k), DENSE_RANK() OVER(PARTITION BY p ORDER BY k) FROM w ORDER BY id",
        "SELECT id, SUM(k) OVER(PARTITION BY p ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w ORDER BY id",
        "SELECT id, SUM(k) OVER(PARTITION BY p ORDER BY k ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) FROM w ORDER BY id",
        "SELECT id, SUM(k) OVER(PARTITION BY p ORDER BY k) FROM w ORDER BY id",
        "SELECT id, COUNT(*) OVER(PARTITION BY p), SUM(k) OVER(PARTITION BY p ORDER BY k ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w ORDER BY id",
        "SELECT id, PERCENT_RANK() OVER(PARTITION BY p ORDER BY k), CUME_DIST() OVER(PARTITION BY p ORDER BY k), NTILE(2) OVER(PARTITION BY p ORDER BY k) FROM w ORDER BY id",
        "SELECT id, RANK() OVER(PARTITION BY p ORDER BY k), RANK() OVER(PARTITION BY k ORDER BY p) FROM w ORDER BY id DESC LIMIT 3",
    ];
    let directory = tempfile::tempdir().unwrap();
    for sql in queries {
        exec.set_memory_policy(None);
        let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
        for limit in [None, Some(1_000_000), Some(4096), Some(0)] {
            for spill in [false, true] {
                let metrics = Arc::new(Spills::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(
                        limit,
                        if spill {
                            SpillPolicy::SpillToDisk {
                                directory: directory.path().to_path_buf(),
                            }
                        } else {
                            SpillPolicy::FailFast
                        },
                    )
                    .with_metrics(metrics.clone()),
                ));
                match run(&mut exec, &catalog, sql) {
                    Ok(result) => {
                        assert_eq!(result.unwrap().rows, expected, "{sql} {limit:?} {spill}")
                    }
                    Err(error) => {
                        assert!(
                            limit == Some(0) || (!spill && limit == Some(4096)),
                            "unexpected {error:?}: {sql} {limit:?} {spill}"
                        );
                        assert!(
                            matches!(error, ExecutorError::ResourceExhausted { .. }),
                            "{error:?}"
                        );
                    }
                }
                if spill && limit == Some(4096) {
                    assert!(
                        metrics.0.load(Ordering::Relaxed) > 0,
                        "must observe actual SD: {sql}"
                    );
                }
                assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
                exec.set_memory_policy(None);
                assert_eq!(
                    run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
                    expected
                );
            }
        }
    }
}

#[test]
fn final_text_projection_width_does_not_change_topk_spill_bytes() {
    use alopex_sql::executor::memory::SpillMetricsSink;
    use std::sync::atomic::{AtomicU64, Ordering};
    #[derive(Default)]
    struct Bytes(AtomicU64);
    impl SpillMetricsSink for Bytes {
        fn record_spill(&self, bytes: u64, _: u64) {
            self.0.fetch_add(bytes, Ordering::Relaxed);
        }
    }
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE widths(id INT PRIMARY KEY, payload TEXT, binary_payload BLOB)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO widths SELECT g.n, 'x', CAST('x' AS BLOB) FROM GENERATE_SERIES(1, 100) AS g(n)",
    )
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    for spill in [false, true] {
        let mut totals = Vec::new();
        for width in [1, 8192] {
            exec.set_memory_policy(None);
            run(
                &mut exec,
                &catalog,
                &format!(
                    "UPDATE widths SET payload = '{0}', binary_payload = CAST('{0}' AS BLOB)",
                    "x".repeat(width)
                ),
            )
            .unwrap();
            let metrics = Arc::new(Bytes::default());
            exec.set_memory_policy(Some(
                MemoryPolicy::new(
                    Some(4096),
                    if spill {
                        SpillPolicy::SpillToDisk {
                            directory: directory.path().to_path_buf(),
                        }
                    } else {
                        SpillPolicy::FailFast
                    },
                )
                .with_metrics(metrics.clone()),
            ));
            let rows = run(
                &mut exec,
                &catalog,
                "SELECT payload, binary_payload FROM widths ORDER BY id DESC LIMIT 3",
            )
            .unwrap()
            .unwrap()
            .rows;
            assert_eq!(
                rows,
                vec![
                    vec![
                        SqlValue::Text("x".repeat(width)),
                        SqlValue::Blob(vec![b'x'; width])
                    ];
                    3
                ]
            );
            totals.push(metrics.0.load(Ordering::Relaxed));
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        }
        assert_eq!(
            totals[0], totals[1],
            "final payload width changed retained sort state"
        );
    }
}

#[derive(Default)]
struct LiteralOwners(std::sync::Mutex<Vec<(&'static str, u64, u64, u64)>>);
impl alopex_sql::executor::memory::SpillMetricsSink for LiteralOwners {
    fn record_spill(&self, _: u64, _: u64) {
        panic!("fixed fixture must not spill");
    }
    fn record_memory(&self, stage: &'static str, owner: u64, used: u64, peak: u64) {
        self.0.lock().unwrap().push((stage, owner, used, peak));
    }
}

#[test]
fn phrase_scratch_is_admitted_with_live_token_and_cursor_capacity() {
    for indexed in [false, true] {
        let (_, catalog, mut exec) = setup();
        run(
            &mut exec,
            &catalog,
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        )
        .unwrap();
        run(
            &mut exec,
            &catalog,
            &format!("INSERT INTO docs VALUES (1,'{}')", "a ".repeat(20)),
        )
        .unwrap();
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        // Decoded 96+40, token slots/text 20*(56+1), two 22-byte position arrays.
        // Indexed: two cursors/heap slots/terms, one live four-ID buffer, one candidate.
        let peak = 136 + 1140 + 44 + if indexed { 2 * 89 + 32 + 8 } else { 0 };
        for (sql, expected) in [
            (
                "SELECT row_id FROM FTS_SEARCH('docs','body','(a | b) <-> a')",
                SqlValue::BigInt(1),
            ),
            (
                "SELECT id FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('(a | b) <-> a')",
                SqlValue::Integer(1),
            ),
        ] {
            let tree = if sql.contains(" @@ ") {
                "(a | b) <-> a".len() as u64 + 3 + 4 * size_of::<alopex_sql::fts::Query>() as u64
            } else {
                6 + 3 + 4 * size_of::<alopex_sql::fts::Query>() as u64
            };
            let peak = peak + tree;
            for limit in [peak - 1, peak] {
                let sink = Arc::new(LiteralOwners::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(Some(limit), SpillPolicy::FailFast)
                        .with_metrics(sink.clone()),
                ));
                let result = run(&mut exec, &catalog, sql);
                if limit == peak {
                    assert_eq!(result.unwrap().unwrap().rows, vec![vec![expected.clone()]]);
                    assert_eq!(sink.0.lock().unwrap().iter().map(|e| e.3).max(), Some(peak));
                } else {
                    assert!(
                        matches!(result,Err(ExecutorError::ResourceExhausted { message }) if message == format!("query memory limit exceeded: {peak} bytes (limit {limit})"))
                    );
                }
            }
        }
    }
}

#[test]
fn builtin_phrase_union_preserves_positions_rank_and_highlight() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (1,'ΟΣ cat tail'),(2,'x CAT'),(3,'cat ΟΣ'),(4,'ΟΣ tail cat')",
    )
    .unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let sql = "SELECT row_id,rank,headline FROM FTS_SEARCH('docs','body','(x | ος) <-> cat') ORDER BY row_id";
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(16384), SpillPolicy::FailFast)));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            vec![
                vec![
                    SqlValue::BigInt(1),
                    SqlValue::Double(2.0 / 3.0),
                    SqlValue::Text("<b>ΟΣ</b> <b>cat</b> tail".into())
                ],
                vec![
                    SqlValue::BigInt(2),
                    SqlValue::Double(1.0),
                    SqlValue::Text("<b>x</b> <b>CAT</b>".into())
                ]
            ]
        );
    }
}

#[test]
fn builtin_analysis_denial_and_limit_release_the_source_owner() {
    check_denial_and_limit(
        "SELECT row_id FROM FTS_SEARCH('docs','body','a')",
        SqlValue::BigInt(1),
    );
}

#[test]
fn builtin_predicate_denial_and_limit_release_the_source_owner() {
    check_denial_and_limit(
        "SELECT id FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('a')",
        SqlValue::Integer(1),
    );
}

fn check_denial_and_limit(sql: &str, expected: SqlValue) {
    for indexed in [false, true] {
        let (_, catalog, mut exec) = setup();
        run(
            &mut exec,
            &catalog,
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        )
        .unwrap();
        let long = "a ".repeat(4096);
        run(
            &mut exec,
            &catalog,
            &format!("INSERT INTO docs VALUES(1,'a'),(2,'{long}')"),
        )
        .unwrap();
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        ] {
            let sink = Arc::new(LiteralOwners::default());
            exec.set_memory_policy(Some(
                MemoryPolicy::new(Some(16384), policy).with_metrics(sink.clone()),
            ));
            let exact_index_row = indexed && !sql.contains(" @@ ");
            if exact_index_row {
                // The posting list is the match set, so the 4096-token document
                // is not decoded. Ample budget keeps one 256-id batch:
                // query 7 + cursor 72+16+term1 + batch 2048 + candidate 8
                // + identity row 5*48 + Row 32.
                let peak = 7 + 72 + 16 + 1 + 256 * 8 + 8 + 5 * 48 + 32;
                let result = run(&mut exec, &catalog, sql).unwrap().unwrap();
                assert_eq!(
                    result.rows,
                    vec![vec![SqlValue::BigInt(1)], vec![SqlValue::BigInt(2)]]
                );
                let events = sink.0.lock().unwrap();
                assert_eq!(events.iter().map(|event| event.3).max(), Some(peak));
                assert!(events.iter().all(|event| event.2 < 8192));
                assert_eq!(events.last().unwrap().2, 0);
            } else {
                let query_term_bytes = if sql.contains(" @@ ") { 2 } else { 7 };
                let requested = query_term_bytes
                    + 96
                    + 8192
                    + 4096 * (56 + 1)
                    + if indexed { 89 + 32 + 8 } else { 0 };
                let err = run(&mut exec, &catalog, sql);
                assert!(
                    matches!(err, Err(ExecutorError::ResourceExhausted { ref message }) if message == &format!("query memory limit exceeded: {requested} bytes (limit 16384)")),
                    "indexed={indexed} requested={requested} err={err:?} events={:?}",
                    sink.0.lock().unwrap()
                );
                assert_eq!(sink.0.lock().unwrap().last().unwrap().2, 0);
            }
            sink.0.lock().unwrap().clear();
            assert_eq!(
                run(&mut exec, &catalog, &format!("{sql} LIMIT 1"))
                    .unwrap()
                    .unwrap()
                    .rows,
                vec![vec![expected.clone()]]
            );
            // Charging the unread second row alone would exceed 8192 bytes.
            assert!(sink.0.lock().unwrap().iter().all(|e| e.2 < 8192));
            assert_eq!(sink.0.lock().unwrap().last().unwrap().2, 0);
        }
    }
}

#[test]
fn literal_fts_source_scan_posting_sql_boundaries() {
    check_literal_source_boundaries(
        "SELECT row_id FROM FTS_SEARCH('docs','body','token')",
        SqlValue::BigInt(1),
        373 + 11 - 32,
        // Indexed exact row_id keeps the posting batch beside the identity row.
        // query 11 + cursor 72+16+term5 + batch 34*8 + candidate 8
        // + five slots 5*48 + one Row 32 = 656.
        Some(11 + 72 + 16 + 5 + 34 * 8 + 8 + 5 * 48 + 32),
    );
}

#[test]
fn builtin_headline_output_is_admitted_with_live_tokens() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    let body = "a ".repeat(2048);
    run(
        &mut exec,
        &catalog,
        &format!("INSERT INTO docs VALUES(1, '{body}')"),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for spill in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        // decoded 4192, tokens 116736, output 18432. Hydration also owns a 272-byte row.
        for (suffix, peak) in [("", 139367), (" ORDER BY rank DESC LIMIT 1", 139639)] {
            let sql = format!("SELECT headline FROM FTS_SEARCH('docs','body','a'){suffix}");
            if !suffix.is_empty() {
                // Scoring fits at 120928. Late Highlight needs the incoming 272-byte row too.
                exec.set_memory_policy(Some(MemoryPolicy::new(Some(121206), spill.clone())));
                let error = run(&mut exec, &catalog, &sql).unwrap_err();
                assert!(matches!(error, ExecutorError::ResourceExhausted { message }
                    if message == "query memory limit exceeded: 121207 bytes (limit 121206)"));
                let unselected =
                    format!("SELECT row_id FROM FTS_SEARCH('docs','body','a'){suffix}");
                assert_eq!(
                    run(&mut exec, &catalog, &unselected).unwrap().unwrap().rows,
                    vec![vec![SqlValue::BigInt(1)]]
                );
            }
            for limit in [Some(0), Some(peak - 1), Some(peak), Some(peak + 1), None] {
                let sink = Arc::new(LiteralOwners::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(limit, spill.clone()).with_metrics(sink.clone()),
                ));
                let result = run(&mut exec, &catalog, &sql);
                if limit.is_some_and(|v| v < peak) {
                    let error = result.unwrap_err();
                    assert!(
                        matches!(error, ExecutorError::ResourceExhausted { .. }),
                        "{error:?}"
                    );
                    if limit == Some(peak - 1) {
                        assert!(
                            error.to_string().contains(&format!("{peak} bytes")),
                            "{error}"
                        );
                    }
                } else {
                    assert_eq!(
                        result.unwrap().unwrap().rows,
                        vec![vec![SqlValue::Text("<b>a</b> ".repeat(2048))]]
                    );
                }
                if limit != Some(0) {
                    let stage = if suffix.is_empty() {
                        "source"
                    } else {
                        "hydrate"
                    };
                    let events = sink.0.lock().unwrap();
                    let mut observations = events.iter().filter(|e| e.0 == stage);
                    let first = observations.next().unwrap();
                    assert!(observations.all(|e| e.1 == first.1));
                    assert_eq!(events.iter().rfind(|e| e.0 == stage).unwrap().2, 0);
                    let expected_peak = if limit == Some(peak - 1) {
                        peak - 18432
                    } else {
                        peak
                    };
                    assert_eq!(
                        events.iter().filter(|e| e.0 == stage).map(|e| e.3).max(),
                        Some(expected_peak)
                    );
                }
            }
        }
    }
}

#[test]
fn joined_english_headline_preserves_original_offsets() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (1,'ΟΣ''s cats & Cats')",
    )
    .unwrap();
    let sql = "SELECT f.headline FROM FTS_SEARCH('docs','body','cat','english') AS f(row_id,document,rank,headline) JOIN docs AS d ON f.id=d.id";
    for limit in [None, Some(8192)] {
        exec.set_memory_policy(Some(MemoryPolicy::new(limit, SpillPolicy::FailFast)));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            vec![vec![SqlValue::Text(
                "ΟΣ's <b>cats</b> & <b>Cats</b>".into()
            )]]
        );
    }
}

#[test]
fn literal_headline_source() {
    check_literal_source_boundaries(
        "SELECT headline FROM FTS_SEARCH('docs','body','token')",
        SqlValue::Text("<b>token</b>".into()),
        385 + 11 - 32,
        None,
    );
}

#[test]
fn literal_builtin_predicate_scan_posting_sql_boundaries() {
    check_literal_source_boundaries(
        "SELECT id FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token')",
        SqlValue::Integer(1),
        162 + 5 + 5,
        None,
    );
}

fn check_literal_source_boundaries(
    sql: &str,
    expected: SqlValue,
    scan_peak: u64,
    indexed_fixed_point: Option<u64>,
) {
    // Decoded slots 2*48 + document5 = 101. Token56 + text5 = 61.
    // Output slots 5*48 + Row32 = 272, live alongside the decoded row.
    // Indexed owner adds cursor72 + heap16 + term5 + bridge capacity32 + candidate8.
    for indexed in [false, true] {
        let (_store, catalog, mut exec) = setup();
        run(
            &mut exec,
            &catalog,
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        )
        .unwrap();
        run(&mut exec, &catalog, "INSERT INTO docs VALUES(1, 'token')").unwrap();
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let spill_dir = tempfile::tempdir().unwrap();
        for spill in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: spill_dir.path().to_path_buf(),
            },
        ] {
            let minimum = if indexed {
                indexed_fixed_point.unwrap_or(scan_peak + 133)
            } else {
                scan_peak
            };
            for limit in [
                Some(0),
                Some(minimum - 1),
                Some(minimum),
                Some(minimum + 1),
                None,
            ] {
                let sink = Arc::new(LiteralOwners::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(limit, spill.clone()).with_metrics(sink.clone()),
                ));
                let result = run(&mut exec, &catalog, sql);
                if limit.is_some_and(|v| v < minimum) {
                    let requested = if limit == Some(0) {
                        if sql.contains("FTS_SEARCH") {
                            144
                        } else if indexed {
                            32 + 5
                        } else {
                            101
                        }
                    } else {
                        minimum
                    };
                    assert!(
                        matches!(result, Err(ExecutorError::ResourceExhausted { ref message }) if message == &format!("query memory limit exceeded: {requested} bytes (limit {})", limit.unwrap())),
                        "sql={sql} indexed={indexed} limit={limit:?} minimum={minimum} requested={requested} result={result:?}"
                    );
                } else {
                    assert_eq!(result.unwrap().unwrap().rows, vec![vec![expected.clone()]]);
                    let events = sink.0.lock().unwrap();
                    let owner = events.iter().find(|e| e.0 == "source").unwrap().1;
                    assert!(events.iter().all(|e| e.0 == "source" && e.1 == owner));
                    assert_eq!(
                        events.iter().map(|e| e.3).max(),
                        Some(if indexed && limit.is_none() {
                            93 + 256 * 8 + if sql.contains("FTS_SEARCH") { 11 } else { 0 }
                        } else if indexed
                            && !sql.contains("FTS_SEARCH")
                            && limit == Some(minimum + 1)
                        {
                            minimum + 1 // Posting refill also reserves its range bounds.
                        } else {
                            minimum
                        })
                    );
                    assert_eq!(events.last().unwrap().2, 0);
                }
                exec.set_memory_policy(None);
                assert_eq!(
                    run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
                    vec![vec![expected.clone()]]
                );
            }
        }
    }
}

#[test]
fn literal_sql_entry_aggregate_and_window_owners() {
    let (_store, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE ints(k INTEGER)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO ints VALUES(7)").unwrap();
    // Hash group key4 + COUNT state32 + output key4/count8 =48. Window partition
    // Vec header24 plus INTEGER4 =28; ROW_NUMBER has no ordering key.
    for (sql, stage, peak, expected) in [
        (
            "SELECT k, COUNT(*) FROM ints GROUP BY k",
            "aggregate",
            48,
            vec![SqlValue::Integer(7), SqlValue::BigInt(1)],
        ),
        (
            "SELECT k, ROW_NUMBER() OVER (PARTITION BY k) FROM ints",
            "window",
            28,
            vec![SqlValue::Integer(7), SqlValue::BigInt(1)],
        ),
    ] {
        let sink = Arc::new(LiteralOwners::default());
        exec.set_memory_policy(Some(
            MemoryPolicy::new(Some(4096), SpillPolicy::FailFast).with_metrics(sink.clone()),
        ));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            vec![expected]
        );
        let events = sink.0.lock().unwrap();
        let own: Vec<_> = events.iter().filter(|e| e.0 == stage).collect();
        assert!(!own.is_empty(), "SQL did not connect {stage}");
        assert!(own.iter().all(|e| e.1 == own[0].1));
        assert_eq!(own.iter().map(|e| e.3).max(), Some(peak));
    }
}

#[test]
fn adaptive_postings_rewind_preserves_or_predicates_and_variable_width() {
    let (_store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    for id in 1..=40 {
        let payload = "x".repeat(if id % 3 == 0 { 250 } else { 8 });
        run(
            &mut exec,
            &catalog,
            &format!("INSERT INTO docs VALUES ({id}, 'alpha beta {payload}')"),
        )
        .unwrap();
    }
    run(
        &mut exec,
        &catalog,
        "CREATE INDEX docs_fts ON docs(body) USING FTS",
    )
    .unwrap();
    let sql =
        "SELECT row_id, document FROM FTS_SEARCH('docs','body','alpha | beta') WHERE row_id > 5";
    let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
    assert_eq!(expected.len(), 35);
    let spill_dir = tempfile::tempdir().unwrap();
    for policy in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: spill_dir.path().to_path_buf(),
        },
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(1120), policy)));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
    }
}

#[test]
fn builtin_predicate_phrase_unicode_and_compound_residual() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (1,'ΟΣ cat'),(2,'x CAT'),(3,'ος tail cat'),(4,NULL),(5,'cat')",
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        ] {
            exec.set_memory_policy(Some(MemoryPolicy::new(Some(16384), policy)));
            let predicate = "TO_TSVECTOR(body) @@ TO_TSQUERY('(x | ος) <-> cat')";
            let projected = run(
                &mut exec,
                &catalog,
                &format!("SELECT body FROM docs WHERE {predicate} ORDER BY id"),
            )
            .unwrap()
            .unwrap()
            .rows;
            assert_eq!(
                projected,
                vec![
                    vec![SqlValue::Text("ΟΣ cat".into())],
                    vec![SqlValue::Text("x CAT".into())]
                ]
            );
            for (filter, expected) in [
                (predicate.to_owned(), vec![1, 2]),
                (format!("({predicate}) AND id > 1"), vec![2]),
                (format!("({predicate}) OR id = 4"), vec![1, 2, 4]),
            ] {
                let rows = run(
                    &mut exec,
                    &catalog,
                    &format!("SELECT id FROM docs WHERE {filter} ORDER BY id"),
                )
                .unwrap()
                .unwrap()
                .rows;
                assert_eq!(
                    rows,
                    expected
                        .into_iter()
                        .map(|id| vec![SqlValue::Integer(id)])
                        .collect::<Vec<_>>()
                );
            }
        }
    }
}

#[test]
fn builtin_predicate_preserves_vector_representation_limit() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT REPEAT('a',1048572)",
    )
    .unwrap();
    let sql = "SELECT COUNT(*) FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('a:*')";
    assert_eq!(
        run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
        vec![vec![SqlValue::BigInt(1)]]
    );
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT REPEAT('a',1048573)",
    )
    .unwrap();
    assert!(
        run(&mut exec, &catalog, sql)
            .unwrap_err()
            .to_string()
            .contains("TSVECTOR exceeds 1048576 bytes")
    );
}

#[test]
fn scalar_fts_projected_builtins_return_original_spans_and_rank() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT, config TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES(1,'ΟΣ cats dog','english')",
    )
    .unwrap();
    let sql = "SELECT TO_TSVECTOR(body) @@ TO_TSQUERY('ος | cat:*'), TS_RANK(TO_TSVECTOR(body), PLAINTO_TSQUERY('dog')), TS_HEADLINE(config, body, TO_TSQUERY('ος | cat:*')) FROM docs";
    for limit in [None, Some(8192)] {
        exec.set_memory_policy(Some(MemoryPolicy::new(limit, SpillPolicy::FailFast)));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            vec![vec![
                SqlValue::Boolean(true),
                SqlValue::Double(1.0 / 3.0),
                SqlValue::Text("<b>ΟΣ</b> <b>cats</b> dog".into())
            ]]
        );
    }
}

#[test]
fn scalar_projection_literal_owner_boundaries() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO docs VALUES('a')").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let long = "a".repeat(3000);
    let large_rhs = format!("SELECT TS_RANK(TO_TSVECTOR(body), TO_TSQUERY('{long}')) FROM docs");
    // Row header, input slot, document byte and one projected slot.
    let base = 32 + 48 + 1 + 48;
    for (sql, peak, value) in [
        (
            "SELECT TO_TSVECTOR(body) @@ 'a' FROM docs",
            base + 1 + 57,
            SqlValue::Boolean(true),
        ),
        (
            "SELECT TS_RANK(TO_TSVECTOR(body), 'a') FROM docs",
            base + 1 + 57,
            SqlValue::Double(1.0),
        ),
        (
            "SELECT TS_HEADLINE(body, 'a') FROM docs",
            base + 1 + 57 + 8,
            SqlValue::Text("<b>a</b>".into()),
        ),
        (large_rhs.as_str(), base + 6000 + 57, SqlValue::Double(0.0)),
        (
            "SELECT TS_RANK(TO_TSVECTOR(REPEAT(body,2048)), 'a:*') FROM docs",
            base + 2048 + 1 + 56 + 2048,
            SqlValue::Double(1.0),
        ),
    ] {
        for spill in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        ] {
            for limit in [Some(0), Some(peak - 1), Some(peak), Some(peak + 1), None] {
                let sink = Arc::new(LiteralOwners::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(limit, spill.clone()).with_metrics(sink.clone()),
                ));
                let result = run(&mut exec, &catalog, sql);
                if let Some(limit) = limit.filter(|n| *n < peak) {
                    assert!(
                        result.is_err(),
                        "{sql} at {limit}, events {:?}",
                        sink.0.lock().unwrap()
                    );
                    let error = result.unwrap_err();
                    assert!(
                        matches!(&error, ExecutorError::ResourceExhausted { .. }),
                        "{error:?}"
                    );
                    if limit != 0 {
                        assert!(
                            error.to_string().contains(&format!("{peak} bytes")),
                            "{sql}: {error}"
                        );
                    }
                } else {
                    assert_eq!(result.unwrap().unwrap().rows, vec![vec![value.clone()]]);
                    assert_eq!(
                        sink.0
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|e| e.0 == "projection")
                            .map(|e| e.3)
                            .max(),
                        Some(peak),
                        "{sql}"
                    );
                }
                assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
            }
        }
    }
}

#[test]
fn scalar_derived_configuration_documents_and_vector_positions() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(body TEXT, config TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES('ΟΣ cats','eng'),(NULL,'eng')",
    )
    .unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(Some(8192), SpillPolicy::FailFast)));
    let result=run(&mut exec,&catalog,"SELECT TS_RANK(TO_TSVECTOR(c, body || ' dogs'), TO_TSQUERY(c, 'cat <-> dog')), TS_HEADLINE(c, body || ' dogs', PLAINTO_TSQUERY(c,'dogs')) FROM (SELECT body, config || 'lish' AS c FROM docs) AS d").unwrap().unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![
                SqlValue::Double(2.0 / 3.0),
                SqlValue::Text("ΟΣ cats <b>dogs</b>".into())
            ],
            vec![SqlValue::Null, SqlValue::Null]
        ]
    );
    let result=run(&mut exec,&catalog,"SELECT TS_RANK('''cat'':2,8 ''dog'':8,9', 'cat <-> dog'), TS_RANK('''cat'':2 ''dog'':9','cat <-> dog')").unwrap().unwrap();
    assert_eq!(
        result.rows,
        vec![vec![SqlValue::Double(1.0), SqlValue::Double(0.0)]]
    );
    assert_eq!(run(&mut exec,&catalog,r#"SELECT TS_RANK(TO_TSVECTOR('english', body),WEBSEARCH_TO_TSQUERY('english','"ΟΣ cats" OR -dogs')) FROM docs"#).unwrap().unwrap().rows,vec![vec![SqlValue::Double(1.0)],vec![SqlValue::Null]]);
    assert_eq!(run(&mut exec,&catalog,"SELECT body FROM docs WHERE TO_TSVECTOR(config || 'lish',body || ' dogs') @@ PLAINTO_TSQUERY('english','dogs')").unwrap().unwrap().rows,vec![vec![SqlValue::Text("ΟΣ cats".into())]]);
    exec.set_memory_policy(Some(MemoryPolicy::new(Some(0), SpillPolicy::FailFast)));
    assert!(matches!(
        run(&mut exec, &catalog, "SELECT TS_HEADLINE('a','a')"),
        Err(ExecutorError::ResourceExhausted { .. })
    ));
}

#[test]
fn fts_constructor_query_and_arguments_overlap_until_consumed() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO docs VALUES('a')").unwrap();
    let dir = tempfile::tempdir().unwrap();
    // Three slots, names, repeated input, normalized AST term and formatted result.
    let peak = 3 * 48 + 4 + 4 + 3 * 3000;
    let sql = "SELECT row_id FROM FTS_SEARCH('docs','body',TO_TSQUERY(REPEAT('q',3000)))";
    exec.set_memory_policy(Some(MemoryPolicy::new(Some(0), SpillPolicy::FailFast)));
    assert!(
        run(&mut exec, &catalog, &format!("{sql} LIMIT 0"))
            .unwrap()
            .unwrap()
            .rows
            .is_empty()
    );
    for policy in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        for limit in [Some(0), Some(peak - 1), Some(peak), Some(peak + 1), None] {
            let sink = Arc::new(LiteralOwners::default());
            exec.set_memory_policy(Some(
                MemoryPolicy::new(limit, policy.clone()).with_metrics(sink.clone()),
            ));
            let result = run(&mut exec, &catalog, sql);
            if limit.is_some_and(|l| l < peak) {
                let error = result.unwrap_err();
                let expected = if limit == Some(0) { 3 * 48 } else { peak };
                assert!(
                    matches!(error,ExecutorError::ResourceExhausted{message} if message==format!("query memory limit exceeded: {expected} bytes (limit {})",limit.unwrap()))
                );
            } else {
                assert!(result.unwrap().unwrap().rows.is_empty());
                assert_eq!(
                    sink.0
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|e| e.0 == "source")
                        .map(|e| e.3)
                        .max(),
                    Some(peak)
                );
            }
            if limit != Some(0) {
                assert_eq!(
                    sink.0
                        .lock()
                        .unwrap()
                        .iter()
                        .rfind(|e| e.0 == "source")
                        .unwrap()
                        .2,
                    0
                );
            }
            assert_eq!(
                run(&mut exec, &catalog, "SELECT 1")
                    .unwrap()
                    .unwrap()
                    .rows
                    .len(),
                1
            );
        }
    }
}

#[test]
fn scalar_denial_before_parser_token_and_output_builders() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO docs VALUES('a')").unwrap();
    let base = 32 + 48 + 1 + 48;
    for (sql, request) in [
        (
            format!(
                "SELECT TS_RANK(TO_TSVECTOR(body),'{}') FROM docs",
                "p".repeat(3000)
            ),
            base + 3000 + 32,
        ),
        (
            "SELECT TO_TSVECTOR(body) @@ 'a' FROM docs".into(),
            base + 1 + 57,
        ),
        (
            "SELECT TS_HEADLINE(body,'a') FROM docs".into(),
            base + 1 + 57 + 8,
        ),
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(
            Some(request - 1),
            SpillPolicy::FailFast,
        )));
        let error = run(&mut exec, &catalog, &sql).unwrap_err();
        assert!(
            matches!(error,ExecutorError::ResourceExhausted{message} if message==format!("query memory limit exceeded: {request} bytes (limit {})",request-1))
        );
        assert_eq!(
            run(&mut exec, &catalog, "SELECT 1")
                .unwrap()
                .unwrap()
                .rows
                .len(),
            1
        );
    }
}

#[test]
fn scalar_projection_keeps_prior_output_and_recovers_after_later_row_denial() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO docs VALUES('a')").unwrap();
    let sql = "SELECT TS_HEADLINE(body,'a'),TS_HEADLINE(body,'a') FROM docs";
    let peak = 32 + 48 + 1 + 2 * 48 + 8 + 1 + 57 + 8;
    let dir = tempfile::tempdir().unwrap();
    for policy in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(peak - 1), policy.clone())));
        assert!(
            matches!(run(&mut exec,&catalog,sql),Err(ExecutorError::ResourceExhausted{message}) if message.contains(&format!("{peak} bytes")))
        );
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(peak), policy)));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            vec![vec![SqlValue::Text("<b>a</b>".into()); 2]]
        );
    }
    run(&mut exec, &catalog, "CREATE TABLE counts(n INT)").unwrap();
    run(&mut exec, &catalog, "INSERT INTO counts VALUES(1),(5000)").unwrap();
    let sql = "SELECT TS_RANK(TO_TSVECTOR(REPEAT('a',n)),'a:*') FROM counts";
    for policy in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(8192), policy)));
        assert!(matches!(
            run(&mut exec, &catalog, sql),
            Err(ExecutorError::ResourceExhausted { .. })
        ));
        assert_eq!(
            run(&mut exec, &catalog, &format!("{sql} LIMIT 1"))
                .unwrap()
                .unwrap()
                .rows,
            vec![vec![SqlValue::Double(1.0)]]
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn flushed_index_posting_read_denies_and_recovers() {
    use alopex_core::{StorageFactory, StorageMode};
    let dir = tempfile::tempdir().unwrap();
    let spill = tempfile::tempdir().unwrap();
    let store = Arc::new(
        StorageFactory::create(StorageMode::Disk {
            path: dir.path().to_owned(),
            config: None,
        })
        .unwrap(),
    );
    let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
    let mut exec = Executor::new(store.clone(), catalog.clone());
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT g.n, 'token' FROM GENERATE_SERIES(1, 1024) AS g(n);
        CREATE INDEX docs_fts ON docs(body) USING FTS",
    )
    .unwrap();
    store.flush().unwrap();
    for query in [
        "SELECT id FROM FTS_SEARCH('docs','body','token') LIMIT 1",
        "SELECT id FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token') LIMIT 1",
    ] {
        let mut query_rows = |policy: Option<&MemoryPolicy>| {
            exec.set_memory_policy(policy.cloned());
            run(&mut exec, &catalog, query).map(|result| result.unwrap().rows)
        };
        let expected = query_rows(None).unwrap();
        assert_eq!(expected.len(), 1);
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: spill.path().to_owned(),
            },
        ] {
            let tight = MemoryPolicy::new(Some(2048), policy.clone());
            assert!(matches!(
                query_rows(Some(&tight)),
                Err(ExecutorError::ResourceExhausted { .. })
            ));
            let ample = MemoryPolicy::new(Some(1 << 20), policy);
            assert_eq!(query_rows(Some(&ample)).unwrap(), expected);
            assert_eq!(std::fs::read_dir(spill.path()).unwrap().count(), 0);
        }
    }
}

#[test]
fn ordinary_budgeted_queries_preserve_sequence_writes() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE SEQUENCE counter START WITH 7").unwrap();
    exec.set_memory_policy(Some(MemoryPolicy::new(Some(4096), SpillPolicy::FailFast)));
    for expected in [7, 8] {
        assert_eq!(
            run(&mut exec, &catalog, "SELECT nextval('counter')")
                .unwrap()
                .unwrap()
                .rows,
            vec![vec![SqlValue::BigInt(expected)]]
        );
    }
}

#[test]
fn fts_projected_decoder_skips_unused_text_and_blob() {
    let (_store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT, payload TEXT, binary_payload BLOB)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        &format!(
            "INSERT INTO docs VALUES(1,'token','',CAST('' AS BLOB)),(2,'token','{0}',CAST('{0}' AS BLOB))",
            "x".repeat(65536)
        ),
    )
    .unwrap();
    let spill = tempfile::tempdir().unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let mut evaluate = |sql: &str, limit: u64, spill: SpillPolicy| {
            exec.set_memory_policy(Some(MemoryPolicy::new(Some(limit), spill)));
            run(&mut exec, &catalog, sql).map(|result| result.unwrap().rows)
        };
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: spill.path().into(),
            },
        ] {
            let sql = "SELECT row_id FROM FTS_SEARCH('docs','body','token')";
            // Scan still decodes four slots, five document bytes, eleven query
            // bytes, and five output slots. An exact index does not decode the
            // unused payload; its fixed point is the same 656-byte identity row.
            let peak = if indexed {
                11 + 72 + 16 + 5 + 34 * 8 + 8 + 5 * 48 + 32
            } else {
                4 * 48 + 5 + 11 + 5 * 48
            };
            for limit in [peak - 1, peak] {
                let rows = evaluate(sql, limit, policy.clone());
                if limit < peak {
                    assert!(
                        matches!(rows, Err(ExecutorError::ResourceExhausted { ref message })
                        if message == &format!("query memory limit exceeded: {peak} bytes (limit {limit})")),
                        "indexed={indexed} limit={limit} peak={peak} rows={rows:?}"
                    );
                } else {
                    assert_eq!(rows.unwrap().len(), 2);
                }
            }
            let wide = "SELECT row_id FROM FTS_SEARCH('docs','payload','token')";
            let requested = 11 + 4 * 48 + 65536;
            let err = evaluate(wide, 4096, policy.clone()).unwrap_err();
            assert!(matches!(err, ExecutorError::ResourceExhausted { message }
                if message == format!("query memory limit exceeded: {requested} bytes (limit 4096)")));
            assert_eq!(evaluate(sql, 4096, policy.clone()).unwrap().len(), 2);
            let predicate = "SELECT id FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token')";
            assert_eq!(evaluate(predicate, 4096, policy.clone()).unwrap().len(), 2);
            assert_eq!(
                evaluate(&format!("{predicate} LIMIT 1"), 4096, policy.clone()).unwrap(),
                vec![vec![SqlValue::Integer(1)]]
            );
            assert_eq!(
                evaluate(predicate, 262144, policy.clone()).unwrap().len(),
                2
            );
            assert_eq!(
                evaluate(&format!("{sql} LIMIT 1"), 4096, policy.clone())
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(evaluate(sql, 131072, policy).unwrap().len(), 2);
            assert_eq!(std::fs::read_dir(spill.path()).unwrap().count(), 0);
        }
    }
}

#[test]
fn fts_search_validates_unused_payload_after_early_limit() {
    use alopex_core::kv::KVTransaction;
    use alopex_sql::catalog::Catalog;
    use alopex_sql::storage::{KeyEncoder, RowCodec, SqlTxn, StorageError};

    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(body TEXT, payload BLOB)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES ('token', CAST('a' AS BLOB)), ('token', CAST('b' AS BLOB))",
    )
    .unwrap();
    let table = catalog.read().unwrap().get_table("docs").unwrap().table_id;
    let bridge = TxnBridge::new(store);
    let mut write = bridge.begin_write().unwrap();
    let mut bytes = RowCodec::encode(&[SqlValue::Text("token".into()), SqlValue::Blob(vec![1])]);
    bytes.pop();
    write
        .inner_mut()
        .put(KeyEncoder::row_key(table, 2), bytes)
        .unwrap();
    write.commit().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for spill in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(4096), spill)));
        let sql = "SELECT row_id FROM FTS_SEARCH('docs','body','token')";
        assert!(matches!(
            run(&mut exec, &catalog, sql),
            Err(ExecutorError::Storage(StorageError::CorruptedData { .. }))
        ));
        assert_eq!(
            run(&mut exec, &catalog, &format!("{sql} LIMIT 1"))
                .unwrap()
                .unwrap()
                .rows,
            vec![vec![SqlValue::BigInt(1)]]
        );
    }
    exec.set_memory_policy(None);
    let sql = "SELECT row_id FROM FTS_SEARCH('docs','body','token')";
    assert!(matches!(
        run(&mut exec, &catalog, sql),
        Err(ExecutorError::Storage(StorageError::CorruptedData { .. }))
    ));
    assert_eq!(
        run(&mut exec, &catalog, &format!("{sql} LIMIT 1"))
            .unwrap()
            .unwrap()
            .rows,
        vec![vec![SqlValue::BigInt(1)]]
    );
}

#[test]
fn readonly_fts_json_payload_remains_queryable() {
    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT, payload JSON)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        r#"INSERT INTO docs VALUES(1, 'token', JSON '{"b":1,"a":2}')"#,
    )
    .unwrap();
    let bridge = TxnBridge::new(store);
    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let plan = plan_sql(&catalog, "SELECT id FROM FTS_SEARCH('docs','body','token')")
            .pop()
            .unwrap();
        let mut read = bridge.begin_read().unwrap();
        let mut rows = alopex_sql::executor::query::execute_query_streaming_with_policy(
            &mut read,
            &*catalog.read().unwrap(),
            plan,
            Some(&MemoryPolicy::new(Some(4096), SpillPolicy::FailFast)),
        )
        .unwrap();
        assert_eq!(rows.next_row().unwrap(), Some(vec![SqlValue::Integer(1)]));
        assert_eq!(rows.next_row().unwrap(), None);
    }
}

#[test]
fn readonly_admitted_sources_and_late_hydration_keep_original_snapshot() {
    for indexed in [false, true] {
        let (store, catalog, mut exec) = setup();
        run(
            &mut exec,
            &catalog,
            "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
        )
        .unwrap();
        run(
            &mut exec,
            &catalog,
            "INSERT INTO docs VALUES(1,'token old')",
        )
        .unwrap();
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let bridge = TxnBridge::new(store);
        let mut read = bridge.begin_read().unwrap();
        run(&mut exec, &catalog, "UPDATE docs SET body='new' WHERE id=1").unwrap();
        let plan = plan_sql(
            &catalog,
            "SELECT headline FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 1",
        )
        .pop()
        .unwrap();
        let policy = MemoryPolicy::new(Some(65536), SpillPolicy::FailFast);
        let mut stream = alopex_sql::executor::query::execute_query_streaming_with_policy(
            &mut read,
            &*catalog.read().unwrap(),
            plan,
            Some(&policy),
        )
        .unwrap();
        assert_eq!(
            stream.next_row().unwrap(),
            Some(vec![SqlValue::Text("<b>token</b> old".into())])
        );
        assert_eq!(stream.next_row().unwrap(), None);
    }
}

#[test]
fn projected_table_winner_hydrates_only_selected_capacity() {
    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT, payload TEXT, bin BLOB)",
    )
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    for (column, text_width, blob_width) in [("payload", 8192, 65536), ("bin", 65536, 8192)] {
        exec.set_memory_policy(None);
        run(&mut exec, &catalog, "DELETE FROM docs").unwrap();
        run(&mut exec,&catalog,&format!("INSERT INTO docs VALUES(9,'token','loser',CAST('loser' AS BLOB)),(17,'token','{}',CAST('{}' AS BLOB))","t".repeat(text_width),"b".repeat(blob_width))).unwrap();
        if column == "bin" {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let query = format!(
            "SELECT {column} FROM docs WHERE TO_TSVECTOR(body) @@ TO_TSQUERY('token') ORDER BY id DESC LIMIT 1"
        );
        let expected = if column == "payload" {
            SqlValue::Text("t".repeat(text_width))
        } else {
            SqlValue::Blob(vec![b'b'; blob_width])
        };
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: directory.path().into(),
            },
        ] {
            // Incoming Row and four value slots (with predicate body), plus four decoded slots and selected bytes.
            let peak = 32 + 4 * 48 + 5 + 4 * 48 + 8192;
            for limit in [peak - 1, peak, peak + 1] {
                exec.set_memory_policy(Some(MemoryPolicy::new(Some(limit), policy.clone())));
                let result = run(&mut exec, &catalog, &query);
                if limit < peak {
                    assert!(
                        matches!(&result, Err(ExecutorError::ResourceExhausted { .. })),
                        "{:?}",
                        result.map(|v| v.map(|r| r.rows.len()))
                    );
                } else {
                    assert_eq!(result.unwrap().unwrap().rows, vec![vec![expected.clone()]]);
                }
                assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
            }
            let repeated = query.replacen(column, &format!("{column}, {column}"), 1);
            let duplicate_peak = 32 + 4 * 48 + 5 + 2 * 48 + 2 * 8192;
            for limit in [duplicate_peak - 1, duplicate_peak, duplicate_peak + 1] {
                exec.set_memory_policy(Some(MemoryPolicy::new(Some(limit), policy.clone())));
                let result = run(&mut exec, &catalog, &repeated);
                if limit < duplicate_peak {
                    assert!(matches!(
                        result,
                        Err(ExecutorError::ResourceExhausted { .. })
                    ));
                } else {
                    assert_eq!(
                        result.unwrap().unwrap().rows,
                        vec![vec![expected.clone(), expected.clone()]]
                    );
                }
            }
        }
        let bridge = TxnBridge::new(Arc::clone(&store));
        let mut read = bridge.begin_read().unwrap();
        exec.set_memory_policy(None);
        run(
            &mut exec,
            &catalog,
            &format!("UPDATE docs SET {column} = NULL WHERE id = 17"),
        )
        .unwrap();
        let policy = MemoryPolicy::new(Some(16384), SpillPolicy::FailFast);
        let plan = plan_sql(&catalog, &query).pop().unwrap();
        let mut stream = alopex_sql::executor::query::execute_query_streaming_with_policy(
            &mut read,
            &*catalog.read().unwrap(),
            plan,
            Some(&policy),
        )
        .unwrap();
        assert_eq!(stream.next_row().unwrap(), Some(vec![expected]));
        exec.set_memory_policy(Some(policy));
        assert_eq!(
            run(&mut exec, &catalog, &query).unwrap().unwrap().rows,
            vec![vec![SqlValue::Null]]
        );
    }
}

#[test]
fn fts_search_winner_selects_only_deferred_key() {
    let winner = "w".repeat(1024);
    let directory = tempfile::tempdir().unwrap();
    for (ty, literal, expected) in [
        (
            "TEXT",
            format!("'{winner}'"),
            SqlValue::Text(winner.clone()),
        ),
        (
            "BLOB",
            format!("CAST('{winner}' AS BLOB)"),
            SqlValue::Blob(winner.as_bytes().to_vec()),
        ),
    ] {
        let (_, catalog, mut exec) = setup();
        run(
            &mut exec,
            &catalog,
            &format!("CREATE TABLE docs(payload {ty} PRIMARY KEY, body TEXT, unused TEXT)"),
        )
        .unwrap();
        let loser = if ty == "TEXT" {
            "'first'"
        } else {
            "CAST('first' AS BLOB)"
        };
        run(
            &mut exec,
            &catalog,
            &format!(
                "INSERT INTO docs VALUES({loser},'token',''),({literal},'token','{}')",
                "u".repeat(65536)
            ),
        )
        .unwrap();
        if ty == "BLOB" {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        let sql =
            "SELECT payload FROM FTS_SEARCH('docs','body','token') ORDER BY row_id DESC LIMIT 1";
        let peak = 32 + 5 * 48 + 3 * 48 + 1024;
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: directory.path().into(),
            },
        ] {
            for limit in [peak - 1, peak, peak + 1] {
                let owners = Arc::new(LiteralOwners::default());
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(Some(limit), policy.clone()).with_metrics(owners.clone()),
                ));
                let result = run(&mut exec, &catalog, sql);
                if limit < peak {
                    assert!(
                        matches!(result,Err(ExecutorError::ResourceExhausted{message}) if message == format!("query memory limit exceeded: {peak} bytes (limit {limit})"))
                    );
                } else {
                    assert_eq!(result.unwrap().unwrap().rows, vec![vec![expected.clone()]]);
                }
                let events = owners.0.lock().unwrap();
                assert_eq!(
                    events.iter().rev().find(|e| e.0 == "hydrate").map(|e| e.2),
                    Some(0)
                );
            }
        }
    }
}

#[test]
fn composite_fts_join_preserves_duplicate_and_unmatched_winners() {
    let (store, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(k INTEGER, part INTEGER, body TEXT, PRIMARY KEY(k,part));
        CREATE TABLE meta(k INTEGER, part INTEGER, label TEXT, selected BLOB, unused TEXT);",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs VALUES (90,7,'token'),(40,9,'token'),(40,2,'token');
        INSERT INTO meta(k,part,label) VALUES (40,9,'beta'),(90,7,'excluded'),(40,9,'alpha')",
    )
    .unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        exec.set_memory_policy(Some(MemoryPolicy::new(
            Some(1 << 20),
            SpillPolicy::FailFast,
        )));
        let rows = run(
            &mut exec,
            &catalog,
            "SELECT f.k, f.part, m.part, m.label AS first_label, m.label AS second_label
            FROM FTS_SEARCH('docs','body','token') AS f LEFT JOIN meta AS m
            ON f.k=m.k AND f.part=m.part ORDER BY f.row_id DESC, m.label ASC LIMIT 3",
        )
        .unwrap()
        .unwrap()
        .rows;
        use SqlValue::{Integer, Null, Text};
        assert_eq!(
            rows,
            vec![
                vec![Integer(40), Integer(2), Null, Null, Null],
                vec![
                    Integer(40),
                    Integer(9),
                    Integer(9),
                    Text("alpha".into()),
                    Text("alpha".into())
                ],
                vec![
                    Integer(40),
                    Integer(9),
                    Integer(9),
                    Text("beta".into()),
                    Text("beta".into())
                ],
            ],
            "indexed={indexed}"
        );
        let both = run(&mut exec,&catalog,"SELECT f.document, m.selected FROM FTS_SEARCH('docs','body','token') AS f LEFT JOIN meta AS m ON f.k=m.k AND f.part=m.part ORDER BY f.row_id DESC,m.label ASC LIMIT 1").unwrap().unwrap();
        assert_eq!(both.rows, vec![vec![Text("token".into()), Null]]);
        exec.set_memory_policy(None);
        let payload = "b".repeat(8192);
        run(&mut exec, &catalog, &format!("UPDATE meta SET selected=CAST('{payload}' AS BLOB), unused='{}' WHERE label='beta'", "u".repeat(65536))).unwrap();
        let sql =
            "SELECT m.selected, f.part FROM meta AS m JOIN FTS_SEARCH('docs','body','token') AS f
            ON m.k=f.k AND m.part=f.part ORDER BY f.row_id DESC, m.label DESC LIMIT 1";
        let directory = tempfile::tempdir().unwrap();
        let peak = 32 + 11 * 48 + 4 + 5 * 48 + 8192;
        let mut baseline_peaks = None;
        for unused_width in [1, 65536] {
            run(
                &mut exec,
                &catalog,
                &format!(
                    "UPDATE meta SET unused='{}', selected=CAST('{}' AS BLOB) WHERE label='alpha'",
                    "u".repeat(unused_width),
                    "x".repeat(unused_width)
                ),
            )
            .unwrap();
            for policy in [
                SpillPolicy::FailFast,
                SpillPolicy::SpillToDisk {
                    directory: directory.path().into(),
                },
            ] {
                for limit in [peak - 1, peak, peak + 1] {
                    let owners = Arc::new(LiteralOwners::default());
                    exec.set_memory_policy(Some(
                        MemoryPolicy::new(Some(limit), policy.clone()).with_metrics(owners.clone()),
                    ));
                    let result = run(&mut exec, &catalog, sql);
                    if limit < peak {
                        assert!(
                            matches!(result, Err(ExecutorError::ResourceExhausted { .. })),
                            "expected denial at {limit}"
                        );
                    } else {
                        let events = owners.0.lock().unwrap();
                        let mut peaks = std::collections::BTreeMap::new();
                        for &(stage, _, _, high) in events.iter() {
                            peaks
                                .entry(stage)
                                .and_modify(|p: &mut u64| *p = (*p).max(high))
                                .or_insert(high);
                        }
                        assert_eq!(peaks["hydrate"], peak);
                        assert_eq!(baseline_peaks.get_or_insert_with(|| peaks.clone()), &peaks);
                        assert_eq!(
                            result.unwrap().unwrap().rows,
                            vec![vec![
                                SqlValue::Blob(payload.as_bytes().to_vec()),
                                Integer(9)
                            ]]
                        );
                    }
                }
            }
            exec.set_memory_policy(None);
        }
        run(
            &mut exec,
            &catalog,
            "UPDATE meta SET selected=CAST('win' AS BLOB) WHERE label='beta'",
        )
        .unwrap();
        // Same eager keys and match multiplicity. Shrinking the winner makes
        // the retained join inputs, index and outputs the largest owner.
        let join_peak = baseline_peaks.as_ref().unwrap()["join"];
        assert_eq!(join_peak, 4263);
        for policy in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: directory.path().into(),
            },
        ] {
            for limit in [join_peak - 1, join_peak] {
                exec.set_memory_policy(Some(MemoryPolicy::new(Some(limit), policy.clone())));
                let result = run(&mut exec, &catalog, sql);
                if limit < join_peak {
                    assert!(matches!(
                        result,
                        Err(ExecutorError::ResourceExhausted { .. })
                    ));
                } else {
                    assert_eq!(
                        result.unwrap().unwrap().rows,
                        vec![vec![SqlValue::Blob(b"win".to_vec()), Integer(9)]]
                    );
                }
            }
        }
        exec.set_memory_policy(None);
        run(
            &mut exec,
            &catalog,
            &format!("UPDATE meta SET selected=CAST('{payload}' AS BLOB) WHERE label='beta'"),
        )
        .unwrap();
        let bridge = TxnBridge::new(Arc::clone(&store));
        let mut read = bridge.begin_read().unwrap();
        let snapshot_sql = sql.replace("m.selected, f.part", "m.selected, f.part, f.document");
        let plan = plan_sql(&catalog, &snapshot_sql).pop().unwrap();
        let guard = catalog.read().unwrap();
        let owners = Arc::new(LiteralOwners::default());
        let policy =
            MemoryPolicy::new(Some(1 << 20), SpillPolicy::FailFast).with_metrics(owners.clone());
        let mut stream = alopex_sql::executor::query::execute_query_streaming_with_policy(
            &mut read,
            &*guard,
            plan,
            Some(&policy),
        )
        .unwrap();
        drop(guard);
        run(
            &mut exec,
            &catalog,
            "UPDATE meta SET selected=NULL WHERE label='beta'; UPDATE docs SET body='token changed' WHERE k=40 AND part=9",
        )
        .unwrap();
        assert_eq!(
            stream.next_row().unwrap(),
            Some(vec![
                SqlValue::Blob(payload.clone().into_bytes()),
                Integer(9),
                Text("token".into())
            ])
        );
        let events = owners.0.lock().unwrap();
        assert!(!events.is_empty());
        assert!(events.iter().any(|event| event.0 == "hydrate"));
        drop(events);
        assert_eq!(
            run(&mut exec, &catalog, &snapshot_sql)
                .unwrap()
                .unwrap()
                .rows,
            vec![vec![Null, Integer(9), Text("token changed".into())]]
        );
        run(
            &mut exec,
            &catalog,
            "UPDATE docs SET body='token' WHERE k=40 AND part=9",
        )
        .unwrap();
    }
}
