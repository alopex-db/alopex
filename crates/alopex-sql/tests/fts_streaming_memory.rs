use std::sync::{Arc, RwLock};

use alopex_core::kv::memory::MemoryKV;
use alopex_sql::catalog::MemoryCatalog;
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

fn run(
    executor: &mut Executor<MemoryKV, MemoryCatalog>,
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
    for id in 1..=25 {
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
    assert_eq!(expected.rows.len(), 25);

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

    // Tight budget (~200 B): un-sorted streaming batch shrink succeeds under FailFast;
    // ORDER BY sort fails under FailFast but succeeds under SpillToDisk with 0 leftover files.
    let tight = MemoryPolicy::new(Some(256), SpillPolicy::FailFast);
    exec.set_memory_policy(Some(tight));
    let stream_ok = run(
        &mut exec,
        &catalog,
        "SELECT row_id FROM FTS_SEARCH('items','body','token')",
    )
    .unwrap()
    .unwrap();
    assert_eq!(stream_ok.rows.len(), 25);

    let sort_err = run(
        &mut exec,
        &catalog,
        "SELECT id FROM FTS_SEARCH('items','body','token') ORDER BY id DESC",
    )
    .unwrap_err();
    assert!(matches!(sort_err, ExecutorError::ResourceExhausted { .. }));

    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(256),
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
        Some(256),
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
        Some(256),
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
    use alopex_core::sql::spill::{set_spill_io_fault, SpillIoFault};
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
        Some(256),
        SpillPolicy::SpillToDisk {
            directory: directory.path().to_path_buf(),
        },
    )));
    for fault in [SpillIoFault::Write, SpillIoFault::Reopen, SpillIoFault::Read] {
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
