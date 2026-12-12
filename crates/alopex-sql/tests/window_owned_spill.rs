use alopex_core::sql::spill::{SpillIoFault, set_spill_io_fault};
use std::sync::{Arc, RwLock};

use alopex_core::kv::memory::MemoryKV;
use alopex_sql::catalog::MemoryCatalog;
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::memory::{MemoryPolicy, SpillPolicy};
use alopex_sql::executor::{ExecutionResult, Executor, ExecutorError, QueryResult};
use alopex_sql::parser::Parser;
use alopex_sql::planner::{LogicalPlan, Planner};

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

use alopex_sql::executor::memory::SpillMetricsSink;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

#[derive(Default)]
struct Observer {
    directory: PathBuf,
    remove: AtomicBool,
    truncate: AtomicBool,
    fault_run: AtomicUsize,
    following_sort_fault: Mutex<Option<SpillIoFault>>,
    on_reservation: Mutex<Option<(&'static str, SpillIoFault)>>,
    owners: Mutex<HashMap<u64, u64>>,
    runs: Mutex<Vec<(u64, u64, u64)>>,
}

impl SpillMetricsSink for Observer {
    fn record_spill(&self, _: u64, _: u64) {}
    fn record_memory(&self, stage: &'static str, owner: u64, _: u64, peak: u64) {
        if stage == "window" {
            let mut owners = self.owners.lock().unwrap();
            owners.insert(owner, peak);
            if owners.len() != self.fault_run.load(Ordering::Relaxed) {
                return;
            }
            if let Some((prefix, fault)) = self.on_reservation.lock().unwrap().take() {
                alopex_core::sql::spill::set_spill_file_fault(prefix, fault);
            }
        }
    }
    fn record_owned_spill(&self, stage: &'static str, owner: u64, bytes: u64, files: u64) {
        if stage != "window" {
            return;
        }
        assert!(self.owners.lock().unwrap().contains_key(&owner));
        let paths: Vec<_> = self
            .directory
            .read_dir()
            .unwrap()
            .map(Result::unwrap)
            .filter(|f| f.file_name().to_string_lossy().starts_with("win_"))
            .collect();
        assert_eq!(files, paths.len() as u64);
        assert_eq!(
            bytes,
            paths
                .iter()
                .map(|f| f.metadata().unwrap().len())
                .sum::<u64>()
        );
        self.runs.lock().unwrap().push((owner, bytes, files));
        if self.runs.lock().unwrap().len() != self.fault_run.load(Ordering::Relaxed) {
            return;
        }
        if let Some(fault) = self.following_sort_fault.lock().unwrap().take() {
            set_spill_io_fault(Some(fault));
        }
        let remove = self.remove.swap(false, Ordering::Relaxed);
        if remove || self.truncate.swap(false, Ordering::Relaxed) {
            let data = paths
                .iter()
                .find(|f| !f.file_name().to_string_lossy().contains("_idx-"))
                .unwrap();
            if remove {
                std::fs::remove_file(data.path()).unwrap();
            } else {
                use std::io::Read;
                let mut file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(data.path())
                    .unwrap();
                let mut header = [0; 16];
                file.read_exact(&mut header).unwrap();
                let first_end = 16 + u64::from_le_bytes(header[8..].try_into().unwrap());
                assert!(first_end < file.metadata().unwrap().len());
                file.set_len(first_end).unwrap();
            }
        }
    }
}

#[test]
fn ntile_partition_spill_and_reopen_failure_share_window_owner() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE w(id INT PRIMARY KEY)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w SELECT g.n FROM GENERATE_SERIES(1, 600) AS g(n)",
    )
    .unwrap();
    let sql = "SELECT id, NTILE(2) OVER(ORDER BY id) FROM w";
    let rank = "SELECT id, RANK() OVER(ORDER BY id) FROM w";
    let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
    assert_eq!(expected.len(), 600);
    let ranks = run(&mut exec, &catalog, rank).unwrap().unwrap().rows;
    let dir = tempfile::tempdir().unwrap();
    let observer = Arc::new(Observer {
        directory: dir.path().into(),
        remove: AtomicBool::new(true),
        fault_run: 1.into(),
        ..Default::default()
    });
    // Even the 600 row IDs alone occupy 4800 bytes. Individual rows fit in 4 KiB.
    exec.set_memory_policy(Some(
        MemoryPolicy::new(
            Some(4096),
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        )
        .with_metrics(observer.clone()),
    ));
    let err = run(&mut exec, &catalog, sql).unwrap_err();
    assert!(
        matches!(err, ExecutorError::InvalidOperation { operation, reason } if operation == "window spill" && reason.contains("open"))
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    let first = std::mem::take(&mut *observer.runs.lock().unwrap());
    assert_eq!(first.len(), 1);
    assert_eq!(
        run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
        expected
    );
    let second = std::mem::take(&mut *observer.runs.lock().unwrap());
    assert_eq!(second.len(), 1);
    assert_ne!(first, second);
    observer.truncate.store(true, Ordering::Relaxed);
    let err = run(&mut exec, &catalog, sql).unwrap_err();
    assert!(
        matches!(err, ExecutorError::InvalidOperation { operation, reason }
        if operation == "window spill" && reason.contains("unexpected EOF"))
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert_eq!(
        run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
        expected
    );
    assert_eq!(std::mem::take(&mut *observer.runs.lock().unwrap()).len(), 2);
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert_eq!(run(&mut exec, &catalog, rank).unwrap().unwrap().rows, ranks);
    assert!(observer.runs.lock().unwrap().is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn distribution_exact_partition_completion_boundary() {
    use alopex_sql::storage::SqlValue;
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE w(id INT PRIMARY KEY)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w VALUES (1),(2),(3),(4),(5)",
    )
    .unwrap();
    for function in ["NTILE(2)", "PERCENT_RANK()", "CUME_DIST()"] {
        let statement = format!("SELECT id, {function} OVER(ORDER BY id) FROM w");
        let sql = statement.as_str();
        let expected: Vec<_> = (1..=5)
            .map(|id| {
                let value = match function {
                    "NTILE(2)" => SqlValue::BigInt(if id <= 3 { 1 } else { 2 }),
                    "PERCENT_RANK()" => SqlValue::Double(f64::from(id - 1) / 4.0),
                    _ => SqlValue::Double(f64::from(id) / 5.0),
                };
                vec![SqlValue::Integer(id), value]
            })
            .collect();
        let dir = tempfile::tempdir().unwrap();
        // Five rows, each with a 32-byte row header, INT payload, saved row ID, output slot and eight-byte result.
        let boundary = 5 * (32 + 4 + 8 + size_of::<SqlValue>() as u64 + 8)
            + if function == "CUME_DIST()" { 8 } else { 0 };
        for spill in [false, true] {
            for limit in [boundary - 1, boundary, boundary + 1] {
                let observer = Arc::new(Observer {
                    directory: dir.path().into(),
                    fault_run: 1.into(),
                    ..Default::default()
                });
                let policy = if spill {
                    SpillPolicy::SpillToDisk {
                        directory: dir.path().into(),
                    }
                } else {
                    SpillPolicy::FailFast
                };
                exec.set_memory_policy(Some(
                    MemoryPolicy::new(Some(limit), policy).with_metrics(observer.clone()),
                ));
                let result = run(&mut exec, &catalog, sql);
                if limit < boundary && !spill {
                    assert!(
                        matches!(result, Err(ExecutorError::ResourceExhausted { ref message }) if message == &format!("query memory limit exceeded: {boundary} bytes (limit {limit})")),
                        "{result:?}"
                    );
                } else {
                    assert_eq!(result.unwrap().unwrap().rows, expected);
                }
                let peaks = observer.owners.lock().unwrap();
                assert_eq!(peaks.len(), 1);
                if limit >= boundary {
                    assert_eq!(peaks.values().copied().next(), Some(boundary));
                }
                let runs = observer.runs.lock().unwrap();
                if limit < boundary && spill {
                    let owner = *peaks.keys().next().unwrap();
                    // Five records: row ID + length + column count + bitmap + tag + INT.
                    assert_eq!(*runs, [(owner, 5 * (8 + 8 + 2 + 1 + 1 + 4), 1)]);
                    assert_eq!(peaks[&owner], 5 * (32 + 4));
                } else {
                    assert!(runs.is_empty());
                }
                assert_eq!(dir.path().read_dir().unwrap().count(), 0);
            }
        }
    }
}

#[test]
fn ntile_spool_create_and_write_errors_recover() {
    use alopex_core::sql::spill::{SpillIoFault, set_spill_io_fault};
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE w(id INT PRIMARY KEY)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w SELECT g.n FROM GENERATE_SERIES(1, 600) AS g(n)",
    )
    .unwrap();
    let sql = "SELECT id, NTILE(2) OVER() FROM w";
    let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("window");
    exec.set_memory_policy(Some(MemoryPolicy::new(
        Some(4096),
        SpillPolicy::SpillToDisk {
            directory: dir.clone(),
        },
    )));
    for create in [true, false] {
        if create {
            std::fs::write(&dir, b"occupied").unwrap();
        } else {
            set_spill_io_fault(Some(SpillIoFault::Write));
        }
        let failure = run(&mut exec, &catalog, sql);
        set_spill_io_fault(None);
        assert!(
            matches!(failure, Err(ExecutorError::InvalidOperation { operation, reason })
            if operation == "window spill" && (create || reason.contains("write") || reason.contains("flush")))
        );
        if create {
            std::fs::remove_file(&dir).unwrap();
        } else {
            assert_eq!(dir.read_dir().unwrap().count(), 0);
        }
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        assert_eq!(dir.read_dir().unwrap().count(), 0);
    }
}

#[test]
fn chained_distributions_attribute_each_partition_spool() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE w(id INT PRIMARY KEY)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w SELECT g.n FROM GENERATE_SERIES(1, 600) AS g(n)",
    )
    .unwrap();
    let sql = "SELECT id, NTILE(2) OVER(ORDER BY id), NTILE(3) OVER(ORDER BY id DESC) FROM w ORDER BY id LIMIT 2";
    let expected = run(&mut exec, &catalog, sql).unwrap().unwrap().rows;
    let dir = tempfile::tempdir().unwrap();
    let observer = Arc::new(Observer {
        directory: dir.path().into(),
        fault_run: 1.into(),
        ..Default::default()
    });
    exec.set_memory_policy(Some(
        MemoryPolicy::new(
            Some(4096),
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        )
        .with_metrics(observer.clone()),
    ));
    assert_eq!(
        run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
        expected
    );
    let runs = observer.runs.lock().unwrap();
    assert_eq!(runs.len(), 2);
    assert_ne!(runs[0].0, runs[1].0);
    assert_eq!(runs[0].1, 600 * 24);
    assert_eq!(runs[1].1, 600 * (24 + 1 + 8));
    drop(runs);
    for fault_run in [1, 2] {
        for fault in [
            SpillIoFault::Create,
            SpillIoFault::Write,
            SpillIoFault::Reopen,
            SpillIoFault::Read,
        ] {
            observer.runs.lock().unwrap().clear();
            observer.owners.lock().unwrap().clear();
            observer.fault_run.store(fault_run, Ordering::Relaxed);
            let completed = match fault {
                SpillIoFault::Create | SpillIoFault::Write => {
                    *observer.on_reservation.lock().unwrap() = Some(("win_part", fault));
                    fault_run - 1
                }
                SpillIoFault::Reopen => {
                    observer.remove.store(true, Ordering::Relaxed);
                    fault_run
                }
                SpillIoFault::Read => {
                    observer.truncate.store(true, Ordering::Relaxed);
                    fault_run
                }
            };
            let failure = run(&mut exec, &catalog, sql);
            set_spill_io_fault(None);
            assert!(
                matches!(failure,Err(ExecutorError::InvalidOperation{ref operation,..}) if operation == "window spill"),
                "{failure:?}"
            );
            assert_eq!(observer.runs.lock().unwrap().len(), completed);
            assert_eq!(dir.path().read_dir().unwrap().count(), 0);
            assert_eq!(
                run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
                expected
            );
        }
    }
    let outer = sql.replace("ORDER BY id LIMIT 2", "ORDER BY id + 0 LIMIT 550");
    let expected = run(&mut exec, &catalog, &outer).unwrap().unwrap().rows;
    for fault in [
        SpillIoFault::Create,
        SpillIoFault::Write,
        SpillIoFault::Reopen,
        SpillIoFault::Read,
    ] {
        observer.runs.lock().unwrap().clear();
        *observer.following_sort_fault.lock().unwrap() = Some(fault);
        let failure = run(&mut exec, &catalog, &outer);
        set_spill_io_fault(None);
        assert!(
            matches!(failure,Err(ExecutorError::InvalidOperation {ref operation,..}) if operation.contains("spill") && operation != "window spill"),
            "{failure:?}"
        );
        assert_eq!(observer.runs.lock().unwrap().len(), 2);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
        assert_eq!(
            run(&mut exec, &catalog, &outer).unwrap().unwrap().rows,
            expected
        );
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn window_spool_errors_across_frame_strategies() {
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE w(id INT PRIMARY KEY, k INT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w SELECT g.n, 1 FROM GENERATE_SERIES(1, 600) AS g(n)",
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for expression in [
        "COUNT(*) OVER(ORDER BY id ROWS BETWEEN 120 PRECEDING AND 3 FOLLOWING)",
        "COUNT(*) OVER(ORDER BY k)",
        "SUM(id) OVER()",
        "COUNT(*) OVER(ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
        "PERCENT_RANK() OVER(ORDER BY k)",
        "CUME_DIST() OVER(ORDER BY k)",
        "NTILE(7) OVER(ORDER BY id)",
    ] {
        let sql = format!("SELECT id, {expression} FROM w ORDER BY id");
        exec.set_memory_policy(None);
        let expected = run(&mut exec, &catalog, &sql).unwrap().unwrap().rows;
        for fault in [
            SpillIoFault::Create,
            SpillIoFault::Write,
            SpillIoFault::Reopen,
            SpillIoFault::Read,
        ] {
            let observer = Arc::new(Observer {
                directory: dir.path().into(),
                fault_run: 1.into(),
                remove: matches!(fault, SpillIoFault::Reopen).into(),
                truncate: matches!(fault, SpillIoFault::Read).into(),
                on_reservation: Mutex::new(match fault {
                    SpillIoFault::Create | SpillIoFault::Write => Some((
                        if expression.contains("120 PRECEDING") {
                            "win_rows"
                        } else {
                            "win_part"
                        },
                        fault,
                    )),
                    _ => None,
                }),
                ..Default::default()
            });
            exec.set_memory_policy(Some(
                MemoryPolicy::new(
                    Some(4096),
                    SpillPolicy::SpillToDisk {
                        directory: dir.path().into(),
                    },
                )
                .with_metrics(observer),
            ));
            let failure = run(&mut exec, &catalog, &sql);
            set_spill_io_fault(None);
            assert!(
                matches!(failure,Err(ExecutorError::InvalidOperation{ref operation,ref reason}) if operation == "window spill" && match fault {
                    SpillIoFault::Create => reason.contains("spill"),
                    SpillIoFault::Write => reason.contains("flush") || reason.contains("write"),
                    SpillIoFault::Reopen => reason.contains("open"),
                    SpillIoFault::Read => reason.contains("EOF"),
                }),
                "{expression}: {failure:?}"
            );
            assert_eq!(dir.path().read_dir().unwrap().count(), 0);
            assert_eq!(
                run(&mut exec, &catalog, &sql).unwrap().unwrap().rows,
                expected
            );
            assert_eq!(dir.path().read_dir().unwrap().count(), 0);
        }
    }
}

#[test]
fn partition_edges_preserve_null_peers_rank_gaps_and_ntile_remainder() {
    use alopex_sql::storage::SqlValue::{BigInt, Double, Integer};
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE w(id INT PRIMARY KEY, p INT, k INT)",
    )
    .unwrap();
    let sql = "SELECT id, RANK() OVER(PARTITION BY p ORDER BY k NULLS LAST), DENSE_RANK() OVER(PARTITION BY p ORDER BY k NULLS LAST), PERCENT_RANK() OVER(PARTITION BY p ORDER BY k NULLS LAST), CUME_DIST() OVER(PARTITION BY p ORDER BY k NULLS LAST), NTILE(2) OVER(PARTITION BY p ORDER BY id) FROM w ORDER BY id";
    assert!(
        run(&mut exec, &catalog, sql)
            .unwrap()
            .unwrap()
            .rows
            .is_empty()
    );
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w VALUES (1,1,1),(2,1,1),(3,1,2),(4,1,NULL),(5,1,NULL),(6,NULL,NULL)",
    )
    .unwrap();
    let expected = [
        (1, 1, 1, 0., 0.4, 1),
        (2, 1, 1, 0., 0.4, 1),
        (3, 3, 2, 0.5, 0.6, 1),
        (4, 4, 3, 0.75, 1., 2),
        (5, 4, 3, 0.75, 1., 2),
        (6, 1, 1, 0., 1., 1),
    ]
    .into_iter()
    .map(|(id, r, d, p, c, n)| {
        vec![
            Integer(id),
            BigInt(r),
            BigInt(d),
            Double(p),
            Double(c),
            BigInt(n),
        ]
    })
    .collect::<Vec<_>>();
    let dir = tempfile::tempdir().unwrap();
    for policy in [
        None,
        Some(MemoryPolicy::new(None, SpillPolicy::FailFast)),
        Some(MemoryPolicy::new(
            Some(4096),
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        )),
    ] {
        exec.set_memory_policy(policy);
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        for end in [" LIMIT 0", " LIMIT 2 OFFSET 6"] {
            assert!(
                run(&mut exec, &catalog, &format!("{sql}{end}"))
                    .unwrap()
                    .unwrap()
                    .rows
                    .is_empty()
            );
        }
    }
    for policy in [
        SpillPolicy::FailFast,
        SpillPolicy::SpillToDisk {
            directory: dir.path().into(),
        },
    ] {
        exec.set_memory_policy(Some(MemoryPolicy::new(Some(0), policy)));
        assert!(matches!(
            run(&mut exec, &catalog, sql),
            Err(ExecutorError::ResourceExhausted { .. })
        ));
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}

#[test]
fn chained_window_rejects_each_completion_and_outer_order_separately() {
    let (_, catalog, mut exec) = setup();
    run(&mut exec, &catalog, "CREATE TABLE w(id INT PRIMARY KEY)").unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO w VALUES (1),(2),(3),(4),(5)",
    )
    .unwrap();
    let sql = format!(
        "SELECT id, NTILE(2) OVER(ORDER BY id), NTILE(3) OVER(ORDER BY id DESC) FROM w ORDER BY CASE WHEN id > 0 THEN '{}' ELSE '' END,id LIMIT 5",
        "x".repeat(240)
    );
    let expected = run(&mut exec, &catalog, &sql).unwrap().unwrap().rows;
    let dir = tempfile::tempdir().unwrap();
    let first = 5 * (32 + 4 + 8 + size_of::<alopex_sql::storage::SqlValue>() as u64 + 8);
    let second = first + 5 * 8;
    for (limit, requested, owners) in [
        (first - 1, Some(first), 1),
        (second - 1, Some(second), 2),
        (second, None, 2),
    ] {
        let observer = Arc::new(Observer {
            directory: dir.path().into(),
            fault_run: 1.into(),
            ..Default::default()
        });
        exec.set_memory_policy(Some(
            MemoryPolicy::new(Some(limit), SpillPolicy::FailFast).with_metrics(observer.clone()),
        ));
        let failure = run(&mut exec, &catalog, &sql);
        assert!(
            matches!(failure,Err(ExecutorError::ResourceExhausted {ref message}) if requested.is_none_or(|n|message == &format!("query memory limit exceeded: {n} bytes (limit {limit})"))),
            "{limit}: {failure:?}"
        );
        let peaks = observer.owners.lock().unwrap();
        assert_eq!(peaks.len(), owners, "{limit}: {peaks:?}");
        if requested.is_none() {
            assert!(peaks.values().any(|peak| *peak == first));
            assert!(peaks.values().any(|peak| *peak == second));
        }
        drop(peaks);
        if requested.is_none() {
            let short_key = sql.replace(&"x".repeat(240), "x");
            assert_eq!(
                run(&mut exec, &catalog, &short_key).unwrap().unwrap().rows,
                expected
            );
        }
        exec.set_memory_policy(None);
        assert_eq!(
            run(&mut exec, &catalog, &sql).unwrap().unwrap().rows,
            expected
        );
    }
}

#[test]
fn scan_and_index_feed_rank_and_spilled_ntile_with_identical_rows() {
    use alopex_sql::storage::SqlValue::{BigInt, Integer};
    let (_, catalog, mut exec) = setup();
    run(
        &mut exec,
        &catalog,
        "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut exec,
        &catalog,
        "INSERT INTO docs SELECT g.n,'alpha' FROM GENERATE_SERIES(1,601) AS g(n)",
    )
    .unwrap();
    let expected: Vec<_> = (1..=601)
        .map(|id| {
            vec![
                Integer(id),
                BigInt(1),
                BigInt(if id <= 201 {
                    1
                } else if id <= 401 {
                    2
                } else {
                    3
                }),
            ]
        })
        .collect();
    let sql = "SELECT id, RANK() OVER(ORDER BY rank), NTILE(3) OVER(ORDER BY id) FROM FTS_SEARCH('docs','body','alpha') ORDER BY id";
    let dir = tempfile::tempdir().unwrap();
    for indexed in [false, true] {
        exec.set_memory_policy(None);
        if indexed {
            run(
                &mut exec,
                &catalog,
                "CREATE INDEX docs_fts ON docs(body) USING FTS",
            )
            .unwrap();
        }
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        let observer = Arc::new(Observer {
            directory: dir.path().into(),
            fault_run: 1.into(),
            ..Default::default()
        });
        exec.set_memory_policy(Some(
            MemoryPolicy::new(
                Some(4096),
                SpillPolicy::SpillToDisk {
                    directory: dir.path().into(),
                },
            )
            .with_metrics(observer.clone()),
        ));
        assert_eq!(
            run(&mut exec, &catalog, sql).unwrap().unwrap().rows,
            expected
        );
        assert_eq!(observer.owners.lock().unwrap().len(), 2);
        assert_eq!(observer.runs.lock().unwrap().len(), 1);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
