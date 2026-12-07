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
    collections::HashSet,
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

struct Observer {
    directory: PathBuf,
    remove: AtomicBool,
    owners: Mutex<HashSet<u64>>,
    runs: Mutex<Vec<u64>>,
}

impl SpillMetricsSink for Observer {
    fn record_spill(&self, _: u64, _: u64) {}
    fn record_memory(&self, stage: &'static str, owner: u64, _: u64, _: u64) {
        if stage == "window" {
            self.owners.lock().unwrap().insert(owner);
        }
    }
    fn record_owned_spill(&self, stage: &'static str, owner: u64, bytes: u64, files: u64) {
        if stage != "window" {
            return;
        }
        assert!(self.owners.lock().unwrap().contains(&owner));
        let paths: Vec<_> = self
            .directory
            .read_dir()
            .unwrap()
            .map(Result::unwrap)
            .filter(|f| f.file_name().to_string_lossy().starts_with("win_part"))
            .collect();
        assert_eq!(files, paths.len() as u64);
        assert_eq!(
            bytes,
            paths
                .iter()
                .map(|f| f.metadata().unwrap().len())
                .sum::<u64>()
        );
        self.runs.lock().unwrap().push(owner);
        if self.remove.swap(false, Ordering::Relaxed) {
            let data = paths
                .iter()
                .find(|f| f.file_name().to_string_lossy().starts_with("win_part-"))
                .unwrap();
            std::fs::remove_file(data.path()).unwrap();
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
        owners: Mutex::default(),
        runs: Mutex::default(),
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
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert_eq!(run(&mut exec, &catalog, rank).unwrap().unwrap().rows, ranks);
    assert!(observer.runs.lock().unwrap().is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}
