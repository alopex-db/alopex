#![cfg(not(target_arch = "wasm32"))]

mod common;

use alopex_core::kv::AnyKV;
use alopex_core::{KVStore, KVTransaction, TxnMode};
use alopex_sql::catalog::MemoryCatalog;
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::{ConstraintViolation, ExecutionResult, Executor, ExecutorError};
use alopex_sql::parser::Parser;
use alopex_sql::planner::{Planner, PlannerError};
use alopex_sql::storage::SqlValue;
use alopex_sql::ParserError;
use common::{
    begin_op, open_store_for_mode, selected_storage_modes, ExecutionModel, Lane, StressStorageMode,
    StressTestConfig, StressTestHarness, TestContext,
};
use std::sync::{Arc, RwLock};
use std::time::Duration;

fn invalid_config(name: &str, mode: StressStorageMode) -> StressTestConfig {
    StressTestConfig {
        name: format!("{name}_{}", mode.as_str()),
        lane: Lane::Nightly,
        execution_model: ExecutionModel::SyncSingle,
        concurrency: 1,
        scenario_timeout: Duration::from_secs(30),
        operation_timeout: Duration::from_secs(5),
        metrics_interval: Duration::from_secs(1),
        warmup_ops: 0,
        // The tests assert the expected rejection and resulting state. The
        // rate of intentional rejections is not an availability or speed SLO.
        slo: None,
    }
}

struct SqlScenario {
    catalog: Arc<RwLock<MemoryCatalog>>,
    executor: Executor<AnyKV, MemoryCatalog>,
}

impl SqlScenario {
    fn execute(&mut self, sql: &str) -> Result<ExecutionResult, ExecutorError> {
        let mut statements = Parser::parse_sql(&AlopexDialect, sql).expect("valid SQL syntax");
        assert_eq!(statements.len(), 1, "{sql}");
        let plan = Planner::new(&*self.catalog.read().unwrap()).plan(&statements.remove(0))?;
        self.executor.execute(plan)
    }

    fn assert_rows(&mut self, sql: &str, expected: Vec<Vec<SqlValue>>) {
        let ExecutionResult::Query(result) = self.execute(sql).unwrap() else {
            panic!("expected query rows from {sql}");
        };
        assert_eq!(result.rows, expected, "{sql}");
    }
}

fn run_sql_scenario(name: &str, check: impl Fn(&TestContext, &mut SqlScenario)) {
    for mode in selected_storage_modes() {
        let harness = StressTestHarness::new(invalid_config(name, mode)).unwrap();
        let result = harness.run(|ctx| {
            let store = Arc::new(open_store_for_mode(&ctx.db_path, mode)?);
            let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
            let executor = Executor::new(store, Arc::clone(&catalog));
            check(ctx, &mut SqlScenario { catalog, executor });
            Ok(())
        });
        assert!(
            result.is_success(),
            "{name} {}: {:?}",
            mode.as_str(),
            result.failure_summary()
        );
    }
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_insert_nonexistent_table() {
    run_sql_scenario("insert_nonexistent_table", |ctx, db| {
        let _op = begin_op(ctx);
        assert!(matches!(
            db.execute("INSERT INTO ghost VALUES (1)"),
            Err(ExecutorError::Planner(PlannerError::TableNotFound { .. }))
        ));
        ctx.metrics.record_error();
        db.execute("CREATE TABLE ghost (id INT PRIMARY KEY)")
            .unwrap();
        db.assert_rows("SELECT id FROM ghost", vec![]);
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_type_mismatch_insert() {
    run_sql_scenario("type_mismatch_insert", |ctx, db| {
        db.execute("CREATE TABLE items (age INT)").unwrap();
        let _op = begin_op(ctx);
        assert!(matches!(
            db.execute("INSERT INTO items VALUES ('not an integer')"),
            Err(ExecutorError::Planner(PlannerError::TypeMismatch { .. }))
        ));
        ctx.metrics.record_error();
        db.assert_rows("SELECT age FROM items", vec![]);
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_pk_duplicate_1000_times() {
    run_sql_scenario("pk_duplicate_1000", |ctx, db| {
        db.execute("CREATE TABLE items (id INT PRIMARY KEY, value TEXT)")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1, 'v1')").unwrap();
        ctx.metrics.record_success();
        for _ in 0..1000 {
            let _op = begin_op(ctx);
            assert!(matches!(
                db.execute("INSERT INTO items VALUES (1, 'duplicate')"),
                Err(ExecutorError::ConstraintViolation(
                    ConstraintViolation::PrimaryKey { .. }
                ))
            ));
            ctx.metrics.record_error();
        }
        db.assert_rows(
            "SELECT value FROM items",
            vec![vec![SqlValue::Text("v1".into())]],
        );
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_null_not_null_column() {
    run_sql_scenario("null_not_null_column", |ctx, db| {
        db.execute("CREATE TABLE items (name TEXT NOT NULL)")
            .unwrap();
        let _op = begin_op(ctx);
        assert!(matches!(
            db.execute("INSERT INTO items VALUES (CAST(NULL AS TEXT))"),
            Err(ExecutorError::ConstraintViolation(
                ConstraintViolation::NotNull { .. }
            ))
        ));
        ctx.metrics.record_error();
        db.assert_rows("SELECT name FROM items", vec![]);
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_invalid_sql_10000_times() {
    run_sql_scenario("invalid_sql_10000", |ctx, db| {
        for _ in 0..10_000 {
            let _op = begin_op(ctx);
            assert!(matches!(
                Parser::parse_sql(&AlopexDialect, "SELECT )"),
                Err(ParserError::UnexpectedToken { .. } | ParserError::ExpectedToken { .. })
            ));
            ctx.metrics.record_error();
        }
        db.assert_rows("SELECT 1", vec![vec![SqlValue::Integer(1)]]);
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_error_rollback_retry() {
    for mode in selected_storage_modes() {
        let harness = StressTestHarness::new(invalid_config("error_rollback_retry", mode)).unwrap();
        let result = harness.run(|ctx| {
            let store = open_store_for_mode(&ctx.db_path, mode)?;
            {
                let _op = begin_op(ctx);
                let mut txn = store.begin(TxnMode::ReadWrite)?;
                txn.put(b"key".to_vec(), b"bad".to_vec())?;
                let mut reader = store.begin(TxnMode::ReadOnly)?;
                assert!(matches!(
                    reader.put(b"key".to_vec(), b"invalid".to_vec()),
                    Err(alopex_core::Error::TxnReadOnly)
                ));
                ctx.metrics.record_error();
                txn.rollback_self()?;
            }
            {
                let _op = begin_op(ctx);
                let mut reader = store.begin(TxnMode::ReadOnly)?;
                assert_eq!(reader.get(&b"key".to_vec())?, None);
            }
            let _op = begin_op(ctx);
            let mut retry = store.begin(TxnMode::ReadWrite)?;
            retry.put(b"key".to_vec(), b"good".to_vec())?;
            retry.commit_self()?;
            ctx.metrics.record_success();

            let mut reader = store.begin(TxnMode::ReadOnly)?;
            assert_eq!(reader.get(&b"key".to_vec())?, Some(b"good".to_vec()));
            Ok(())
        });
        assert!(
            result.is_success(),
            "error_rollback_retry {}: {:?}",
            mode.as_str(),
            result.failure_summary()
        );
    }
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_fk_constraint_violation() {
    run_sql_scenario("fk_constraint_violation", |ctx, db| {
        db.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
            .unwrap();
        db.execute(
            "CREATE TABLE child (parent_id INT, FOREIGN KEY (parent_id) REFERENCES parent (id))",
        )
        .unwrap();
        let _op = begin_op(ctx);
        assert!(matches!(
            db.execute("INSERT INTO child VALUES (123)"),
            Err(ExecutorError::ConstraintViolation(
                ConstraintViolation::ForeignKey { .. }
            ))
        ));
        ctx.metrics.record_error();
        db.assert_rows("SELECT parent_id FROM child", vec![]);
    });
}

#[cfg_attr(not(feature = "lane_nightly"), ignore)]
#[test]
fn test_mixed_error_crud() {
    run_sql_scenario("mixed_error_crud", |ctx, db| {
        db.execute("CREATE TABLE items (id INT PRIMARY KEY)")
            .unwrap();
        db.execute("INSERT INTO items VALUES (1)").unwrap();
        ctx.metrics.record_success();

        for _ in 0..100 {
            let _op = begin_op(ctx);
            assert!(matches!(
                Parser::parse_sql(&AlopexDialect, "SELECT )"),
                Err(ParserError::UnexpectedToken { .. } | ParserError::ExpectedToken { .. })
            ));
            ctx.metrics.record_error();
        }
        db.assert_rows("SELECT id FROM items", vec![vec![SqlValue::Integer(1)]]);
        ctx.metrics.record_success();
    });
}
