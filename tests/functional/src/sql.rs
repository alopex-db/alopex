use super::Result;
use alopex_core::MemoryKV;
use alopex_sql::catalog::MemoryCatalog;
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::{ConstraintViolation, ExecutionResult, Executor, ExecutorError};
use alopex_sql::parser::Parser;
use alopex_sql::planner::{Planner, PlannerError};
use alopex_sql::storage::SqlValue;
use alopex_sql::ParserError;
use std::sync::{Arc, RwLock};

struct Database {
    catalog: Arc<RwLock<MemoryCatalog>>,
    executor: Executor<MemoryKV, MemoryCatalog>,
}

impl Database {
    fn new() -> Self {
        let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
        let executor = Executor::new(Arc::new(MemoryKV::new()), Arc::clone(&catalog));
        Self { catalog, executor }
    }

    fn execute(&mut self, sql: &str) -> Result<ExecutionResult> {
        let statements = Parser::parse_sql(&AlopexDialect, sql)?;
        let [statement] = statements.as_slice() else {
            return Err("fixture statement count".into());
        };
        let plan = Planner::new(&*self.catalog.read().unwrap()).plan(statement)?;
        Ok(self.executor.execute(plan)?)
    }

    fn rows_equal(&mut self, sql: &str, expected: &[Vec<SqlValue>]) -> Result<bool> {
        Ok(matches!(self.execute(sql)?, ExecutionResult::Query(result) if result.rows == expected))
    }
}

pub fn missing_table() -> Result<bool> {
    let mut db = Database::new();
    let error = db.execute("INSERT INTO ghost VALUES (1)").err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<PlannerError>()),
        Some(PlannerError::TableNotFound { .. })
    );
    db.execute("CREATE TABLE ghost (id INT PRIMARY KEY)")?;
    Ok(rejected && db.rows_equal("SELECT id FROM ghost", &[])?)
}

pub fn type_mismatch() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (age INT)")?;
    let error = db
        .execute("INSERT INTO items VALUES ('not an integer')")
        .err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<PlannerError>()),
        Some(PlannerError::TypeMismatch { .. })
    );
    Ok(rejected && db.rows_equal("SELECT age FROM items", &[])?)
}

pub fn duplicate_key() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, value TEXT)")?;
    db.execute("INSERT INTO items VALUES (1, 'original')")?;
    let error = db
        .execute("INSERT INTO items VALUES (1, 'duplicate')")
        .err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<ExecutorError>()),
        Some(ExecutorError::ConstraintViolation(
            ConstraintViolation::PrimaryKey { .. }
        ))
    );
    Ok(rejected
        && db.rows_equal(
            "SELECT value FROM items",
            &[vec![SqlValue::Text("original".into())]],
        )?)
}

pub fn not_null() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (name TEXT NOT NULL)")?;
    let error = db
        .execute("INSERT INTO items VALUES (CAST(NULL AS TEXT))")
        .err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<ExecutorError>()),
        Some(ExecutorError::ConstraintViolation(
            ConstraintViolation::NotNull { .. }
        ))
    );
    Ok(rejected && db.rows_equal("SELECT name FROM items", &[])?)
}

pub fn foreign_key() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE parent (id INT PRIMARY KEY)")?;
    db.execute(
        "CREATE TABLE child (parent_id INT, FOREIGN KEY (parent_id) REFERENCES parent (id))",
    )?;
    let error = db.execute("INSERT INTO child VALUES (123)").err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<ExecutorError>()),
        Some(ExecutorError::ConstraintViolation(
            ConstraintViolation::ForeignKey { .. }
        ))
    );
    Ok(rejected && db.rows_equal("SELECT parent_id FROM child", &[])?)
}

pub fn syntax_recovery() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY)")?;
    db.execute("INSERT INTO items VALUES (1)")?;
    let error = db.execute("SELECT )").err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<ParserError>()),
        Some(ParserError::UnexpectedToken { .. } | ParserError::ExpectedToken { .. })
    );
    if !rejected || !db.rows_equal("SELECT id FROM items", &[vec![SqlValue::Integer(1)]])? {
        return Ok(false);
    }
    db.execute("INSERT INTO items VALUES (2)")?;
    db.rows_equal(
        "SELECT id FROM items ORDER BY id",
        &[vec![SqlValue::Integer(1)], vec![SqlValue::Integer(2)]],
    )
}

pub fn mixed_error_crud() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, value INT)")?;
    db.execute("INSERT INTO items VALUES (1, 10), (2, 20)")?;
    let error = db.execute("INSERT INTO items VALUES (1, 99)").err();
    let rejected = matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<ExecutorError>()),
        Some(ExecutorError::ConstraintViolation(
            ConstraintViolation::PrimaryKey { .. }
        ))
    );
    if !rejected
        || !db.rows_equal(
            "SELECT id, value FROM items ORDER BY id",
            &[
                vec![SqlValue::Integer(1), SqlValue::Integer(10)],
                vec![SqlValue::Integer(2), SqlValue::Integer(20)],
            ],
        )?
    {
        return Ok(false);
    }
    if !matches!(
        db.execute("UPDATE items SET value = 11 WHERE id = 1")?,
        ExecutionResult::RowsAffected(1)
    ) || !db.rows_equal(
        "SELECT id, value FROM items ORDER BY id",
        &[
            vec![SqlValue::Integer(1), SqlValue::Integer(11)],
            vec![SqlValue::Integer(2), SqlValue::Integer(20)],
        ],
    )? {
        return Ok(false);
    }
    if !matches!(
        db.execute("DELETE FROM items WHERE id = 2")?,
        ExecutionResult::RowsAffected(1)
    ) {
        return Ok(false);
    }
    db.rows_equal(
        "SELECT id, value FROM items ORDER BY id",
        &[vec![SqlValue::Integer(1), SqlValue::Integer(11)]],
    )
}

pub fn recreate_table() -> Result<bool> {
    let mut db = Database::new();
    let create = "CREATE TABLE items (id INT PRIMARY KEY, label TEXT)";
    let select = "SELECT label FROM items";
    db.execute(create)?;
    db.execute("INSERT INTO items VALUES (1, 'old')")?;
    db.execute("DROP TABLE items")?;
    db.execute(create)?;
    if !db.rows_equal(select, &[])? {
        return Ok(false);
    }
    db.execute("INSERT INTO items VALUES (1, 'new')")?;
    db.rows_equal(select, &[vec![SqlValue::Text("new".into())]])
}

pub fn cross_model_commit() -> Result<bool> {
    cross_model_transaction(true)
}

pub fn cross_model_rollback() -> Result<bool> {
    cross_model_transaction(false)
}

fn cross_model_transaction(commit: bool) -> Result<bool> {
    use alopex_core::{KVStore, KVTransaction, TxnMode};
    use alopex_sql::catalog::{CatalogOverlay, PersistentCatalog};
    use alopex_sql::storage::TxnBridge;

    let store = Arc::new(MemoryKV::new());
    let catalog = Arc::new(RwLock::new(PersistentCatalog::new(store.clone())));
    let mut executor = Executor::new(store.clone(), catalog.clone());
    let plan = |sql: &str| -> Result<_> {
        let statements = Parser::parse_sql(&AlopexDialect, sql)?;
        let [statement] = statements.as_slice() else {
            return Err("fixture statement count".into());
        };
        Ok(Planner::new(&*catalog.read().unwrap()).plan(statement)?)
    };
    executor.execute(plan("CREATE TABLE entries (id INT PRIMARY KEY)")?)?;
    let select = plan("SELECT id FROM entries")?;
    let row = vec![vec![SqlValue::Integer(7)]];
    let key = b"raw-entry".to_vec();
    let mut writer = store.begin(TxnMode::ReadWrite)?;
    writer.put(key.clone(), vec![7])?;
    let mut overlay = CatalogOverlay::new();
    {
        let mut sql =
            TxnBridge::<MemoryKV>::wrap_external(&mut writer, TxnMode::ReadWrite, &mut overlay);
        executor.execute_in_txn(plan("INSERT INTO entries VALUES (7)")?, &mut sql)?;
        if !matches!(executor.execute_in_txn(select.clone(), &mut sql)?, ExecutionResult::Query(result) if result.rows == row)
        {
            return Ok(false);
        }
    }
    if writer.get(&key)? != Some(vec![7]) {
        return Ok(false);
    }
    if commit {
        writer.commit_self()?;
        catalog.write().unwrap().apply_overlay(overlay);
    } else {
        writer.rollback_self()?;
    }
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    let raw = reader.get(&key)?;
    let mut overlay = CatalogOverlay::new();
    let mut sql =
        TxnBridge::<MemoryKV>::wrap_external(&mut reader, TxnMode::ReadOnly, &mut overlay);
    let expected_rows = if commit { row } else { Vec::new() };
    Ok(raw == commit.then_some(vec![7])
        && matches!(executor.execute_in_txn(select, &mut sql)?, ExecutionResult::Query(result) if result.rows == expected_rows))
}

pub fn cross_model_reopen() -> Result<bool> {
    use alopex_core::lsm::{LsmKV, LsmKVConfig};
    use alopex_core::{KVStore, KVTransaction, TxnMode};
    use alopex_sql::catalog::{CatalogOverlay, PersistentCatalog};
    use alopex_sql::storage::TxnBridge;

    let directory = tempfile::tempdir()?;
    let open = || -> Result<_> {
        let (store, _) = LsmKV::open_with_config(directory.path(), LsmKVConfig::default())?;
        let store = Arc::new(store);
        let catalog = Arc::new(RwLock::new(PersistentCatalog::load(store.clone())?));
        let executor = Executor::new(store.clone(), catalog.clone());
        Ok((store, catalog, executor))
    };
    let plan = |catalog: &RwLock<PersistentCatalog<LsmKV>>, sql: &str| -> Result<_> {
        let statements = Parser::parse_sql(&AlopexDialect, sql)?;
        let [statement] = statements.as_slice() else {
            return Err("fixture statement count".into());
        };
        Ok(Planner::new(&*catalog.read().unwrap()).plan(statement)?)
    };
    let saved = b"saved".to_vec();
    let pending = b"pending".to_vec();
    {
        let (store, catalog, mut executor) = open()?;
        executor.execute(plan(&catalog, "CREATE TABLE pairs (id INT PRIMARY KEY)")?)?;
        for (key, id) in [(&saved, 1), (&pending, 2)] {
            let mut txn = store.begin(TxnMode::ReadWrite)?;
            txn.put(key.clone(), vec![id])?;
            let mut overlay = CatalogOverlay::new();
            {
                let mut sql =
                    TxnBridge::<LsmKV>::wrap_external(&mut txn, TxnMode::ReadWrite, &mut overlay);
                if !matches!(
                    executor.execute_in_txn(
                        plan(&catalog, &format!("INSERT INTO pairs VALUES ({id})"))?,
                        &mut sql
                    )?,
                    ExecutionResult::RowsAffected(1)
                ) {
                    return Ok(false);
                }
            }
            if id == 1 {
                txn.commit_self()?;
                catalog.write().unwrap().apply_overlay(overlay);
            }
        }
    }
    let (store, catalog, mut executor) = open()?;
    let mut txn = store.begin(TxnMode::ReadOnly)?;
    if txn.get(&saved)? != Some(vec![1]) || txn.get(&pending)?.is_some() {
        return Ok(false);
    }
    let mut overlay = CatalogOverlay::new();
    let mut sql = TxnBridge::<LsmKV>::wrap_external(&mut txn, TxnMode::ReadOnly, &mut overlay);
    Ok(
        matches!(executor.execute_in_txn(plan(&catalog, "SELECT id FROM pairs")?, &mut sql)?, ExecutionResult::Query(result) if result.rows == vec![vec![SqlValue::Integer(1)]]),
    )
}

pub fn insert_after_drop() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY)")?;
    db.execute("INSERT INTO items VALUES (1)")?;
    db.execute("DROP TABLE items")?;
    let error = db.execute("INSERT INTO items VALUES (2)").err();
    Ok(matches!(
        error
            .as_deref()
            .and_then(|e| e.downcast_ref::<PlannerError>()),
        Some(PlannerError::TableNotFound { .. })
    ))
}

pub fn alter_between_inserts() -> Result<bool> {
    let mut db = Database::new();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY)")?;
    db.execute("INSERT INTO items VALUES (1)")?;
    db.execute("ALTER TABLE items ADD COLUMN label TEXT")?;
    db.execute("INSERT INTO items (id, label) VALUES (2, 'new')")?;
    db.rows_equal(
        "SELECT id, label FROM items ORDER BY id",
        &[
            vec![SqlValue::Integer(1), SqlValue::Null],
            vec![SqlValue::Integer(2), SqlValue::Text("new".into())],
        ],
    )
}

pub fn truncate_snapshot() -> Result<bool> {
    use alopex_core::{KVStore, TxnMode};
    use alopex_sql::catalog::{CatalogOverlay, PersistentCatalog};
    use alopex_sql::storage::TxnBridge;

    let store = Arc::new(MemoryKV::new());
    let catalog = Arc::new(RwLock::new(PersistentCatalog::new(store.clone())));
    let mut executor = Executor::new(store.clone(), catalog.clone());
    let plan = |sql: &str| -> Result<_> {
        let statements = Parser::parse_sql(&AlopexDialect, sql)?;
        let [statement] = statements.as_slice() else {
            return Err("fixture statement count".into());
        };
        Ok(Planner::new(&*catalog.read().unwrap()).plan(statement)?)
    };
    executor.execute(plan("CREATE TABLE items (id INT PRIMARY KEY)")?)?;
    executor.execute(plan("INSERT INTO items VALUES (1)")?)?;
    let select = plan("SELECT id FROM items")?;
    let mut snapshot = store.begin(TxnMode::ReadOnly)?;
    let mut overlay = CatalogOverlay::new();
    let mut reader =
        TxnBridge::<MemoryKV>::wrap_external(&mut snapshot, TxnMode::ReadOnly, &mut overlay);
    let original = |result| matches!(result, ExecutionResult::Query(rows) if rows.rows == vec![vec![SqlValue::Integer(1)]]);
    if !original(executor.execute_in_txn(select.clone(), &mut reader)?) {
        return Ok(false);
    }
    executor.execute(plan("TRUNCATE TABLE items")?)?;
    Ok(
        original(executor.execute_in_txn(select.clone(), &mut reader)?)
            && matches!(executor.execute(select)?, ExecutionResult::Query(rows) if rows.rows.is_empty()),
    )
}
