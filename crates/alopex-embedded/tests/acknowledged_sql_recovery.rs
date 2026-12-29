//! Exercise the public embedded SQL API with no graceful close before recovery.
#![cfg(unix)]

use alopex_embedded::{Database, Error, TxnMode};
use alopex_sql::{ExecutionResult, SqlValue};
use std::os::unix::process::ExitStatusExt;
use std::process::Command;

#[test]
fn acknowledged_rows_and_unique_index_survive_sigkill() {
    const CHILD: &str = "ALOPEX_TEST_ACKED_SQL_DB";
    if let Some(path) = std::env::var_os(CHILD) {
        let db = Database::open(std::path::Path::new(&path)).unwrap();
        db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, code TEXT UNIQUE)")
            .unwrap();
        let mut tx = db.begin(TxnMode::ReadWrite).unwrap();
        tx.execute_sql("INSERT INTO items VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        tx.commit().unwrap();
        #[cfg(alopex_wal_test_hooks)]
        if let Ok(phase) = std::env::var("ALOPEX_TEST_SQL_LAYOUT_PHASE") {
            let phase = ["sst", "metadata", "reclaimed", "frozen"]
                .into_iter()
                .find(|known| *known == phase)
                .unwrap();
            alopex_core::lsm::wal::overflow::test_hooks::arm_checkpoint_crash(phase);
            let mut trigger = db.begin(TxnMode::ReadWrite).unwrap();
            trigger.put(b"checkpoint-trigger", b"1").unwrap();
            trigger.commit().unwrap();
            // Keep the database open so close/converge cannot supersede the
            // publisher while the parent is checking its crash boundary.
            std::thread::sleep(std::time::Duration::from_secs(10));
            std::process::exit(2); // No graceful close on a missed boundary.
        }
        Command::new("kill")
            .args(["-KILL", &std::process::id().to_string()])
            .status()
            .unwrap();
        panic!("writer survived SIGKILL");
    }
    #[cfg(alopex_wal_test_hooks)]
    for phase in ["frozen", "sst", "metadata", "reclaimed"] {
        recover_child(Some(phase));
    }
    recover_child(None);
}

fn recover_child(phase: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.alopex");
    let mut command = Command::new(std::env::current_exe().unwrap());
    if let Some(phase) = phase {
        command.env("ALOPEX_TEST_SQL_LAYOUT_PHASE", phase);
    }
    let status = command
        .args([
            "--exact",
            "acknowledged_rows_and_unique_index_survive_sigkill",
        ])
        .env("ALOPEX_TEST_ACKED_SQL_DB", &path)
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(9));
    let db = Database::open(&path).unwrap();
    verify_rows_and_constraints(&db);
    db.converge().unwrap();
    let copy_dir = tempfile::tempdir().unwrap();
    let copy = copy_dir.path().join("copy.alopex");
    std::fs::copy(&path, &copy).unwrap();
    verify_rows_and_constraints(&Database::open(&copy).unwrap());
}

fn verify_rows_and_constraints(db: &Database) {
    let ExecutionResult::Query(rows) = db
        .execute_sql("SELECT id, code FROM items ORDER BY id")
        .unwrap()
    else {
        panic!("expected query result")
    };
    assert_eq!(
        rows.rows,
        vec![
            vec![SqlValue::Integer(1), SqlValue::Text("a".into())],
            vec![SqlValue::Integer(2), SqlValue::Text("b".into())]
        ]
    );
    for (sql, constraint) in [
        ("INSERT INTO items VALUES (1, 'fresh')", "PRIMARY KEY"),
        ("INSERT INTO items VALUES (3, 'b')", "UNIQUE"),
    ] {
        let mut tx = db.begin(TxnMode::ReadWrite).unwrap();
        let result = tx.execute_sql(sql);
        tx.rollback().unwrap();
        assert!(
            matches!(result, Err(Error::Sql(alopex_sql::SqlError::Execution { ref message, .. })) if message.contains(&format!("{constraint} constraint violated"))),
            "{result:?}"
        );
    }
}
