//! Rank answered from posting term counts must equal rank computed from the stored document.

use alopex_embedded::Database;
use alopex_sql::{ExecutionResult, SqlValue};

fn rows(db: &Database, sql: &str) -> Vec<Vec<SqlValue>> {
    let ExecutionResult::Query(result) = db.execute_sql(sql).unwrap() else {
        panic!("expected query result for {sql}");
    };
    result.rows
}

const DOCS: &str = "(1, 'quick quick fox'), \
     (2, 'the quick brown fox jumps over the lazy dog'), \
     (3, 'fox'), \
     (4, 'nothing to see here'), \
     (5, 'Quick, QUICK and quick again: a quick test'), \
     (6, ''), \
     (7, NULL), \
     (8, 'searching searches searched search')";

const MUTATIONS: &str = "UPDATE {t} SET body = 'quick only quick' WHERE id = 3; \
     DELETE FROM {t} WHERE id = 1; \
     INSERT INTO {t} VALUES (9, 'late quick fox fox fox'); \
     UPDATE {t} SET body = 'gone' WHERE id = 5";

fn queries(table: &str, config: &str) -> Vec<String> {
    ["quick", "fox", "quick | fox", "fox | missing", "search"]
        .iter()
        .flat_map(|q| {
            [
                format!(
                    "SELECT row_id, rank FROM FTS_SEARCH('{table}', 'body', '{q}', '{config}') \
                     ORDER BY row_id"
                ),
                format!(
                    "SELECT row_id, rank FROM FTS_SEARCH('{table}', 'body', '{q}', '{config}') \
                     ORDER BY rank DESC, row_id LIMIT 2"
                ),
            ]
        })
        .collect()
}

fn assert_same(db: &Database, config: &str) {
    for (indexed, scanned) in queries("indexed", config)
        .iter()
        .zip(queries("scanned", config).iter())
    {
        assert_eq!(rows(db, indexed), rows(db, scanned), "{indexed}");
    }
}

fn check(config: &str) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("posting-stats.db");
    {
        let db = Database::open(&path).unwrap();
        db.execute_sql(&format!(
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, body TEXT); \
             CREATE TABLE scanned (id INTEGER PRIMARY KEY, body TEXT); \
             INSERT INTO indexed VALUES {DOCS}; \
             INSERT INTO scanned VALUES {DOCS}; \
             CREATE INDEX indexed_fts ON indexed (body) USING FTS WITH (config = {config})"
        ))
        .unwrap();
        // Built by CREATE INDEX over existing rows.
        assert_same(&db, config);
        db.execute_sql(&MUTATIONS.replace("{t}", "indexed"))
            .unwrap();
        db.execute_sql(&MUTATIONS.replace("{t}", "scanned"))
            .unwrap();
        // Maintained by INSERT, UPDATE and DELETE.
        assert_same(&db, config);
    }
    // Read back from the persisted file.
    let db = Database::open(&path).unwrap();
    assert_same(&db, config);
    let ranked = rows(
        &db,
        &format!(
            "SELECT row_id, rank FROM FTS_SEARCH('indexed', 'body', 'quick | fox', '{config}') \
             ORDER BY row_id"
        ),
    );
    assert!(
        ranked
            .iter()
            .any(|row| matches!(row[1], SqlValue::Double(r) if r > 0.0 && r < 1.0)),
        "{ranked:?}"
    );
}

#[test]
fn posting_rank_matches_document_rank_simple() {
    check("simple");
}

#[test]
fn posting_rank_matches_document_rank_english() {
    check("english");
}
