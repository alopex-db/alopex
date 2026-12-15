//! SQL-level read-path benchmark for #920: build on disk, reopen, then time searches.
//!
//! Run: `cargo run --release -p alopex-embedded --example sql_read_bench`
//! Env: DIR (data dir, default ./sql-read-bench-data), REBUILD, ONLY, N, BATCHES, VN, DIMS,
//! MIGRATE (any value: explicit migration; `flush`: migrate through flush only).
//! See docs-internal/reviews/920-review-request.md.
use alopex_embedded::{Database, SqlResult};
use std::time::Instant;

fn rows(r: SqlResult) -> usize {
    match r {
        alopex_sql::ExecutionResult::Query(q) => q.rows.len(),
        _ => 0,
    }
}
fn env(name: &str, d: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}
fn timed(db: &Database, label: &str, sql: &str) -> usize {
    if let Ok(only) = std::env::var("ONLY") {
        if !label.contains(only.as_str()) {
            return 0;
        }
    }
    let st = Instant::now();
    let n = rows(db.execute_sql(sql).unwrap());
    println!(
        "{label:<44} {:>10.3} ms  rows={n}",
        st.elapsed().as_secs_f64() * 1e3
    );
    n
}

fn main() {
    let n = env("N", 100_000);
    let batches = env("BATCHES", 10);
    let vn = env("VN", 20_000);
    let dims = env("DIMS", 32);
    let dir =
        std::path::PathBuf::from(std::env::var("DIR").unwrap_or("sql-read-bench-data".into()));
    let path = dir.join("bench.alopex");
    if std::env::var("REBUILD").is_ok() || !path.exists() {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let st = Instant::now();
        let db = Database::open(&path).unwrap();
        db.execute_sql("CREATE TABLE docs(id INT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.execute_sql("CREATE INDEX ix_body ON docs(body) USING FTS")
            .unwrap();
        db.execute_sql(&format!(
            "CREATE TABLE items(id INT PRIMARY KEY, embedding VECTOR({dims}, L2))"
        ))
        .unwrap();
        db.execute_sql("CREATE INDEX ix_emb ON items(embedding) USING HNSW WITH (m = 16, ef_construction = 64)").unwrap();
        let per = n / batches;
        for b in 0..batches {
            let (lo, hi) = (b * per + 1, (b + 1) * per);
            db.execute_sql(&format!(
                "INSERT INTO docs SELECT n, CASE WHEN n % 1000 = 7 THEN 'token rare other' ELSE 'token other' END FROM GENERATE_SERIES({lo},{hi}) AS g(n)"
            )).unwrap();
            let vlo = b * (vn / batches);
            let mut s = 0u64;
            for chunk in (vlo..vlo + vn / batches).collect::<Vec<_>>().chunks(500) {
                let vals: Vec<String> = chunk
                    .iter()
                    .map(|i| {
                        let v: Vec<String> = (0..dims)
                            .map(|_| {
                                s = s
                                    .wrapping_mul(6364136223846793005)
                                    .wrapping_add(1442695040888963407 + *i as u64);
                                format!("{:.4}", (s >> 40) as f64 / (1u64 << 24) as f64)
                            })
                            .collect();
                        format!("({}, [{}])", i + 1, v.join(","))
                    })
                    .collect();
                db.execute_sql(&format!("INSERT INTO items VALUES {}", vals.join(",")))
                    .unwrap();
            }
            db.flush().unwrap();
        }
        db.close().unwrap();
        println!("# build {:.1} s", st.elapsed().as_secs_f64());
    }
    if let Ok(q) = std::env::var("EXPLAINQ") {
        let db = Database::open(&path).unwrap();
        let r = db.execute_sql(&q).unwrap();
        println!("{r:?}");
        return;
    }
    if std::env::var("MIGRATE").is_ok() {
        let qv: Vec<String> = (0..dims)
            .map(|i| format!("{:.2}", (i % 7) as f64 / 7.0))
            .collect();
        let hnsw = format!(
            "SELECT id FROM items ORDER BY vector_distance(embedding, [{}], 'l2') ASC LIMIT 10",
            qv.join(",")
        );
        let probe = |db: &Database| -> Vec<String> {
            let mut out = Vec::new();
            for q in [
                "SELECT COUNT(*) FROM docs".to_string(),
                "SELECT COUNT(*) FROM items".to_string(),
                "SELECT id FROM FTS_SEARCH('docs','body','rare') ORDER BY id".to_string(),
                hnsw.clone(),
                format!(
                    "SELECT id, body FROM docs WHERE id >= {} AND id < {} ORDER BY id",
                    n / 2,
                    n / 2 + 50
                ),
                "SELECT body FROM docs WHERE id = 7007".to_string(),
                "SELECT id FROM items WHERE id = 19999".to_string(),
            ] {
                out.push(format!("{:?}", db.execute_sql(&q).unwrap()));
            }
            out
        };
        let db = Database::open(&path).unwrap();
        let before = probe(&db);
        let st = Instant::now();
        let mut calls = 0;
        let mut moved = 0u64;
        let mut last = (String::new(), Instant::now());
        if std::env::var("MIGRATE").unwrap() == "flush" {
            // Maintenance-driven: only flush() calls move rows.
            let mut flushes = 0;
            let mut slowest = 0f64;
            loop {
                let t = Instant::now();
                db.flush().unwrap();
                let ms = t.elapsed().as_secs_f64() * 1e3;
                slowest = slowest.max(ms);
                flushes += 1;
                if flushes % 10 == 0 {
                    assert_eq!(
                        before,
                        probe(&db),
                        "results stay the same (flush {flushes})"
                    );
                }
                if ms < 5.0 || flushes > 1000 {
                    break;
                }
            }
            println!(
                "# {flushes} flushes, slowest {slowest:.0} ms, {:.1} s total",
                st.elapsed().as_secs_f64()
            );
            assert!(
                db.migrate_row_keys(1024).unwrap().is_none(),
                "nothing left after flushes"
            );
        }
        while let Some(p) = db.migrate_row_keys(1024).unwrap() {
            calls += 1;
            moved += p.rows_moved;
            if p.finished {
                println!(
                    "#   {} done, {:.1} s",
                    p.table,
                    last.1.elapsed().as_secs_f64()
                );
                last = (p.table.clone(), Instant::now());
            }
            if calls % 20 == 0 {
                let mid = probe(&db);
                assert_eq!(
                    before, mid,
                    "results stay the same mid-migration (call {calls})"
                );
            }
        }
        println!(
            "# migrate {moved} rows in {calls} batches, {:.1} s",
            st.elapsed().as_secs_f64()
        );
        assert_eq!(before, probe(&db));
        let st = Instant::now();
        db.close().unwrap();
        drop(db);
        println!(
            "# close after migrate {:.1} ms",
            st.elapsed().as_secs_f64() * 1e3
        );
        let db = Database::open(&path).unwrap();
        assert_eq!(before, probe(&db), "same results after reopen");
        println!("# migrated results identical before/during/after/reopen");
        return;
    }
    if std::env::var("OPENCLOSE").is_ok() {
        for _ in 0..3 {
            let st = Instant::now();
            let db = Database::open(&path).unwrap();
            let o = st.elapsed().as_secs_f64() * 1e3;
            let st = Instant::now();
            db.close().unwrap();
            println!(
                "# open {o:.1} ms  close(no writes) {:.1} ms",
                st.elapsed().as_secs_f64() * 1e3
            );
        }
        return;
    }
    let q: Vec<String> = (0..dims)
        .map(|i| format!("{:.2}", (i % 7) as f64 / 7.0))
        .collect();
    let q = q.join(",");
    let st = Instant::now();
    let db = std::sync::Arc::new(Database::open(&path).unwrap());
    println!("# reopen {:.1} ms", st.elapsed().as_secs_f64() * 1e3);
    {
        for tag in ["cold (first after reopen)", "warm"] {
            println!("## {tag}");
            timed(
                &db,
                "fts frequent term, all hits",
                "SELECT row_id FROM FTS_SEARCH('docs','body','token')",
            );
            timed(&db, "fts frequent term, top 10 by rank", "SELECT row_id, rank FROM FTS_SEARCH('docs','body','token') ORDER BY rank DESC LIMIT 10");
            timed(
                &db,
                "fts rare term, all hits",
                "SELECT row_id FROM FTS_SEARCH('docs','body','rare')",
            );
            timed(&db, "hnsw top 10", &format!("SELECT id FROM items ORDER BY vector_distance(embedding, [{q}], 'l2') ASC LIMIT 10"));
            timed(
                &db,
                "pk range 1000 rows",
                &format!(
                    "SELECT id FROM docs WHERE id >= {} AND id < {}",
                    n / 2,
                    n / 2 + 1000
                ),
            );
            timed(
                &db,
                "pk point x200",
                &(0..200)
                    .map(|i| format!("SELECT body FROM docs WHERE id = {};", (i * 7919) % n + 1))
                    .collect::<String>(),
            );
            timed(&db, "full scan count", "SELECT COUNT(*) FROM docs");
            if std::env::var("ONLY").map_or(true, |o| "pk point prepared x200".contains(o.as_str()))
            {
                let st = Instant::now();
                let mut stmt = db.prepare("SELECT body FROM docs WHERE id = ?").unwrap();
                let mut got = 0;
                for i in 0..env("PREPN", 200) {
                    stmt.bind(
                        1,
                        alopex_sql::SqlValue::Integer(((i * 7919) % n + 1) as i32),
                    )
                    .unwrap();
                    got += rows(stmt.execute().unwrap());
                }
                println!(
                    "{:<44} {:>10.3} ms  rows={got}",
                    "pk point prepared x200",
                    st.elapsed().as_secs_f64() * 1e3
                );
            }
        }
    }
}
