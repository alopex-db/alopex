use std::sync::{Arc, RwLock};

use alopex_core::kv::memory::MemoryKV;
use alopex_sql::catalog::{Catalog, MemoryCatalog};
use alopex_sql::dialect::AlopexDialect;
use alopex_sql::executor::{ExecutionResult, Executor, QueryResult};
use alopex_sql::parser::Parser;
use alopex_sql::planner::Planner;
use alopex_sql::storage::SqlValue;

fn run(
    executor: &mut Executor<MemoryKV, MemoryCatalog>,
    catalog: &Arc<RwLock<MemoryCatalog>>,
    sql: &str,
) -> Result<Option<QueryResult>, String> {
    let mut result = None;
    for statement in Parser::parse_sql(&AlopexDialect, sql).map_err(|error| error.to_string())? {
        let plan = Planner::new(&*catalog.read().unwrap())
            .plan(&statement)
            .map_err(|error| error.to_string())?;
        if let ExecutionResult::Query(query) =
            executor.execute(plan).map_err(|error| error.to_string())?
        {
            result = Some(query);
        }
    }
    Ok(result)
}

fn setup() -> (
    Executor<MemoryKV, MemoryCatalog>,
    Arc<RwLock<MemoryCatalog>>,
) {
    let catalog = Arc::new(RwLock::new(MemoryCatalog::new()));
    (
        Executor::new(Arc::new(MemoryKV::new()), Arc::clone(&catalog)),
        catalog,
    )
}

#[test]
fn roadmap_functions_are_deterministic_and_bounded() {
    let (mut executor, catalog) = setup();
    let result = run(
        &mut executor,
        &catalog,
        "SELECT TO_TSVECTOR('simple', 'Hello hello 世界') AS vector_value,
                TO_TSQUERY('simple', 'hello & 世界') AS query,
                PLAINTO_TSQUERY('simple', 'hello 世界') AS plain,
                WEBSEARCH_TO_TSQUERY('simple', '\"hello world\" -fox OR cat') AS web,
                TS_RANK(TO_TSVECTOR('the quick brown fox'),
                        PLAINTO_TSQUERY('quick fox')) AS rank,
                TS_HEADLINE('the quick brown fox', PLAINTO_TSQUERY('quick fox')) AS headline",
    )
    .unwrap()
    .unwrap();

    assert_eq!(
        result.rows,
        vec![vec![
            SqlValue::Text("'hello':1,2 '世界':3".into()),
            SqlValue::Text("hello & 世界".into()),
            SqlValue::Text("hello & 世界".into()),
            SqlValue::Text("hello <-> world & !fox | cat".into()),
            SqlValue::Double(0.5),
            SqlValue::Text("the <b>quick</b> brown <b>fox</b>".into()),
        ]]
    );

    let malformed = run(
        &mut executor,
        &catalog,
        "SELECT TO_TSQUERY('simple', 'hello &')",
    )
    .unwrap_err();
    assert!(malformed.contains("TSQUERY"), "{malformed}");
}

#[test]
fn fts_index_and_scan_paths_remain_equivalent_across_lifecycle() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES
           (1, 'the quick brown fox'),
           (2, 'quick database search'),
           (3, 'unrelated text')",
    )
    .unwrap();

    let query = "SELECT row_id, document, rank FROM
                 FTS_SEARCH('docs', 'body', 'quick') AS f
                 ORDER BY row_id";
    let scan_rows = run(&mut executor, &catalog, query).unwrap().unwrap().rows;

    run(
        &mut executor,
        &catalog,
        "CREATE INDEX docs_body_fts ON docs(body) USING FTS",
    )
    .unwrap();
    assert_eq!(
        catalog
            .read()
            .unwrap()
            .get_index("docs_body_fts")
            .unwrap()
            .get_option("fts_format_version"),
        Some("1")
    );
    let indexed_rows = run(&mut executor, &catalog, query).unwrap().unwrap().rows;
    assert_eq!(indexed_rows, scan_rows);

    run(
        &mut executor,
        &catalog,
        "UPDATE docs SET body = 'slow database' WHERE id = 2;
         DELETE FROM docs WHERE id = 1",
    )
    .unwrap();
    assert!(
        run(&mut executor, &catalog, query)
            .unwrap()
            .unwrap()
            .rows
            .is_empty()
    );

    run(
        &mut executor,
        &catalog,
        "INSERT INTO docs VALUES (4, 'quick rebuild');
         DROP INDEX docs_body_fts;
         CREATE INDEX docs_body_fts ON docs(body) USING FTS",
    )
    .unwrap();
    assert_eq!(
        run(&mut executor, &catalog, query).unwrap().unwrap().rows,
        vec![vec![
            SqlValue::BigInt(4),
            SqlValue::Text("quick rebuild".into()),
            SqlValue::Double(0.5),
        ]]
    );

    run(
        &mut executor,
        &catalog,
        "DROP INDEX docs_body_fts; INSERT INTO docs VALUES (5, 'searches records')",
    )
    .unwrap();
    let english =
        "SELECT row_id FROM FTS_SEARCH('docs', 'body', 'search', 'english') ORDER BY row_id";
    let scan_rows = run(&mut executor, &catalog, english).unwrap().unwrap().rows;
    assert_eq!(scan_rows, vec![vec![SqlValue::BigInt(5)]]);
    run(
        &mut executor,
        &catalog,
        "CREATE INDEX docs_body_fts ON docs(body) USING FTS WITH (config = english)",
    )
    .unwrap();
    assert_eq!(
        run(&mut executor, &catalog, english).unwrap().unwrap().rows,
        scan_rows
    );
}

#[test]
fn fts_search_exposes_composite_primary_key_for_duplicate_documents() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE reviews (
             review_id INTEGER,
             source TEXT,
             body TEXT,
             PRIMARY KEY (review_id, source)
         );
         INSERT INTO reviews VALUES (10, 'market', 'recomendo'), (10, 'store', 'recomendo');
         CREATE INDEX reviews_body_fts ON reviews(body) USING FTS",
    )
    .unwrap();

    let result = run(
        &mut executor,
        &catalog,
        "SELECT r.review_id, r.source
         FROM FTS_SEARCH('reviews', 'body', 'recomendo')
              AS f(row_id, document, rank, headline)
         JOIN reviews AS r ON r.review_id = f.review_id AND r.source = f.source
         ORDER BY r.source",
    )
    .unwrap()
    .unwrap();

    assert_eq!(
        result.rows,
        vec![
            vec![SqlValue::Integer(10), SqlValue::Text("market".into())],
            vec![SqlValue::Integer(10), SqlValue::Text("store".into())],
        ]
    );
}

#[test]
fn fts_search_disambiguates_a_row_id_primary_key() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs (row_id INTEGER PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES (42, 'recomendo');
         CREATE INDEX docs_body_fts ON docs(body) USING FTS",
    )
    .unwrap();

    let result = run(
        &mut executor,
        &catalog,
        "SELECT f.row_id, f.pk_row_id
         FROM FTS_SEARCH('docs', 'body', 'recomendo')
              AS f(row_id, document, rank, headline)",
    )
    .unwrap()
    .unwrap();

    assert_eq!(
        result.rows,
        vec![vec![SqlValue::BigInt(1), SqlValue::Integer(42)]]
    );
}

#[test]
fn ts_match_operator_matches_ts_rank() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES
           (1, 'the quick brown fox'),
           (2, 'quick database search'),
           (3, 'unrelated text');
         CREATE INDEX docs_body_fts ON docs(body) USING FTS",
    )
    .unwrap();

    let matches = run(
        &mut executor,
        &catalog,
        "SELECT id FROM docs
         WHERE TO_TSVECTOR(body) @@ PLAINTO_TSQUERY('quick')
         ORDER BY id",
    )
    .unwrap()
    .unwrap();
    let ranked = run(
        &mut executor,
        &catalog,
        "SELECT id FROM docs
         WHERE TS_RANK(TO_TSVECTOR(body), PLAINTO_TSQUERY('quick')) > 0
         ORDER BY id",
    )
    .unwrap()
    .unwrap();

    assert_eq!(matches.rows, ranked.rows);
    assert_eq!(
        matches.rows,
        vec![vec![SqlValue::Integer(1)], vec![SqlValue::Integer(2)]]
    );

    let row_dependent_query = run(
        &mut executor,
        &catalog,
        "SELECT id FROM docs
         WHERE TO_TSVECTOR(body) @@ PLAINTO_TSQUERY(body)
         ORDER BY id",
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        row_dependent_query.rows,
        vec![
            vec![SqlValue::Integer(1)],
            vec![SqlValue::Integer(2)],
            vec![SqlValue::Integer(3)],
        ]
    );
}

#[test]
fn frequent_term_fts_returns_exact_bounded_windows() {
    let (mut executor, catalog) = setup();
    run(&mut executor, &catalog, "CREATE TABLE docs(body TEXT)").unwrap();
    run(
        &mut executor,
        &catalog,
        "INSERT INTO docs SELECT 'token other' FROM GENERATE_SERIES(1,99999) AS g(n)",
    )
    .unwrap();
    let source = "FROM FTS_SEARCH('docs','body','token')";
    let all = format!("SELECT row_id {source}");
    let mut inserted = 99_999;
    for indexed in [false, true] {
        if indexed {
            run(
                &mut executor,
                &catalog,
                "DROP TABLE docs;
                 CREATE TABLE docs(body TEXT);
                 INSERT INTO docs SELECT 'token other' FROM GENERATE_SERIES(1,99999) AS g(n)",
            )
            .unwrap();
            inserted = 99_999;
            run(
                &mut executor,
                &catalog,
                "CREATE INDEX ix ON docs(body) USING FTS",
            )
            .unwrap();
        }
        for expected in [99_999, 100_000, 100_001] {
            while inserted < expected {
                let body = if inserted == 100_000 {
                    "token"
                } else {
                    "token other"
                };
                run(
                    &mut executor,
                    &catalog,
                    &format!("INSERT INTO docs VALUES ('{body}')"),
                )
                .unwrap();
                inserted += 1;
            }
            assert_eq!(
                run(&mut executor, &catalog, &all)
                    .unwrap()
                    .unwrap()
                    .rows
                    .len(),
                expected,
                "all matches, indexed={indexed}, expected={expected}"
            );
            let first = run(&mut executor, &catalog, &format!("{all} LIMIT 10"))
                .unwrap()
                .unwrap();
            assert_eq!(first.rows.len(), 10);
            let ranked = run(
                &mut executor,
                &catalog,
                &format!("SELECT row_id, document, rank {source} ORDER BY rank DESC LIMIT 10"),
            )
            .unwrap()
            .unwrap();
            assert_eq!(ranked.rows.len(), 10);
            if expected == 100_001 {
                assert_eq!(
                    ranked.rows[0],
                    vec![
                        SqlValue::BigInt(100_001),
                        SqlValue::Text("token".into()),
                        SqlValue::Double(1.0),
                    ],
                    "late highest-ranked match, indexed={indexed}"
                );
            } else {
                let first_row = &ranked.rows[0];
                assert!(
                    matches!(first_row[0], SqlValue::BigInt(row_id) if (1..=expected as i64).contains(&row_id)),
                    "tied rank has an in-range identity, indexed={indexed}, expected={expected}: {first_row:?}"
                );
                assert_eq!(
                    first_row[1..],
                    [SqlValue::Text("token other".into()), SqlValue::Double(0.5),],
                    "first tied rank score, indexed={indexed}, expected={expected}"
                );
            }
            if expected == 100_001 {
                let offset = run(
                    &mut executor,
                    &catalog,
                    &format!("SELECT row_id {source} ORDER BY rank DESC LIMIT 3 OFFSET 1"),
                )
                .unwrap()
                .unwrap();
                assert_eq!(offset.rows, first.rows[..3]);
                // A filter over all 100,001 matches streams cleanly without any 100k cap.
                let filtered = format!("{all} WHERE rank = 1.0 LIMIT 1");
                let filtered_res = run(&mut executor, &catalog, &filtered).unwrap().unwrap();
                assert_eq!(filtered_res.rows.len(), 1);
            }
        }
    }
}

#[test]
fn headline_limit_respects_lazy_projection_and_early_limit_on_general_path() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    run(
        &mut executor,
        &catalog,
        "INSERT INTO docs(id, body) VALUES (1, 'match')",
    )
    .unwrap();
    // Control 1-row query succeeds before inserting the 1048576-byte second row.
    let source = "FROM FTS_SEARCH('docs','body','match','simple')";
    assert_eq!(
        run(
            &mut executor,
            &catalog,
            &format!("SELECT row_id {source} LIMIT 1")
        )
        .unwrap()
        .unwrap()
        .rows,
        vec![vec![SqlValue::BigInt(1)]]
    );

    // 1048576-byte document (`'match'` + spaces): valid document length (1 MiB),
    // while highlighting wraps `<b>match</b>` (+7 bytes -> > 1 MiB).
    let long_doc = format!("match{}", " ".repeat(524_288 - 5));
    run(
        &mut executor,
        &catalog,
        &format!("INSERT INTO docs(id, body) VALUES (2, '{long_doc}')"),
    )
    .unwrap();

    run(
        &mut executor,
        &catalog,
        &format!(
            "UPDATE docs SET body = body || '{}' WHERE id = 2",
            " ".repeat(524_288)
        ),
    )
    .unwrap();

    for indexed in [false, true] {
        if indexed {
            run(
                &mut executor,
                &catalog,
                "CREATE INDEX text_idx ON docs(body) USING FTS WITH (config = simple)",
            )
            .unwrap();
        }
        // 1. row_id with LIMIT 1: succeeds with [{row_id: 1}] (no unneeded headline validation).
        assert_eq!(
            run(
                &mut executor,
                &catalog,
                &format!("SELECT row_id {source} LIMIT 1")
            )
            .unwrap()
            .unwrap()
            .rows,
            vec![vec![SqlValue::BigInt(1)]]
        );
        // 2. row_id without LIMIT: succeeds with both rows (proves lazy projection, not LIMIT special-case).
        assert_eq!(
            run(&mut executor, &catalog, &format!("SELECT row_id {source}"))
                .unwrap()
                .unwrap()
                .rows,
            vec![vec![SqlValue::BigInt(1)], vec![SqlValue::BigInt(2)]]
        );
        // 3. headline with LIMIT 1 & wrapped subquery: stops at row 1 without raising row 2's error.
        for q in [
            format!("SELECT row_id, headline {source} LIMIT 1"),
            format!("SELECT * FROM (SELECT row_id, headline {source}) AS s LIMIT 1"),
        ] {
            assert_eq!(
                run(&mut executor, &catalog, &q).unwrap().unwrap().rows,
                vec![vec![
                    SqlValue::BigInt(1),
                    SqlValue::Text("<b>match</b>".into()),
                ]]
            );
        }
        // 4. headline when actually requested on row 2 still enforces the 1 MiB headline bound.
        for q in [
            format!("SELECT row_id, headline {source}"),
            format!("SELECT row_id, headline {source} WHERE row_id = 2"),
        ] {
            let err = run(&mut executor, &catalog, &q).unwrap_err();
            assert!(
                err.contains("headline exceeds 1048576 bytes"),
                "expected headline size limit error for `{q}`, got: {err}"
            );
        }
    }
}

#[test]
#[ignore = "requires an external compiled IPADIC at ALOPEX_FTS_IPADIC_DIR"]
fn japanese_raw_text_search_preserves_offsets_and_index_results() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE articles (id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO articles VALUES (1, '東京都の交通政策'), (2, '東京都の天気')",
    )
    .unwrap();
    let sql = "SELECT id, headline FROM FTS_SEARCH('articles','body','交通','japanese')";
    let expected = vec![vec![
        SqlValue::Integer(1),
        SqlValue::Text("東京都の<b>交通</b>政策".into()),
    ]];
    assert_eq!(
        run(&mut executor, &catalog, sql).unwrap().unwrap().rows,
        expected
    );
    run(
        &mut executor,
        &catalog,
        "CREATE INDEX articles_fts ON articles(body) USING FTS WITH (config = japanese)",
    )
    .unwrap();
    assert_eq!(
        run(&mut executor, &catalog, sql).unwrap().unwrap().rows,
        expected
    );
    run(
        &mut executor,
        &catalog,
        "UPDATE articles SET body = '東京都の天気' WHERE id = 1",
    )
    .unwrap();
    assert!(
        run(&mut executor, &catalog, sql)
            .unwrap()
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
#[ignore = "requires an external compiled IPADIC at ALOPEX_FTS_IPADIC_DIR"]
fn japanese_frequent_term_keeps_late_best_match() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs(body TEXT);
        INSERT INTO docs SELECT '東京都の交通政策' FROM GENERATE_SERIES(1,100000) AS g(n);
        INSERT INTO docs VALUES ('交通')",
    )
    .unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut executor,
                &catalog,
                "CREATE INDEX ix ON docs(body) USING FTS WITH (config = japanese)",
            )
            .unwrap();
        }
        let rows=run(&mut executor,&catalog,"SELECT row_id, rank FROM FTS_SEARCH('docs','body','交通','japanese') ORDER BY rank DESC LIMIT 10").unwrap().unwrap().rows;
        assert_eq!(rows.len(), 10);
        assert_eq!(
            rows[0],
            vec![SqlValue::BigInt(100001), SqlValue::Double(1.0)]
        );
    }
}

#[test]
fn registered_analyzer_used_by_sql_index_and_highlight() {
    use alopex_sql::fts::{Token, register_analyzer};
    register_analyzer("firstchar", "test-v1", |_, text| {
        Ok(text
            .char_indices()
            .take(1)
            .map(|(start, ch)| Token {
                text: ch.to_string(),
                position: 1,
                position_length: 1,
                start,
                end: start + ch.len_utf8(),
            })
            .collect())
    })
    .unwrap();
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs(body TEXT);
        INSERT INTO docs VALUES ('東京都'), ('大阪府');
        CREATE INDEX ix ON docs(body) USING FTS WITH (config = firstchar)",
    )
    .unwrap();
    let rows = run(
        &mut executor,
        &catalog,
        "SELECT headline FROM FTS_SEARCH('docs','body','東京','firstchar')",
    )
    .unwrap()
    .unwrap()
    .rows;
    assert_eq!(rows, vec![vec![SqlValue::Text("<b>東</b>京都".into())]]);
}

#[test]
#[ignore = "requires an external compiled IPADIC at ALOPEX_FTS_IPADIC_DIR"]
fn japanese_inflected_verb_matches_lemma() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE diary(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO diary VALUES (1,'昨日走った'),(2,'昨日歩いた')",
    )
    .unwrap();
    for indexed in [false, true] {
        if indexed {
            run(
                &mut executor,
                &catalog,
                "CREATE INDEX ix ON diary(body) USING FTS WITH (config = japanese)",
            )
            .unwrap();
        }
        let rows = run(
            &mut executor,
            &catalog,
            "SELECT id, headline FROM FTS_SEARCH('diary','body','走る','japanese')",
        )
        .unwrap()
        .unwrap()
        .rows;
        assert_eq!(
            rows,
            vec![vec![
                SqlValue::Integer(1),
                SqlValue::Text("昨日<b>走っ</b>た".into())
            ]]
        );
    }
}

#[test]
#[ignore = "requires an external compiled graph-v2 IPADIC plugin"]
fn japanese_review_contrasts_return_literal_ids_on_scan_and_index() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE traffic(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO traffic VALUES (1, '東京都の交通政策'), (2, '東京都の天気');
        CREATE TABLE compound(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO compound VALUES (1, '新しい交通政策'), (2, '交通の安全と経済政策');
        CREATE TABLE phrase(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO phrase VALUES (1, '東京都交通政策'), (2, '東京交通政策と京都');
        CREATE TABLE inflection(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO inflection VALUES (1, '昨日走った'), (2, '昨日歩いた');
        CREATE TABLE width(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO width VALUES (1, 'ＡＩ技術の導入'), (2, 'IT技術の導入')",
    )
    .unwrap();

    // These expected IDs are fixed from the #891 review's small Japanese
    // contrasts, independently of the analyzer's observed output. The sixth,
    // 100001-hit contrast is pinned by japanese_frequent_term_keeps_late_best_match.
    for indexed in [false, true] {
        if indexed {
            run(
                &mut executor,
                &catalog,
                "CREATE INDEX traffic_japanese_fts ON traffic(body) USING FTS WITH (config = japanese);
                CREATE INDEX compound_japanese_fts ON compound(body) USING FTS WITH (config = japanese);
                CREATE INDEX phrase_japanese_fts ON phrase(body) USING FTS WITH (config = japanese);
                CREATE INDEX inflection_japanese_fts ON inflection(body) USING FTS WITH (config = japanese);
                CREATE INDEX width_japanese_fts ON width(body) USING FTS WITH (config = japanese)",
            )
            .unwrap();
        }
        for (table, query, expected_ids) in [
            ("traffic", "交通", vec![1]),
            ("compound", "交通政策", vec![1]),
            ("phrase", "東京都 <-> 交通政策", vec![1]),
            ("inflection", "走る", vec![1]),
            ("width", "AI技術", vec![1]),
        ] {
            let sql = format!(
                "SELECT id FROM FTS_SEARCH('{table}','body','{query}','japanese') ORDER BY id"
            );
            let rows = run(&mut executor, &catalog, &sql).unwrap().unwrap().rows;
            let ids: Vec<i32> = rows
                .into_iter()
                .map(|row| match row.as_slice() {
                    [SqlValue::Integer(id)] => *id,
                    other => panic!("unexpected row for {query:?}: {other:?}"),
                })
                .collect();
            assert_eq!(ids, expected_ids, "indexed={indexed}, query={query:?}");
        }
    }
}

#[test]
#[ignore = "requires an external compiled graph-v2 IPADIC plugin"]
fn japanese_query_constructors_preserve_compound_semantics_and_width_folding() {
    use alopex_sql::fts::{
        TokenizePurpose, matches_query, parse_tsquery, plainto_tsquery, tokenize_for,
        websearch_to_tsquery,
    };

    let separated = tokenize_for(
        "japanese",
        "交通の安全と経済政策",
        TokenizePurpose::Document,
    )
    .unwrap();
    let compound = tokenize_for("japanese", "新しい交通政策", TokenizePurpose::Document).unwrap();

    let plain = plainto_tsquery("japanese", "交通政策").unwrap();
    assert!(matches_query(&compound, &plain));
    assert!(
        !matches_query(&separated, &plain),
        "PLAINTO_TSQUERY must not match separated terms in an unrelated compound"
    );
    let web = websearch_to_tsquery("japanese", "交通政策").unwrap();
    assert!(matches_query(&compound, &web));
    assert!(
        !matches_query(&separated, &web),
        "WEBSEARCH_TO_TSQUERY must preserve compound phrase semantics"
    );
    let negative = websearch_to_tsquery("japanese", "-交通政策").unwrap();
    assert!(matches_query(&separated, &negative));
    let natural_punctuation = parse_tsquery("japanese", "東京都・交通");
    assert!(natural_punctuation.is_ok(), "{natural_punctuation:?}");

    let ascii_digits = tokenize_for("japanese", "番号42", TokenizePurpose::Query).unwrap();
    let fullwidth_digits = tokenize_for("japanese", "番号４２", TokenizePurpose::Query).unwrap();
    assert!(matches_query(
        &ascii_digits,
        &plainto_tsquery("japanese", "番号４２").unwrap()
    ));
    assert!(matches_query(
        &fullwidth_digits,
        &plainto_tsquery("japanese", "番号42").unwrap()
    ));

    let halfwidth_kana = tokenize_for("japanese", "ｶﾞｲﾄﾞ", TokenizePurpose::Query).unwrap();
    let fullwidth_kana = tokenize_for("japanese", "ガイド", TokenizePurpose::Query).unwrap();
    assert!(matches_query(
        &halfwidth_kana,
        &plainto_tsquery("japanese", "ガイド").unwrap()
    ));
    assert!(matches_query(
        &fullwidth_kana,
        &plainto_tsquery("japanese", "ｶﾞｲﾄﾞ").unwrap()
    ));
}

#[test]
fn unconfigured_install_serves_simple_and_reports_missing_japanese_dictionary() {
    const CHILD: &str = "ALOPEX_TEST_EXTERNAL_DICTIONARY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unconfigured_install_serves_simple_and_reports_missing_japanese_dictionary",
            ])
            .env_remove("ALOPEX_FTS_PLUGIN_PATHS")
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let (mut executor, catalog) = setup();
    let err = run(
        &mut executor,
        &catalog,
        "SELECT TO_TSVECTOR('japanese','東京')",
    )
    .unwrap_err();
    assert!(
        err.contains("unsupported text search configuration"),
        "{err}"
    );
    assert!(
        run(
            &mut executor,
            &catalog,
            "SELECT TO_TSVECTOR('simple','Tokyo')"
        )
        .is_ok()
    );
}

#[test]
#[ignore = "requires an external native analyzer plugin"]
fn registered_analyzer_cannot_shadow_an_external_plugin() {
    use alopex_sql::fts::{Token, register_analyzer};

    let result = register_analyzer("japanese", "shadow-v1", |_, _| {
        Ok(vec![Token {
            text: "shadow".into(),
            position: 1,
            position_length: 1,
            start: 0,
            end: 1,
        }])
    });
    assert!(
        result
            .unwrap_err()
            .contains("analyzer 'japanese' is already registered")
    );
}

#[test]
#[ignore = "requires the external whole-token plugin fixture"]
fn independently_built_plugin_uses_sql_analyzer_contract() {
    let (mut executor, catalog) = setup();
    let rows = run(
        &mut executor,
        &catalog,
        "SELECT TO_TSVECTOR('whole','one two')",
    )
    .unwrap()
    .unwrap()
    .rows;
    assert_eq!(rows, vec![vec![SqlValue::Text("'one two':1".into())]]);
}

fn bigint_cell(
    executor: &mut Executor<MemoryKV, MemoryCatalog>,
    catalog: &Arc<RwLock<MemoryCatalog>>,
    sql: &str,
) -> i64 {
    match &run(executor, catalog, sql).unwrap().unwrap().rows[0][0] {
        SqlValue::BigInt(value) => *value,
        other => panic!("expected bigint, got {other:?}"),
    }
}

#[test]
fn exact_term_count_keeps_phrase_and_and_filters() {
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO docs VALUES (1, 'red blue'), (2, 'blue red'), (3, 'red'), (4, 'blue'), (5, 'green');
        CREATE INDEX ix ON docs(body) USING FTS WITH (config = simple)",
    )
    .unwrap();
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red <-> blue','simple')"
        ),
        1
    );
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red & blue','simple')"
        ),
        2
    );
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red','simple')"
        ),
        3
    );
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red | blue','simple')"
        ),
        4
    );
    let ranks = run(
        &mut executor,
        &catalog,
        "SELECT rank FROM FTS_SEARCH('docs','body','red','simple')",
    )
    .unwrap()
    .unwrap()
    .rows;
    assert_eq!(ranks.len(), 3);
    assert!(
        ranks
            .iter()
            .all(|row| matches!(row[0], SqlValue::Double(_)))
    );
}

#[test]
fn count_and_row_id_do_not_retokenize_exact_index_hits() {
    use std::sync::Once;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use alopex_sql::fts::{Token, register_analyzer};

    static CALLS: AtomicUsize = AtomicUsize::new(0);
    static READY: Once = Once::new();

    fn tokens(_config: &str, text: &str) -> Result<Vec<Token>, String> {
        if !text.is_empty() {
            CALLS.fetch_add(1, Ordering::SeqCst);
        }
        let mut found = Vec::new();
        let mut cursor = 0usize;
        for (offset, word) in text.split_whitespace().enumerate() {
            let start = text[cursor..]
                .find(word)
                .map(|found_at| cursor + found_at)
                .unwrap();
            let end = start + word.len();
            found.push(Token {
                text: word.to_string(),
                position: offset + 1,
                position_length: 1,
                start,
                end,
            });
            cursor = end;
        }
        Ok(found)
    }

    READY.call_once(|| {
        register_analyzer("wordgate", "test-v1", tokens).unwrap();
    });
    CALLS.store(0, Ordering::SeqCst);
    let (mut executor, catalog) = setup();
    run(
        &mut executor,
        &catalog,
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
        INSERT INTO docs VALUES (1, 'red blue'), (2, 'blue red'), (3, 'red'), (4, 'blue');
        CREATE INDEX ix ON docs(body) USING FTS WITH (config = wordgate)",
    )
    .unwrap();
    let after_index = CALLS.load(Ordering::SeqCst);
    assert!(after_index >= 4, "index build did not tokenize documents");
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red','wordgate')"
        ),
        3
    );
    let after_count = CALLS.load(Ordering::SeqCst);
    assert_eq!(
        after_count - after_index,
        1,
        "COUNT(*) retokenized documents ({after_index} -> {after_count})"
    );
    let ids = run(
        &mut executor,
        &catalog,
        "SELECT row_id FROM FTS_SEARCH('docs','body','red','wordgate')",
    )
    .unwrap()
    .unwrap()
    .rows;
    assert_eq!(ids.len(), 3);
    let after_ids = CALLS.load(Ordering::SeqCst);
    assert_eq!(
        after_ids - after_count,
        1,
        "row_id projection retokenized documents ({after_count} -> {after_ids})"
    );
    assert_eq!(
        bigint_cell(
            &mut executor,
            &catalog,
            "SELECT COUNT(*) FROM FTS_SEARCH('docs','body','red <-> blue','wordgate')"
        ),
        1
    );
    let before_rank = CALLS.load(Ordering::SeqCst);
    let ranks = run(
        &mut executor,
        &catalog,
        "SELECT rank FROM FTS_SEARCH('docs','body','red','wordgate')",
    )
    .unwrap()
    .unwrap()
    .rows;
    assert_eq!(ranks.len(), 3);
    assert!(
        ranks
            .iter()
            .all(|row| matches!(row[0], SqlValue::Double(_)))
    );
    let after_rank = CALLS.load(Ordering::SeqCst);
    assert!(
        after_rank >= before_rank + 4,
        "rank projection did not rescore documents: before={before_rank} after={after_rank}"
    );
}
