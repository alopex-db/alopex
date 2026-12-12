#![cfg(not(target_arch = "wasm32"))]

use std::sync::Arc;
use std::time::Duration;

use alopex_server::config::ServerConfig;
use alopex_server::http;
use alopex_server::ops::memory::{MemoryControlPolicy, SpillPolicy};
use alopex_server::server::ServerState;
use alopex_server::Server;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};
#[path = "common/sql_deadline_assertions.rs"]
mod deadline_assertions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

fn test_state(max_response_size: usize) -> (Arc<ServerState>, tempfile::TempDir) {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let config = ServerConfig {
        data_dir: temp_dir.path().join("data"),
        max_response_size,
        audit_log_enabled: false,
        tracing_enabled: false,
        metrics_enabled: false,
        ..ServerConfig::default()
    };
    let server = Server::new(config).expect("server");
    (server.state.clone(), temp_dir)
}

async fn post_sql(app: &axum::Router, uri: &str, payload: Value) -> (StatusCode, Vec<u8>) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-correlation-id", "boundary")
        .body(Body::from(payload.to_string()))
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("bytes");
    (status, bytes.to_vec())
}

async fn post_sql_over_tcp(addr: std::net::SocketAddr, payload: Value) -> (u16, Vec<u8>) {
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let request = hyper::Request::post(format!("http://{addr}/sql"))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(payload.to_string())))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let response = client.request(request).await.unwrap();
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        (status, body)
    })
    .await
    .expect("HTTP response and decoded body")
}

async fn execute_fixture(app: &axum::Router, uri: &str, statements: &str) {
    for sql in statements
        .split(';')
        .map(str::trim)
        .filter(|sql| !sql.is_empty())
    {
        let (status, body) = post_sql(app, uri, json!({"sql":sql})).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "fixture: {}",
            String::from_utf8_lossy(&body)
        );
    }
}

fn parse_jsonl(bytes: &[u8]) -> Vec<Value> {
    let text = std::str::from_utf8(bytes).expect("valid utf8");
    assert!(
        text.ends_with('\n'),
        "JSONL body must end with newline: {text:?}"
    );
    text.lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("valid json line"))
        .collect()
}

fn take_jsonl_line(buffer: &mut Vec<u8>) -> Option<Vec<u8>> {
    let newline = buffer.iter().position(|byte| *byte == b'\n')?;
    Some(buffer.drain(..=newline).collect())
}

#[test]
fn jsonl_line_reader_handles_fragmented_and_coalesced_lines() {
    let mut buffer = b"{\"row\":".to_vec();
    assert!(take_jsonl_line(&mut buffer).is_none());

    buffer.extend_from_slice(b"1}\n{\"done\":true}\npartial");
    assert_eq!(take_jsonl_line(&mut buffer).unwrap(), b"{\"row\":1}\n");
    assert_eq!(take_jsonl_line(&mut buffer).unwrap(), b"{\"done\":true}\n");
    assert_eq!(buffer, b"partial");
}

#[tokio::test]
async fn rest_json_and_jsonl_enforce_exact_max_response_size_boundaries() {
    let (state, _dir) = test_state(1024 * 1024);
    let app = http::router(Arc::clone(&state));

    for endpoint in ["/sql", "/api/sql/query"] {
        // Measure exact JSON response byte length L
        let (st, json_bytes) = post_sql(
            &app,
            endpoint,
            json!({ "sql": "SELECT g.n FROM GENERATE_SERIES(1, 2) AS g(n) ORDER BY g.n", "streaming": false }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let l_json = json_bytes.len();

        // Measure exact JSONL response byte length L (incl. \n and done frame)
        let (st_s, jsonl_bytes) = post_sql(
            &app,
            endpoint,
            json!({ "sql": "SELECT g.n FROM GENERATE_SERIES(1, 2) AS g(n) ORDER BY g.n", "streaming": true }),
        )
        .await;
        assert_eq!(st_s, StatusCode::OK);
        let l_jsonl = jsonl_bytes.len();
        let frames = parse_jsonl(&jsonl_bytes);
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[2]["done"], Value::Bool(true));

        // Test L - 1, L, L + 1 on fresh servers with exact max_response_size
        for (limit, expect_ok) in [(l_json - 1, false), (l_json, true), (l_json + 1, true)] {
            let (s2, _d2) = test_state(limit);
            let r2 = http::router(s2);
            let (code, body) = post_sql(
                &r2,
                endpoint,
                json!({ "sql": "SELECT g.n FROM GENERATE_SERIES(1, 2) AS g(n) ORDER BY g.n", "streaming": false }),
            )
            .await;
            if expect_ok {
                assert_eq!(code, StatusCode::OK, "JSON limit={limit} failed");
                assert_eq!(body.len(), l_json);
            } else {
                assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE, "JSON L-1 must reject");
            }
        }

        for (limit, expect_ok) in [(l_jsonl - 1, false), (l_jsonl, true), (l_jsonl + 1, true)] {
            let (s2, _d2) = test_state(limit);
            let r2 = http::router(s2);
            let (code, body) = post_sql(
                &r2,
                endpoint,
                json!({ "sql": "SELECT g.n FROM GENERATE_SERIES(1, 2) AS g(n) ORDER BY g.n", "streaming": true }),
            )
            .await;
            assert_eq!(code, StatusCode::OK);
            let items = parse_jsonl(&body);
            if expect_ok {
                assert_eq!(body.len(), l_jsonl);
                assert_eq!(items.last().unwrap()["done"], Value::Bool(true));
                assert!(items.iter().all(|v| v["error"].is_null()));
            } else {
                let err_idx = items
                    .iter()
                    .position(|v| !v["error"].is_null())
                    .expect("JSONL L-1 must emit error frame");
                assert_eq!(items[err_idx]["error"]["code"], "PAYLOAD_TOO_LARGE");
                assert_eq!(items[err_idx]["done"], Value::Bool(false));
                assert!(
                    items.iter().all(|v| v["done"] != Value::Bool(true)),
                    "must NOT emit done:true after error: {items:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn rest_sql_memory_policy_output_limit_and_max_response_are_independent() {
    let (state, dir) = test_state(1024 * 1024);
    let app = http::router(Arc::clone(&state));
    let _ = post_sql(
        &app,
        "/sql",
        json!({ "sql": "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT);" }),
    )
    .await;
    for i in 1..=30 {
        let _ = post_sql(
            &app,
            "/sql",
            json!({ "sql": format!("INSERT INTO docs VALUES ({i}, 'token {}')", "x".repeat(40)) }),
        )
        .await;
    }

    // 1. Tight SQL FailFast limit (414 B): pure streaming query (larger total response!) succeeds;
    //    SORT fails cleanly with zero done:true; SpillToDisk makes SORT succeed cleanly.
    let spill_dir = dir.path().join("spill");
    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env()
            .with_limit_bytes(Some(414))
            .with_output_limit_bytes(None),
    ));

    let (st, body) = post_sql(
        &app,
        "/api/sql/query",
        json!({ "sql": "SELECT row_id FROM FTS_SEARCH('docs','body','token')", "streaming": true }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let items = parse_jsonl(&body);
    assert!(
        body.len() > 414,
        "cumulative stream response exceeds operator limit"
    );
    assert_eq!(items.len(), 31);
    assert_eq!(items.last().unwrap()["done"], Value::Bool(true));

    let (st_sort_fail, sort_fail_body) = post_sql(
        &app,
        "/api/sql/query",
        json!({ "sql": "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY id DESC", "streaming": true }),
    )
    .await;
    assert_eq!(st_sort_fail, StatusCode::OK);
    let fail_items = parse_jsonl(&sort_fail_body);
    assert!(!fail_items[0]["error"].is_null());
    assert!(fail_items.iter().all(|v| v["done"] != Value::Bool(true)));

    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env()
            .with_limit_bytes(Some(414))
            .with_spill_policy(SpillPolicy::SpillToDisk {
                directory: spill_dir.clone(),
            })
            .with_output_limit_bytes(None),
    ));
    let (st_spill_ok, spill_body) = post_sql(
        &app,
        "/api/sql/query",
        json!({ "sql": "SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY id DESC", "streaming": true }),
    )
    .await;
    assert_eq!(st_spill_ok, StatusCode::OK);
    let ok_items = parse_jsonl(&spill_body);
    assert_eq!(ok_items.len(), 31);
    assert_eq!(ok_items[0]["row"][0], json!({"Integer":30}));
    assert_eq!(ok_items.last().unwrap()["done"], Value::Bool(true));
    assert_eq!(std::fs::read_dir(&spill_dir).unwrap().count(), 0);

    // 2. Tight output_limit_bytes rejects even when SQL limit and max_response_size are large.
    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env()
            .with_limit_bytes(Some(1024 * 1024))
            .with_output_limit_bytes(Some(128)),
    ));
    let (st_json_rej, _) = post_sql(
        &app,
        "/sql",
        json!({ "sql": "SELECT row_id FROM FTS_SEARCH('docs','body','token')", "streaming": false }),
    )
    .await;
    assert_eq!(st_json_rej, StatusCode::PAYLOAD_TOO_LARGE);

    let (st_jsonl_rej, jsonl_rej) = post_sql(
        &app,
        "/sql",
        json!({ "sql": "SELECT row_id FROM FTS_SEARCH('docs','body','token')", "streaming": true }),
    )
    .await;
    assert_eq!(st_jsonl_rej, StatusCode::OK);
    let rej_items = parse_jsonl(&jsonl_rej);
    assert!(rej_items
        .iter()
        .any(|v| v["error"]["code"] == "PAYLOAD_TOO_LARGE"));
    assert!(rej_items.iter().all(|v| v["done"] != Value::Bool(true)));
}

#[tokio::test]
async fn rest_late_top_rank_and_100001_hits_json_and_jsonl() {
    verify_large_search("simple", "token", "token other", "token token").await;
}

#[tokio::test]
#[ignore = "requires the Japanese analyzer plugin and compiled IPADIC"]
async fn japanese_rest_late_top_rank_and_100001_hits_json_and_jsonl() {
    verify_large_search("japanese", "交通", "東京都の交通政策", "交通").await;
}

async fn verify_large_search(config: &str, term: &str, ordinary: &str, winner: &str) {
    let source = format!("FTS_SEARCH('docs','body','{term}','{config}')");
    let (state, _dir) = test_state(64 * 1024 * 1024);
    let app = http::router(Arc::clone(&state));
    execute_fixture(&app, "/sql", &format!("CREATE TABLE docs(id INT PRIMARY KEY, body TEXT);
                    INSERT INTO docs SELECT g.n, '{ordinary}' FROM GENERATE_SERIES(1, 100000) AS g(n);
                    INSERT INTO docs VALUES (100001, '{winner}');
                    CREATE INDEX docs_fts ON docs(body) USING FTS WITH (config={config});")).await;

    // Count JSON via /sql
    let (st_cnt, cnt_body) = post_sql(
        &app,
        "/sql",
        json!({ "sql": format!("SELECT COUNT(*) FROM {source}") }),
    )
    .await;
    assert_eq!(st_cnt, StatusCode::OK);
    let cnt_json: Value = serde_json::from_slice(&cnt_body).unwrap();
    assert_eq!(cnt_json["rows"][0][0], json!({"BigInt":100_001}));

    // Late top rank JSONL via /api/sql/query
    let (st_top, top_body) = post_sql(
        &app,
        "/api/sql/query",
        json!({
            "sql": format!("SELECT id, document FROM {source} ORDER BY rank DESC LIMIT 2"),
            "streaming": true
        }),
    )
    .await;
    assert_eq!(st_top, StatusCode::OK);
    let top_frames = parse_jsonl(&top_body);
    assert_eq!(top_frames.len(), 3, "ranked response: {top_frames:?}");
    assert_eq!(top_frames[0]["row"][0], json!({"Integer":100_001}));
    assert_eq!(top_frames[2]["done"], Value::Bool(true));

    // Full 100,001 streaming hits via /api/sql/query
    let (st_all, all_body) = post_sql(
        &app,
        "/api/sql/query",
        json!({
            "sql": format!("SELECT row_id FROM {source}"),
            "streaming": true
        }),
    )
    .await;
    assert_eq!(st_all, StatusCode::OK);
    let all_frames = parse_jsonl(&all_body);
    assert_eq!(all_frames.len(), 100_002);
    assert_eq!(all_frames.last().unwrap()["done"], Value::Bool(true));
}

#[tokio::test]
async fn rest_byte_bounded_queue_backpressure_and_disconnect_cleanup() {
    let (state, _dir) = test_state(64 * 1024 * 1024);
    // Tiny 128-byte stream queue forces backpressure even on a few rows.
    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env().with_stream_queue_max_bytes(128),
    ));
    let app = http::router(Arc::clone(&state));
    execute_fixture(&app, "/sql", "CREATE TABLE big(id INT PRIMARY KEY, body TEXT);
                    INSERT INTO big SELECT g.n, 'token_padding_value_here_0123456789abcdef' FROM GENERATE_SERIES(1, 50) AS g(n);").await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_app = app.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, server_app).await;
    });

    // Connect, send streaming request, read just headers (without draining body), wait briefly so producer
    // blocks on queue bytes and increments backpressure, then disconnect cleanly.
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = serde_json::to_string(&json!({
        "sql": "SELECT id, body FROM big ORDER BY id",
        "streaming": true
    }))
    .unwrap();
    let req = format!(
        "POST /sql HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = [0u8; 256];
    let n = stream.read(&mut buf).await.unwrap();
    assert!(n > 0);
    tokio::time::sleep(Duration::from_millis(80)).await;
    drop(stream);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let metrics_text = state.metrics.expose_prometheus().unwrap();
    let backpressure_line = metrics_text
        .lines()
        .find(|line| line.starts_with("stream_backpressure "))
        .expect("stream_backpressure metric present");
    let count: u64 = backpressure_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        count >= 1,
        "expected backpressure >= 1, got: {metrics_text}"
    );
}

#[tokio::test]
#[ignore = "requires the Japanese analyzer plugin and compiled IPADIC"]
async fn japanese_compounds_match_through_json_and_jsonl() {
    let (state, _dir) = test_state(1024 * 1024);
    let app = http::router(state);
    execute_fixture(&app, "/sql", "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT);
        INSERT INTO docs VALUES (1,'東京都交通政策'),(2,'交通の安全と経済政策'),(3,'東京交通政策と京都'),(4,'昨日行った'),(5,'志賀高原 駅');").await;
    for indexed in [false, true] {
        if indexed {
            execute_fixture(
                &app,
                "/sql",
                "CREATE INDEX ix ON docs(body) USING FTS WITH (config=japanese)",
            )
            .await;
        }
        for (query, ids) in [
            ("交通政策", vec![1, 3]),
            ("東京都 <-> 交通政策", vec![1]),
            ("行っ:*", vec![4]),
            ("志賀高原 <-> 駅", vec![5]),
            ("志賀 <-> 高原 <-> 駅", vec![5]),
            ("志賀 <-> 駅", vec![]),
        ] {
            let (projection, expected) = if query == "志賀高原 <-> 駅" {
                (
                    "id, rank, headline",
                    vec![
                        json!([{"Integer":5},{"Double":1.0},{"Text":"<b>志賀高原</b> <b>駅</b>"}]),
                    ],
                )
            } else {
                ("id", ids.iter().map(|id| json!([{"Integer":id}])).collect())
            };
            let sql = format!(
                "SELECT {projection} FROM FTS_SEARCH('docs','body','{query}','japanese') ORDER BY id"
            );
            let (status, body) = post_sql(&app, "/sql", json!({"sql":sql})).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["rows"],
                json!(expected)
            );
            let (status, body) =
                post_sql(&app, "/api/sql/query", json!({"sql":sql,"streaming":true})).await;
            assert_eq!(status, StatusCode::OK);
            let frames = parse_jsonl(&body);
            assert_eq!(frames.last().unwrap()["done"], true, "{frames:?}");
            assert!(
                frames.iter().all(|frame| frame["error"].is_null()),
                "{frames:?}"
            );
            assert_eq!(
                frames[..frames.len() - 1]
                    .iter()
                    .map(|frame| frame["row"].clone())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}

#[tokio::test]
async fn rest_sorted_fts_policy_format_matrix_recovers_and_cleans_spills() {
    let (state, dir) = test_state(1024 * 1024);
    let app = http::router(Arc::clone(&state));
    execute_fixture(
        &app,
        "/sql",
        "CREATE TABLE docs(id INT PRIMARY KEY, body TEXT)",
    )
    .await;
    for id in 1..=30 {
        execute_fixture(
            &app,
            "/sql",
            &format!("INSERT INTO docs VALUES ({id}, 'token')"),
        )
        .await;
    }
    let spill_dir = dir.path().join("matrix-spill");
    for endpoint in ["/sql", "/api/sql/query"] {
        for streaming in [false, true] {
            for spill in [false, true] {
                let mut policy = MemoryControlPolicy::from_env()
                    .with_limit_bytes(Some(373))
                    .with_output_limit_bytes(None);
                if spill {
                    policy = policy.with_spill_policy(SpillPolicy::SpillToDisk {
                        directory: spill_dir.clone(),
                    });
                }
                state.set_memory_policy(Some(policy));
                let (status, body) = post_sql(&app, endpoint, json!({"sql":"SELECT id FROM FTS_SEARCH('docs','body','token') ORDER BY id DESC", "streaming":streaming})).await;
                if spill {
                    assert_eq!(status, StatusCode::OK);
                    let rows = if streaming {
                        let frames = parse_jsonl(&body);
                        assert_eq!(frames.last().unwrap()["done"], true);
                        assert!(frames.iter().all(|f| f["error"].is_null()));
                        frames
                            .into_iter()
                            .filter_map(|f| f.get("row").filter(|row| !row.is_null()).cloned())
                            .collect::<Vec<_>>()
                    } else {
                        serde_json::from_slice::<Value>(&body).unwrap()["rows"]
                            .as_array()
                            .unwrap()
                            .clone()
                    };
                    assert_eq!(
                        rows,
                        (1..=30)
                            .rev()
                            .map(|id| json!([{"Integer":id}]))
                            .collect::<Vec<_>>()
                    );
                    assert_eq!(std::fs::read_dir(&spill_dir).unwrap().count(), 0);
                } else if streaming {
                    assert_eq!(status, StatusCode::OK);
                    let frames = parse_jsonl(&body);
                    assert!(frames.iter().any(|f| !f["error"].is_null()));
                    assert!(frames.iter().all(|f| f["done"] != true));
                } else {
                    assert!(status.is_client_error() || status.is_server_error());
                }
                let (recovery, _) = post_sql(&app, endpoint, json!({"sql":"SELECT 1"})).await;
                assert_eq!(recovery, StatusCode::OK);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_http_sql_deadline_is_terminal_and_next_request_recovers() {
    let query_timeout = Duration::from_millis(10);
    for streaming in [false, true] {
        for spill in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let config = ServerConfig {
                data_dir: directory.path().join("data"),
                query_timeout,
                max_response_size: 1024 * 1024 * 1024,
                audit_log_enabled: false,
                tracing_enabled: false,
                ..ServerConfig::default()
            };
            let server = Server::new(config).unwrap();
            let state = server.state.clone();
            let spill_dir = directory.path().join("spill");
            let mut policy = MemoryControlPolicy::from_env().with_limit_bytes(Some(if spill {
                8192
            } else {
                1024 * 1024 * 1024
            }));
            if spill {
                policy = policy.with_spill_policy(SpillPolicy::SpillToDisk {
                    directory: spill_dir.clone(),
                });
            }
            state.set_memory_policy(Some(policy));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = http::router(state.clone());
            let serving = app.clone();
            let task = tokio::spawn(async move {
                axum::serve(listener, serving).await.unwrap();
            });
            let request_started = tokio::time::Instant::now();
            let (status, wire) = post_sql_over_tcp(
                addr,
                // Consume and serialize the full generated relation. A LIMIT can
                // let the executor short-circuit this range before the deadline.
                json!({"sql":"SELECT g.n FROM GENERATE_SERIES(1, 100000) AS g(n) ORDER BY g.n DESC", "streaming":streaming}),
            )
            .await;
            deadline_assertions::validate_deadline_result(status, &wire, streaming, 100000)
                .expect("complete ordered result or classified terminal timeout");
            if String::from_utf8_lossy(&wire).contains("QUERY_TIMEOUT") {
                assert!(request_started.elapsed() >= query_timeout);
            }
            let recovery_started = tokio::time::Instant::now();
            let (status, body) = post_sql_over_tcp(addr, json!({"sql":"SELECT 1"})).await;
            deadline_assertions::validate_deadline_result(status, &body, false, 1)
                .expect("independent recovery response");
            if status == 408 {
                assert!(
                    recovery_started.elapsed() >= query_timeout,
                    "a new request cannot inherit an expired deadline"
                );
            }
            // The HTTP request has its own finite budget. Independently verify
            // transaction usability without assuming CI scheduling latency.
            use alopex_sql::storage::AsyncSqlTransaction;
            let mut txn = state.begin_sql_txn().await.unwrap();
            let result = txn.async_execute("SELECT 1").await.unwrap();
            match result {
                alopex_sql::executor::ExecutionResult::Query(result) => {
                    assert_eq!(
                        result.rows,
                        vec![vec![alopex_sql::storage::SqlValue::Integer(1)]]
                    );
                }
                other => panic!("unexpected recovery result: {other:?}"),
            }
            txn.async_rollback().await.unwrap();
            if spill_dir.exists() {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while std::fs::read_dir(&spill_dir).unwrap().count() != 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("timed-out SQL must release spill files");
            }
            task.abort();
            let _ = task.await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_http_stream_delivers_row_then_deadline_error_and_recovers() {
    let query_timeout = Duration::from_secs(2);
    let directory = tempfile::tempdir().unwrap();
    let config = ServerConfig {
        data_dir: directory.path().join("data"),
        query_timeout,
        max_response_size: 1024 * 1024 * 1024,
        audit_log_enabled: false,
        tracing_enabled: false,
        ..ServerConfig::default()
    };
    let server = Server::new(config).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = http::router(server.state.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, serving).await.unwrap();
    });

    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let request = |sql: &str, streaming: bool| {
        hyper::Request::post(format!("http://{addr}/sql"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(
                json!({"sql":sql,"streaming":streaming}).to_string(),
            )))
            .unwrap()
    };

    // Receiving the first frame is the synchronization barrier: only after the
    // successful row is observed do we let the absolute request deadline pass.
    let request_started = tokio::time::Instant::now();
    let request_deadline = request_started + query_timeout;
    let response = tokio::time::timeout_at(
        request_deadline,
        client.request(request(
            "SELECT g.n, REPEAT('x', 4096) FROM GENERATE_SERIES(1, 100000) AS g(n)",
            true,
        )),
    )
    .await
    .expect("stream headers timed out")
    .expect("HTTP request failed");
    let headers_elapsed = request_started.elapsed();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first_line = tokio::time::timeout_at(request_deadline, async {
        let mut buffered = Vec::new();
        'read_first_line: loop {
            if let Some(line) = take_jsonl_line(&mut buffered) {
                break (line, buffered);
            }
            let frame = body
                .frame()
                .await
                .expect("stream ended before first row")
                .expect("first body frame failed");
            let data = frame
                .into_data()
                .expect("first body frame must contain data");
            let mut offset = 0;
            for fragment in data.chunks(17) {
                buffered.extend_from_slice(fragment);
                offset += fragment.len();
                if let Some(line) = take_jsonl_line(&mut buffered) {
                    buffered.extend_from_slice(&data[offset..]);
                    break 'read_first_line (line, buffered);
                }
            }
        }
    })
    .await
    .expect("headers and first complete JSONL row exceeded the request deadline");
    let first_line_elapsed = request_started.elapsed();
    eprintln!(
        "request_start_to_headers_ms={} request_start_to_first_complete_jsonl_ms={}",
        headers_elapsed.as_millis(),
        first_line_elapsed.as_millis()
    );
    let (first_line, buffered_remainder) = first_line;
    let first_text = std::str::from_utf8(&first_line).unwrap();
    let first: Value = serde_json::from_slice(&first_line).expect("complete JSONL row");
    assert!(first["error"].is_null(), "{first_text}");
    assert_eq!(first["row"][0], json!({"Integer":1}));

    tokio::time::sleep_until(request_deadline + Duration::from_millis(50)).await;
    let remainder = tokio::time::timeout(Duration::from_secs(10), body.collect())
        .await
        .expect("terminal stream frame timed out")
        .expect("stream body failed")
        .to_bytes();
    let mut full_stream = first_line;
    full_stream.extend_from_slice(&buffered_remainder);
    full_stream.extend_from_slice(&remainder);
    let all_frames = parse_jsonl(&full_stream);
    let errors = all_frames
        .iter()
        .filter(|frame| !frame["error"].is_null())
        .collect::<Vec<_>>();
    assert_eq!(errors.len(), 1, "deadline must have one terminal error");
    assert!(errors[0]["error"].to_string().contains("QUERY_TIMEOUT"));
    assert!(all_frames
        .iter()
        .all(|frame| frame["done"] != Value::Bool(true)));
    assert!(all_frames.last().unwrap()["error"]
        .to_string()
        .contains("QUERY_TIMEOUT"));

    let recovered_frames = tokio::time::timeout(Duration::from_secs(10), async {
        let recovered = client
            .request(request("SELECT 7", true))
            .await
            .expect("recovery HTTP request failed");
        assert_eq!(recovered.status(), StatusCode::OK);
        parse_jsonl(&recovered.into_body().collect().await.unwrap().to_bytes())
    })
    .await
    .expect("recovery response and body timed out");
    assert_eq!(recovered_frames[0]["row"], json!([{"Integer":7}]));
    assert_eq!(recovered_frames.last().unwrap()["done"], Value::Bool(true));

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn rest_projection_payload_shape_policy_format_matrix() {
    for (payload, count) in [
        ("é\"\\\n\t".repeat(20), 1),
        ("巨大".repeat(32768), 1),
        ("small".to_owned(), 300),
    ] {
        let (state, dir) = test_state(16 * 1024 * 1024);
        let app = http::router(state.clone());
        execute_fixture(
            &app,
            "/sql",
            "CREATE TABLE payloads(id INT PRIMARY KEY, payload TEXT)",
        )
        .await;
        let literal = payload.replace('\'', "''");
        execute_fixture(&app, "/sql", &format!("INSERT INTO payloads SELECT g.n, '{literal}' FROM GENERATE_SERIES(1, {count}) AS g(n)")).await;
        for spill in [false, true] {
            let mut policy = MemoryControlPolicy::from_env()
                .with_limit_bytes(Some(8 * 1024 * 1024))
                .with_output_limit_bytes(None);
            if spill {
                policy = policy.with_spill_policy(SpillPolicy::SpillToDisk {
                    directory: dir.path().join("spill"),
                });
            }
            state.set_memory_policy(Some(policy));
            for projected in [false, true] {
                for streaming in [false, true] {
                    for endpoint in ["/sql", "/api/sql/query"] {
                        let projection = if projected { "id, payload" } else { "id" };
                        let (status, body) = post_sql(&app, endpoint, json!({"sql":format!("SELECT {projection} FROM payloads ORDER BY id"),"streaming":streaming})).await;
                        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
                        let rows = if streaming {
                            let frames = parse_jsonl(&body);
                            assert_eq!(frames.last().unwrap()["done"], true);
                            assert!(frames.iter().all(|f| f["error"].is_null()));
                            frames
                                .into_iter()
                                .filter_map(|f| f.get("row").filter(|r| !r.is_null()).cloned())
                                .collect::<Vec<_>>()
                        } else {
                            serde_json::from_slice::<Value>(&body).unwrap()["rows"]
                                .as_array()
                                .unwrap()
                                .clone()
                        };
                        assert_eq!(rows.len(), count);
                        for (i, row) in rows.iter().enumerate() {
                            assert_eq!(row[0], json!({"Integer":i + 1}));
                            assert_eq!(
                                row.as_array().unwrap().len(),
                                if projected { 2 } else { 1 }
                            );
                            if projected {
                                assert_eq!(row[1], json!({"Text":payload}));
                            }
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn literal_jsonl_payload_boundaries_both_policies() {
    for (text, escaped, count) in [
        ("é\"", "é\\\"", 1),
        ("巨大", "巨大", 32768),
        ("small", "small", 300),
    ] {
        // Literal protocol grammar, independent of the server serializer/counting code.
        let row =
            format!("{{\"row\":[{{\"Text\":\"{escaped}\"}}],\"error\":null,\"done\":false}}\n");
        let wire = (if count == 32768 {
            format!(
                "{{\"row\":[{{\"Text\":\"{}\"}}],\"error\":null,\"done\":false}}\n",
                escaped.repeat(count)
            )
        } else {
            row.repeat(count)
        }) + "{\"row\":null,\"error\":null,\"done\":true}\n";
        for spill in [false, true] {
            for delta in [-1isize, 0, 1] {
                let limit = wire.len().checked_add_signed(delta).unwrap();
                let (state, dir) = test_state(limit);
                let mut policy = MemoryControlPolicy::from_env()
                    .with_limit_bytes(Some(16 * 1024 * 1024))
                    .with_output_limit_bytes(None);
                if spill {
                    policy = policy.with_spill_policy(SpillPolicy::SpillToDisk {
                        directory: dir.path().join("spill"),
                    });
                }
                state.set_memory_policy(Some(policy));
                let app = http::router(state);
                let sql = if count == 32768 {
                    format!("SELECT '{}' AS payload", text.repeat(count))
                } else {
                    format!("SELECT '{text}' AS payload FROM GENERATE_SERIES(1, {count}) AS g(n)")
                };
                for endpoint in ["/sql", "/api/sql/query"] {
                    let (status, body) =
                        post_sql(&app, endpoint, json!({"sql":sql,"streaming":true})).await;
                    assert_eq!(status, StatusCode::OK);
                    if delta >= 0 {
                        assert_eq!(body, wire.as_bytes());
                    } else {
                        let frames = parse_jsonl(&body);
                        assert!(frames
                            .iter()
                            .any(|f| f["error"]["code"] == "PAYLOAD_TOO_LARGE"));
                        assert!(frames.iter().all(|f| f["done"] != true));
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn literal_json_payload_boundaries_both_policies() {
    for (text, escaped, count) in [
        ("é\"", "é\\\"", 1),
        ("巨大", "巨大", 32768),
        ("small", "small", 300),
    ] {
        // Literal protocol grammar, independent of the server serializer/counting code.
        let payload = if count == 32768 {
            escaped.repeat(count)
        } else {
            escaped.to_owned()
        };
        let rows = std::iter::repeat_n(
            format!("[{{\"Text\":\"{payload}\"}}]"),
            if count == 32768 { 1 } else { count },
        )
        .collect::<Vec<_>>()
        .join(",");
        let result = format!("\"columns\":[{{\"name\":\"payload\",\"data_type\":\"TEXT\"}}],\"rows\":[{rows}],\"affected_rows\":null");
        let diagnostics = r#"[{"schema_version":1,"update_epoch":0,"decision":"local_only","reason":"planning_input_unavailable","plan_id":"boundary:0","roles":[],"targets":[],"excluded_targets":[],"retry_summary":null}]"#;
        let wire = format!(
            "{{{result},\"results\":[{{{result}}}],\"routing_diagnostics\":{diagnostics}}}"
        );
        for spill in [false, true] {
            for delta in [-1isize, 0, 1] {
                let limit = wire.len().checked_add_signed(delta).unwrap();
                let (state, dir) = test_state(limit);
                let mut policy = MemoryControlPolicy::from_env()
                    .with_limit_bytes(Some(16 * 1024 * 1024))
                    .with_output_limit_bytes(None);
                if spill {
                    policy = policy.with_spill_policy(SpillPolicy::SpillToDisk {
                        directory: dir.path().join("spill"),
                    });
                }
                state.set_memory_policy(Some(policy));
                let app = http::router(state);
                let sql = if count == 32768 {
                    format!("SELECT '{}' AS payload", text.repeat(count))
                } else {
                    format!("SELECT '{text}' AS payload FROM GENERATE_SERIES(1, {count}) AS g(n)")
                };
                for endpoint in ["/sql", "/api/sql/query"] {
                    let (status, body) =
                        post_sql(&app, endpoint, json!({"sql":sql,"streaming":false})).await;
                    if delta >= 0 {
                        assert_eq!(status, StatusCode::OK);
                        assert_eq!(body, wire.as_bytes());
                    } else {
                        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
                        let error: Value = serde_json::from_slice(&body).unwrap();
                        assert!(error.get("rows").is_none());
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sorted_fts_tcp_disconnect_cleans_forced_spills_and_recovers() {
    let (state, dir) = test_state(64 * 1024 * 1024);
    let app = http::router(state.clone());
    execute_fixture(&app, "/sql", "CREATE TABLE disconnect_docs(id INT PRIMARY KEY, body TEXT); INSERT INTO disconnect_docs SELECT g.n, 'token' FROM GENERATE_SERIES(1, 10000) AS g(n)").await;
    let spill = dir.path().join("disconnect-spill");
    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env()
            .with_limit_bytes(Some(8192))
            .with_stream_queue_max_bytes(128)
            .with_spill_policy(SpillPolicy::SpillToDisk {
                directory: spill.clone(),
            }),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = app.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, serving).await.unwrap();
    });
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = json!({"sql":"SELECT id FROM FTS_SEARCH('disconnect_docs','body','token') ORDER BY id DESC","streaming":true}).to_string();
    socket.write_all(format!("POST /sql HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if spill.exists() && std::fs::read_dir(&spill).unwrap().count() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("sorted FTS must actually spill before disconnect");
    let mut byte = [0; 1];
    socket.read_exact(&mut byte).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(socket);
    tokio::time::timeout(Duration::from_secs(20), async {
        while std::fs::read_dir(&spill).unwrap().count() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("disconnect must release spill ownership");
    let (status, body) = post_sql(&app, "/sql", json!({"sql":"SELECT 1"})).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn fts_tcp_stream_emits_prefix_then_late_row_error_and_recovers() {
    let (state, _dir) = test_state(8 * 1024 * 1024);
    let app = http::router(state);
    execute_fixture(
        &app,
        "/sql",
        "CREATE TABLE late_error_docs(id INT PRIMARY KEY, body TEXT); INSERT INTO late_error_docs VALUES (1, 'needle valid prefix'), (2, 'needle ' || repeat('x', 1048576))",
    )
    .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = app;
    let task = tokio::spawn(async move {
        axum::serve(listener, serving).await.unwrap();
    });

    // The hyper client uses a real TCP connection and decodes HTTP transfer framing.
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let query = "SELECT row_id FROM FTS_SEARCH('late_error_docs','body','needle')";
    let request = |sql: &str, streaming: bool| {
        hyper::Request::post(format!("http://{addr}/sql"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(
                json!({"sql":sql,"streaming":streaming}).to_string(),
            )))
            .unwrap()
    };
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        client.request(request(query, true)),
    )
    .await
    .expect("stream response timed out")
    .expect("HTTP request failed");
    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(Duration::from_secs(20), response.into_body().collect())
        .await
        .expect("stream body timed out")
        .expect("stream body failed")
        .to_bytes();
    let frames = parse_jsonl(&body);
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(frames[0]["row"], json!([{"BigInt":1}]));
    assert!(frames[0]["error"].is_null());
    let error = &frames[1];
    assert!(error["row"].is_null());
    assert!(
        error["error"]
            .to_string()
            .contains("document exceeds 1048576 bytes"),
        "{frames:?}"
    );
    assert!(
        frames
            .iter()
            .all(|frame| frame["done"] != Value::Bool(true)),
        "{frames:?}"
    );

    // The server remains usable after terminating this stream with a SQL row error.
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        client.request(request("SELECT 7", true)),
    )
    .await
    .expect("recovery request timed out")
    .expect("recovery HTTP request failed");
    assert_eq!(response.status(), StatusCode::OK);
    let recovered = response.into_body().collect().await.unwrap().to_bytes();
    let recovered_frames = parse_jsonl(&recovered);
    assert_eq!(recovered_frames[0]["row"], json!([{"Integer":7}]));
    assert_eq!(recovered_frames.last().unwrap()["done"], Value::Bool(true));

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn fts_tcp_stream_emits_prefix_then_late_sql_budget_error_and_recovers() {
    let (state, _dir) = test_state(8 * 1024 * 1024);
    let app = http::router(Arc::clone(&state));
    let later_tokens = (0..128)
        .map(|index| format!("token{index}"))
        .collect::<Vec<_>>()
        .join(" ");
    execute_fixture(
        &app,
        "/sql",
        &format!(
            "CREATE TABLE budget_docs(id INT PRIMARY KEY, body TEXT); \
             INSERT INTO budget_docs VALUES \
             (1, 'needle prefix'), \
             (2, 'needle {later_tokens}')"
        ),
    )
    .await;
    // This is a SQL operator budget, separate from the tokenizer's 1 MiB and
    // 65,536-token per-document input limits.
    state.set_memory_policy(Some(
        MemoryControlPolicy::from_env()
            .with_limit_bytes(Some(512))
            .with_output_limit_bytes(None),
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let request = |sql: &str| {
        hyper::Request::post(format!("http://{addr}/sql"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(
                json!({"sql":sql,"streaming":true}).to_string(),
            )))
            .unwrap()
    };
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        client.request(request(
            "SELECT row_id FROM FTS_SEARCH('budget_docs','body','needle')",
        )),
    )
    .await
    .expect("stream response timed out")
    .expect("HTTP request failed");
    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(Duration::from_secs(20), response.into_body().collect())
        .await
        .expect("stream body timed out")
        .expect("stream body failed")
        .to_bytes();
    let frames = parse_jsonl(&body);
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(frames[0]["row"], json!([{"BigInt":1}]));
    assert!(frames[0]["error"].is_null());
    let error = &frames[1];
    assert!(error["row"].is_null());
    assert!(
        error["error"]
            .to_string()
            .contains("query memory limit exceeded"),
        "{frames:?}"
    );
    assert!(
        !error["error"].to_string().contains("document exceeds"),
        "operator budget failure must remain distinct from tokenizer rejection: {frames:?}"
    );
    assert!(frames
        .iter()
        .all(|frame| frame["done"] != Value::Bool(true)));

    let response =
        tokio::time::timeout(Duration::from_secs(20), client.request(request("SELECT 7")))
            .await
            .expect("recovery request timed out")
            .expect("recovery HTTP request failed");
    assert_eq!(response.status(), StatusCode::OK);
    let recovered = response.into_body().collect().await.unwrap().to_bytes();
    let recovered_frames = parse_jsonl(&recovered);
    assert_eq!(recovered_frames[0]["row"], json!([{"Integer":7}]));
    assert_eq!(recovered_frames.last().unwrap()["done"], Value::Bool(true));

    task.abort();
    let _ = task.await;
}
