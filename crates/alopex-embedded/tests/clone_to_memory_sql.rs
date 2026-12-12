//! Regression tests ensuring `Database::clone_to_memory()` reloads the SQL catalog
//! (tables, rows, and HNSW indexes) and preserves isolation from the source database.

use std::collections::HashSet;
use std::io::Cursor;

use alopex_core::columnar::encoding::{Column, LogicalType};
use alopex_core::columnar::kvs_bridge::key_layout;
use alopex_core::columnar::segment_v08::{
    ChecksummedMetadataV08, StreamingSegmentHeaderV08, STREAMING_SEGMENT_LAYOUT_VERSION_V08,
    STREAMING_SEGMENT_MAGIC_V08,
};
use alopex_core::columnar::segment_v2::{ColumnSchema, RecordBatch, Schema, SegmentConfigV2};
use alopex_core::storage::format::bincode_config;
use alopex_core::TxnMode;
use alopex_embedded::{ColumnarIndexType, Database, DatabaseOptions, EmbeddedConfig, StorageMode};
use alopex_sql::{ExecutionResult, SqlValue};
use bincode::Options;
use crc32fast::Hasher;

const HNSW_QUERY: &str =
    "SELECT id FROM items ORDER BY vector_distance(e,[0,0],'l2') LIMIT 1 WITH (enable_hnsw=true)";

fn populate_sql_and_hnsw(db: &Database) {
    for sql in [
        "CREATE TABLE items(id INTEGER PRIMARY KEY, e VECTOR(2,L2))",
        "INSERT INTO items VALUES (1, [1, 0]), (2, [5, 0])",
        "CREATE INDEX ih ON items(e) USING HNSW",
    ] {
        db.execute_sql(sql).expect("setup SQL must succeed");
    }
}

fn query_ids(db: &Database, sql: &str) -> Vec<i32> {
    let ExecutionResult::Query(result) = db.execute_sql(sql).expect("query must succeed") else {
        panic!("expected query execution result for: {sql}");
    };
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [SqlValue::Integer(id)] => *id,
            other => panic!("unexpected row shape: {other:?}"),
        })
        .collect()
}

fn assert_cloned_sql_hnsw_and_isolation(source: &Database) {
    let cloned = source
        .clone_to_memory()
        .expect("clone_to_memory must reload SQL catalog");

    assert_eq!(
        query_ids(&cloned, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![1]);

    let warmed_bytes = cloned
        .warm_hnsw_index("ih")
        .expect("cloned HNSW index must be loadable");
    assert!(warmed_bytes > 0);
    assert_eq!(cloned.hnsw_cache_stats().entries, 1);

    // Mutate clone and verify source is unaffected.
    cloned
        .execute_sql("INSERT INTO items VALUES (3, [0.1, 0])")
        .expect("insert into cloned SQL table must succeed");
    assert_eq!(
        query_ids(&cloned, "SELECT id FROM items ORDER BY id"),
        vec![1, 2, 3]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![3]);
    assert_eq!(
        query_ids(source, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(query_ids(source, HNSW_QUERY), vec![1]);

    // Mutate source and verify clone is unaffected.
    source
        .execute_sql("INSERT INTO items VALUES (4, [0.05, 0])")
        .expect("insert into source SQL table must succeed");
    assert_eq!(
        query_ids(source, "SELECT id FROM items ORDER BY id"),
        vec![1, 2, 4]
    );
    assert_eq!(query_ids(source, HNSW_QUERY), vec![4]);
    assert_eq!(
        query_ids(&cloned, "SELECT id FROM items ORDER BY id"),
        vec![1, 2, 3]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![3]);
}

#[test]
fn clone_to_memory_reloads_sql_catalog_and_hnsw_from_disk_db() {
    let dir = tempfile::tempdir().expect("tempdir");
    let source = Database::open(dir.path()).expect("open disk db");
    populate_sql_and_hnsw(&source);
    source.flush().expect("flush disk db");

    assert_cloned_sql_hnsw_and_isolation(&source);
}

#[test]
fn clone_to_memory_reloads_sql_catalog_and_hnsw_from_in_memory_db() {
    let source = Database::open_in_memory().expect("open in-memory db");
    populate_sql_and_hnsw(&source);

    assert_cloned_sql_hnsw_and_isolation(&source);
}

#[test]
fn clone_to_memory_handles_empty_and_kv_only_databases() {
    let empty = Database::open_in_memory().expect("empty in-memory db");
    let cloned_empty = empty.clone_to_memory().expect("clone empty db");
    cloned_empty
        .execute_sql("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .expect("DDL on cloned empty db");
    cloned_empty
        .execute_sql("INSERT INTO t VALUES (42)")
        .expect("DML on cloned empty db");
    assert_eq!(query_ids(&cloned_empty, "SELECT id FROM t"), vec![42]);

    let kv_only = Database::open_in_memory().expect("kv-only db");
    {
        let mut txn = kv_only.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(b"plain:key", b"plain:value").expect("put");
        txn.commit().expect("commit");
    }
    let cloned_kv = kv_only.clone_to_memory().expect("clone kv-only db");
    {
        let mut txn = cloned_kv.begin(TxnMode::ReadOnly).expect("ro txn");
        assert_eq!(
            txn.get(b"plain:key").expect("get"),
            Some(b"plain:value".to_vec())
        );
    }
}

#[test]
fn concurrent_clone_observes_one_kv_and_columnar_instant() {
    let db = Database::open_in_memory().unwrap();
    let mut setup = db.begin(TxnMode::ReadWrite).unwrap();
    setup.put(b"published", &0_u64.to_be_bytes()).unwrap();
    for i in 0_u64..1024 {
        setup.put(&i.to_be_bytes(), &[1; 32]).unwrap();
    }
    setup.commit().unwrap();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|threads| {
        threads.spawn(|| {
            start.wait();
            for n in 1_u64..=64 {
                let mut txn = db.begin(TxnMode::ReadWrite).unwrap();
                txn.put(b"published", &n.to_be_bytes()).unwrap();
                txn.commit().unwrap();
                db.write_columnar_segment("events", make_columnar_batch(vec![n as i64], vec![1]))
                    .unwrap();
            }
        });
        start.wait();
        for _ in 0..32 {
            let cloned = db.clone_to_memory().unwrap();
            let mut txn = cloned.begin(TxnMode::ReadOnly).unwrap();
            let published =
                u64::from_be_bytes(txn.get(b"published").unwrap().unwrap().try_into().unwrap());
            let segments = cloned.list_columnar_segments().unwrap().len() as u64;
            assert!(
                (segments..=segments + 1).contains(&published),
                "observed {segments} segments and KV marker {published}"
            );
        }
    });
}

fn make_columnar_batch(ids: Vec<i64>, vals: Vec<i64>) -> RecordBatch {
    let schema = Schema {
        columns: vec![
            ColumnSchema {
                name: "id".into(),
                logical_type: LogicalType::Int64,
                nullable: false,
                fixed_len: None,
            },
            ColumnSchema {
                name: "val".into(),
                logical_type: LogicalType::Int64,
                nullable: false,
                fixed_len: None,
            },
        ],
    };
    RecordBatch::new(
        schema,
        vec![Column::Int64(ids), Column::Int64(vals)],
        vec![None, None],
    )
}

fn make_binary_batch(rows: usize, payload_len: usize) -> RecordBatch {
    let schema = Schema {
        columns: vec![ColumnSchema {
            name: "blob".into(),
            logical_type: LogicalType::Binary,
            nullable: false,
            fixed_len: None,
        }],
    };
    let values = (0..rows)
        .map(|i| {
            let mut buf = vec![(i & 0xff) as u8; payload_len];
            let tag = (i as u64).to_le_bytes();
            let copy_len = tag.len().min(payload_len);
            buf[..copy_len].copy_from_slice(&tag[..copy_len]);
            buf
        })
        .collect();
    RecordBatch::new(schema, vec![Column::Binary(values)], vec![None])
}

fn query_columnar_rows(db: &Database) -> Vec<(i32, String)> {
    let ExecutionResult::Query(result) = db
        .execute_sql("SELECT id, note FROM c_items ORDER BY id")
        .expect("columnar SQL query must succeed")
    else {
        panic!("expected query execution result for c_items");
    };
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [SqlValue::Integer(id), SqlValue::Text(note)] => (*id, note.clone()),
            other => panic!("unexpected c_items row shape: {other:?}"),
        })
        .collect()
}

fn assert_full_state_and_isolation(source: &Database) {
    populate_sql_and_hnsw(source);
    source
        .execute_sql(
            "CREATE TABLE c_items (id INT PRIMARY KEY, note TEXT) WITH (storage='columnar')",
        )
        .expect("create SQL columnar table");
    source
        .copy_from_csv_reader("c_items", Cursor::new(b"1,alpha\n2,beta\n".to_vec()), false)
        .expect("copy CSV into SQL columnar table");

    let seg0 = source
        .write_columnar_segment("raw_tbl", make_columnar_batch(vec![1, 2], vec![10, 20]))
        .expect("write raw_tbl segment 0");
    let seg1 = source
        .write_columnar_segment("raw_tbl", make_columnar_batch(vec![3, 4], vec![30, 40]))
        .expect("write raw_tbl segment 1");
    let raw_table_id = source.resolve_table_id("raw_tbl").expect("resolve raw_tbl");
    let handle0 = format!("{raw_table_id}:{seg0}");
    let handle1 = format!("{raw_table_id}:{seg1}");
    source
        .create_columnar_index(&handle0, "val", ColumnarIndexType::Minmax)
        .expect("create columnar index");
    source
        .set_hnsw_cache_limits(3 * 1024 * 1024, Some(6))
        .expect("update HNSW cache limits");

    let expected_segments: HashSet<String> = source
        .list_columnar_segments()
        .expect("list source segments")
        .into_iter()
        .collect();

    let cloned = source.clone_to_memory().expect("clone_to_memory");
    assert_eq!(cloned.storage_mode(), StorageMode::InMemory);

    // SQL + HNSW checks.
    assert_eq!(
        query_ids(&cloned, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![1]);
    let cache = cloned.hnsw_cache_stats();
    assert_eq!(cache.limit_bytes, 3 * 1024 * 1024);
    assert_eq!(cache.limit_entries, 6);
    assert!(cloned.warm_hnsw_index("ih").expect("warm cloned HNSW") > 0);
    assert_eq!(cloned.hnsw_cache_stats().entries, 1);
    assert_eq!(source.hnsw_cache_stats().entries, 0);

    // SQL columnar checks.
    assert_eq!(
        query_columnar_rows(&cloned),
        vec![(1, "alpha".to_string()), (2, "beta".to_string())]
    );

    // Embedded columnar checks (full, projected, scan, listing, indexes).
    let cloned_segments: HashSet<String> = cloned
        .list_columnar_segments()
        .expect("list cloned segments")
        .into_iter()
        .collect();
    assert_eq!(cloned_segments, expected_segments);

    let full0 = cloned
        .read_columnar_segment("raw_tbl", seg0, None)
        .expect("read seg0");
    assert!(matches!(&full0[0].columns[0], Column::Int64(v) if v == &[1, 2]));
    assert!(matches!(&full0[0].columns[1], Column::Int64(v) if v == &[10, 20]));

    let proj1 = cloned
        .read_columnar_segment("raw_tbl", seg1, Some(&["val"]))
        .expect("read projected seg1");
    assert_eq!(proj1[0].schema.columns.len(), 1);
    assert!(matches!(&proj1[0].columns[0], Column::Int64(v) if v == &[30, 40]));

    let scanned0 = cloned
        .scan_columnar_segment(&handle0)
        .expect("scan_columnar_segment");
    assert_eq!(
        scanned0,
        vec![
            vec![SqlValue::BigInt(1), SqlValue::BigInt(10)],
            vec![SqlValue::BigInt(2), SqlValue::BigInt(20)],
        ]
    );
    let indexes0 = cloned
        .list_columnar_indexes(&handle0)
        .expect("list cloned columnar indexes");
    assert_eq!(indexes0.len(), 1);
    assert_eq!(indexes0[0].column, "val");
    assert_eq!(indexes0[0].index_type, ColumnarIndexType::Minmax);

    // Mutate clone across SQL, HNSW, SQL columnar, and embedded columnar; source must stay unchanged.
    cloned
        .execute_sql("INSERT INTO items VALUES (3, [0.1, 0])")
        .expect("clone SQL insert");
    cloned
        .copy_from_csv_reader("c_items", Cursor::new(b"3,gamma\n".to_vec()), false)
        .expect("clone SQL columnar copy");
    let clone_seg2 = cloned
        .write_columnar_segment("raw_tbl", make_columnar_batch(vec![5], vec![50]))
        .expect("clone write_columnar_segment");
    assert_eq!(clone_seg2, seg1 + 1);
    cloned
        .create_columnar_index(&handle1, "id", ColumnarIndexType::Bloom)
        .expect("clone create_columnar_index");

    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![3]);
    assert_eq!(
        query_columnar_rows(&cloned),
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );
    assert_eq!(query_ids(source, HNSW_QUERY), vec![1]);
    assert_eq!(
        query_columnar_rows(source),
        vec![(1, "alpha".to_string()), (2, "beta".to_string())]
    );
    assert!(source
        .read_columnar_segment("raw_tbl", clone_seg2, None)
        .is_err());
    assert!(source
        .list_columnar_indexes(&handle1)
        .expect("source indexes")
        .is_empty());

    // Mutate source across SQL, HNSW, SQL columnar, and embedded columnar; clone must stay unchanged.
    source
        .execute_sql("INSERT INTO items VALUES (4, [0.05, 0])")
        .expect("source SQL insert");
    source
        .copy_from_csv_reader("c_items", Cursor::new(b"4,delta\n".to_vec()), false)
        .expect("source SQL columnar copy");
    let src_only_seg = source
        .write_columnar_segment("src_only_tbl", make_columnar_batch(vec![9], vec![90]))
        .expect("source write_columnar_segment");

    assert_eq!(query_ids(source, HNSW_QUERY), vec![4]);
    assert_eq!(
        query_columnar_rows(source),
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (4, "delta".to_string()),
        ]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![3]);
    assert_eq!(
        query_columnar_rows(&cloned),
        vec![
            (1, "alpha".to_string()),
            (2, "beta".to_string()),
            (3, "gamma".to_string()),
        ]
    );
    assert!(cloned
        .read_columnar_segment("src_only_tbl", src_only_seg, None)
        .is_err());
}

#[test]
fn clone_to_memory_preserves_sql_hnsw_and_columnar_across_disk_and_memory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Database::open_with_config(EmbeddedConfig {
        hnsw_cache_bytes: Some(4 * 1024 * 1024),
        hnsw_cache_entries: Some(7),
        ..EmbeddedConfig::disk(dir.path().join("db")).with_segment_config(SegmentConfigV2 {
            row_group_size: 19,
            ..SegmentConfigV2::default()
        })
    })
    .expect("open disk db");
    assert_full_state_and_isolation(&disk);

    let memory = Database::open_in_memory_with_options(
        DatabaseOptions::in_memory()
            .with_memory_limit(2 * 1024 * 1024)
            .with_segment_config(SegmentConfigV2 {
                row_group_size: 19,
                ..SegmentConfigV2::default()
            })
            .with_hnsw_cache_limits(4 * 1024 * 1024, Some(7)),
    )
    .expect("open in-memory db");
    assert_full_state_and_isolation(&memory);
}

#[test]
fn clone_to_memory_propagates_resource_limits_and_runtime_updates() {
    // 1. Segment config + initial memory_limit propagation.
    let constrained = Database::open_in_memory_with_options(
        DatabaseOptions::in_memory()
            .with_memory_limit(64 * 1024)
            .with_segment_config(SegmentConfigV2 {
                max_row_group_bytes: 1,
                ..SegmentConfigV2::default()
            }),
    )
    .expect("open constrained db");
    let cloned_constrained = constrained.clone_to_memory().expect("clone constrained db");
    assert!(cloned_constrained
        .write_columnar_segment("bounded", make_columnar_batch(vec![1, 2], vec![10, 20]))
        .is_err());
    let mut txn = cloned_constrained
        .begin(TxnMode::ReadWrite)
        .expect("rw txn");
    txn.put(b"big", &vec![0xabu8; 128 * 1024]).expect("put");
    let err = txn
        .commit()
        .expect_err("KV memory_limit must carry over to clone");
    assert!(err.to_string().contains("memory limit exceeded"));

    // 2. Runtime set_memory_limit tightening & relaxing.
    let runtime = Database::open_in_memory_with_options(
        DatabaseOptions::in_memory().with_memory_limit(1024 * 1024),
    )
    .expect("open runtime db");
    {
        let mut txn = runtime.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(b"k", b"value_for_limit_check").expect("put");
        txn.commit().expect("commit");
    }
    runtime
        .write_columnar_segment("tbl", make_columnar_batch(vec![1, 2], vec![10, 20]))
        .expect("write columnar");

    runtime.set_memory_limit(Some(1));
    let tiny_err = match runtime.clone_to_memory() {
        Ok(_) => panic!("runtime tiny limit must reject clone"),
        Err(err) => err,
    };
    assert!(tiny_err.to_string().contains("memory limit exceeded"));

    runtime.set_memory_limit(None);
    let cloned_unbounded = runtime
        .clone_to_memory()
        .expect("clone after removing memory limit");
    let mut big_txn = cloned_unbounded.begin(TxnMode::ReadWrite).expect("rw txn");
    big_txn
        .put(b"exceeds_old_1mb", &vec![0x55u8; 2 * 1024 * 1024])
        .expect("put");
    big_txn
        .commit()
        .expect("unbounded clone must accept writes exceeding initial 1 MiB limit");
    cloned_unbounded
        .write_columnar_segment("tbl", make_binary_batch(12_000, 128))
        .expect("unbounded clone must accept large columnar write");
    assert!(cloned_unbounded.in_memory_usage().unwrap() > 1024 * 1024);

    // 3. Runtime SQL PRAGMA memory_limit propagation.
    let pragma_db = Database::open_in_memory().expect("open pragma db");
    pragma_db
        .execute_sql("CREATE TABLE p(id INTEGER PRIMARY KEY)")
        .expect("create table");
    pragma_db
        .execute_sql("INSERT INTO p VALUES (1)")
        .expect("insert");
    pragma_db
        .execute_sql("PRAGMA memory_limit = '64KiB';")
        .expect("set PRAGMA memory_limit");
    let cloned_pragma = pragma_db.clone_to_memory().expect("clone pragma db");

    let mut kv_txn = cloned_pragma.begin(TxnMode::ReadWrite).expect("rw txn");
    kv_txn.put(b"too_big", &vec![1u8; 128 * 1024]).expect("put");
    let kv_err = kv_txn
        .commit()
        .expect_err("PRAGMA memory_limit must carry over to cloned KV");
    assert!(kv_err.to_string().contains("memory limit exceeded"));

    let col_err = cloned_pragma
        .write_columnar_segment("p_col", make_binary_batch(1024, 128))
        .expect_err("PRAGMA memory_limit must carry over to cloned columnar store");
    assert!(col_err.to_string().contains("memory limit exceeded"));

    // 4. Runtime HNSW cache limit disable (bytes == 0) propagation.
    let hnsw_db = Database::open_in_memory().expect("open hnsw db");
    populate_sql_and_hnsw(&hnsw_db);
    hnsw_db
        .set_hnsw_cache_limits(0, Some(3))
        .expect("disable HNSW cache retention");
    let cloned_hnsw = hnsw_db.clone_to_memory().expect("clone hnsw db");
    let stats = cloned_hnsw.hnsw_cache_stats();
    assert_eq!(stats.limit_bytes, 0);
    assert_eq!(stats.limit_entries, 3);
    assert_eq!(cloned_hnsw.warm_hnsw_index("ih").expect("warm disabled"), 0);
    assert_eq!(query_ids(&cloned_hnsw, HNSW_QUERY), vec![1]);
}

fn make_valid_v08_header_bytes() -> Vec<u8> {
    let header = StreamingSegmentHeaderV08 {
        magic: STREAMING_SEGMENT_MAGIC_V08,
        format_version: STREAMING_SEGMENT_LAYOUT_VERSION_V08,
        row_count: 2,
        column_count: 1,
        row_group_count: 1,
        schema_checksum: 0x1122_3344,
        directory_checksum: 0x5566_7788,
    };
    let mut hasher = Hasher::new();
    hasher.update(
        &bincode_config()
            .serialize(&header)
            .expect("serialize v08 header"),
    );
    let checksum = hasher.finalize();
    bincode_config()
        .serialize(&ChecksummedMetadataV08 {
            value: header,
            checksum,
        })
        .expect("serialize v08 envelope")
}

fn unrelated_raw_kv_entries() -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (vec![key_layout::PREFIX_COLUMN_SEGMENT], b"1b-0x11".to_vec()),
        (vec![key_layout::PREFIX_SEGMENT_INDEX], b"1b-0x12".to_vec()),
        (vec![key_layout::PREFIX_STATISTICS], b"1b-0x13".to_vec()),
        (vec![key_layout::PREFIX_ROW_GROUP], b"1b-0x14".to_vec()),
        (
            vec![key_layout::PREFIX_COLUMN_SEGMENT_V08],
            b"1b-0x15".to_vec(),
        ),
        (
            vec![key_layout::PREFIX_COLUMN_SEGMENT, 1, 2],
            b"3b-0x11".to_vec(),
        ),
        (
            vec![key_layout::PREFIX_SEGMENT_INDEX, 1, 2],
            b"3b-0x12".to_vec(),
        ),
        (
            vec![key_layout::PREFIX_SEGMENT_INDEX, 7, 0, 0, 0, 1, 2, 3],
            bincode_config().serialize(&vec![0u64]).expect("serialize"),
        ),
        (
            vec![key_layout::PREFIX_COLUMN_SEGMENT_V08; 32],
            b"32b-0x15".to_vec(),
        ),
        (
            key_layout::segment_index_key(77),
            b"5b-0x12-non-bincode".to_vec(),
        ),
        (key_layout::segment_index_key(78), vec![0u8; 8]),
        (
            key_layout::column_segment_key(77, 1, 1),
            b"15b-0x11-col1-raw".to_vec(),
        ),
        (
            key_layout::column_segment_key(77, 1, 0),
            b"15b-0x11-col0-non-v2".to_vec(),
        ),
        (
            key_layout::statistics_key(77, 1),
            b"13b-0x13-non-meta".to_vec(),
        ),
        (
            key_layout::row_group_stats_key(77, 1),
            b"13b-0x14-raw".to_vec(),
        ),
        (key_layout::v08_header_key(77, 1), b"v08-header".to_vec()),
        (
            key_layout::v08_schema_key(77, 1),
            b"14b-0x15-raw-schema".to_vec(),
        ),
        (
            key_layout::v08_chunk_key(77, 1, 0, 0),
            b"20b-0x15-sha1-like".to_vec(),
        ),
        (
            vec![key_layout::PREFIX_TABLE_META, b'k', b'v'],
            b"0x10-user-key".to_vec(),
        ),
        (b"plain:key".to_vec(), b"plain:value".to_vec()),
    ]
}

#[test]
fn clone_to_memory_preserves_raw_kv_disk_keys_with_columnar_prefix_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Database::open(dir.path()).expect("open disk db");
    let entries = unrelated_raw_kv_entries();

    {
        let mut txn = disk.begin(TxnMode::ReadWrite).expect("rw txn");
        for (key, value) in &entries {
            txn.put(key, value).expect("put raw kv");
        }
        txn.commit().expect("commit");
    }
    disk.flush().expect("flush disk db");

    assert!(disk
        .list_columnar_segments()
        .expect("list disk segments")
        .is_empty());

    let cloned = disk
        .clone_to_memory()
        .expect("clone_to_memory must preserve unrelated raw KV keys with 0x11/0x12/0x15 bytes");
    assert_eq!(cloned.storage_mode(), StorageMode::InMemory);
    assert!(cloned
        .list_columnar_segments()
        .expect("list cloned segments")
        .is_empty());

    {
        let mut ro = cloned.begin(TxnMode::ReadOnly).expect("ro txn");
        for (key, value) in &entries {
            assert_eq!(
                ro.get(key).expect("get raw kv from clone").as_deref(),
                Some(value.as_slice()),
                "raw key {key:?} must be preserved verbatim"
            );
        }
    }

    // Bidirectional isolation for 0x11/0x12/0x15 raw KV keys.
    {
        let mut c_txn = cloned.begin(TxnMode::ReadWrite).expect("clone rw txn");
        c_txn
            .put(&[key_layout::PREFIX_COLUMN_SEGMENT, 0xaa], b"clone-only")
            .expect("put clone-only");
        c_txn
            .put(&key_layout::v08_header_key(88, 1), b"mutated-in-clone")
            .expect("put clone mutation");
        c_txn.commit().expect("commit clone");

        let mut d_txn = disk.begin(TxnMode::ReadWrite).expect("disk rw txn");
        d_txn
            .put(&[key_layout::PREFIX_SEGMENT_INDEX, 0xbb], b"disk-only")
            .expect("put disk-only");
        d_txn.commit().expect("commit disk");
    }

    {
        let mut d_ro = disk.begin(TxnMode::ReadOnly).expect("disk ro txn");
        assert_eq!(
            d_ro.get(&[key_layout::PREFIX_COLUMN_SEGMENT, 0xaa])
                .expect("get"),
            None
        );
        assert_eq!(
            d_ro.get(&key_layout::v08_header_key(88, 1)).expect("get"),
            None
        );
        let mut c_ro = cloned.begin(TxnMode::ReadOnly).expect("clone ro txn");
        assert_eq!(
            c_ro.get(&[key_layout::PREFIX_SEGMENT_INDEX, 0xbb])
                .expect("get"),
            None
        );
    }

    // Re-cloning the in-memory clone preserves all raw KV entries too.
    let second_clone = cloned
        .clone_to_memory()
        .expect("re-cloning in-memory raw KV database must succeed");
    {
        let mut ro2 = second_clone.begin(TxnMode::ReadOnly).expect("ro2 txn");
        for (key, value) in &entries {
            assert_eq!(
                ro2.get(key).expect("get").as_deref(),
                Some(value.as_slice())
            );
        }
    }
}

#[test]
fn clone_to_memory_mixed_disk_db_preserves_raw_kv_columnar_prefix_keys_and_columnar_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Database::open(dir.path()).expect("open disk db");
    let raw_entries = unrelated_raw_kv_entries();

    populate_sql_and_hnsw(&disk);
    disk.execute_sql(
        "CREATE TABLE c_items (id INT PRIMARY KEY, note TEXT) WITH (storage='columnar')",
    )
    .expect("create SQL columnar table");
    disk.copy_from_csv_reader("c_items", Cursor::new(b"1,alpha\n2,beta\n".to_vec()), false)
        .expect("copy CSV into SQL columnar table");

    let seg0 = disk
        .write_columnar_segment("raw_tbl", make_columnar_batch(vec![1, 2], vec![10, 20]))
        .expect("write raw_tbl segment 0");
    let raw_table_id = disk.resolve_table_id("raw_tbl").expect("resolve raw_tbl");
    let handle0 = format!("{raw_table_id}:{seg0}");
    disk.create_columnar_index(&handle0, "val", ColumnarIndexType::Minmax)
        .expect("create columnar index");

    {
        let mut txn = disk.begin(TxnMode::ReadWrite).expect("rw txn");
        for (key, value) in &raw_entries {
            txn.put(key, value).expect("put raw kv");
        }
        txn.commit().expect("commit");
    }
    disk.flush().expect("flush mixed disk db");

    let expected_segments: HashSet<String> = disk
        .list_columnar_segments()
        .expect("list disk segments")
        .into_iter()
        .collect();

    let cloned = disk
        .clone_to_memory()
        .expect("mixed disk db clone_to_memory must succeed");
    assert_eq!(cloned.storage_mode(), StorageMode::InMemory);
    let cloned_segments: HashSet<String> = cloned
        .list_columnar_segments()
        .expect("list cloned segments")
        .into_iter()
        .collect();
    assert_eq!(cloned_segments, expected_segments);

    // Raw KV entries preserved verbatim alongside SQL/HNSW/columnar state.
    {
        let mut ro = cloned.begin(TxnMode::ReadOnly).expect("ro txn");
        for (key, value) in &raw_entries {
            assert_eq!(ro.get(key).expect("get").as_deref(), Some(value.as_slice()));
        }
    }
    assert_eq!(
        query_ids(&cloned, "SELECT id FROM items ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![1]);
    assert_eq!(
        query_columnar_rows(&cloned),
        vec![(1, "alpha".to_string()), (2, "beta".to_string())]
    );
    let full0 = cloned
        .read_columnar_segment("raw_tbl", seg0, None)
        .expect("read cloned segment");
    assert!(matches!(&full0[0].columns[0], Column::Int64(v) if v == &[1, 2]));
    assert!(matches!(&full0[0].columns[1], Column::Int64(v) if v == &[10, 20]));
    let indexes0 = cloned
        .list_columnar_indexes(&handle0)
        .expect("list cloned columnar indexes");
    assert_eq!(indexes0.len(), 1);
    assert_eq!(indexes0[0].column, "val");

    // Bidirectional isolation on mixed DB.
    {
        let mut txn = cloned.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(
            &[key_layout::PREFIX_COLUMN_SEGMENT_V08, 0x99],
            b"clone-mixed-kv",
        )
        .expect("put");
        txn.commit().expect("commit");
    }
    cloned
        .execute_sql("INSERT INTO items VALUES (3, [0.1, 0])")
        .expect("clone SQL insert");
    assert_eq!(query_ids(&cloned, HNSW_QUERY), vec![3]);
    assert_eq!(query_ids(&disk, HNSW_QUERY), vec![1]);
    {
        let mut d_ro = disk.begin(TxnMode::ReadOnly).expect("disk ro");
        assert_eq!(
            d_ro.get(&[key_layout::PREFIX_COLUMN_SEGMENT_V08, 0x99])
                .expect("get"),
            None
        );
    }
}

#[test]
fn clone_to_memory_rejects_unsupported_and_inconsistent_disk_columnar_layouts() {
    // (a) Real checksummed V08 chunked disk layout header key.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(
            &key_layout::v08_header_key(7, 0),
            &make_valid_v08_header_bytes(),
        )
        .expect("put");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }

    // (b) Multi-column split key (column_idx != 0) on an indexed segment.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        let idx_bytes = bincode_config().serialize(&vec![0u64]).expect("serialize");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(&key_layout::segment_index_key(7), &idx_bytes)
            .expect("put");
        txn.put(&key_layout::column_segment_key(7, 0, 1), b"split-col")
            .expect("put");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }

    // (c) Unindexed real ColumnSegmentV2 blob (index deleted on disk).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        db.write_columnar_segment("unindexed_tbl", make_columnar_batch(vec![1], vec![10]))
            .expect("write segment");
        let table_id = db.resolve_table_id("unindexed_tbl").expect("resolve table");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.delete(&key_layout::segment_index_key(table_id))
            .expect("delete index");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }

    // (d) Corrupt segment index on a real columnar table.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        db.write_columnar_segment("corrupt_idx_tbl", make_columnar_batch(vec![1], vec![10]))
            .expect("write segment");
        let table_id = db
            .resolve_table_id("corrupt_idx_tbl")
            .expect("resolve table");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(&key_layout::segment_index_key(table_id), b"bad-index")
            .expect("corrupt index");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }

    // (e) Missing segment payload referenced by index (both real table & standalone dangling index).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        let seg_id = db
            .write_columnar_segment("dangling_tbl", make_columnar_batch(vec![1], vec![10]))
            .expect("write segment");
        let table_id = db.resolve_table_id("dangling_tbl").expect("resolve table");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.delete(&key_layout::column_segment_key(table_id, seg_id, 0))
            .expect("delete segment blob");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        let idx_bytes = bincode_config().serialize(&vec![0u64]).expect("serialize");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(&key_layout::segment_index_key(7), &idx_bytes)
            .expect("put");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }

    // (f) Corrupt segment payload on a real columnar table.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open disk db");
        let seg_id = db
            .write_columnar_segment("corrupt_seg_tbl", make_columnar_batch(vec![1], vec![10]))
            .expect("write segment");
        let table_id = db
            .resolve_table_id("corrupt_seg_tbl")
            .expect("resolve table");
        let mut txn = db.begin(TxnMode::ReadWrite).expect("rw txn");
        txn.put(
            &key_layout::column_segment_key(table_id, seg_id, 0),
            b"corrupt-seg",
        )
        .expect("corrupt segment");
        txn.commit().expect("commit");
        assert!(db.clone_to_memory().is_err());
    }
}
