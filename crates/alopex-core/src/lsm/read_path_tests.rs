//! Read-path contracts for versions spread over many SSTables (issue #920, read side).
//!
//! Point lookups probe tables newest-first and skip tables that cannot hold a better version,
//! range scans and owned cursors share the cached readers, and commit validation skips tables
//! older than the transaction. These tests pin the visible results to a reference model so those
//! shortcuts can never change what a snapshot sees.
use super::*;
use std::collections::BTreeMap;

fn store_at(path: &Path) -> LsmKV {
    let config = LsmKVConfig {
        wal: WalConfig {
            segment_size: 64 * 1024,
            max_segments: 16,
            sync_mode: SyncMode::NoSync,
        },
        checkpoint: CheckpointConfig {
            auto_checkpoint: false,
            ..Default::default()
        },
        memtable: MemTableConfig {
            flush_threshold: usize::MAX,
            ..Default::default()
        },
        ..Default::default()
    };
    LsmKV::open_with_config(path, config).unwrap().0
}

fn key(i: u32) -> Key {
    format!("k:{i:04}").into_bytes()
}

/// Deterministic xorshift so the test needs no extra dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

type Model = BTreeMap<Key, Value>;

fn expect_snapshot(store: &LsmKV, tx: &mut LsmTransaction<'_>, model: &Model, keys: u32) {
    for i in 0..keys + 2 {
        assert_eq!(
            tx.get(&key(i)).unwrap(),
            model.get(&key(i)).cloned(),
            "get {i}"
        );
    }
    let all: Vec<(Key, Value)> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(tx.scan_prefix(b"k:").unwrap().collect::<Vec<_>>(), all);
    let (lo, hi) = (key(keys / 4), key(keys * 3 / 4));
    let window: Vec<(Key, Value)> = model
        .range(lo.clone()..hi.clone())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(tx.scan_range(&lo, &hi).unwrap().collect::<Vec<_>>(), window);
    let _ = store;
}

fn expect_cursor(store: &LsmKV, model: &Model, keys: u32) {
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    let (lo, hi) = (key(keys / 4), key(keys * 3 / 4));
    let mut cursor = tx
        .scan_range_cursor(&lo, &hi)
        .unwrap()
        .expect("lsm owns cursors");
    let mut seen = Vec::new();
    while let Some(entry) = cursor.next_entry().unwrap() {
        seen.push(entry);
    }
    let window: Vec<(Key, Value)> = model
        .range(lo..hi)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(seen, window);
}

#[test]
fn snapshots_over_many_overlapping_tables_match_the_model() {
    const KEYS: u32 = 200;
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut model = Model::new();
    let mut snapshots: Vec<(LsmTransaction<'_>, Model)> = Vec::new();

    for round in 0..12u32 {
        for batch in 0..3 {
            let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
            for _ in 0..40 {
                let k = key((rng.next() % u64::from(KEYS)) as u32);
                if rng.next().is_multiple_of(5) {
                    tx.delete(k.clone()).unwrap();
                    model.remove(&k);
                } else {
                    let v = format!("r{round}b{batch}:{}", rng.next() % 1000).into_bytes();
                    tx.put(k.clone(), v.clone()).unwrap();
                    model.insert(k, v);
                }
            }
            tx.commit_self().unwrap();
        }
        // Keep an older snapshot open across later flushes; it must keep seeing its own past.
        if round % 3 == 0 {
            snapshots.push((store.begin(TxnMode::ReadOnly).unwrap(), model.clone()));
        }
        store.flush().unwrap();
    }
    assert!(store.levels.read().unwrap()[0].len() >= 10);

    let mut latest = store.begin(TxnMode::ReadOnly).unwrap();
    expect_snapshot(&store, &mut latest, &model, KEYS);
    expect_cursor(&store, &model, KEYS);
    for (tx, snapshot_model) in &mut snapshots {
        expect_snapshot(&store, tx, snapshot_model, KEYS);
    }
}

#[test]
fn reopen_keeps_reads_identical() {
    const KEYS: u32 = 120;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    {
        let store = store_at(dir.path());
        let mut rng = Rng(42);
        for round in 0..6u32 {
            let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
            for _ in 0..60 {
                let k = key((rng.next() % u64::from(KEYS)) as u32);
                let v = format!("r{round}:{}", rng.next() % 100).into_bytes();
                tx.put(k.clone(), v.clone()).unwrap();
                model.insert(k, v);
            }
            tx.commit_self().unwrap();
            store.flush().unwrap();
        }
    }
    let store = store_at(dir.path());
    let ids: Vec<u64> = store.levels.read().unwrap()[0]
        .iter()
        .map(|m| m.id)
        .collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted, "L0 is kept in flush order after reopen");
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect_snapshot(&store, &mut tx, &model, KEYS);
    expect_cursor(&store, &model, KEYS);
}

#[test]
fn commit_conflicts_still_see_versions_in_newer_tables() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    let mut seed = store.begin(TxnMode::ReadWrite).unwrap();
    seed.put(key(1), b"v0".to_vec()).unwrap();
    seed.commit_self().unwrap();
    store.flush().unwrap();

    let mut stale = store.begin(TxnMode::ReadWrite).unwrap();
    assert_eq!(stale.get(&key(1)).unwrap(), Some(b"v0".to_vec()));
    let mut newer = store.begin(TxnMode::ReadWrite).unwrap();
    newer.put(key(1), b"v1".to_vec()).unwrap();
    newer.commit_self().unwrap();
    // The newer version now lives only in an SSTable flushed after `stale` began.
    store.flush().unwrap();
    stale.put(key(2), b"x".to_vec()).unwrap();
    assert!(matches!(stale.commit_self(), Err(Error::TxnConflict)));

    // A transaction that began after every flush validates without a conflict.
    let mut fresh = store.begin(TxnMode::ReadWrite).unwrap();
    assert_eq!(fresh.get(&key(1)).unwrap(), Some(b"v1".to_vec()));
    fresh.put(key(1), b"v2".to_vec()).unwrap();
    fresh.commit_self().unwrap();
}

#[cfg(feature = "test-utils")]
#[test]
fn range_scans_and_cursors_open_each_table_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    for round in 0..4u32 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..50 {
            tx.put(key(round * 50 + i), b"v".to_vec()).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
    }
    let mut warm = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(warm.scan_range(&key(0), &key(200)).unwrap().count(), 200);
    drop(warm);

    store.test_reset_sstable_open_count();
    for _ in 0..3 {
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(tx.scan_range(&key(10), &key(190)).unwrap().count(), 180);
        let mut cursor = tx.scan_range_cursor(&key(10), &key(190)).unwrap().unwrap();
        let mut n = 0;
        while cursor.next_entry().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 180);
    }
    // The reset also empties the reader cache: each table is opened once in total, not once per
    // scan or cursor (the old path opened 4 tables x 2 readers x 3 rounds = 24 times).
    assert_eq!(store.test_sstable_open_count(), 4);
}

/// Admitted visits (full-text posting and row lookups) used to re-read and re-checksum every
/// overlapping table on every call. Each table is now fully checksummed once per process; later
/// visits keep the structural checks, per-block CRCs and memory admission, and see the same rows.
#[test]
fn admitted_visits_checksum_each_table_once_and_still_reject_corruption() {
    use crate::kv::{ReadAdmission, VisitFlow, VisitSelection};
    struct Free;
    impl ReadAdmission for Free {
        fn reserve(&self, _: usize) -> Result<()> {
            Ok(())
        }
        fn release(&self, _: usize) {}
    }
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    for round in 0..3u32 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..50u32 {
            tx.put(key(i), vec![round as u8]).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
    }
    let visit = |store: &LsmKV| {
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        let mut rows = Vec::new();
        let _ = tx
            .visit_entries_admitted(
                VisitSelection::Range(&key(10), &key(20)),
                true,
                &Free,
                &mut |k, v| {
                    rows.push((k.to_vec(), v.map(<[u8]>::to_vec)));
                    Ok(VisitFlow::Continue(()))
                },
            )
            .unwrap();
        rows
    };
    let passes = || sstable::FILE_CRC_PASSES.with(std::cell::Cell::get);
    sstable::FILE_CRC_PASSES.with(|c| c.set(0));
    store.sstable_readers.verified.lock().unwrap().clear();
    let first = visit(&store);
    assert_eq!(passes(), 3, "first visit checks each of the 3 tables");
    for _ in 0..5 {
        assert_eq!(visit(&store), first);
    }
    assert_eq!(passes(), 3, "later visits do not re-read whole files");
    assert_eq!(first.len(), 10);
    assert!(first
        .iter()
        .all(|(_, v)| v.as_deref() == Some([2u8].as_slice())));

    // Corrupt a data block of the newest table: the per-block CRC still rejects the read.
    let newest = store.levels.read().unwrap()[0].last().unwrap().id;
    let path = store.sst_dir.join(format!("{newest}.sst"));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[HEADER_PROBE] ^= 0xFF;
    std::fs::write(&path, bytes).unwrap();
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert!(tx
        .visit_entries_admitted(
            VisitSelection::Range(&key(10), &key(20)),
            true,
            &Free,
            &mut |_, _| Ok(VisitFlow::Continue(())),
        )
        .is_err());
}

/// A byte inside the first data block (just past the fixed-size file header).
const HEADER_PROBE: usize = 40;

/// The admitted range visit merges per-table heads instead of re-reading every table per row.
/// Pin it to the model across many overlapping tables, tombstones and old snapshots, for both
/// ranges and points, with and without values.
#[test]
fn admitted_visits_over_many_overlapping_tables_match_the_model() {
    use crate::kv::{ReadAdmission, VisitFlow, VisitSelection};
    struct Free;
    impl ReadAdmission for Free {
        fn reserve(&self, _: usize) -> Result<()> {
            Ok(())
        }
        fn release(&self, _: usize) {}
    }
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut model: BTreeMap<Key, Option<Vec<u8>>> = BTreeMap::new();
    let mut snapshots = Vec::new();
    for round in 0..12u32 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for _ in 0..60 {
            let k = key((rng.next() % 300) as u32);
            if rng.next().is_multiple_of(5) {
                tx.delete(k.clone()).unwrap();
                model.insert(k, None);
            } else {
                let v = format!("v{round}:{}", rng.next() % 1000).into_bytes();
                tx.put(k.clone(), v.clone()).unwrap();
                model.insert(k, Some(v));
            }
        }
        tx.commit_self().unwrap();
        if round % 3 == 1 {
            snapshots.push((store.begin(TxnMode::ReadOnly).unwrap(), model.clone()));
        }
        if round < 11 {
            store.flush().unwrap();
        }
    }
    snapshots.push((store.begin(TxnMode::ReadOnly).unwrap(), model.clone()));
    assert!(store.levels.read().unwrap()[0].len() >= 10);
    for (tx, model) in &mut snapshots {
        for (lo, hi) in [(0u32, 300u32), (17, 18), (40, 190), (299, 300), (5, 5)] {
            let (lo, hi) = (key(lo), key(hi));
            for include_value in [false, true] {
                let mut got = Vec::new();
                let _ = tx
                    .visit_entries_admitted(
                        VisitSelection::Range(&lo, &hi),
                        include_value,
                        &Free,
                        &mut |k, v| {
                            got.push((k.to_vec(), v.map(<[u8]>::to_vec)));
                            Ok(VisitFlow::Continue(()))
                        },
                    )
                    .unwrap();
                let want: Vec<_> = model
                    .range(lo.clone()..hi.clone())
                    .filter_map(|(k, v)| {
                        v.as_ref()
                            .map(|v| (k.clone(), include_value.then(|| v.clone())))
                    })
                    .collect();
                assert_eq!(got, want);
            }
        }
        for i in (0..300).step_by(7) {
            let k = key(i);
            let mut got = None;
            let _ = tx
                .visit_entries_admitted(VisitSelection::Point(&k), true, &Free, &mut |_, v| {
                    got = v.map(<[u8]>::to_vec);
                    Ok(VisitFlow::Continue(()))
                })
                .unwrap();
            assert_eq!(got, model.get(&k).cloned().flatten(), "point {i}");
        }
    }
}

/// A reader dropped from the cache (more live tables than the cache holds) is reopened with the
/// structural checks only, because the table was already fully checksummed in this process.
#[test]
fn reopening_an_evicted_reader_skips_the_whole_file_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    for round in 0..3u32 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..40u32 {
            tx.put(key(i), vec![round as u8]).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
    }
    let read_all = |store: &LsmKV| {
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        (0..40u32)
            .map(|i| tx.get(&key(i)).unwrap())
            .collect::<Vec<_>>()
    };
    let passes = || sstable::FILE_CRC_PASSES.with(std::cell::Cell::get);
    let expected = read_all(&store);
    assert!(expected
        .iter()
        .all(|v| v.as_deref() == Some([2u8].as_slice())));
    // Simulate eviction of every reader while the verified set survives.
    store.sstable_readers.readers.lock().unwrap().clear();
    let before = passes();
    assert_eq!(read_all(&store), expected);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(tx.scan_prefix(b"k:").unwrap().count(), 40);
    assert_eq!(
        passes(),
        before,
        "evicted readers reopen without a whole-file pass"
    );
}

#[test]
fn admitted_visits_reuse_open_readers_and_pooled_blocks() {
    use crate::kv::{ReadAdmission, VisitFlow, VisitSelection};
    struct Free;
    impl ReadAdmission for Free {
        fn reserve(&self, _: usize) -> Result<()> {
            Ok(())
        }
        fn release(&self, _: usize) {}
    }
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    for round in 0..3u32 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..60u32 {
            tx.put(key(i), vec![round as u8]).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
    }
    let visit = |store: &LsmKV, selection: VisitSelection<'_>| {
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        let mut rows = Vec::new();
        let _ = tx
            .visit_entries_admitted(selection, true, &Free, &mut |k, v| {
                rows.push((k.to_vec(), v.map(<[u8]>::to_vec)));
                Ok(VisitFlow::Continue(()))
            })
            .unwrap();
        rows
    };
    let cold = visit(&store, VisitSelection::Range(&key(5), &key(50)));
    // Ordinary reads open, verify and cache every table and pull their blocks into the pool.
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    for i in 0..60u32 {
        assert_eq!(tx.get(&key(i)).unwrap(), Some(vec![2u8]));
    }
    drop(tx);
    let reads = || sstable::ADMITTED_BLOCK_READS.with(std::cell::Cell::get);
    let before = reads();
    // The open counter is thread-local; reading a delta leaves the reader cache untouched.
    let opens_before = store.test_sstable_open_count();
    assert_eq!(
        visit(&store, VisitSelection::Range(&key(5), &key(50))),
        cold
    );
    assert_eq!(
        visit(&store, VisitSelection::Point(&key(7))),
        vec![(key(7), Some(vec![2u8]))]
    );
    assert_eq!(reads(), before, "pooled blocks are not re-read from disk");
    assert_eq!(
        store.test_sstable_open_count(),
        opens_before,
        "cached readers are reused instead of re-opening files"
    );
    assert_eq!(cold.len(), 45);
    assert!(cold
        .iter()
        .all(|(_, v)| v.as_deref() == Some([2u8].as_slice())));
}

/// A damaged SSTable used to be skipped silently by point gets, range and prefix scans and commit
/// conflict checks, so a read could return a partial or stale answer instead of an error. Every
/// one of those paths now reports the damage.
#[test]
fn damaged_table_is_an_error_for_gets_scans_and_conflict_checks() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path());
    let write_round = |round: u8| {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        for i in 0..50u32 {
            tx.put(key(i), vec![round]).unwrap();
        }
        tx.commit_self().unwrap();
        store.flush().unwrap();
    };
    write_round(0);
    write_round(1);
    // This transaction starts before the newest table is written, so its commit must read that
    // table to look for a conflicting newer version of the key it wrote.
    let mut writer = store.begin(TxnMode::ReadWrite).unwrap();
    writer.put(key(3), vec![9]).unwrap();
    write_round(2);

    let newest = store.levels.read().unwrap()[0].last().unwrap().id;
    let path = store.sst_dir.join(format!("{newest}.sst"));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[HEADER_PROBE] ^= 0xFF;
    std::fs::write(&path, bytes).unwrap();
    store.sstable_readers.verified.lock().unwrap().clear();
    store.buffer_pool.clear();

    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert!(tx.get(&key(3)).is_err(), "point get");
    assert!(tx.scan_range(&key(0), &key(20)).is_err(), "range scan");
    assert!(tx.scan_prefix(b"k:").is_err(), "prefix scan");
    assert!(writer.commit_self().is_err(), "commit conflict check");
}
