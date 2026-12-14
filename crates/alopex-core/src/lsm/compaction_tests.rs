//! Compaction contracts: what every live snapshot sees is unchanged, deleted keys stay
//! deleted across reopen and crash recovery, and the compacted layout survives the container.
use super::*;
use std::collections::BTreeMap;

fn config() -> LsmKVConfig {
    LsmKVConfig {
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
    }
}

fn open(path: &Path) -> LsmKV {
    LsmKV::open_with_config(path, config()).unwrap().0
}

fn key(i: u32) -> Key {
    format!("k:{i:04}").into_bytes()
}

type Model = BTreeMap<Key, Value>;

fn write_round(store: &LsmKV, model: &mut Model, round: u32, keys: u32) {
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    for i in 0..keys {
        let k = key(i);
        // Each round rewrites a third of the keys, deletes a third and leaves the rest.
        match (i + round) % 3 {
            0 => {
                let v = format!("v{round}:{i}").into_bytes();
                tx.put(k.clone(), v.clone()).unwrap();
                model.insert(k, v);
            }
            1 if round > 0 => {
                tx.delete(k.clone()).unwrap();
                model.remove(&k);
            }
            _ => {}
        }
    }
    tx.commit_self().unwrap();
    store.flush().unwrap();
}

fn expect(store: &LsmKV, tx: &mut LsmTransaction<'_>, model: &Model, keys: u32) {
    for i in 0..keys {
        assert_eq!(
            tx.get(&key(i)).unwrap(),
            model.get(&key(i)).cloned(),
            "get {i}"
        );
    }
    let all: Vec<(Key, Value)> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(tx.scan_prefix(b"k:").unwrap().collect::<Vec<_>>(), all);
    let _ = store;
}

fn level_sizes(store: &LsmKV) -> Vec<usize> {
    store.metrics().sstable_count_per_level
}

fn total_entries(store: &LsmKV) -> u64 {
    let ids: Vec<u64> = store
        .levels
        .read()
        .unwrap()
        .iter()
        .flatten()
        .map(|meta| meta.id)
        .collect();
    ids.iter()
        .map(|id| {
            store
                .sstable_reader(*id)
                .unwrap()
                .lock()
                .unwrap()
                .entry_count()
        })
        .sum()
}

#[test]
fn compaction_keeps_every_open_snapshot_and_reclaims_garbage() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let keys = 300;
    let mut model = Model::new();
    let mut snapshots = Vec::new();
    for round in 0..6 {
        write_round(&store, &mut model, round, keys);
        if round % 2 == 1 {
            snapshots.push((store.begin(TxnMode::ReadOnly).unwrap(), model.clone()));
        }
    }
    assert_eq!(level_sizes(&store)[0], 6);
    let before = total_entries(&store);

    store.compact().unwrap();
    let sizes = level_sizes(&store);
    assert_eq!(sizes[0], 0, "L0 is compacted down: {sizes:?}");
    for (tx, expected) in &mut snapshots {
        expect(&store, tx, expected, keys);
    }
    let mut latest = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut latest, &model, keys);
    drop(latest);
    let pinned = total_entries(&store);
    assert!(
        pinned < before,
        "shadowed versions are reclaimed: {pinned} < {before}"
    );

    // Once the old snapshots close, only the newest version of each live key is needed.
    drop(snapshots);
    for round in 6..10 {
        write_round(&store, &mut model, round, keys);
    }
    store.compact().unwrap();
    let mut latest = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut latest, &model, keys);
    drop(latest);
    assert_eq!(total_entries(&store), model.len() as u64);
}

#[test]
fn snapshot_older_than_compaction_still_sees_deleted_and_overwritten_values() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let mut model = Model::new();
    write_round(&store, &mut model, 0, 30);
    let mut old = store.begin(TxnMode::ReadOnly).unwrap();
    let old_model = model.clone();
    for round in 1..5 {
        write_round(&store, &mut model, round, 30);
    }
    store.compact().unwrap();
    expect(&store, &mut old, &old_model, 30);
    // A read-write transaction opened before the compaction still detects later writers.
    let mut writer = store.begin(TxnMode::ReadWrite).unwrap();
    // Round 5 rewrites key 1, so this read becomes stale.
    writer.get(&key(1)).unwrap();
    writer.put(key(1), b"mine".to_vec()).unwrap();
    write_round(&store, &mut model, 5, 30);
    store.compact().unwrap();
    assert!(matches!(writer.commit_self(), Err(Error::TxnConflict)));
}

#[test]
fn dropped_tombstones_stay_dead_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    {
        let store = open(dir.path());
        for round in 0..5 {
            write_round(&store, &mut model, round, 90);
        }
        store.compact().unwrap();
        // Everything sits in one level with no older table: tombstones are gone entirely.
        assert_eq!(total_entries(&store), model.len() as u64);
        store.close().unwrap();
    }
    let store = open(dir.path());
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 90);
}

#[test]
fn interrupted_compaction_never_resurrects_retired_tables() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    let saved: Vec<(PathBuf, Vec<u8>)>;
    let retired: Vec<u64>;
    {
        let store = open(dir.path());
        for round in 0..5 {
            write_round(&store, &mut model, round, 90);
        }
        retired = store.levels.read().unwrap()[0]
            .iter()
            .map(|m| m.id)
            .collect();
        saved = retired
            .iter()
            .map(|id| {
                let path = store.sstable_path_for(*id);
                let bytes = fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect();
        store.compact().unwrap();
        store.close().unwrap();
    }
    // Simulate a crash after the obsolete record was written but before the inputs were
    // removed: the inputs are back on disk next to the outputs that dropped their tombstones.
    for (path, bytes) in &saved {
        fs::write(path, bytes).unwrap();
    }
    compact::write_obsolete_record_for_test(dir.path(), &retired);

    let store = open(dir.path());
    for (path, _) in &saved {
        assert!(!path.exists(), "{path:?} is removed on reopen");
    }
    assert!(!dir.path().join(compact::OBSOLETE_RECORD).exists());
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 90);
}

#[test]
fn compacted_levels_survive_the_container_and_reads_stay_correct() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("db.alopex.d");
    let mut model = Model::new();
    for session in 0..3u32 {
        let store = open(&data_dir);
        for round in 0..4 {
            write_round(&store, &mut model, session * 4 + round, 120);
        }
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        expect(&store, &mut tx, &model, 120);
        drop(tx);
        store.close().unwrap();
        drop(store);
        assert!(root.path().join("db.alopex").exists());
    }
    let store = open(&data_dir);
    let sizes = level_sizes(&store);
    assert_eq!(sizes[0], 0, "levels come back from the manifest: {sizes:?}");
    assert!(sizes[1..].iter().sum::<usize>() > 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 120);
    drop(tx);

    // A read-only session leaves the container byte-identical.
    let before = fs::read(root.path().join("db.alopex")).unwrap();
    store.close().unwrap();
    drop(store);
    let reopened = open(&data_dir);
    reopened.close().unwrap();
    drop(reopened);
    assert_eq!(fs::read(root.path().join("db.alopex")).unwrap(), before);
}

#[test]
fn container_written_without_levels_is_compacted_on_next_write() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("legacy.alopex.d");
    let mut model = Model::new();
    {
        // Emulate an older writer: never compacts, so every table is recorded at level 0.
        let mut config = config();
        config.compaction.l0_compaction_trigger = usize::MAX;
        let store = LsmKV::open_with_config(&data_dir, config).unwrap().0;
        for round in 0..6 {
            write_round(&store, &mut model, round, 60);
        }
        store.close().unwrap();
    }
    let store = open(&data_dir);
    assert_eq!(level_sizes(&store)[0], 6);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 60);
    drop(tx);
    write_round(&store, &mut model, 6, 60);
    store.close().unwrap();
    drop(store);
    let store = open(&data_dir);
    assert_eq!(level_sizes(&store)[0], 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 60);
}

#[test]
fn tombstone_is_kept_while_a_table_outside_the_compaction_may_hold_an_older_value() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let doomed = b"k:0005".to_vec();
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(doomed.clone(), b"old".to_vec()).unwrap();
    tx.commit_self().unwrap();
    store.flush().unwrap();
    // Park the old value in a deeper level, outside the next L0 -> L1 compaction.
    {
        let mut levels = store.levels.write().unwrap();
        let mut table = levels[0].pop().unwrap();
        table.level = 2;
        levels[2].push(table);
    }
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.delete(doomed.clone()).unwrap();
    tx.commit_self().unwrap();
    store.flush().unwrap();
    for round in 0..3 {
        let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
        tx.put(doomed.clone(), format!("r{round}").into_bytes())
            .unwrap();
        tx.delete(doomed.clone()).unwrap();
        tx.put(key(1), format!("r{round}").into_bytes()).unwrap();
        tx.commit_self().unwrap();
        store.flush().unwrap();
    }
    store.compact().unwrap();
    assert_eq!(level_sizes(&store)[0], 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(tx.get(&doomed).unwrap(), None);
    assert!(tx.scan_prefix(b"k:").unwrap().all(|(k, _)| k != doomed));
}

#[test]
fn full_compaction_leaves_one_level_with_only_live_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    {
        let store = open(dir.path());
        // Interleave writes and size-triggered compaction so versions and
        // tombstones end up spread over several levels.
        for round in 0..12 {
            write_round(&store, &mut model, round, 150);
            if round % 3 == 2 {
                store.compact().unwrap();
            }
        }
        // The newest rounds stay in L0 on top of the compacted levels, with
        // their tombstones and the values they shadow below them.
        for round in 12..14 {
            write_round(&store, &mut model, round, 150);
        }
        let before = total_entries(&store);
        assert!(
            before > model.len() as u64,
            "the setup leaves garbage behind: {before} > {}",
            model.len()
        );

        store.compact_all().unwrap();
        let sizes = level_sizes(&store);
        assert_eq!(
            sizes.iter().filter(|count| **count > 0).count(),
            1,
            "everything sits in one level: {sizes:?}"
        );
        assert_eq!(total_entries(&store), model.len() as u64);
        let mut latest = store.begin(TxnMode::ReadOnly).unwrap();
        expect(&store, &mut latest, &model, 150);
        drop(latest);

        // Writes after a full compaction still land and compact normally.
        write_round(&store, &mut model, 14, 150);
        store.compact_all().unwrap();
        assert_eq!(total_entries(&store), model.len() as u64);
        store.close().unwrap();
    }
    let store = open(dir.path());
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut tx, &model, 150);
}

#[test]
fn full_compaction_keeps_values_a_live_snapshot_still_reads() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let mut model = Model::new();
    for round in 0..4 {
        write_round(&store, &mut model, round, 60);
    }
    let mut pinned = store.begin(TxnMode::ReadOnly).unwrap();
    let pinned_model = model.clone();
    for round in 4..8 {
        write_round(&store, &mut model, round, 60);
    }
    store.compact_all().unwrap();
    expect(&store, &mut pinned, &pinned_model, 60);
    let mut latest = store.begin(TxnMode::ReadOnly).unwrap();
    expect(&store, &mut latest, &model, 60);
}
