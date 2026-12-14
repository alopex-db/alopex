//! Tiny native contracts for the files published before WAL reclamation.
use super::*;
use crate::storage::format::{
    AlopexFileReader, AlopexFileWriter, FileFlags, FileReader, FileSource, FileVersion, SectionType,
};

fn config() -> LsmKVConfig {
    LsmKVConfig {
        wal: WalConfig {
            segment_size: 4096,
            max_segments: 1,
            sync_mode: SyncMode::EveryWrite,
        },
        checkpoint: CheckpointConfig {
            auto_checkpoint: false,
            ..Default::default()
        },
        converge: ConvergePolicy::Never,
        prune_sidecar_on_drop: false,
        ..Default::default()
    }
}

#[test]
fn nested_ancestors_support_commit_prune_and_rehydrate() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("新規/child/db.alopex.d");
    let cfg = LsmKVConfig {
        converge: ConvergePolicy::SidecarOnly,
        prune_sidecar_on_drop: true,
        ..config()
    };
    let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
    tx.commit_self().unwrap();
    drop(store);
    assert!(
        !data.exists(),
        "successful prune leaves only the container and lock"
    );
    let (store, recovery) = LsmKV::open_with_config(&data, cfg).unwrap();
    assert_eq!(recovery.entries_recovered, 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn dead_sidecar_cleanup_failure_is_reported_without_removing_file() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("dead");
    fs::write(&data, b"k").unwrap();
    assert!(container::discard_dead_sidecar(&data).is_err());
    assert_eq!(fs::read(&data).unwrap(), b"k");
}

#[cfg(windows)]
#[test]
fn windows_prune_sharing_failure_retains_live_wal_and_sst() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("sidecar");
    fs::create_dir_all(data.join("sst")).unwrap();
    let wal = data.join(container::SIDECAR_WAL_FILE);
    fs::write(&wal, b"w").unwrap();
    fs::write(data.join("sst/keep"), b"s").unwrap();
    let held = fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(&wal)
        .unwrap();
    assert!(container::prune_sidecar(&data).is_err());
    assert!(container::sidecar_is_live(&data));
    assert_eq!(fs::read(&wal).unwrap(), b"w");
    assert_eq!(fs::read(data.join("sst/keep")).unwrap(), b"s");
    assert!(!data.join("lsm.wal.pruned").exists());
    drop(held);
    container::prune_sidecar(&data).unwrap();
    assert!(!data.exists());
}

#[cfg(windows)]
#[test]
fn windows_prune_does_not_overwrite_stale_retired_wal() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("sidecar");
    fs::create_dir(&data).unwrap();
    fs::write(data.join(container::SIDECAR_WAL_FILE), b"w").unwrap();
    fs::write(data.join("lsm.wal.pruned"), b"s").unwrap();
    assert!(container::prune_sidecar(&data).is_err());
    assert!(container::sidecar_is_live(&data));
    assert_eq!(fs::read(data.join("lsm.wal.pruned")).unwrap(), b"s");
    assert_eq!(
        fs::read(data.join(container::SIDECAR_WAL_FILE)).unwrap(),
        b"w"
    );
}

#[cfg(windows)]
#[test]
fn windows_interrupted_prune_rejects_open_until_debris_can_be_removed() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("db.alopex.d");
    let cfg = LsmKVConfig {
        converge: ConvergePolicy::SidecarOnly,
        ..config()
    };
    let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
    tx.commit_self().unwrap();
    store.converge().unwrap();
    drop(store);
    let sst = fs::read_dir(data.join("sst"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let held = fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(sst)
        .unwrap();
    assert!(container::prune_sidecar(&data).is_err());
    assert!(!container::sidecar_is_live(&data));
    assert!(data.join("lsm.wal.pruned").exists());
    assert!(LsmKV::open_with_config(&data, cfg.clone()).is_err());
    assert!(
        !container::sidecar_is_live(&data),
        "failed cleanup must not publish a WAL"
    );
    drop(held);
    let (store, recovery) = LsmKV::open_with_config(&data, cfg).unwrap();
    assert_eq!(recovery.entries_recovered, 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
}

fn write_container(
    path: &Path,
    bytes: &[u8],
) -> std::result::Result<(), crate::storage::format::FormatError> {
    let mut writer = AlopexFileWriter::new(path.to_path_buf(), FileVersion::CURRENT, FileFlags(0))?;
    writer.add_section(SectionType::Metadata, bytes, false)?;
    writer.finalize()
}

#[test]
fn checkpoint_prepublication_failure_keeps_previous_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.meta");
    let old = CheckpointMeta::new(1, 2);
    let new = CheckpointMeta::new(3, 4);
    save_checkpoint_meta(&path, &old).unwrap();
    checkpoint::FAIL_CHECKPOINT_STAGE.set(2);
    let failed = save_checkpoint_meta(&path, &new);
    checkpoint::FAIL_CHECKPOINT_STAGE.set(0);
    assert!(failed.is_err());
    assert_eq!(load_checkpoint_meta(&path).unwrap(), Some(old));
    save_checkpoint_meta(&path, &new).unwrap();
    assert_eq!(load_checkpoint_meta(&path).unwrap(), Some(new));
    assert!(!path.with_extension("tmp").exists());
}

#[test]
fn checkpoint_publishes_sst_before_reopen_without_wal_records() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config();
    let (store, _) = LsmKV::open_with_config(dir.path(), cfg.clone()).unwrap();
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
    tx.commit_self().unwrap();
    store.checkpoint().unwrap();
    assert_eq!(fs::read_dir(dir.path().join("sst")).unwrap().count(), 1);
    drop(store);
    // Reopen must obtain the row from the published SST, not a WAL replay.
    let (store, recovery) = LsmKV::open_with_config(dir.path(), cfg).unwrap();
    assert_eq!(recovery.entries_recovered, 0);
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn container_replacement_reopens_complete_new_contents() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("状態.alopex");
    write_container(&path, b"old").unwrap();
    write_container(&path, b"new").unwrap();
    assert!(!path.with_extension("alopex.tmp").exists());
    let reader = AlopexFileReader::open(FileSource::Path(path)).unwrap();
    reader.validate_section(0).unwrap();
    assert_eq!(reader.read_section(0).unwrap(), b"new");
}

#[test]
fn container_rehydrate_publishes_sst_before_wal_marker() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.alopex.d");
    let cfg = LsmKVConfig {
        converge: ConvergePolicy::SidecarOnly,
        ..config()
    };
    let (store, _) = LsmKV::open_with_config(&source, cfg.clone()).unwrap();
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(b"k".to_vec(), b"v".to_vec()).unwrap();
    tx.commit_self().unwrap();
    store.converge().unwrap();
    drop(store);
    let path = dir.path().join("source.alopex");
    let restored = dir.path().join("restored");
    let outcome = container::rehydrate(&path, &restored, &cfg.wal).unwrap();
    assert_eq!(outcome.tables_restored, 1);
    #[cfg(not(unix))]
    {
        assert_eq!(fs::read_dir(restored.join("sst")).unwrap().count(), 1);
        let (store, recovery) = LsmKV::open_with_config(&restored, cfg).unwrap();
        assert_eq!(recovery.entries_recovered, 0);
        let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
        assert_eq!(tx.get(&b"k".to_vec()).unwrap(), Some(b"v".to_vec()));
    }
    // Unix restores in place: the table list (the old-reader fence) is published before the WAL
    // marker, and no table bytes are copied out of the container.
    #[cfg(unix)]
    {
        assert!(fs::metadata(restored.join("sst")).unwrap().is_file());
        assert_eq!(
            fs::read_dir(restored.join(container::SIDECAR_TABLES_DIR))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(outcome.embedded.len(), 1);
        assert!(restored.join(container::SIDECAR_WAL_FILE).exists());
    }
}

/// Config for a store that converges into `X.alopex` and prunes its sidecar on close.
#[cfg(unix)]
fn in_place_config() -> LsmKVConfig {
    LsmKVConfig {
        converge: ConvergePolicy::SidecarOnly,
        prune_sidecar_on_drop: true,
        ..config()
    }
}

#[cfg(unix)]
fn put(store: &LsmKV, key: &[u8], value: &[u8]) {
    let mut tx = store.begin(TxnMode::ReadWrite).unwrap();
    tx.put(key.to_vec(), value.to_vec()).unwrap();
    tx.commit_self().unwrap();
}

#[cfg(unix)]
fn get(store: &LsmKV, key: &[u8]) -> Option<Vec<u8>> {
    let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
    tx.get(&key.to_vec()).unwrap()
}

#[cfg(unix)]
#[test]
fn in_place_restore_reads_container_and_converges_new_tables() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("db.alopex.d");
    let cfg = in_place_config();
    {
        let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
        put(&store, b"a", b"1");
        store.flush().unwrap();
        put(&store, b"b", b"2");
        store.flush().unwrap();
    }
    assert!(!data.exists(), "close prunes the sidecar");
    {
        let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
        assert!(fs::metadata(data.join("sst")).unwrap().is_file());
        assert_eq!(get(&store, b"a"), Some(b"1".to_vec()));
        assert_eq!(get(&store, b"b"), Some(b"2".to_vec()));
        let scanned: Vec<_> = {
            let mut tx = store.begin(TxnMode::ReadOnly).unwrap();
            tx.scan_prefix(b"").unwrap().map(|(k, _)| k).collect()
        };
        assert_eq!(scanned, vec![b"a".to_vec(), b"b".to_vec()]);
        // New tables go to `tables/` with ids above the embedded ones, and overwrite older ones.
        put(&store, b"a", b"3");
        put(&store, b"c", b"4");
        store.flush().unwrap();
        assert_eq!(
            fs::read_dir(data.join(container::SIDECAR_TABLES_DIR))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(get(&store, b"a"), Some(b"3".to_vec()));
    }
    // The converge on close copied embedded and new tables into the replacement container.
    let (store, _) = LsmKV::open_with_config(&data, cfg).unwrap();
    assert_eq!(get(&store, b"a"), Some(b"3".to_vec()));
    assert_eq!(get(&store, b"b"), Some(b"2".to_vec()));
    assert_eq!(get(&store, b"c"), Some(b"4".to_vec()));
}

#[cfg(unix)]
#[test]
fn live_in_place_sidecar_reattaches_container_tables_after_crash() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("db.alopex.d");
    let cfg = in_place_config();
    {
        let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
        put(&store, b"a", b"1");
        store.flush().unwrap();
    }
    // Copy the files of a running in-place store: this is what a crash leaves behind.
    let crashed = dir.path().join("crashed.alopex.d");
    {
        let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
        put(&store, b"b", b"2");
        store.flush().unwrap();
        put(&store, b"c", b"3");
        fs::copy(
            dir.path().join("db.alopex"),
            dir.path().join("crashed.alopex"),
        )
        .unwrap();
        fs::create_dir_all(crashed.join(container::SIDECAR_TABLES_DIR)).unwrap();
        for name in [container::SIDECAR_SST_DIR, "lsm.wal", "checkpoint.meta"] {
            if data.join(name).exists() {
                fs::copy(data.join(name), crashed.join(name)).unwrap();
            }
        }
        for entry in fs::read_dir(data.join(container::SIDECAR_TABLES_DIR)).unwrap() {
            let entry = entry.unwrap();
            fs::copy(
                entry.path(),
                crashed
                    .join(container::SIDECAR_TABLES_DIR)
                    .join(entry.file_name()),
            )
            .unwrap();
        }
    }
    // A container that no longer holds a listed table is refused, never opened with a gap.
    let lost = dir.path().join("lost.alopex.d");
    fs::create_dir_all(&lost).unwrap();
    for name in [container::SIDECAR_SST_DIR, "lsm.wal", "checkpoint.meta"] {
        assert!(crashed.join(name).exists(), "{name}");
        fs::copy(crashed.join(name), lost.join(name)).unwrap();
    }

    let (store, _) = LsmKV::open_with_config(&crashed, cfg.clone()).unwrap();
    assert_eq!(get(&store, b"a"), Some(b"1".to_vec()));
    assert_eq!(get(&store, b"b"), Some(b"2".to_vec()));
    assert_eq!(get(&store, b"c"), Some(b"3".to_vec()));
    drop(store);

    let empty = dir.path().join("empty.alopex.d");
    drop(LsmKV::open_with_config(&empty, cfg.clone()).unwrap());
    assert!(dir.path().join("empty.alopex").exists());
    fs::copy(
        dir.path().join("empty.alopex"),
        dir.path().join("lost.alopex"),
    )
    .unwrap();
    assert!(LsmKV::open_with_config(&lost, cfg).is_err());
}

/// An older binary expects `sst` to be a directory; finding a file there makes its open fail
/// instead of loading the sidecar without the tables that stay in the container.
#[cfg(unix)]
#[test]
fn in_place_sidecar_table_list_blocks_directory_readers() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("db.alopex.d");
    let cfg = in_place_config();
    {
        let (store, _) = LsmKV::open_with_config(&data, cfg.clone()).unwrap();
        put(&store, b"a", b"1");
        store.flush().unwrap();
    }
    let (_store, _) = LsmKV::open_with_config(&data, cfg).unwrap();
    assert!(fs::read_dir(data.join(container::SIDECAR_SST_DIR)).is_err());
    assert!(fs::create_dir_all(data.join(container::SIDECAR_SST_DIR)).is_err());
}

#[cfg(windows)]
#[test]
fn windows_checkpoint_sharing_failure_preserves_old_metadata() {
    use std::os::windows::fs::OpenOptionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("checkpoint.meta");
    let old = CheckpointMeta::new(1, 2);
    let new = CheckpointMeta::new(3, 4);
    save_checkpoint_meta(&path, &old).unwrap();
    let held = fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&path)
        .unwrap();
    assert!(save_checkpoint_meta(&path, &new).is_err());
    drop(held);
    assert_eq!(load_checkpoint_meta(&path).unwrap(), Some(old));
    save_checkpoint_meta(&path, &new).unwrap();
    assert_eq!(load_checkpoint_meta(&path).unwrap(), Some(new));
}

#[cfg(windows)]
#[test]
fn windows_container_sharing_failure_preserves_old_bytes() {
    use std::os::windows::fs::OpenOptionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.alopex");
    write_container(&path, b"old").unwrap();
    let old = fs::read(&path).unwrap();
    let held = fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&path)
        .unwrap();
    assert!(write_container(&path, b"new").is_err());
    drop(held);
    assert_eq!(fs::read(&path).unwrap(), old);
    write_container(&path, b"new").unwrap();
    let reader = AlopexFileReader::open(FileSource::Path(path)).unwrap();
    assert_eq!(reader.read_section(0).unwrap(), b"new");
}

#[cfg(windows)]
#[test]
fn windows_public_lsm_overflow_rejects_invalid_budgets_before_touching_storage() {
    use wal::{operations::OperationLimits, spool::SpoolLimits};
    let dir = tempfile::tempdir().unwrap();
    let options = overflow::LsmOverflowConfig::new(
        SpoolLimits::new(512, 4096, 7).unwrap(),
        OperationLimits::new(512, 8, 64).unwrap(),
        16384,
        0,
        4096,
    );
    let missing = dir.path().join("missing/child");
    assert!(matches!(
        LsmKV::open_with_overflow(&missing, config(), options),
        Err(Error::InvalidFormat(_))
    ));
    assert!(!dir.path().join("missing").exists());
    let existing = dir.path().join("existing");
    fs::create_dir(&existing).unwrap();
    fs::write(existing.join("lsm.wal"), b"old").unwrap();
    assert!(matches!(
        LsmKV::open_with_overflow(&existing, config(), options),
        Err(Error::InvalidFormat(_))
    ));
    assert_eq!(fs::read(existing.join("lsm.wal")).unwrap(), b"old");
    assert_eq!(fs::read_dir(existing).unwrap().count(), 1);
}
