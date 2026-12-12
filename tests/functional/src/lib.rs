#![cfg(not(target_arch = "wasm32"))]

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[cfg(feature = "sql")]
mod sql;
use alopex_core::lsm::{LsmKV, LsmKVConfig};
use alopex_core::{KVStore, KVTransaction, TxnMode};

pub fn verify_sequential_writes() -> Result<bool> {
    let directory = tempfile::tempdir()?;
    let keys = [b"seq_000000", b"seq_000001", b"seq_000002"];
    {
        let (store, _) = LsmKV::open_with_config(directory.path(), LsmKVConfig::default())?;
        for (index, key) in keys.iter().enumerate() {
            let mut transaction = store.begin(TxnMode::ReadWrite)?;
            transaction.put(key.to_vec(), vec![index as u8; 256])?;
            transaction.commit_self()?;
        }
        store.flush()?;
    }

    let (store, _) = LsmKV::open_with_config(directory.path(), LsmKVConfig::default())?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    for (index, key) in keys.iter().enumerate() {
        if reader.get(&key.to_vec())? != Some(vec![index as u8; 256]) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub fn verify_mixed_operations() -> Result<bool> {
    let store = alopex_core::MemoryKV::new();
    let key = b"item-a".to_vec();
    let other = b"item-b".to_vec();
    let mut writer = store.begin(TxnMode::ReadWrite)?;
    writer.put(key.clone(), vec![1])?;
    writer.put(other.clone(), vec![2])?;
    writer.commit_self()?;

    let mut reader = store.begin(TxnMode::ReadOnly)?;
    if reader.get(&key)? != Some(vec![1]) {
        return Ok(false);
    }
    drop(reader);

    let mut writer = store.begin(TxnMode::ReadWrite)?;
    writer.delete(key.clone())?;
    writer.commit_self()?;

    let mut reader = store.begin(TxnMode::ReadOnly)?;
    let deleted = reader.get(&key)?.is_none();
    let remaining: Vec<_> = reader.scan_prefix(b"item-")?.collect();
    Ok(deleted && remaining == vec![(other, vec![2])])
}

/// Rolling back a failed transaction must leave the key available for retry.
pub fn verify_rollback_retry() -> Result<bool> {
    let store = alopex_core::MemoryKV::new();
    let key = b"retry".to_vec();
    let mut writer = store.begin(TxnMode::ReadWrite)?;
    writer.put(key.clone(), vec![1])?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    if !matches!(
        reader.put(key.clone(), vec![2]),
        Err(alopex_core::Error::TxnReadOnly)
    ) {
        return Ok(false);
    }
    writer.rollback_self()?;
    if reader.get(&key)?.is_some() {
        return Ok(false);
    }
    drop(reader);
    let mut retry = store.begin(TxnMode::ReadWrite)?;
    retry.put(key.clone(), vec![3])?;
    retry.commit_self()?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    Ok(reader.get(&key)? == Some(vec![3]))
}

pub fn verify_uncommitted_visibility() -> Result<bool> {
    let store = alopex_core::MemoryKV::new();
    let key = b"nested".to_vec();
    let mut first = store.begin(TxnMode::ReadWrite)?;
    first.put(key.clone(), vec![1])?;
    let mut second = store.begin(TxnMode::ReadWrite)?;
    if second.get(&key)?.is_some() {
        return Ok(false);
    }
    second.rollback_self()?;
    first.commit_self()?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    Ok(reader.get(&key)? == Some(vec![1]))
}

fn tombstone_reopen() -> Result<bool> {
    let directory = tempfile::tempdir()?;
    let dead = b"removed".to_vec();
    let live = b"retained".to_vec();
    {
        let (store, _) = LsmKV::open_with_config(directory.path(), LsmKVConfig::default())?;
        let mut seed = store.begin(TxnMode::ReadWrite)?;
        seed.put(dead.clone(), vec![1])?;
        seed.put(live.clone(), vec![2])?;
        seed.commit_self()?;
        store.flush()?;
        let mut delete = store.begin(TxnMode::ReadWrite)?;
        delete.delete(dead.clone())?;
        delete.commit_self()?;
    }
    let (store, _) = LsmKV::open_with_config(directory.path(), LsmKVConfig::default())?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    Ok(reader.get(&dead)?.is_none() && reader.get(&live)? == Some(vec![2]))
}

fn same_key_conflict() -> Result<bool> {
    let store = alopex_core::MemoryKV::new();
    let key = b"shared".to_vec();
    let mut first = store.begin(TxnMode::ReadWrite)?;
    let mut second = store.begin(TxnMode::ReadWrite)?;
    first.put(key.clone(), vec![1])?;
    second.put(key.clone(), vec![2])?;
    first.commit_self()?;
    let rejected = matches!(second.commit_self(), Err(alopex_core::Error::TxnConflict));
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    Ok(rejected && reader.get(&key)? == Some(vec![1]))
}

fn two_key_snapshot() -> Result<bool> {
    let store = alopex_core::MemoryKV::new();
    let left = b"left".to_vec();
    let right = b"right".to_vec();
    let write_pair = |value: u8| -> Result<()> {
        let mut writer = store.begin(TxnMode::ReadWrite)?;
        writer.put(left.clone(), vec![value])?;
        writer.put(right.clone(), vec![value])?;
        writer.commit_self()?;
        Ok(())
    };
    write_pair(1)?;
    let mut snapshot = store.begin(TxnMode::ReadOnly)?;
    let before = snapshot.get(&left)?;
    write_pair(2)?;
    let after = snapshot.get(&right)?;
    let mut fresh = store.begin(TxnMode::ReadOnly)?;
    Ok(before == Some(vec![1])
        && after == Some(vec![1])
        && fresh.get(&left)? == Some(vec![2])
        && fresh.get(&right)? == Some(vec![2]))
}

fn partial_wal_reopen() -> Result<bool> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("fixture.wal");
    let first = b"first".to_vec();
    let torn = b"torn".to_vec();
    let next = b"next".to_vec();
    {
        let store = alopex_core::MemoryKV::open(&path)?;
        for key in [&first, &torn] {
            let mut txn = store.begin(TxnMode::ReadWrite)?;
            txn.put(key.clone(), vec![1])?;
            txn.commit_self()?;
        }
    }
    let file = std::fs::OpenOptions::new().write(true).open(&path)?;
    file.set_len(file.metadata()?.len().checked_sub(1).ok_or("empty WAL")?)?;
    drop(file);
    {
        let store = alopex_core::MemoryKV::open(&path)?;
        let mut txn = store.begin(TxnMode::ReadWrite)?;
        if txn.get(&first)? != Some(vec![1]) || txn.get(&torn)?.is_some() {
            return Ok(false);
        }
        txn.put(next.clone(), vec![2])?;
        txn.commit_self()?;
    }
    let store = alopex_core::MemoryKV::open(&path)?;
    let mut txn = store.begin(TxnMode::ReadOnly)?;
    Ok(txn.get(&first)? == Some(vec![1])
        && txn.get(&torn)?.is_none()
        && txn.get(&next)? == Some(vec![2]))
}

fn wal_prefix_boundaries() -> Result<bool> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("source.wal");
    let pairs = [(b"a", b"b"), (b"c", b"d"), (b"e", b"f")];
    let mut ends = Vec::new();
    {
        let store = alopex_core::MemoryKV::open(&path)?;
        for (left, right) in pairs {
            let mut txn = store.begin(TxnMode::ReadWrite)?;
            txn.put(left.to_vec(), vec![1])?;
            txn.put(right.to_vec(), vec![2])?;
            txn.commit_self()?;
            ends.push(usize::try_from(std::fs::metadata(&path)?.len())?);
        }
    }
    let bytes = std::fs::read(&path)?;
    let fixture = directory.path().join("damaged.wal");
    let first = [(b"a".to_vec(), vec![1]), (b"b".to_vec(), vec![2])];
    let first_two = [
        first[0].clone(),
        first[1].clone(),
        (b"c".to_vec(), vec![1]),
        (b"d".to_vec(), vec![2]),
    ];
    let check = |image: &[u8], expected: &[(Vec<u8>, Vec<u8>)]| -> Result<bool> {
        std::fs::write(&fixture, image)?;
        let store = alopex_core::MemoryKV::open(&fixture)?;
        let mut reader = store.begin(TxnMode::ReadOnly)?;
        let rows: Vec<_> = reader.scan_prefix(b"")?.collect();
        Ok(rows == expected)
    };
    for (cut, expected) in [
        (ends[0] + 2, first.as_slice()),
        (ends[1] - 1, first.as_slice()),
        (ends[1] + 2, first_two.as_slice()),
        (ends[2] - 1, first_two.as_slice()),
    ] {
        if !check(&bytes[..cut], expected)? {
            return Ok(false);
        }
    }
    // Walk the final transaction's length-prefixed frames to its commit.
    let mut offset = ends[1];
    loop {
        let header = bytes
            .get(offset..offset + 8)
            .ok_or("invalid fixture header")?;
        let next = offset + 8 + u32::from_le_bytes(header[..4].try_into()?) as usize;
        if next == bytes.len() {
            break;
        }
        offset = next;
    }
    let mut bad_crc = bytes;
    bad_crc[offset + 4] ^= 1;
    check(&bad_crc, &first_two)
}

#[cfg(feature = "io-fault")]
fn transient_wal_retry() -> Result<bool> {
    use alopex_core::{IoHooks, MemoryKV};
    use std::io::{Error, ErrorKind};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct FailOnce(AtomicBool);
    impl IoHooks for FailOnce {
        fn before_wal_write(&self, _: &[u8]) -> std::io::Result<()> {
            if self.0.swap(false, Ordering::SeqCst) {
                return Err(Error::from(ErrorKind::WouldBlock));
            }
            Ok(())
        }
    }

    let directory = tempfile::tempdir()?;
    let path = directory.path().join("fixture.wal");
    let key = b"retry".to_vec();
    let failed_only = b"failed-only".to_vec();
    {
        let store = MemoryKV::open_with_io_hooks(&path, Arc::new(FailOnce(AtomicBool::new(true))))?;
        let mut txn = store.begin(TxnMode::ReadWrite)?;
        txn.put(key.clone(), vec![1])?;
        txn.put(failed_only.clone(), vec![1])?;
        if !matches!(txn.commit_self(), Err(alopex_core::Error::Io(e)) if e.kind() == ErrorKind::WouldBlock)
        {
            return Ok(false);
        }
        let mut retry = store.begin(TxnMode::ReadWrite)?;
        if retry.get(&key)?.is_some() || retry.get(&failed_only)?.is_some() {
            return Ok(false);
        }
        retry.put(key.clone(), vec![2])?;
        retry.commit_self()?;
    }
    let store = MemoryKV::open(&path)?;
    let mut reader = store.begin(TxnMode::ReadOnly)?;
    Ok(reader.get(&key)? == Some(vec![2]) && reader.get(&failed_only)?.is_none())
}

/// The case registry holds operations only. Each executable owns its reporting.
pub type Scenario = (&'static str, fn() -> Result<bool>);
pub const CASES: &[Scenario] = &[
    #[cfg(feature = "io-fault")]
    ("transient-wal-retry", transient_wal_retry),
    ("sequential-reopen", verify_sequential_writes),
    ("tombstone-reopen", tombstone_reopen),
    ("wal-prefix-boundaries", wal_prefix_boundaries),
    ("partial-wal-reopen", partial_wal_reopen),
    ("two-key-snapshot", two_key_snapshot),
    ("same-key-conflict", same_key_conflict),
    ("mixed-point", verify_mixed_operations),
    ("rollback-retry", verify_rollback_retry),
    ("uncommitted-visibility", verify_uncommitted_visibility),
    #[cfg(feature = "sql")]
    ("sql-insert-after-drop", sql::insert_after_drop),
    #[cfg(feature = "sql")]
    ("sql-truncate-snapshot", sql::truncate_snapshot),
    #[cfg(feature = "sql")]
    ("sql-alter-between-inserts", sql::alter_between_inserts),
    #[cfg(feature = "sql")]
    ("sql-cross-model-reopen", sql::cross_model_reopen),
    #[cfg(feature = "sql")]
    ("sql-cross-model-commit", sql::cross_model_commit),
    #[cfg(feature = "sql")]
    ("sql-cross-model-rollback", sql::cross_model_rollback),
    #[cfg(feature = "sql")]
    ("sql-recreate-table", sql::recreate_table),
    #[cfg(feature = "sql")]
    ("sql-missing-table", sql::missing_table),
    #[cfg(feature = "sql")]
    ("sql-type-mismatch", sql::type_mismatch),
    #[cfg(feature = "sql")]
    ("sql-duplicate-key", sql::duplicate_key),
    #[cfg(feature = "sql")]
    ("sql-not-null", sql::not_null),
    #[cfg(feature = "sql")]
    ("sql-foreign-key", sql::foreign_key),
    #[cfg(feature = "sql")]
    ("sql-syntax-recovery", sql::syntax_recovery),
    #[cfg(feature = "sql")]
    ("sql-mixed-error-crud", sql::mixed_error_crud),
];
