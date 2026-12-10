//! Generic external-sort spill primitives.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

use crate::sql::stream::MemoryPolicy;
use crate::{Error, Result};

type KeyDecoder<K> = dyn Fn(&[u8]) -> Result<K>;
type RowDecoder<T> = dyn Fn(u64, &[u8]) -> Result<T>;
type KeyComparator<K> = dyn Fn(&K, &K) -> Ordering;
type RowId<T> = dyn Fn(&T) -> u64;

static SPILL_COUNTER: AtomicU64 = AtomicU64::new(0);

/// One-shot real filesystem fault for spill integration tests.
#[cfg(feature = "test-utils")]
#[derive(Clone, Copy)]
pub enum SpillIoFault {
    /// Create the run below a missing parent, exercising the actual open error.
    Create,
    /// Reopen a newly created run read-only so its actual write fails.
    Write,
    /// Remove a completed run before its actual reader reopens it.
    Reopen,
    /// Truncate a run before its actual reader opens it.
    Read,
}

#[cfg(feature = "test-utils")]
thread_local! {
    static SPILL_FILE_FAULT: std::cell::Cell<Option<(&'static str, SpillIoFault)>> = const { std::cell::Cell::new(None) };
    static SPILL_IO_FAULT: std::cell::Cell<Option<SpillIoFault>> = const { std::cell::Cell::new(None) };
}

/// Set or clear the current thread's one-shot spill fault.
#[cfg(feature = "test-utils")]
pub fn set_spill_io_fault(fault: Option<SpillIoFault>) {
    SPILL_FILE_FAULT.with(|slot| slot.set(None));
    SPILL_IO_FAULT.with(|slot| slot.set(fault));
}

/// Arm a one-shot create or write fault for a specific spill filename prefix.
#[cfg(feature = "test-utils")]
pub fn set_spill_file_fault(prefix: &'static str, fault: SpillIoFault) {
    SPILL_FILE_FAULT.with(|slot| slot.set(Some((prefix, fault))));
}

/// Write one sorted spill run to disk and clear the in-memory entries.
pub fn spill_run<T, K, C, R, EK, ER>(
    entries: &mut Vec<(T, K)>,
    policy: &MemoryPolicy,
    prefix: &str,
    mut compare_keys: C,
    row_id: R,
    encode_key: EK,
    encode_row: ER,
) -> Result<PathBuf>
where
    C: FnMut(&K, &K) -> Ordering,
    R: Fn(&T) -> u64,
    EK: Fn(&K) -> Vec<u8>,
    ER: Fn(&T) -> Vec<u8>,
{
    let directory = policy.spill_directory().ok_or_else(|| Error::SpillFailed {
        reason: "sort spill: spill directory not configured".into(),
    })?;
    let (path, bytes_written) = write_spill_file(directory, prefix, |writer| {
        entries.sort_by(|a, b| compare_keys(&a.1, &b.1));

        let mut bytes_written = 0u64;
        for (row, keys) in entries.iter() {
            let key_bytes = encode_key(keys);
            let row_bytes = encode_row(row);
            let key_len = u32::try_from(key_bytes.len()).map_err(|_| Error::SpillFailed {
                reason: "sort spill: sort key size exceeds u32::MAX".into(),
            })?;
            let row_len = u32::try_from(row_bytes.len()).map_err(|_| Error::SpillFailed {
                reason: "sort spill: row size exceeds u32::MAX".into(),
            })?;

            writer
                .write_all(&row_id(row).to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&key_len.to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&row_len.to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&key_bytes)
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&row_bytes)
                .map_err(|err| spill_io_error("sort spill", err))?;
            bytes_written = bytes_written
                .saturating_add(8)
                .saturating_add(4)
                .saturating_add(4)
                .saturating_add(key_bytes.len() as u64)
                .saturating_add(row_bytes.len() as u64);
        }

        Ok(bytes_written)
    })?;
    policy.record_spill(bytes_written, 1);
    entries.clear();

    Ok(path)
}

/// Write an already-sorted stream of `(T, K)` entries directly to a spill run file without
/// buffering the full run in memory.
pub fn write_sorted_spill_run<T, K, R, EK, ER, I>(
    entries: I,
    policy: &MemoryPolicy,
    prefix: &str,
    row_id: R,
    encode_key: EK,
    encode_row: ER,
) -> Result<(PathBuf, u64)>
where
    I: Iterator<Item = Result<(T, K)>>,
    R: Fn(&T) -> u64,
    EK: Fn(&K) -> Vec<u8>,
    ER: Fn(&T) -> Vec<u8>,
{
    let directory = policy.spill_directory().ok_or_else(|| Error::SpillFailed {
        reason: "sort spill: spill directory not configured".into(),
    })?;
    let mut count = 0u64;
    let (path, bytes_written) = write_spill_file(directory, prefix, |writer| {
        let mut bytes_written = 0u64;
        for item in entries {
            let (row, keys) = item?;
            let key_bytes = encode_key(&keys);
            let row_bytes = encode_row(&row);
            let key_len = u32::try_from(key_bytes.len()).map_err(|_| Error::SpillFailed {
                reason: "sort spill: sort key size exceeds u32::MAX".into(),
            })?;
            let row_len = u32::try_from(row_bytes.len()).map_err(|_| Error::SpillFailed {
                reason: "sort spill: row size exceeds u32::MAX".into(),
            })?;

            writer
                .write_all(&row_id(&row).to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&key_len.to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&row_len.to_le_bytes())
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&key_bytes)
                .map_err(|err| spill_io_error("sort spill", err))?;
            writer
                .write_all(&row_bytes)
                .map_err(|err| spill_io_error("sort spill", err))?;
            bytes_written = bytes_written
                .saturating_add(8)
                .saturating_add(4)
                .saturating_add(4)
                .saturating_add(key_bytes.len() as u64)
                .saturating_add(row_bytes.len() as u64);
            count = count.saturating_add(1);
        }
        Ok(bytes_written)
    })?;
    policy.record_spill(bytes_written, 1);
    Ok((path, count))
}

// Own a newly created run until all writes and flush succeed.
struct PendingSpillFile(Option<PathBuf>);

impl Drop for PendingSpillFile {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_file(path);
        }
    }
}

fn write_spill_file<F>(directory: &Path, prefix: &str, write: F) -> Result<(PathBuf, u64)>
where
    F: FnOnce(&mut BufWriter<File>) -> Result<u64>,
{
    ensure_spill_dir(directory)?;
    let (path, file) = create_spill_file(directory, prefix)?;
    let mut pending = PendingSpillFile(Some(path));
    // Declare the writer after the guard so it closes before unlink on errors.
    let mut writer = BufWriter::new(file);
    let bytes = write(&mut writer)?;
    writer
        .flush()
        .map_err(|err| spill_io_error("sort spill", err))?;
    drop(writer);
    Ok((pending.0.take().expect("pending run is owned"), bytes))
}

/// Ensure the spill directory exists.
pub fn ensure_spill_dir(directory: &Path) -> Result<()> {
    fs::create_dir_all(directory).map_err(|err| spill_io_error("sort spill", err))?;
    Ok(())
}

/// Create a unique spill file in `directory` using `prefix`.
pub fn create_spill_file(directory: &Path, prefix: &str) -> Result<(PathBuf, File)> {
    #[cfg(feature = "test-utils")]
    SPILL_FILE_FAULT.with(|slot| {
        if let Some((_, fault)) = slot.get().filter(|(target, _)| *target == prefix) {
            set_spill_io_fault(Some(fault));
        }
    });
    for _ in 0..16 {
        let counter = SPILL_COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = directory.join(format!("{prefix}-{timestamp}-{counter}.bin"));
        #[cfg(feature = "test-utils")]
        let path = if SPILL_IO_FAULT.with(|slot| matches!(slot.get(), Some(SpillIoFault::Create))) {
            set_spill_io_fault(None);
            path.join("run")
        } else {
            path
        };
        match OpenOptions::new().create_new(true).write(true).open(&path) {
            Ok(file) => {
                #[cfg(feature = "test-utils")]
                if SPILL_IO_FAULT.with(|slot| matches!(slot.get(), Some(SpillIoFault::Write))) {
                    set_spill_io_fault(None);
                    drop(file);
                    let mut pending = PendingSpillFile(Some(path));
                    let readonly = File::open(pending.0.as_ref().unwrap())
                        .map_err(|err| spill_io_error("open test spill read-only", err))?;
                    return Ok((pending.0.take().unwrap(), readonly));
                }
                return Ok((path, file));
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(spill_io_error("sort spill", err)),
        }
    }
    Err(Error::SpillFailed {
        reason: "sort spill: failed to allocate spill file".into(),
    })
}

/// Convert a spill I/O failure into the stable core spill error variant.
pub fn spill_io_error(operation: &str, err: impl std::fmt::Display) -> Error {
    Error::SpillFailed {
        reason: format!("{operation}: {err}"),
    }
}

/// One decoded entry from a spill run.
pub struct SpillEntry<T, K> {
    /// Decoded row payload.
    pub row: T,
    /// Decoded sort key payload.
    pub keys: K,
}

/// Reader for one spill run file.
pub struct SpillRunReader<T, K> {
    path: PathBuf,
    reader: BufReader<File>,
    decode_key: Arc<KeyDecoder<K>>,
    decode_row: Arc<RowDecoder<T>>,
}

impl<T, K> SpillRunReader<T, K> {
    /// Open a spill run and configure decoders for key and row payloads.
    pub fn open<DK, DR>(path: PathBuf, decode_key: DK, decode_row: DR) -> Result<Self>
    where
        DK: Fn(&[u8]) -> Result<K> + 'static,
        DR: Fn(u64, &[u8]) -> Result<T> + 'static,
    {
        Self::open_with_decoders(path, Arc::new(decode_key), Arc::new(decode_row))
    }

    fn open_with_decoders(
        path: PathBuf,
        decode_key: Arc<KeyDecoder<K>>,
        decode_row: Arc<RowDecoder<T>>,
    ) -> Result<Self> {
        #[cfg(feature = "test-utils")]
        if SPILL_IO_FAULT.with(|slot| matches!(slot.get(), Some(SpillIoFault::Read))) {
            set_spill_io_fault(None);
            OpenOptions::new()
                .write(true)
                .open(&path)
                .and_then(|file| file.set_len(8))
                .map_err(|err| spill_io_error("sort spill", err))?;
        }
        #[cfg(feature = "test-utils")]
        if SPILL_IO_FAULT.with(|slot| matches!(slot.get(), Some(SpillIoFault::Reopen))) {
            set_spill_io_fault(None);
            fs::remove_file(&path).map_err(|err| spill_io_error("sort spill", err))?;
        }
        let file = File::open(&path).map_err(|err| spill_io_error("sort spill", err))?;
        Ok(Self {
            path,
            reader: BufReader::new(file),
            decode_key,
            decode_row,
        })
    }

    /// Read the next spill entry, or `None` at end of run.
    pub fn next_entry(&mut self) -> Result<Option<SpillEntry<T, K>>> {
        let mut row_id_buf = [0u8; 8];
        loop {
            match self.reader.read(&mut row_id_buf[..1]) {
                Ok(0) => return Ok(None),
                Ok(_) => break,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(spill_io_error("sort spill", err)),
            }
        }
        self.reader
            .read_exact(&mut row_id_buf[1..])
            .map_err(|err| spill_io_error("sort spill", err))?;
        let row_id = u64::from_le_bytes(row_id_buf);
        let key_len = self.read_u32()?;
        let row_len = self.read_u32()?;

        let mut key_bytes = vec![0u8; key_len as usize];
        self.reader
            .read_exact(&mut key_bytes)
            .map_err(|err| spill_io_error("sort spill", err))?;
        let mut row_bytes = vec![0u8; row_len as usize];
        self.reader
            .read_exact(&mut row_bytes)
            .map_err(|err| spill_io_error("sort spill", err))?;

        let keys = (self.decode_key)(&key_bytes)?;
        let row = (self.decode_row)(row_id, &row_bytes)?;

        Ok(Some(SpillEntry { row, keys }))
    }

    fn read_u32(&mut self) -> Result<u32> {
        let mut buf = [0u8; 4];
        self.reader
            .read_exact(&mut buf)
            .map_err(|err| spill_io_error("sort spill", err))?;
        Ok(u32::from_le_bytes(buf))
    }
}

impl<T, K> Drop for SpillRunReader<T, K> {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// K-way merge iterator over sorted spill run files.
pub struct SpillMergeIterator<T, K> {
    compare: Arc<KeyComparator<K>>,
    row_id: Arc<RowId<T>>,
    readers: Vec<SpillRunReader<T, K>>,
    heap: BinaryHeap<SpillHeapItem<T, K>>,
}

impl<T, K> SpillMergeIterator<T, K> {
    /// Open spill runs and initialize the merge heap.
    pub fn new<C, R, DK, DR>(
        runs: Vec<PathBuf>,
        compare_keys: C,
        row_id: R,
        decode_key: DK,
        decode_row: DR,
    ) -> Result<Self>
    where
        C: Fn(&K, &K) -> Ordering + 'static,
        R: Fn(&T) -> u64 + 'static,
        DK: Fn(&[u8]) -> Result<K> + 'static,
        DR: Fn(u64, &[u8]) -> Result<T> + 'static,
    {
        let compare: Arc<KeyComparator<K>> = Arc::new(compare_keys);
        let row_id: Arc<RowId<T>> = Arc::new(row_id);
        let decode_key: Arc<KeyDecoder<K>> = Arc::new(decode_key);
        let decode_row: Arc<RowDecoder<T>> = Arc::new(decode_row);
        struct RemainingRunsCleanup(VecDeque<PathBuf>);
        impl Drop for RemainingRunsCleanup {
            fn drop(&mut self) {
                for path in self.0.drain(..) {
                    let _ = fs::remove_file(path);
                }
            }
        }

        let mut remaining = RemainingRunsCleanup(runs.into_iter().collect());
        let total_runs = remaining.0.len();
        let mut readers = Vec::with_capacity(total_runs);
        let mut heap = BinaryHeap::new();

        for idx in 0..total_runs {
            let path = remaining
                .0
                .front()
                .expect("remaining run list matches loop length")
                .clone();
            let mut reader = SpillRunReader::open_with_decoders(
                path,
                Arc::clone(&decode_key),
                Arc::clone(&decode_row),
            )?;
            if let Some(entry) = reader.next_entry()? {
                heap.push(SpillHeapItem {
                    run_idx: idx,
                    row: entry.row,
                    keys: entry.keys,
                    compare: Arc::clone(&compare),
                    row_id: Arc::clone(&row_id),
                });
            }
            readers.push(reader);
            remaining.0.pop_front();
        }

        Ok(Self {
            compare,
            row_id,
            readers,
            heap,
        })
    }

    /// Return the next globally sorted `(row, keys)` entry from the spill runs.
    pub fn next_entry(&mut self) -> Option<Result<SpillEntry<T, K>>> {
        let item = self.heap.pop()?;
        let row = item.row;
        let keys = item.keys;
        let run_idx = item.run_idx;

        match self.readers[run_idx].next_entry() {
            Ok(Some(entry)) => {
                self.heap.push(SpillHeapItem {
                    run_idx,
                    row: entry.row,
                    keys: entry.keys,
                    compare: Arc::clone(&self.compare),
                    row_id: Arc::clone(&self.row_id),
                });
            }
            Ok(None) => {}
            Err(err) => return Some(Err(err)),
        }

        Some(Ok(SpillEntry { row, keys }))
    }

    /// Return the next globally sorted row from the spill runs.
    pub fn next_item(&mut self) -> Option<Result<T>> {
        self.next_entry().map(|res| res.map(|entry| entry.row))
    }
}

impl<T, K> Iterator for SpillMergeIterator<T, K> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_item()
    }
}

struct SpillHeapItem<T, K> {
    run_idx: usize,
    row: T,
    keys: K,
    compare: Arc<KeyComparator<K>>,
    row_id: Arc<RowId<T>>,
}

impl<T, K> PartialEq for SpillHeapItem<T, K> {
    fn eq(&self, other: &Self) -> bool {
        (self.compare)(&self.keys, &other.keys) == Ordering::Equal
            && self.run_idx == other.run_idx
            && (self.row_id)(&self.row) == (self.row_id)(&other.row)
    }
}

impl<T, K> Eq for SpillHeapItem<T, K> {}

impl<T, K> PartialOrd for SpillHeapItem<T, K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T, K> Ord for SpillHeapItem<T, K> {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = (self.compare)(&self.keys, &other.keys);
        let order = if order == Ordering::Equal {
            self.run_idx
                .cmp(&other.run_idx)
                .then_with(|| (self.row_id)(&self.row).cmp(&(self.row_id)(&other.row)))
        } else {
            order
        };
        order.reverse()
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::{spill_io_error, spill_run, SpillMergeIterator, SpillRunReader};
    use crate::sql::stream::{MemoryPolicy, SpillPolicy};
    use crate::Error;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TestRow {
        row_id: u64,
        value: i64,
    }

    fn encode_i64(value: &i64) -> Vec<u8> {
        value.to_le_bytes().to_vec()
    }

    fn decode_i64(bytes: &[u8]) -> crate::Result<i64> {
        let data: [u8; 8] = bytes.try_into().map_err(|_| Error::SpillFailed {
            reason: "invalid i64 bytes".into(),
        })?;
        Ok(i64::from_le_bytes(data))
    }

    fn encode_row(row: &TestRow) -> Vec<u8> {
        row.value.to_le_bytes().to_vec()
    }

    fn decode_row(row_id: u64, bytes: &[u8]) -> crate::Result<TestRow> {
        Ok(TestRow {
            row_id,
            value: decode_i64(bytes)?,
        })
    }

    #[test]
    fn truncated_sort_spill_row_id_is_an_error() {
        for len in 1..8 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("truncated.bin");
            std::fs::write(&path, vec![0; len]).unwrap();
            let mut reader =
                super::SpillRunReader::open(path.clone(), decode_i64, decode_row).unwrap();
            assert!(
                matches!(reader.next_entry(), Err(Error::SpillFailed { .. })),
                "length {len}"
            );
            drop(reader);
            assert!(!path.exists());
        }
    }

    #[test]
    fn spill_file_partial_write_error_removes_created_file() {
        use std::io::{self, Write};

        struct FailAfter<'a> {
            inner: &'a mut std::io::BufWriter<std::fs::File>,
            remaining: usize,
        }
        impl Write for FailAfter<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if self.remaining == 0 {
                    return Err(io::Error::other("controlled partial spill write"));
                }
                let written = self
                    .inner
                    .write(&bytes[..bytes.len().min(self.remaining)])?;
                self.inner.flush()?;
                self.remaining -= written;
                Ok(written)
            }
            fn flush(&mut self) -> io::Result<()> {
                self.inner.flush()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let mut partial_path = None;
        let error = super::write_spill_file(dir.path(), "partial-write", |writer| {
            writer.write_all(b"header").unwrap();
            writer.flush().unwrap();
            let path = std::fs::read_dir(dir.path())
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let mut failing = FailAfter {
                inner: writer,
                remaining: 3,
            };
            let error = failing.write_all(b"payload").unwrap_err();
            assert_eq!(std::fs::metadata(&path).unwrap().len(), 9);
            partial_path = Some(path);
            Err(super::spill_io_error("sort spill", error))
        })
        .unwrap_err();
        assert!(
            matches!(&error, Error::SpillFailed { reason } if reason.contains("controlled partial spill write"))
        );
        assert!(!partial_path.unwrap().exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn spill_run_writes_and_reader_reads_entries_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let policy = MemoryPolicy::new(
            Some(1),
            SpillPolicy::SpillToDisk {
                directory: dir.path().to_path_buf(),
            },
        );
        let mut entries = vec![
            (
                TestRow {
                    row_id: 2,
                    value: 20,
                },
                20,
            ),
            (
                TestRow {
                    row_id: 1,
                    value: 10,
                },
                10,
            ),
        ];

        let path = spill_run(
            &mut entries,
            &policy,
            "test-run",
            |left, right| left.cmp(right),
            |row| row.row_id,
            encode_i64,
            encode_row,
        )
        .unwrap();

        assert!(entries.is_empty());
        let mut reader = SpillRunReader::open(path.clone(), decode_i64, decode_row).unwrap();
        assert_eq!(
            reader
                .next_entry()
                .unwrap()
                .map(|entry| (entry.row, entry.keys)),
            Some((
                TestRow {
                    row_id: 1,
                    value: 10
                },
                10
            ))
        );
        assert_eq!(
            reader
                .next_entry()
                .unwrap()
                .map(|entry| (entry.row, entry.keys)),
            Some((
                TestRow {
                    row_id: 2,
                    value: 20
                },
                20
            ))
        );
        assert!(reader.next_entry().unwrap().is_none());
        drop(reader);
        assert!(!path.exists());
    }

    #[test]
    fn spill_merge_iterator_outputs_k_way_sorted_order() {
        let dir = tempfile::tempdir().unwrap();
        let policy = MemoryPolicy::new(
            Some(1),
            SpillPolicy::SpillToDisk {
                directory: dir.path().to_path_buf(),
            },
        );
        let mut left = vec![
            (
                TestRow {
                    row_id: 3,
                    value: 30,
                },
                30,
            ),
            (
                TestRow {
                    row_id: 1,
                    value: 10,
                },
                10,
            ),
        ];
        let mut right = vec![
            (
                TestRow {
                    row_id: 4,
                    value: 40,
                },
                40,
            ),
            (
                TestRow {
                    row_id: 2,
                    value: 20,
                },
                20,
            ),
        ];
        let run_a = spill_run(
            &mut left,
            &policy,
            "test-run",
            |left, right| left.cmp(right),
            |row| row.row_id,
            encode_i64,
            encode_row,
        )
        .unwrap();
        let run_b = spill_run(
            &mut right,
            &policy,
            "test-run",
            |left, right| left.cmp(right),
            |row| row.row_id,
            encode_i64,
            encode_row,
        )
        .unwrap();

        let mut iter = SpillMergeIterator::new(
            vec![run_a, run_b],
            |left, right| left.cmp(right),
            |row: &TestRow| row.row_id,
            decode_i64,
            decode_row,
        )
        .unwrap();

        let mut values = Vec::new();
        while let Some(row) = iter.next_item() {
            values.push(row.unwrap().value);
        }

        assert_eq!(values, vec![10, 20, 30, 40]);
    }

    #[test]
    fn spill_failure_returns_stable_error_variant() {
        let err = spill_io_error("sort spill", std::io::Error::other("disk full"));

        assert!(matches!(err, Error::SpillFailed { .. }));
        assert!(err.to_string().contains("sort spill"));
        assert!(err.to_string().contains("disk full"));
    }
}
