use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;

use alopex_sql::Span;
use alopex_sql::catalog::ColumnMetadata;
use alopex_sql::executor::query::iterator::{RowIterator, SortIterator, VecIterator};
use alopex_sql::executor::{ExecutorError, MemoryPolicy, Result, Row, SpillPolicy};
use alopex_sql::planner::typed_expr::{SortExpr, TypedExpr, TypedExprKind};
use alopex_sql::planner::types::ResolvedType;
use alopex_sql::storage::SqlValue;

fn sort_key() -> SortExpr {
    SortExpr {
        expr: TypedExpr {
            kind: TypedExprKind::ColumnRef {
                table: "test".into(),
                column: "id".into(),
                column_index: 0,
            },
            resolved_type: ResolvedType::Integer,
            span: Span::default(),
        },
        asc: true,
        nulls_first: false,
    }
}

#[test]
fn sort_input_error_after_first_spill_removes_run() {
    struct ErrorAfterRun {
        schema: Vec<ColumnMetadata>,
        directory: PathBuf,
        yielded: usize,
        observed_run: Rc<Cell<bool>>,
    }
    impl RowIterator for ErrorAfterRun {
        fn next_row(&mut self) -> Option<Result<Row>> {
            if self.yielded < 3 {
                self.yielded += 1;
                return Some(Ok(Row::new(
                    self.yielded as u64,
                    vec![SqlValue::Integer(self.yielded as i32)],
                )));
            }
            assert_eq!(std::fs::read_dir(&self.directory).unwrap().count(), 1);
            self.observed_run.set(true);
            Some(Err(ExecutorError::BulkLoad(
                "controlled input failure after spill".into(),
            )))
        }
        fn schema(&self) -> &[ColumnMetadata] {
            &self.schema
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let observed = Rc::new(Cell::new(false));
    let input = ErrorAfterRun {
        schema: vec![ColumnMetadata::new("id", ResolvedType::Integer)],
        directory: dir.path().to_path_buf(),
        yielded: 0,
        observed_run: observed.clone(),
    };
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let error = match SortIterator::new_with_policy(input, &[sort_key()], Some(policy)) {
        Ok(_) => panic!("expected the input failure"),
        Err(error) => error,
    };
    assert!(
        observed.get(),
        "the test must observe a completed spill run"
    );
    assert!(
        matches!(&error, ExecutorError::BulkLoad(message) if message == "controlled input failure after spill")
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn sort_spill_success_preserves_order_and_removes_runs() {
    let dir = tempfile::tempdir().unwrap();
    let input = VecIterator::new(
        vec![
            Row::new(3, vec![SqlValue::Integer(3)]),
            Row::new(1, vec![SqlValue::Integer(1)]),
            Row::new(2, vec![SqlValue::Integer(2)]),
        ],
        vec![ColumnMetadata::new("id", ResolvedType::Integer)],
    );
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let mut sorted = SortIterator::new_with_policy(input, &[sort_key()], Some(policy)).unwrap();
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    assert_eq!(
        sorted.next_row().unwrap().unwrap().values,
        vec![SqlValue::Integer(1)]
    );
    assert_eq!(
        sorted.next_row().unwrap().unwrap().values,
        vec![SqlValue::Integer(2)]
    );
    assert_eq!(
        sorted.next_row().unwrap().unwrap().values,
        vec![SqlValue::Integer(3)]
    );
    assert!(sorted.next_row().is_none());
    drop(sorted);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn sort_merge_initialization_error_removes_all_runs() {
    struct CorruptLaterRun {
        schema: Vec<ColumnMetadata>,
        directory: PathBuf,
        runs: Vec<PathBuf>,
        yielded: usize,
        corrupted: Rc<Cell<bool>>,
    }
    impl RowIterator for CorruptLaterRun {
        fn next_row(&mut self) -> Option<Result<Row>> {
            for entry in std::fs::read_dir(&self.directory).unwrap() {
                let path = entry.unwrap().path();
                if !self.runs.contains(&path) {
                    self.runs.push(path);
                }
            }
            if self.yielded == 5 {
                assert_eq!(
                    self.runs.len(),
                    2,
                    "expected 2 spill runs before truncation"
                );
                // Corrupt the second run while another run remains on disk so merge cleanup
                // removes every run (opened, failed, and unmerged tail).
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&self.runs[1])
                    .unwrap();
                file.set_len(8).unwrap();
                drop(file);
                assert_eq!(std::fs::metadata(&self.runs[1]).unwrap().len(), 8);
                self.corrupted.set(true);
                return None;
            }
            self.yielded += 1;
            Some(Ok(Row::new(
                self.yielded as u64,
                vec![SqlValue::Integer(self.yielded as i32)],
            )))
        }
        fn schema(&self) -> &[ColumnMetadata] {
            &self.schema
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let corrupted = Rc::new(Cell::new(false));
    let input = CorruptLaterRun {
        schema: vec![ColumnMetadata::new("id", ResolvedType::Integer)],
        directory: dir.path().to_path_buf(),
        runs: Vec::new(),
        yielded: 0,
        corrupted: corrupted.clone(),
    };
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let error = match SortIterator::new_with_policy(input, &[sort_key()], Some(policy)) {
        Ok(_) => panic!("expected the truncated run to fail merge initialization"),
        Err(error) => error,
    };
    assert!(corrupted.get());
    assert!(
        matches!(&error, ExecutorError::InvalidOperation { operation, .. } if operation == "sort spill"),
        "{error:?}"
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn sort_merge_early_drop_removes_all_runs() {
    let dir = tempfile::tempdir().unwrap();
    let input = VecIterator::new(
        vec![
            Row::new(5, vec![SqlValue::Integer(5)]),
            Row::new(3, vec![SqlValue::Integer(3)]),
            Row::new(1, vec![SqlValue::Integer(1)]),
            Row::new(4, vec![SqlValue::Integer(4)]),
            Row::new(2, vec![SqlValue::Integer(2)]),
        ],
        vec![ColumnMetadata::new("id", ResolvedType::Integer)],
    );
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let mut sorted = SortIterator::new_with_policy(input, &[sort_key()], Some(policy)).unwrap();
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    assert_eq!(
        sorted.next_row().unwrap().unwrap().values,
        vec![SqlValue::Integer(1)]
    );
    // Four rows remain unread across active spill runs: cleanup must not depend on reaching EOF.
    drop(sorted);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn sort_reopen_error_removes_remaining_runs_and_directory_is_reusable() {
    struct CorruptLaterRun {
        schema: Vec<ColumnMetadata>,
        directory: PathBuf,
        runs: Vec<PathBuf>,
        yielded: usize,
        corrupted: Rc<Cell<bool>>,
    }
    impl RowIterator for CorruptLaterRun {
        fn next_row(&mut self) -> Option<Result<Row>> {
            for entry in std::fs::read_dir(&self.directory).unwrap() {
                let path = entry.unwrap().path();
                if !self.runs.contains(&path) {
                    self.runs.push(path);
                }
            }
            if self.yielded == 5 {
                assert_eq!(
                    self.runs.len(),
                    2,
                    "expected 2 spill runs before truncation"
                );
                // Corrupt the second run while another run remains on disk so merge cleanup
                // removes every run (opened, failed, and unmerged tail).
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&self.runs[1])
                    .unwrap();
                file.set_len(8).unwrap();
                drop(file);
                std::fs::remove_file(&self.runs[1]).unwrap();
                self.corrupted.set(true);
                return None;
            }
            self.yielded += 1;
            Some(Ok(Row::new(
                self.yielded as u64,
                vec![SqlValue::Integer(self.yielded as i32)],
            )))
        }
        fn schema(&self) -> &[ColumnMetadata] {
            &self.schema
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let corrupted = Rc::new(Cell::new(false));
    let input = CorruptLaterRun {
        schema: vec![ColumnMetadata::new("id", ResolvedType::Integer)],
        directory: dir.path().to_path_buf(),
        runs: Vec::new(),
        yielded: 0,
        corrupted: corrupted.clone(),
    };
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let error = match SortIterator::new_with_policy(input, &[sort_key()], Some(policy)) {
        Ok(_) => panic!("expected the missing run to fail reopening"),
        Err(error) => error,
    };
    assert!(corrupted.get());
    assert!(
        matches!(&error, ExecutorError::InvalidOperation { operation, .. } if operation == "sort spill"),
        "{error:?}"
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    let input = VecIterator::new(
        (0..6)
            .rev()
            .map(|id| Row::new(id, vec![SqlValue::Integer(id as i32)]))
            .collect(),
        vec![ColumnMetadata::new("id", ResolvedType::Integer)],
    );
    let policy = MemoryPolicy::new(
        Some(128),
        SpillPolicy::SpillToDisk {
            directory: dir.path().to_path_buf(),
        },
    );
    let mut sorted = SortIterator::new_with_policy(input, &[sort_key()], Some(policy)).unwrap();
    let mut ids = Vec::new();
    while let Some(row) = sorted.next_row() {
        ids.push(row.unwrap().values.clone());
    }
    assert_eq!(
        ids,
        (0..6)
            .map(|id| vec![SqlValue::Integer(id)])
            .collect::<Vec<_>>()
    );
    drop(sorted);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn sort_literal_owned_peak_edges() {
    use alopex_core::sql::stream::SpillMetricsSink;
    use std::sync::{Arc, Mutex};
    #[derive(Default)]
    struct Sink(Mutex<Vec<(&'static str, u64, u64)>>);
    impl SpillMetricsSink for Sink {
        fn record_spill(&self, _: u64, _: u64) {}
        fn record_memory(&self, stage: &'static str, _: u64, used: u64, peak: u64) {
            self.0.lock().unwrap().push((stage, used, peak));
        }
    }
    // Row header 32 + integer 4 + key vector header 24 + integer key 4.
    for limit in [63, 64, 65] {
        let sink = Arc::new(Sink::default());
        let input = VecIterator::new(
            vec![Row::new(1, vec![SqlValue::Integer(1)])],
            vec![ColumnMetadata::new("id", ResolvedType::Integer)],
        );
        let result = SortIterator::new_with_policy(
            input,
            &[sort_key()],
            Some(MemoryPolicy::new(Some(limit), SpillPolicy::FailFast).with_metrics(sink.clone())),
        );
        assert_eq!(result.is_ok(), limit >= 64);
        let events = sink.0.lock().unwrap();
        if limit >= 64 {
            assert!(events.contains(&("sort", 64, 64)));
        } else {
            assert!(events.is_empty());
        }
    }
}
