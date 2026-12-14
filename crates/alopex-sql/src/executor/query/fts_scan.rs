use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::marker::PhantomData;
use std::mem::size_of;
use std::rc::Rc;

use alopex_core::kv::KVStore;

use crate::catalog::{Catalog, ColumnMetadata, IndexMetadata, TableMetadata};
use crate::executor::evaluator::fts::document_score;
use crate::executor::fts_bridge::{self, RowLookup};
use crate::executor::memory::{
    CheckedMemoryBudget, MemoryPolicy, checked_add_bytes, max_fitting_batch_len,
    row_accounted_bytes,
};
use crate::executor::{ExecutorError, Result, Row};
use crate::fts;
use crate::planner::ResolvedType;
use crate::planner::typed_expr::TypedExpr;
use crate::storage::{SqlTxn, SqlValue};

use super::iterator::RowIterator;

/// Shared mutable reference to the query's transaction snapshot.
///
/// Operators acquire `RefMut` strictly inside storage reads (never across `next_row()` yields or
/// nested `input.next_row()` pulls) so leaf scans and late-materialization lookups share one
/// transaction snapshot safely without re-entrancy conflicts.
pub(crate) type SharedTxn<'a, T> = Rc<RefCell<&'a mut T>>;

const DEFAULT_SCAN_BATCH_ROWS: usize = 256;
const DEFAULT_POSTING_BATCH: usize = 256;

type PostingHeap = BinaryHeap<Reverse<(u64, usize)>>;
type PostingState = (Box<[TermPostingCursor]>, PostingHeap);

/// Mask of payload columns required eagerly before late materialization in [`FtsSearchIterator`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FtsNeededColumns {
    pub(crate) document: bool,
    pub(crate) rank: bool,
    pub(crate) headline: bool,
    pub(crate) primary_keys: Vec<bool>,
}

struct FtsRowFields<'a> {
    config: &'a str,
    query: &'a fts::Query,
    column: usize,
    primary_key_indices: &'a [usize],
    needed: &'a FtsNeededColumns,
    keyed_by_pk: bool,
}

impl FtsNeededColumns {
    pub(crate) fn all(pk_len: usize) -> Self {
        Self {
            document: true,
            rank: true,
            headline: true,
            primary_keys: vec![true; pk_len],
        }
    }
}

struct TermPostingCursor {
    term: String,
    /// Row IDs in ascending order. With `with_stats`, each ID is followed by its packed
    /// posting stats, and while the cursor's head is in the merge heap the front of the
    /// buffer is that head's stats.
    buffer: VecDeque<u64>,
    next_row_id: u64,
    with_stats: bool,
    exhausted: bool,
    needs_refill: bool,
}

impl TermPostingCursor {
    fn entry_bytes(&self) -> usize {
        if self.with_stats {
            2 * size_of::<u64>()
        } else {
            size_of::<u64>()
        }
    }

    /// Take the next row ID; its stats stay at the front until the head is retired.
    fn pop_front(&mut self) -> Option<u64> {
        self.buffer.pop_front()
    }

    /// Retire the head that just left the merge heap, returning its stats.
    fn retire_head(&mut self) -> u64 {
        if self.with_stats {
            self.buffer
                .pop_front()
                .unwrap_or(fts_bridge::NO_POSTING_STATS)
        } else {
            fts_bridge::NO_POSTING_STATS
        }
    }
}

enum FtsMode<'txn> {
    Scan {
        next_row_id: u64,
        exhausted: bool,
        owned_cursor: Option<crate::storage::table::TableScanCursor<'txn>>,
        cursor_unavailable: bool,
        pending_row: Option<(u64, Vec<SqlValue>)>,
    },
    Index {
        index: Box<IndexMetadata>,
        cursors: Box<[TermPostingCursor]>,
        heap: BinaryHeap<Reverse<(u64, usize)>>,
        postings_batch: usize,
    },
}

/// Streaming iterator executing `FTS_SEARCH(table, column, query [, config])` without fixed row
/// limits, yielding matching rows strictly in ascending `row_id` order.
pub(crate) struct FtsSearchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    txn: SharedTxn<'a, T>,
    table: TableMetadata,
    column: usize,
    primary_key_indices: Vec<usize>,
    config: String,
    query: fts::Query,
    schema: Vec<ColumnMetadata>,
    needed: FtsNeededColumns,
    /// The posting index alone answers the query: every candidate matches and no
    /// column that needs the stored row (document, rank, headline, keys) is read.
    posting_only: bool,
    /// Answer rank from posting term counts, verifying rows only where a posting has none.
    rank_from_postings: bool,
    mode: FtsMode<'txn>,
    row_buffer: VecDeque<Row>,
    pending_error: Option<ExecutorError>,
    batch_cap: usize,
    budget: CheckedMemoryBudget,
    _marker: PhantomData<&'txn S>,
}

impl<'a, 'txn, S, T> FtsSearchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    pub(crate) fn new<C: Catalog + ?Sized>(
        txn: SharedTxn<'a, T>,
        catalog: &C,
        args: Vec<SqlValue>,
        schema: Vec<ColumnMetadata>,
        needed: Option<FtsNeededColumns>,
        mut budget: CheckedMemoryBudget,
    ) -> Result<Self> {
        let argument = |index: usize| match args.get(index) {
            Some(SqlValue::Text(value)) => Ok(value.as_str()),
            Some(value) => Err(ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: format!("expected TEXT, found {}", value.type_name()),
            }),
            None => Err(ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: "missing argument".into(),
            }),
        };
        let table_name = argument(0)?;
        let column_name = argument(1)?;
        let query_text = argument(2)?;
        let config = if args.len() == 4 {
            argument(3)?
        } else {
            "simple"
        };

        let table = catalog
            .get_table(table_name)
            .cloned()
            .ok_or_else(|| ExecutorError::TableNotFound(table_name.into()))?;
        let column = table
            .get_column_index(column_name)
            .ok_or_else(|| ExecutorError::ColumnNotFound(column_name.into()))?;
        if table.columns[column].data_type != ResolvedType::Text {
            return Err(ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: "the searched column must be TEXT".into(),
            });
        }
        let primary_key_indices = table
            .primary_key
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|name| {
                table
                    .get_column_index(name)
                    .ok_or_else(|| ExecutorError::InvalidOperation {
                        operation: "FTS_SEARCH".into(),
                        reason: format!("unknown primary key column '{name}'"),
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        let index = catalog
            .get_indexes_for_table(table_name)
            .into_iter()
            .find(|index| {
                matches!(index.method, Some(crate::ast::ddl::IndexMethod::Fts))
                    && index.column_indices == [column]
                    && fts_bridge::config(index).eq_ignore_ascii_case(config)
            })
            .cloned();

        if index.as_ref().is_some_and(|index| {
            index.get_option("fts_format_version") != Some(fts::INDEX_FORMAT_VERSION)
        }) {
            return Err(ExecutorError::InvalidOperation {
                operation: "FTS_SEARCH".into(),
                reason: "unsupported or missing FTS index format version".into(),
            });
        }

        let invalid = |reason| ExecutorError::InvalidOperation {
            operation: "FTS_SEARCH".into(),
            reason,
        };
        let arg_bytes = budget.used_bytes();
        budget.try_reserve(config.len() as u64)?;
        let config = config.to_owned();
        let query =
            if config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english") {
                let parser = fts::BuiltinQueryPlan::new(query_text).map_err(invalid)?;
                let slots = parser.token_bytes();
                budget.try_reserve(slots + parser.tree_bytes)?;
                let query = parser.parse(&config).map_err(invalid)?;
                budget.release(slots)?;
                query
            } else {
                fts::tokenize(&config, "").map_err(invalid)?;
                let query = fts::parse_tsquery(&config, query_text).map_err(invalid)?;
                budget.try_reserve(fts::query_heap_bytes(&query, String::capacity) as u64)?;
                query
            };
        drop(args);
        budget.release(arg_bytes)?;
        let mut needed = needed.unwrap_or_else(|| FtsNeededColumns::all(primary_key_indices.len()));
        needed.primary_keys.resize(primary_key_indices.len(), false);
        let builtin =
            config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english");
        let exact = builtin && posting_set_is_exact(&query);
        // Rank is the only stored-row output left: postings carrying term counts answer it.
        let rank_from_postings = exact
            && needed.rank
            && !needed.document
            && !needed.headline
            && needed.primary_keys.iter().all(|&key| !key);
        let mode = match index {
            Some(index) => match fts_bridge::index_candidate_terms(&index, &query, &mut budget)? {
                Some(terms) => {
                    let postings_batch = posting_batch_for_budget(&budget, terms.len());
                    let (cursors, heap) = posting_cursors(terms, rank_from_postings, &mut budget)?;
                    FtsMode::Index {
                        index: Box::new(index),
                        cursors,
                        heap,
                        postings_batch,
                    }
                }
                None => FtsMode::Scan {
                    next_row_id: 0,
                    exhausted: false,
                    owned_cursor: None,
                    cursor_unavailable: false,
                    pending_row: None,
                },
            },
            None => FtsMode::Scan {
                next_row_id: 0,
                exhausted: false,
                owned_cursor: None,
                cursor_unavailable: false,
                pending_row: None,
            },
        };

        let rank_from_postings = rank_from_postings && matches!(mode, FtsMode::Index { .. });
        let posting_only = matches!(mode, FtsMode::Index { .. })
            && exact
            && !needed.document
            && !needed.rank
            && !needed.headline
            && needed.primary_keys.iter().all(|&key| !key);

        Ok(Self {
            txn,
            table,
            column,
            primary_key_indices,
            config,
            query,
            schema,
            needed,
            posting_only,
            rank_from_postings,
            mode,
            row_buffer: VecDeque::new(),
            pending_error: None,
            batch_cap: DEFAULT_SCAN_BATCH_ROWS,
            budget,
            _marker: PhantomData,
        })
    }

    pub(crate) fn disable_lookahead(&mut self) {
        self.batch_cap = 1;
    }

    pub(crate) fn table_meta(&self) -> &TableMetadata {
        &self.table
    }

    pub(crate) fn text_column(&self) -> usize {
        self.column
    }

    pub(crate) fn primary_key_indices(&self) -> &[usize] {
        &self.primary_key_indices
    }

    pub(crate) fn config(&self) -> &str {
        &self.config
    }

    pub(crate) fn query(&self) -> &fts::Query {
        &self.query
    }

    fn finish(&mut self) {
        self.mode = FtsMode::Scan {
            next_row_id: 0,
            exhausted: true,
            owned_cursor: None,
            cursor_unavailable: true,
            pending_row: None,
        };
        self.config = String::new();
        self.query = fts::Query::Term {
            text: String::new(),
            prefix: false,
        };
        self.row_buffer = VecDeque::new();
        if !std::thread::panicking() {
            self.budget.reset();
        }
    }

    fn refill(&mut self) -> Result<bool> {
        let selected = |idx| {
            idx == self.column
                || self
                    .primary_key_indices
                    .iter()
                    .zip(&self.needed.primary_keys)
                    .any(|(&pk, &needed)| needed && pk == idx)
        };
        match &mut self.mode {
            FtsMode::Scan {
                next_row_id,
                exhausted,
                owned_cursor,
                cursor_unavailable,
                pending_row,
            } => {
                if *exhausted {
                    return Ok(false);
                }
                let mut txn_ref = self.txn.borrow_mut();
                // Bounded queries use projected point reads when one decoded row fits the
                // budget. Unbounded standalone reads keep the owned range cursor instead of
                // reopening the SSTable for each refill.
                if self.budget.limit_bytes().is_some()
                    && fts_bridge::admits_rows(txn_ref.mode(), &self.budget, &self.table)
                {
                    let Some((row_id, mut values, bytes)) = fts_bridge::read_projected_row(
                        &mut **txn_ref,
                        self.table.table_id,
                        *next_row_id,
                        RowLookup::FirstFrom,
                        &selected,
                        &mut self.budget,
                    )?
                    else {
                        *exhausted = true;
                        return Ok(false);
                    };
                    let evaluated = Self::evaluate_row_fields(
                        &mut self.budget,
                        &mut self.row_buffer,
                        FtsRowFields {
                            config: &self.config,
                            query: &self.query,
                            column: self.column,
                            primary_key_indices: &self.primary_key_indices,
                            keyed_by_pk: self.table.int_pk_placement_column().is_some(),
                            needed: &self.needed,
                        },
                        row_id,
                        &mut values,
                        Some(bytes),
                    );
                    if let Err(err) = evaluated {
                        drop(values);
                        self.budget.release(bytes as u64)?;
                        return Err(err);
                    }
                    if let Some(next) = row_id.checked_add(1) {
                        *next_row_id = next;
                    } else {
                        *exhausted = true;
                    }
                    return Ok(!*exhausted || !self.row_buffer.is_empty());
                }
                drop(txn_ref);
                if owned_cursor.is_none() && !*cursor_unavailable {
                    let opened = {
                        let mut txn_ref = self.txn.borrow_mut();
                        let mut storage = (**txn_ref).table_storage(&self.table);
                        storage.range_scan_cursor(*next_row_id, u64::MAX)?
                    };
                    match opened {
                        Some(cursor) => *owned_cursor = Some(cursor),
                        None => *cursor_unavailable = true,
                    }
                }
                if let Some(cursor) = owned_cursor.as_mut() {
                    let mut scanned = 0usize;
                    let max_scan = self.batch_cap.max(1);
                    loop {
                        let row = if let Some(row) = pending_row.take() {
                            Some(row)
                        } else {
                            match cursor.next_row() {
                                Ok(row) => row,
                                Err(err) if !self.row_buffer.is_empty() => {
                                    self.pending_error = Some(err.into());
                                    break;
                                }
                                Err(err) => return Err(err.into()),
                            }
                        };
                        let Some((row_id, mut table_row)) = row else {
                            *exhausted = true;
                            break;
                        };
                        scanned += 1;
                        match Self::evaluate_row_fields(
                            &mut self.budget,
                            &mut self.row_buffer,
                            FtsRowFields {
                                config: &self.config,
                                query: &self.query,
                                column: self.column,
                                primary_key_indices: &self.primary_key_indices,
                                keyed_by_pk: self.table.int_pk_placement_column().is_some(),
                                needed: &self.needed,
                            },
                            row_id,
                            &mut table_row,
                            None,
                        ) {
                            Ok(()) => (),
                            Err(ExecutorError::ResourceExhausted { .. })
                                if !self.row_buffer.is_empty() =>
                            {
                                *pending_row = Some((row_id, table_row));
                                self.batch_cap = self.row_buffer.len();
                                break;
                            }
                            Err(err) if !self.row_buffer.is_empty() => {
                                self.pending_error = Some(err);
                                break;
                            }
                            Err(err) => return Err(err),
                        };
                        match row_id.checked_add(1) {
                            Some(next) => *next_row_id = next,
                            None => {
                                *exhausted = true;
                                break;
                            }
                        }
                        if self.row_buffer.len() >= self.batch_cap || scanned >= max_scan {
                            break;
                        }
                    }
                    return Ok(!self.row_buffer.is_empty() || !*exhausted);
                }
                let mut txn_ref = self.txn.borrow_mut();
                let mut storage = (**txn_ref).table_storage(&self.table);
                let mut scanned = 0usize;
                let max_scan = self.batch_cap.max(1);
                let mut hit_eof = true;
                let mut range_iter = match storage.range_scan(*next_row_id, u64::MAX) {
                    Ok(iter) => iter,
                    Err(err) => {
                        if !self.row_buffer.is_empty() {
                            self.pending_error = Some(err.into());
                            return Ok(true);
                        }
                        return Err(err.into());
                    }
                };
                for entry in &mut range_iter {
                    let (row_id, mut table_row) = match entry {
                        Ok(item) => item,
                        Err(err) => {
                            if !self.row_buffer.is_empty() {
                                self.pending_error = Some(err.into());
                                hit_eof = false;
                                break;
                            }
                            return Err(err.into());
                        }
                    };
                    scanned += 1;
                    match Self::evaluate_row_fields(
                        &mut self.budget,
                        &mut self.row_buffer,
                        FtsRowFields {
                            config: &self.config,
                            query: &self.query,
                            column: self.column,
                            primary_key_indices: &self.primary_key_indices,
                            keyed_by_pk: self.table.int_pk_placement_column().is_some(),
                            needed: &self.needed,
                        },
                        row_id,
                        &mut table_row,
                        None,
                    ) {
                        Ok(()) => (),
                        Err(ExecutorError::ResourceExhausted { .. })
                            if !self.row_buffer.is_empty() =>
                        {
                            *next_row_id = row_id;
                            self.batch_cap = self.row_buffer.len();
                            hit_eof = false;
                            break;
                        }
                        Err(err) => {
                            if !self.row_buffer.is_empty() {
                                self.pending_error = Some(err);
                                hit_eof = false;
                                break;
                            }
                            return Err(err);
                        }
                    };
                    match row_id.checked_add(1) {
                        Some(next) => *next_row_id = next,
                        None => {
                            *exhausted = true;
                            hit_eof = true;
                            break;
                        }
                    }
                    if self.row_buffer.len() >= self.batch_cap || scanned >= max_scan {
                        hit_eof = false;
                        break;
                    }
                }
                if hit_eof {
                    *exhausted = true;
                }
                Ok(!self.row_buffer.is_empty() || !*exhausted)
            }
            FtsMode::Index {
                index,
                cursors,
                heap,
                postings_batch,
            } => {
                let mut txn_ref = self.txn.borrow_mut();
                let mut index_eof = false;
                let batch_limit = if self.budget.limit_bytes().is_some() {
                    1
                } else {
                    self.batch_cap
                };
                while self.row_buffer.len() < batch_limit {
                    let candidate = match next_dedup_posting(
                        &mut **txn_ref,
                        index,
                        cursors,
                        heap,
                        *postings_batch,
                        &mut self.budget,
                    ) {
                        Ok(candidate) => candidate,
                        Err(err) => {
                            if !self.row_buffer.is_empty() {
                                self.pending_error = Some(err);
                                index_eof = false;
                                break;
                            }
                            return Err(err);
                        }
                    };
                    let Some((row_id, stats)) = candidate else {
                        index_eof = true;
                        break;
                    };
                    let posting_rank = if self.rank_from_postings {
                        posting_rank(stats)
                    } else {
                        None
                    };
                    if self.posting_only || posting_rank.is_some() {
                        let value_count = 4 + self.primary_key_indices.len();
                        let keyed_by_pk = self.table.int_pk_placement_column().is_some();
                        let push =
                            |budget: &mut CheckedMemoryBudget, row_buffer: &mut VecDeque<Row>| {
                                push_posting_row(
                                    budget,
                                    row_buffer,
                                    row_id,
                                    keyed_by_pk,
                                    posting_rank,
                                    value_count,
                                )
                            };
                        let mut pushed = push(&mut self.budget, &mut self.row_buffer);
                        // Like a stored row, the output row may claim posting read-ahead.
                        if matches!(pushed, Err(ExecutorError::ResourceExhausted { .. }))
                            && cursors.iter().any(|c| c.buffer.capacity() > 4)
                        {
                            rewind_posting_buffers(cursors, &mut self.budget)?;
                            pushed = push(&mut self.budget, &mut self.row_buffer);
                        }
                        self.budget.release(size_of::<u64>() as u64)?;
                        match pushed {
                            Ok(()) => continue,
                            Err(err) => {
                                if !self.row_buffer.is_empty() {
                                    self.pending_error = Some(err);
                                    index_eof = false;
                                    break;
                                }
                                return Err(err);
                            }
                        }
                    }
                    let mut prepaid = None;
                    let table_row =
                        if fts_bridge::admits_rows(txn_ref.mode(), &self.budget, &self.table) {
                            let mut read = |budget: &mut CheckedMemoryBudget| {
                                fts_bridge::read_projected_row(
                                    &mut **txn_ref,
                                    self.table.table_id,
                                    row_id,
                                    RowLookup::Point,
                                    &selected,
                                    budget,
                                )
                            };
                            let mut result = read(&mut self.budget);
                            if matches!(result, Err(ExecutorError::ResourceExhausted { .. }))
                                && cursors.iter().any(|c| c.buffer.capacity() > 4)
                            {
                                rewind_posting_buffers(cursors, &mut self.budget)?;
                                result = read(&mut self.budget);
                            }
                            match result {
                                Ok(row) => row.map(|(_, values, bytes)| {
                                    prepaid = Some(bytes);
                                    values
                                }),
                                Err(e) => {
                                    self.budget.release(size_of::<u64>() as u64)?;
                                    if self.row_buffer.is_empty() {
                                        return Err(e);
                                    }
                                    self.pending_error = Some(e);
                                    index_eof = false;
                                    break;
                                }
                            }
                        } else {
                            match crate::storage::table::read_row(
                                (**txn_ref).inner_mut(),
                                self.table.table_id,
                                row_id,
                            ) {
                                Ok(row) => row,
                                Err(err) => {
                                    if !self.row_buffer.is_empty() {
                                        let _ = self.budget.release(size_of::<u64>() as u64);
                                        self.pending_error = Some(err.into());
                                        index_eof = false;
                                        break;
                                    }
                                    return Err(err.into());
                                }
                            }
                        };
                    let Some(mut table_row) = table_row else {
                        self.budget.release(size_of::<u64>() as u64)?;
                        continue;
                    };
                    let mut evaluate = |budget: &mut CheckedMemoryBudget| {
                        Self::evaluate_row_fields(
                            budget,
                            &mut self.row_buffer,
                            FtsRowFields {
                                config: &self.config,
                                query: &self.query,
                                column: self.column,
                                primary_key_indices: &self.primary_key_indices,
                                keyed_by_pk: self.table.int_pk_placement_column().is_some(),
                                needed: &self.needed,
                            },
                            row_id,
                            &mut table_row,
                            prepaid,
                        )
                    };
                    let mut result = evaluate(&mut self.budget);
                    if matches!(result, Err(ExecutorError::ResourceExhausted { .. }))
                        && cursors.iter().any(|c| c.buffer.capacity() > 4)
                    {
                        rewind_posting_buffers(cursors, &mut self.budget)?;
                        result = evaluate(&mut self.budget);
                    }
                    match result {
                        Ok(()) => self.budget.release(size_of::<u64>() as u64)?,
                        Err(err) => {
                            drop(table_row);
                            if let Some(bytes) = prepaid {
                                self.budget.release(bytes as u64)?;
                            }
                            let _ = self.budget.release(size_of::<u64>() as u64);
                            if !self.row_buffer.is_empty() {
                                self.pending_error = Some(err);
                                index_eof = false;
                                break;
                            }
                            return Err(err);
                        }
                    };
                }
                Ok(!self.row_buffer.is_empty() || !index_eof)
            }
        }
    }

    fn evaluate_row_fields(
        budget: &mut CheckedMemoryBudget,
        buffer: &mut VecDeque<Row>,
        fields: FtsRowFields<'_>,
        row_id: u64,
        table_row: &mut Vec<SqlValue>,
        prepaid: Option<usize>,
    ) -> Result<()> {
        // Storage has already decoded the row. Charge its full returned capacity before
        // allocating any analyzer or projection state alongside it.
        let decoded = table_row.capacity() * size_of::<SqlValue>()
            + table_row
                .iter()
                .map(SqlValue::owned_heap_bytes)
                .sum::<usize>();
        if let Some(bytes) = prepaid {
            debug_assert_eq!(bytes, decoded);
        } else {
            budget.try_reserve(decoded as u64)?;
        }
        let result = (|| {
            let SqlValue::Text(document) = &table_row[fields.column] else {
                return Ok(None);
            };
            let score = document_score(budget, fields.config, document, fields.query)?;
            let Some(score) = score else { return Ok(None) };
            let signed_row_id = visible_row_id(row_id, fields.keyed_by_pk)?;
            let headline_val = if fields.needed.headline {
                let text = admitted_headline(budget, fields.config, document, fields.query)?;
                SqlValue::Text(text)
            } else {
                SqlValue::Null
            };
            let value_count = 4 + fields.primary_key_indices.len();
            let mut payload = value_count * size_of::<SqlValue>();
            // Transfer selected storage allocations. Only a primary key also projected as the
            // document needs a second copy.
            let mut transferred = 0;
            if fields.needed.document {
                transferred += document.capacity();
            }
            for (i, &idx) in fields.primary_key_indices.iter().enumerate() {
                if fields.needed.primary_keys[i] {
                    if idx == fields.column && fields.needed.document {
                        payload += document.len();
                    } else {
                        transferred += table_row[idx].owned_heap_bytes();
                    }
                }
            }
            let old_cap = buffer.capacity();
            let new_cap = if buffer.len() == old_cap {
                old_cap.max(1) + old_cap
            } else {
                0
            };
            // Keep the old queue reservation through replacement. append moves the retained rows.
            let retiring = (decoded - transferred) as u64;
            let queue = (new_cap * size_of::<Row>()) as u64;
            // Validate both peaks before moving anything out of the retryable storage row.
            let after_transfer = budget.used_bytes() - retiring;
            let limit = budget.limit_bytes();
            if let Err(e) = checked_add_bytes(after_transfer, payload as u64, limit)
                .and_then(|live| checked_add_bytes(live, queue, limit))
                .and_then(|peak| budget.check_single(peak))
                .and_then(|()| budget.try_reserve(payload as u64))
            {
                budget.release(headline_val.owned_heap_bytes() as u64)?;
                return Err(e);
            }
            let mut values = Vec::with_capacity(value_count);
            values.push(SqlValue::BigInt(signed_row_id));
            values.push(SqlValue::Null);
            values.push(SqlValue::Double(score));
            values.push(headline_val);
            for (i, &idx) in fields.primary_key_indices.iter().enumerate() {
                values.push(if !fields.needed.primary_keys[i] {
                    SqlValue::Null
                } else if idx == fields.column && fields.needed.document {
                    table_row[idx].clone()
                } else {
                    std::mem::replace(&mut table_row[idx], SqlValue::Null)
                });
            }
            if fields.needed.document {
                values[1] = std::mem::replace(&mut table_row[fields.column], SqlValue::Null);
            }
            Ok(Some((Row::new(row_id, values), transferred, new_cap)))
        })();
        let next = match result {
            Ok(next) => next,
            Err(err) => {
                if prepaid.is_none() {
                    budget.release(decoded as u64)?;
                }
                return Err(err);
            }
        };
        drop(std::mem::take(table_row));
        let Some((row, transferred, new_cap)) = next else {
            return budget.release(decoded as u64);
        };
        budget.release((decoded - transferred) as u64)?;
        if new_cap != 0 {
            let old_cap = buffer.capacity();
            budget.try_reserve((new_cap * size_of::<Row>()) as u64)?;
            let mut replacement = VecDeque::with_capacity(new_cap);
            replacement.append(buffer);
            *buffer = replacement;
            budget.release((old_cap * size_of::<Row>()) as u64)?;
        }
        buffer.push_back(row);
        Ok(())
    }
}

/// Whether the posting lists of a query's terms hold exactly its matches.
///
/// A plain term matches a row iff the row's document produced that token, which is exactly
/// when the index holds a posting for it; an OR of such terms is the union of their lists.
/// AND, phrases, prefixes and NOT need the document to decide.
fn posting_set_is_exact(query: &fts::Query) -> bool {
    match query {
        fts::Query::Term { prefix: false, .. } => true,
        fts::Query::Or(a, b) => posting_set_is_exact(a) && posting_set_is_exact(b),
        _ => false,
    }
}

/// SQL-visible `row_id`: the primary key itself on tables keyed by it
/// (as SQLite's rowid for `INTEGER PRIMARY KEY`), otherwise the RowID.
/// While a table migrates, rows not yet moved decode to values below every
/// primary key; the mapping stays order-preserving, so posting order is
/// still ascending `row_id`.
fn visible_row_id(row_id: u64, keyed_by_pk: bool) -> Result<i64> {
    if keyed_by_pk {
        return Ok((row_id ^ (1 << 63)) as i64);
    }
    i64::try_from(row_id).map_err(|_| ExecutorError::InvalidOperation {
        operation: "FTS_SEARCH".into(),
        reason: "row id exceeds BIGINT".into(),
    })
}

/// Buffer a match answered from the posting index alone: its RowID, with every other output
/// column NULL because nothing downstream reads them. Charges the row and any queue growth
/// the same way a scored row is charged.
fn push_posting_row(
    budget: &mut CheckedMemoryBudget,
    buffer: &mut VecDeque<Row>,
    row_id: u64,
    keyed_by_pk: bool,
    rank: Option<f64>,
    value_count: usize,
) -> Result<()> {
    let signed_row_id = visible_row_id(row_id, keyed_by_pk)?;
    let payload = (value_count * size_of::<SqlValue>()) as u64;
    budget.try_reserve(payload)?;
    let old_cap = buffer.capacity();
    if buffer.len() == old_cap {
        let new_cap = old_cap.max(1) + old_cap;
        if let Err(err) = budget.try_reserve((new_cap * size_of::<Row>()) as u64) {
            budget.release(payload)?;
            return Err(err);
        }
        let mut replacement = VecDeque::with_capacity(new_cap);
        replacement.append(buffer);
        *buffer = replacement;
        budget.release((old_cap * size_of::<Row>()) as u64)?;
    }
    let mut values = Vec::with_capacity(value_count);
    values.push(SqlValue::BigInt(signed_row_id));
    values.resize(value_count, SqlValue::Null);
    if let Some(rank) = rank {
        values[2] = SqlValue::Double(rank);
    }
    buffer.push_back(Row::new(row_id, values));
    Ok(())
}

impl<'a, 'txn, S, T> Drop for FtsSearchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn drop(&mut self) {
        self.finish();
    }
}

impl<'a, 'txn, S, T> RowIterator for FtsSearchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn next_row(&mut self) -> Option<Result<Row>> {
        while self.row_buffer.is_empty() {
            if let Some(err) = self.pending_error.take() {
                self.finish();
                return Some(Err(err));
            }
            match self.refill() {
                Ok(true) => continue,
                Ok(false) => {
                    self.finish();
                    return None;
                }
                Err(err) => {
                    self.finish();
                    return Some(Err(err));
                }
            }
        }
        let row = self.row_buffer.pop_front()?;
        let mut bytes = row.values.capacity() * size_of::<SqlValue>()
            + row
                .values
                .iter()
                .map(SqlValue::owned_heap_bytes)
                .sum::<usize>();
        if self.row_buffer.is_empty() {
            bytes += self.row_buffer.capacity() * size_of::<Row>();
            self.row_buffer = VecDeque::new();
        }
        match self.budget.release(bytes as u64) {
            Ok(()) => Some(Ok(row)),
            Err(err) => Some(Err(err)),
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

fn evaluate_candidate(
    predicate: &TypedExpr,
    values: &Vec<SqlValue>,
    budget: &mut CheckedMemoryBudget,
) -> Result<bool> {
    let bytes = (values.capacity() * size_of::<SqlValue>()
        + values.iter().map(SqlValue::owned_heap_bytes).sum::<usize>()) as u64;
    budget.try_reserve(bytes)?;
    let result = evaluate_admitted_candidate(predicate, values, budget);
    budget.release(bytes)?;
    result
}

fn evaluate_admitted_candidate(
    predicate: &TypedExpr,
    values: &[SqlValue],
    budget: &mut CheckedMemoryBudget,
) -> Result<bool> {
    let result = {
        let mut ctx = crate::executor::evaluator::EvalContext::new(values);
        ctx.source = Some(RefCell::new(budget));
        crate::executor::evaluator::evaluate(predicate, &ctx)
    };
    Ok(matches!(result?, SqlValue::Boolean(true)))
}

/// Streaming index candidate iterator for `TO_TSVECTOR(column) @@ tsquery` predicates.
pub(crate) struct FtsIndexMatchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    txn: SharedTxn<'a, T>,
    table: TableMetadata,
    index: IndexMetadata,
    cursors: Box<[TermPostingCursor]>,
    heap: BinaryHeap<Reverse<(u64, usize)>>,
    postings_batch: usize,
    needed_columns: Option<Vec<bool>>,
    predicate: TypedExpr,
    finished: bool,
    budget: CheckedMemoryBudget,
    _marker: PhantomData<&'txn S>,
}

impl<'a, 'txn, S, T> FtsIndexMatchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    pub(crate) fn new(
        txn: SharedTxn<'a, T>,
        table: TableMetadata,
        index: IndexMetadata,
        terms: Vec<String>,
        needed_columns: Option<Vec<bool>>,
        mut budget: CheckedMemoryBudget,
        predicate: TypedExpr,
    ) -> Result<Self> {
        let postings_batch = posting_batch_for_budget(&budget, terms.len());
        let (cursors, heap) = posting_cursors(terms, false, &mut budget)?;
        Ok(Self {
            txn,
            table,
            index,
            cursors,
            heap,
            postings_batch,
            needed_columns,
            predicate,
            finished: false,
            budget,
            _marker: PhantomData,
        })
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.cursors = Box::new([]);
        self.heap = BinaryHeap::new();
        if !std::thread::panicking() {
            self.budget.reset();
        }
    }

    fn next_match(&mut self) -> Result<Option<Row>> {
        let mut txn = self.txn.borrow_mut();
        while let Some((row_id, _)) = next_dedup_posting(
            &mut **txn,
            &self.index,
            &mut self.cursors,
            &mut self.heap,
            self.postings_batch,
            &mut self.budget,
        )? {
            if fts_bridge::admits_rows(txn.mode(), &self.budget, &self.table) {
                let mut read = |budget: &mut CheckedMemoryBudget| {
                    fts_bridge::read_projected_row(
                        &mut **txn,
                        self.table.table_id,
                        row_id,
                        RowLookup::Point,
                        &|idx| {
                            self.needed_columns
                                .as_ref()
                                .is_none_or(|mask| mask.get(idx).copied().unwrap_or(false))
                        },
                        budget,
                    )
                };
                let mut entry = read(&mut self.budget);
                if matches!(entry, Err(ExecutorError::ResourceExhausted { .. }))
                    && self.cursors.iter().any(|c| c.buffer.capacity() > 4)
                {
                    rewind_posting_buffers(&mut self.cursors, &mut self.budget)?;
                    entry = read(&mut self.budget);
                }
                if let Some((_, mut values, bytes)) = entry? {
                    let mut matches =
                        evaluate_admitted_candidate(&self.predicate, &values, &mut self.budget);
                    if matches!(matches, Err(ExecutorError::ResourceExhausted { .. }))
                        && self.cursors.iter().any(|c| c.buffer.capacity() > 4)
                    {
                        rewind_posting_buffers(&mut self.cursors, &mut self.budget)?;
                        matches =
                            evaluate_admitted_candidate(&self.predicate, &values, &mut self.budget);
                    }
                    let output = matches.map(|matched| {
                        if matched {
                            prune_row_values(&mut values, self.needed_columns.as_deref());
                            Some(Row::new(row_id, values))
                        } else {
                            None
                        }
                    });
                    self.budget.release(bytes as u64)?;
                    if let Some(row) = output? {
                        self.budget.release(size_of::<u64>() as u64)?;
                        return Ok(Some(row));
                    }
                }
                self.budget.release(size_of::<u64>() as u64)?;
                continue;
            }
            let row =
                crate::storage::table::read_row(txn.inner_mut(), self.table.table_id, row_id)?;
            if let Some(mut values) = row {
                let mut result = evaluate_candidate(&self.predicate, &values, &mut self.budget);
                if matches!(result, Err(ExecutorError::ResourceExhausted { .. }))
                    && self
                        .cursors
                        .iter()
                        .any(|cursor| cursor.buffer.capacity() > 4)
                {
                    rewind_posting_buffers(&mut self.cursors, &mut self.budget)?;
                    result = evaluate_candidate(&self.predicate, &values, &mut self.budget);
                }
                if result? {
                    prune_row_values(&mut values, self.needed_columns.as_deref());
                    self.budget.release(size_of::<u64>() as u64)?;
                    return Ok(Some(Row::new(row_id, values)));
                }
            }
            self.budget.release(size_of::<u64>() as u64)?;
        }
        Ok(None)
    }
}

impl<'a, 'txn, S, T> RowIterator for FtsIndexMatchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.finished {
            return None;
        }
        match self.next_match() {
            Ok(Some(row)) => Some(Ok(row)),
            result => {
                self.finish();
                result.transpose()
            }
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.table.columns
    }
}

impl<'a, 'txn, S, T> Drop for FtsIndexMatchIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn drop(&mut self) {
        self.finish();
    }
}

/// Snapshot-consistent batched row-table scan iterator with optional column pruning and
/// `CheckedMemoryBudget` batch shrinking.
pub(crate) struct BatchedTableScanIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    txn: SharedTxn<'a, T>,
    table: TableMetadata,
    needed_columns: Option<Vec<bool>>,
    next_row_id: u64,
    exhausted: bool,
    row_buffer: VecDeque<Row>,
    predicate: Option<TypedExpr>,
    projected_join: bool,
    batch_cap: usize,
    budget: CheckedMemoryBudget,
    _marker: PhantomData<&'txn S>,
}

impl<'a, 'txn, S, T> BatchedTableScanIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    pub(crate) fn new(
        txn: SharedTxn<'a, T>,
        table: TableMetadata,
        needed_columns: Option<Vec<bool>>,
        memory: Option<&MemoryPolicy>,
    ) -> Self {
        Self {
            txn,
            table,
            needed_columns,
            next_row_id: 0,
            exhausted: false,
            row_buffer: VecDeque::new(),
            predicate: None,
            projected_join: false,
            batch_cap: DEFAULT_SCAN_BATCH_ROWS,
            budget: CheckedMemoryBudget::new(memory.cloned()).with_stage("source"),
            _marker: PhantomData,
        }
    }

    pub(super) fn for_join(mut self, enabled: bool) -> Self {
        self.projected_join = enabled;
        self
    }

    pub(super) fn with_predicate(mut self, predicate: TypedExpr) -> Self {
        self.predicate = Some(predicate);
        self
    }

    fn next_filtered(&mut self) -> Result<Option<Row>> {
        if self.exhausted && self.row_buffer.is_empty() {
            return Ok(None);
        }
        let predicate = self.predicate.as_ref();
        let mut txn = self.txn.borrow_mut();
        if self.row_buffer.is_empty()
            && fts_bridge::admits_rows(txn.mode(), &self.budget, &self.table)
        {
            while !self.exhausted {
                let Some((row_id, mut values, bytes)) = fts_bridge::read_projected_row(
                    &mut **txn,
                    self.table.table_id,
                    self.next_row_id,
                    RowLookup::FirstFrom,
                    &|idx| {
                        self.needed_columns
                            .as_ref()
                            .is_none_or(|mask| mask.get(idx).copied().unwrap_or(false))
                    },
                    &mut self.budget,
                )?
                else {
                    break;
                };
                match row_id.checked_add(1) {
                    Some(next) => self.next_row_id = next,
                    None => self.exhausted = true,
                }
                let matched = predicate.map_or(Ok(true), |p| {
                    evaluate_admitted_candidate(p, &values, &mut self.budget)
                });
                let output = matched.map(|matched| {
                    if matched {
                        prune_row_values(&mut values, self.needed_columns.as_deref());
                        Some(Row::new(row_id, values))
                    } else {
                        None
                    }
                });
                self.budget.release(bytes as u64)?;
                if let Some(row) = output? {
                    return Ok(Some(row));
                }
            }
            self.exhausted = true;
            return Ok(None);
        }
        drop(txn);
        // Unadmitted rows come from batched reads so each row is read once; re-reading from
        // the current RowID to the table end for every returned row made the scan quadratic.
        loop {
            while self.row_buffer.is_empty() {
                if !self.fill(false)? {
                    return Ok(None);
                }
            }
            let Some(mut row) = self.row_buffer.pop_front() else {
                continue;
            };
            self.budget.release(row_accounted_bytes(&row)?)?;
            let matched = match self.predicate.as_ref() {
                Some(p) => evaluate_candidate(p, &row.values, &mut self.budget)?,
                None => true,
            };
            if matched {
                prune_row_values(&mut row.values, self.needed_columns.as_deref());
                return Ok(Some(row));
            }
        }
    }

    fn refill(&mut self) -> Result<bool> {
        self.fill(true)
    }

    /// Buffer the next batch of rows, reading a bounded RowID window at a time.
    ///
    /// The window starts at the batch size and doubles while it yields too few rows, so dense
    /// tables cost one bounded read per batch and sparse RowIDs stay amortized linear. Reading
    /// `[next_row_id, end of table)` per batch instead materialized the whole remaining table
    /// every time, which made a full scan quadratic in the table size.
    fn fill(&mut self, prune: bool) -> Result<bool> {
        if self.exhausted {
            return Ok(false);
        }
        let mut txn_ref = self.txn.borrow_mut();
        let mut storage = (**txn_ref).table_storage(&self.table);
        let mut hit_eof = true;
        let max_batch = self.batch_cap.max(1);
        let mut window = max_batch as u64;
        'windows: loop {
            let start = self.next_row_id;
            let end = match start.checked_add(window - 1) {
                Some(end) if end < u64::MAX => end,
                _ => u64::MAX,
            };
            // Columns the caller pruned are never materialized. A predicate still sees
            // every column on the unpruned path.
            let projection = if prune || self.predicate.is_none() {
                self.needed_columns.as_deref()
            } else {
                None
            };
            for entry in storage.range_scan_projected(start, end, projection)? {
                let (row_id, mut values) = entry?;
                if prune {
                    prune_row_values(&mut values, self.needed_columns.as_deref());
                }
                let row = Row::new(row_id, values);
                let bytes = row_accounted_bytes(&row)?;
                if !self.budget.fits(bytes)? {
                    if self.row_buffer.is_empty() {
                        self.budget.try_reserve(bytes)?;
                    }
                    self.next_row_id = row_id;
                    self.batch_cap = self.row_buffer.len().max(1);
                    hit_eof = false;
                    break 'windows;
                }
                self.budget.try_reserve(bytes)?;
                self.row_buffer.push_back(row);
                match row_id.checked_add(1) {
                    Some(next) => self.next_row_id = next,
                    None => {
                        self.exhausted = true;
                        hit_eof = true;
                        break 'windows;
                    }
                }
                if self.row_buffer.len() >= max_batch {
                    hit_eof = false;
                    break 'windows;
                }
            }
            if end == u64::MAX {
                break;
            }
            // The window is exhausted; continue after it with a wider one.
            self.next_row_id = self.next_row_id.max(end + 1);
            if !self.row_buffer.is_empty() {
                hit_eof = false;
                break;
            }
            window = window.saturating_mul(2);
        }
        if hit_eof {
            self.exhausted = true;
        }
        Ok(!self.row_buffer.is_empty() || !self.exhausted)
    }
}

impl<'a, 'txn, S, T> RowIterator for BatchedTableScanIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn next_row(&mut self) -> Option<Result<Row>> {
        if self.predicate.is_some() || self.projected_join {
            let result = self.next_filtered();
            if result.is_err() {
                self.exhausted = true;
            }
            return result.transpose();
        }
        while self.row_buffer.is_empty() {
            match self.refill() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(err) => return Some(Err(err)),
            }
        }
        let row = self.row_buffer.pop_front()?;
        match row_accounted_bytes(&row).and_then(|bytes| self.budget.release(bytes)) {
            Ok(()) => Some(Ok(row)),
            Err(err) => Some(Err(err)),
        }
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.table.columns
    }
}

// Returns a string whose capacity remains charged to the caller.
pub(crate) fn admitted_headline(
    budget: &mut CheckedMemoryBudget,
    config: &str,
    document: &str,
    query: &fts::Query,
) -> Result<String> {
    let invalid = |reason: String| ExecutorError::InvalidOperation {
        operation: "FTS_SEARCH".into(),
        reason,
    };
    if !(config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english")) {
        let output = fts::headline(config, document, query).map_err(invalid)?;
        budget.try_reserve(output.capacity() as u64)?;
        return Ok(output);
    }
    let plan = fts::BuiltinTokenPlan::new(config, document).map_err(|e| invalid(e.to_string()))?;
    let bytes = plan.bytes();
    budget.try_reserve(bytes)?;
    let result = (|| {
        let tokens = plan.allocate();
        // Builtin tokens are disjoint original source runs in byte order.
        let spans = || {
            tokens
                .iter()
                .filter(|t| fts::positive_token_match(query, &t.text))
                .map(|t| (t.start, t.end))
        };
        let len = fts::headline_len(document, spans().count()).map_err(invalid)?;
        budget.try_reserve(len as u64)?;
        Ok(fts::build_headline(document, spans(), len))
    })();
    budget.release(bytes)?;
    result
}

/// Source description for hydrating deferred payload columns after sorting/top-k/windowing.
pub(crate) enum LateMaterializeSource {
    Joined {
        ids: Vec<(u64, Option<u64>)>,
        width: usize,
        left: Option<Box<Self>>,
        right: Option<Box<Self>>,
        budget: CheckedMemoryBudget,
    },
    Table {
        table: TableMetadata,
        deferred_indices: Vec<usize>,
        budget: CheckedMemoryBudget,
    },
    Fts {
        table: TableMetadata,
        text_column: usize,
        primary_key_indices: Vec<usize>,
        headline: Option<(String, fts::Query)>,
        budget: CheckedMemoryBudget,
        hydrate_document: bool,
        hydrate_pks: Vec<usize>,
    },
}

impl LateMaterializeSource {
    pub(super) fn admits_winner(&self, mode: alopex_core::types::TxnMode) -> bool {
        match self {
            Self::Joined { left, right, .. } => {
                left.iter().chain(right).all(|s| s.admits_winner(mode))
            }
            Self::Table { table, budget, .. } | Self::Fts { table, budget, .. } => {
                fts_bridge::admits_rows(mode, budget, table)
            }
        }
    }

    fn budget_mut(&mut self) -> &mut CheckedMemoryBudget {
        match self {
            Self::Joined { budget, .. } | Self::Table { budget, .. } | Self::Fts { budget, .. } => {
                budget
            }
        }
    }
}

/// Hydrates deferred columns by `row_id` from the same transaction snapshot after
/// reducing/reordering operators (e.g. `Sort`, `TopN`, `Limit`, `Window`).
pub(crate) struct LateMaterializeIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    input: Box<dyn RowIterator + 'a>,
    txn: SharedTxn<'a, T>,
    source: LateMaterializeSource,
    schema: Vec<ColumnMetadata>,
    _marker: PhantomData<&'txn S>,
}

impl<'a, 'txn, S, T> LateMaterializeIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    pub(crate) fn new(
        input: Box<dyn RowIterator + 'a>,
        txn: SharedTxn<'a, T>,
        source: LateMaterializeSource,
    ) -> Self {
        let schema = input.schema().to_vec();
        Self {
            input,
            txn,
            source,
            schema,
            _marker: PhantomData,
        }
    }

    fn hydrate_row(
        txn_handle: &SharedTxn<'a, T>,
        source: &mut LateMaterializeSource,
        row: &mut Row,
        physical_id: u64,
        offset: usize,
    ) -> Result<()> {
        if let LateMaterializeSource::Joined {
            ids,
            width,
            left,
            right,
            ..
        } = source
        {
            let &(left_id, right_id) = usize::try_from(physical_id)
                .ok()
                .and_then(|i| ids.get(i))
                .ok_or_else(|| ExecutorError::InvalidOperation {
                operation: "joined late materialization".into(),
                reason: "missing provenance for winner".into(),
            })?;
            for (input, id, start) in [(left, Some(left_id), 0), (right, right_id, *width)] {
                if let (Some(input), Some(id)) = (input, id) {
                    let initial = input.budget_mut().used_bytes();
                    let result = Self::hydrate_row(txn_handle, input, row, id, start);
                    let budget = input.budget_mut();
                    budget.release(budget.used_bytes() - initial)?;
                    result?;
                }
            }
            return Ok(());
        }
        let mut prepaid = false;

        let fetched = {
            let mut txn = txn_handle.borrow_mut();
            match source {
                LateMaterializeSource::Joined { .. } => unreachable!(),
                LateMaterializeSource::Table {
                    table,
                    deferred_indices,
                    budget,
                } if fts_bridge::admits_rows(txn.mode(), budget, table) => {
                    let incoming = size_of::<Row>()
                        + row.values.capacity() * size_of::<SqlValue>()
                        + row
                            .values
                            .iter()
                            .map(SqlValue::owned_heap_bytes)
                            .sum::<usize>();
                    budget.try_reserve(incoming as u64)?;
                    fts_bridge::read_projected_row(
                        &mut **txn,
                        table.table_id,
                        physical_id,
                        RowLookup::Point,
                        &|idx| deferred_indices.contains(&idx),
                        budget,
                    )?
                    .map(|(_, values, _)| values)
                }
                LateMaterializeSource::Fts {
                    table,
                    budget,
                    text_column,
                    headline,
                    hydrate_document,
                    primary_key_indices,
                    hydrate_pks,
                } if fts_bridge::admits_rows(txn.mode(), budget, table) => {
                    prepaid = true;
                    let projected = size_of::<Row>()
                        + row.values.capacity() * size_of::<SqlValue>()
                        + row
                            .values
                            .iter()
                            .map(SqlValue::owned_heap_bytes)
                            .sum::<usize>();
                    budget.try_reserve(projected as u64)?;
                    fts_bridge::read_projected_row(
                        &mut **txn,
                        table.table_id,
                        physical_id,
                        RowLookup::Point,
                        &|idx| {
                            ((*hydrate_document || headline.is_some()) && idx == *text_column)
                                || hydrate_pks
                                    .iter()
                                    .any(|&pos| primary_key_indices[pos] == idx)
                        },
                        budget,
                    )?
                    .map(|(_, values, _)| values)
                }
                LateMaterializeSource::Table { table, .. }
                | LateMaterializeSource::Fts { table, .. } => crate::storage::table::read_row(
                    (**txn).inner_mut(),
                    table.table_id,
                    physical_id,
                )?,
            }
        };
        let mut full_row = fetched.ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "late materialization".into(),
            reason: format!("missing snapshot row {}", physical_id),
        })?;
        match source {
            LateMaterializeSource::Joined { .. } => unreachable!(),
            LateMaterializeSource::Table {
                deferred_indices, ..
            } => {
                for &idx in deferred_indices.iter() {
                    row.values[offset + idx] =
                        std::mem::replace(&mut full_row[idx], SqlValue::Null);
                }
            }
            LateMaterializeSource::Fts {
                text_column,
                primary_key_indices,
                headline,
                budget,
                hydrate_document,
                hydrate_pks,
                ..
            } => {
                let decoded = full_row.capacity() * size_of::<SqlValue>()
                    + full_row
                        .iter()
                        .map(SqlValue::owned_heap_bytes)
                        .sum::<usize>();
                let projected = size_of::<Row>()
                    + row.values.capacity() * size_of::<SqlValue>()
                    + row
                        .values
                        .iter()
                        .map(SqlValue::owned_heap_bytes)
                        .sum::<usize>();
                if !prepaid {
                    budget.try_reserve((decoded + projected) as u64)?;
                }
                if let Some((config, query)) = headline {
                    let SqlValue::Text(document) = &full_row[*text_column] else {
                        return Err(ExecutorError::InvalidOperation {
                            operation: "late materialization".into(),
                            reason: "FTS document column is not TEXT".into(),
                        });
                    };
                    row.values[offset + 3] =
                        SqlValue::Text(admitted_headline(budget, config, document, query)?);
                }
                for &pk_pos in hydrate_pks.iter() {
                    let idx = primary_key_indices[pk_pos];
                    row.values[offset + 4 + pk_pos] = if *hydrate_document && idx == *text_column {
                        budget.try_reserve(full_row[idx].owned_heap_bytes() as u64)?;
                        full_row[idx].clone()
                    } else {
                        std::mem::replace(&mut full_row[idx], SqlValue::Null)
                    };
                }
                if *hydrate_document {
                    row.values[offset + 1] =
                        std::mem::replace(&mut full_row[*text_column], SqlValue::Null);
                }
            }
        }
        Ok(())
    }
}

impl<'a, 'txn, S, T> RowIterator for LateMaterializeIterator<'a, 'txn, S, T>
where
    S: KVStore + 'txn,
    T: SqlTxn<'txn, S>,
{
    fn next_row(&mut self) -> Option<Result<Row>> {
        let row = match self.input.next_row()? {
            Ok(row) => row,
            Err(err) => return Some(Err(err)),
        };
        let initial = self.source.budget_mut().used_bytes();
        let mut row = row;
        let id = row.row_id;
        let result = Self::hydrate_row(&self.txn, &mut self.source, &mut row, id, 0).map(|()| row);
        let budget = self.source.budget_mut();
        if let Err(err) = budget.release(budget.used_bytes() - initial) {
            return Some(Err(err));
        }
        Some(result)
    }

    fn schema(&self) -> &[ColumnMetadata] {
        &self.schema
    }
}

fn prune_row_values(values: &mut [SqlValue], needed_columns: Option<&[bool]>) {
    let Some(mask) = needed_columns else {
        return;
    };
    for (idx, value) in values.iter_mut().enumerate() {
        if !mask.get(idx).copied().unwrap_or(true) {
            *value = SqlValue::Null;
        }
    }
}

fn posting_batch_for_budget(budget: &CheckedMemoryBudget, term_count: usize) -> usize {
    if term_count == 0 {
        return DEFAULT_POSTING_BATCH;
    }
    let Some(limit) = budget.limit_bytes() else {
        return DEFAULT_POSTING_BATCH;
    };
    if limit == 0 {
        return 1;
    }
    // Keep cursor buffers to at most 1 posting per cursor when tight so single-row fits at L.
    let half_budget = limit / 2;
    let per_term_bytes = half_budget / (term_count as u64).max(1);
    let cap = (per_term_bytes / (size_of::<u64>() as u64)).clamp(1, DEFAULT_POSTING_BATCH as u64);
    cap as usize
}

fn refill_cursor<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    index: &IndexMetadata,
    cursor: &mut TermPostingCursor,
    postings_batch: usize,
    budget: &mut CheckedMemoryBudget,
) -> Result<bool> {
    if cursor.exhausted {
        return Ok(false);
    }
    // Drop the previous allocation before selecting or reserving the next batch.
    let old_bytes = (cursor.buffer.capacity() * size_of::<u64>()) as u64;
    cursor.buffer = VecDeque::new();
    budget.release(old_bytes)?;
    let entry_bytes = cursor.entry_bytes();
    // Use at most half the available headroom for a bounded fetch. Actual output
    // width is reconciled after hydration by rewinding unconsumed posting tails.
    let mut fetch_cap = if budget.limit_bytes().is_some() {
        max_fitting_batch_len(budget, 2 * entry_bytes as u64, postings_batch.max(1)).unwrap_or(1)
    } else {
        postings_batch.max(1)
    };
    // The posting producer transfers this allocation to the cursor.
    let (batch, granted) = loop {
        let granted = (fetch_cap * entry_bytes) as u64;
        budget.try_reserve(granted)?;
        match fts_bridge::lookup_term_postings_from(
            txn,
            index,
            &cursor.term,
            cursor.next_row_id,
            fetch_cap,
            cursor.with_stats,
            budget,
        ) {
            Ok(batch) => break (batch, granted),
            Err(err) => {
                budget.release(granted)?;
                if fetch_cap == 1 || !matches!(err, ExecutorError::ResourceExhausted { .. }) {
                    return Err(err);
                }
                // The LSM reader and the posting output must fit simultaneously.
                fetch_cap = fetch_cap.div_ceil(2);
            }
        }
    };
    if batch.is_empty() {
        drop(batch);
        budget.release(granted)?;
        cursor.exhausted = true;
        return Ok(false);
    }
    let batch_bytes = (batch.capacity() * size_of::<u64>()) as u64;
    if batch_bytes > granted {
        if let Err(err) = budget.try_reserve(batch_bytes - granted) {
            drop(batch);
            budget.release(granted)?;
            return Err(err);
        }
    } else {
        budget.release(granted - batch_bytes)?;
    }
    let last_id = if cursor.with_stats {
        batch.len().checked_sub(2).map(|i| batch[i])
    } else {
        batch.last().copied()
    };
    let fetched = if cursor.with_stats {
        batch.len() / 2
    } else {
        batch.len()
    };
    cursor.next_row_id = match last_id.and_then(|last| last.checked_add(1)) {
        Some(next) => {
            if fetched < fetch_cap {
                cursor.exhausted = true;
            }
            next
        }
        None => {
            cursor.exhausted = true;
            u64::MAX
        }
    };
    cursor.buffer = batch.into();
    Ok(true)
}

// Heap heads remain owned and ordered. Re-read only the unconsumed tail;
// even a previously exhausted cursor must resume when its tail was discarded.
fn rewind_posting_buffers(
    cursors: &mut [TermPostingCursor],
    budget: &mut CheckedMemoryBudget,
) -> Result<()> {
    for cursor in cursors {
        // With stats, a non-empty buffer starts with the heap head's stats.
        let head_stats = cursor
            .with_stats
            .then(|| cursor.buffer.front().copied())
            .flatten();
        let first = cursor
            .buffer
            .get(usize::from(head_stats.is_some()))
            .copied();
        if let Some(first) = first {
            cursor.next_row_id = first;
            cursor.exhausted = false;
        }
        let bytes = (cursor.buffer.capacity() * size_of::<u64>()) as u64;
        let minimum_bytes = (4 * size_of::<u64>()) as u64;
        if bytes > minimum_bytes {
            cursor.buffer = VecDeque::new();
            budget.release(bytes - minimum_bytes)?;
            cursor.buffer = VecDeque::with_capacity(4);
        } else {
            cursor.buffer.clear();
        }
        if let Some(stats) = head_stats {
            cursor.buffer.push_back(stats);
        }
    }
    Ok(())
}

fn replenish_dirty_cursors<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    index: &IndexMetadata,
    cursors: &mut [TermPostingCursor],
    heap: &mut BinaryHeap<Reverse<(u64, usize)>>,
    postings_batch: usize,
    budget: &mut CheckedMemoryBudget,
) -> Result<()> {
    for (idx, cursor) in cursors.iter_mut().enumerate() {
        if cursor.needs_refill {
            cursor.needs_refill = false;
            if refill_cursor(txn, index, cursor, postings_batch, budget)?
                && let Some(id) = cursor.pop_front()
            {
                heap.push(Reverse((id, idx)));
            }
        }
    }
    Ok(())
}

fn schedule_cursor_next(
    cursors: &mut [TermPostingCursor],
    idx: usize,
    heap: &mut BinaryHeap<Reverse<(u64, usize)>>,
) {
    let cursor = &mut cursors[idx];
    cursor.retire_head();
    if let Some(next_id) = cursor.pop_front() {
        heap.push(Reverse((next_id, idx)));
    } else if !cursor.exhausted {
        cursor.needs_refill = true;
    }
}

fn next_dedup_posting<'txn, S: KVStore + 'txn, T: SqlTxn<'txn, S>>(
    txn: &mut T,
    index: &IndexMetadata,
    cursors: &mut [TermPostingCursor],
    heap: &mut BinaryHeap<Reverse<(u64, usize)>>,
    postings_batch: usize,
    budget: &mut CheckedMemoryBudget,
) -> Result<Option<(u64, u64)>> {
    replenish_dirty_cursors(txn, index, cursors, heap, postings_batch, budget)?;
    let Some(Reverse((row_id, idx))) = heap.pop() else {
        return Ok(None);
    };
    // Each cursor holds one heap entry, so the stats at its front belong to this posting.
    let mut stats = head_stats(&cursors[idx]);
    schedule_cursor_next(cursors, idx, heap);
    // Deduplicate identical row_ids across terms, releasing duplicate 8-byte charges.
    while heap
        .peek()
        .is_some_and(|Reverse((top_id, _))| *top_id == row_id)
    {
        let Reverse((_, dup_idx)) = heap.pop().expect("peeked duplicate");
        stats = combine_posting_stats(stats, head_stats(&cursors[dup_idx]));
        schedule_cursor_next(cursors, dup_idx, heap);
    }
    budget.try_reserve(size_of::<u64>() as u64)?;
    Ok(Some((row_id, stats)))
}

fn head_stats(cursor: &TermPostingCursor) -> u64 {
    if cursor.with_stats {
        cursor
            .buffer
            .front()
            .copied()
            .unwrap_or(fts_bridge::NO_POSTING_STATS)
    } else {
        fts_bridge::NO_POSTING_STATS
    }
}

/// Sum the term frequencies of one row's postings for distinct query terms. Every posting of
/// a row stores the same document length; any posting without stats leaves none.
fn combine_posting_stats(left: u64, right: u64) -> u64 {
    if left == fts_bridge::NO_POSTING_STATS || right == fts_bridge::NO_POSTING_STATS {
        return fts_bridge::NO_POSTING_STATS;
    }
    let (left_tf, left_len) = (left >> 32, left & u32::MAX as u64);
    let (right_tf, right_len) = (right >> 32, right & u32::MAX as u64);
    if left_len != right_len {
        return fts_bridge::NO_POSTING_STATS;
    }
    match left_tf.checked_add(right_tf) {
        Some(tf) if tf <= u32::MAX as u64 => (tf << 32) | left_len,
        _ => fts_bridge::NO_POSTING_STATS,
    }
}

/// Builtin rank `matched tokens / document tokens` from packed posting stats.
fn posting_rank(stats: u64) -> Option<f64> {
    (stats != fts_bridge::NO_POSTING_STATS).then(|| {
        let (tf, len) = (stats >> 32, stats & u32::MAX as u64);
        tf as f64 / len.max(1) as f64
    })
}

fn posting_cursors(
    terms: Vec<String>,
    with_stats: bool,
    budget: &mut CheckedMemoryBudget,
) -> Result<PostingState> {
    let count = terms.len();
    let old_slots = terms.capacity() * size_of::<String>();
    let string_bytes: u64 = terms.iter().map(|s| s.capacity() as u64).sum();
    budget.try_reserve(cursor_owner_bytes(terms.iter())? - string_bytes)?;
    let cursors = terms
        .into_iter()
        .map(|term| TermPostingCursor {
            term,
            buffer: VecDeque::new(),
            next_row_id: 0,
            with_stats,
            exhausted: false,
            needs_refill: true,
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    budget.release(old_slots as u64)?;
    Ok((cursors, BinaryHeap::with_capacity(count)))
}

fn cursor_owner_bytes<'a>(terms: impl ExactSizeIterator<Item = &'a String>) -> Result<u64> {
    let fixed = terms
        .len()
        .checked_mul(size_of::<TermPostingCursor>() + size_of::<Reverse<(u64, usize)>>());
    terms
        .fold(fixed, |total, term| {
            total.and_then(|bytes| bytes.checked_add(term.capacity()))
        })
        .map(|bytes| bytes as u64)
        .ok_or_else(|| ExecutorError::InvalidOperation {
            operation: "memory accounting".into(),
            reason: "cursor capacity overflow".into(),
        })
}

#[cfg(test)]
mod source_owner_tests {
    use super::*;

    #[test]
    fn cursor_terms_and_heap_slots_are_retained() {
        let mut term = String::with_capacity(40);
        term.push_str("cat");
        let cursors = [TermPostingCursor {
            term,
            buffer: VecDeque::new(),
            next_row_id: 0,
            with_stats: false,
            exhausted: false,
            needs_refill: true,
        }];
        // 64-bit layout: String 24 + deque 32 + id 8 + flags/padding 8;
        // heap pair 16 and retained term allocation 40.
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            cursor_owner_bytes(cursors.iter().map(|c| &c.term)).unwrap(),
            128
        );
    }
}
