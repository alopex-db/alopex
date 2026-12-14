use std::collections::BTreeSet;

use crate::executor::memory::{CheckedMemoryBudget, memory_limit_exceeded};
use alopex_core::kv::{
    KVStore, KVTransaction, ReadAdmission, VisitError, VisitFlow, VisitSelection,
};
use std::cell::RefCell;

use crate::catalog::IndexMetadata;
use crate::executor::{ExecutorError, Result};
use crate::fts;
use crate::storage::{SqlTxn, SqlValue};

pub(crate) struct FtsBridge;

impl FtsBridge {
    pub(crate) fn prepare(index: &mut IndexMetadata) -> Result<()> {
        let version = fts::analyzer_version(config(index)).map_err(invalid)?;
        if index.get_option("fts_analyzer_version").is_none() {
            index
                .options
                .push(("fts_analyzer_version".into(), version.into()));
        }
        validate_analyzer(index)?;
        match index.get_option("fts_format_version") {
            Some(crate::fts::INDEX_FORMAT_VERSION) => Ok(()),
            Some(version) => Err(ExecutorError::InvalidOperation {
                operation: "CREATE INDEX USING FTS".into(),
                reason: format!("unsupported FTS index format version '{version}'"),
            }),
            None => {
                index.options.push((
                    "fts_format_version".into(),
                    crate::fts::INDEX_FORMAT_VERSION.into(),
                ));
                Ok(())
            }
        }
    }

    pub(crate) fn validate(
        index: &IndexMetadata,
        data_type: &crate::planner::ResolvedType,
    ) -> Result<()> {
        if index.unique
            || index.column_indices.len() != 1
            || *data_type != crate::planner::ResolvedType::Text
        {
            return Err(ExecutorError::InvalidOperation {
                operation: "CREATE INDEX USING FTS".into(),
                reason: "FTS indexes require one non-unique TEXT column".into(),
            });
        }
        fts::tokenize(config(index), "").map_err(invalid)?;
        Ok(())
    }

    pub(crate) fn on_insert<'txn, S: KVStore + 'txn>(
        txn: &mut impl SqlTxn<'txn, S>,
        index: &IndexMetadata,
        row_id: u64,
        row: &[SqlValue],
    ) -> Result<()> {
        // Built-in analyzers rank by matched tokens over document tokens, so each posting
        // carries its term frequency and the document length and ranked term queries need
        // not re-read the row. Keys are unchanged and older readers never look at values.
        let with_stats = is_builtin(config(index));
        let (terms, doc_len) = row_term_counts(index, row)?;
        for (term, tf) in terms {
            let key = crate::storage::KeyEncoder::index_key(
                index.index_id,
                &SqlValue::Text(term),
                row_id,
            )?;
            let value = if with_stats {
                encode_posting_stats(tf, doc_len)
            } else {
                Vec::new()
            };
            txn.inner_mut().put(key, value)?;
        }
        Ok(())
    }

    pub(crate) fn on_delete<'txn, S: KVStore + 'txn>(
        txn: &mut impl SqlTxn<'txn, S>,
        index: &IndexMetadata,
        row_id: u64,
        row: &[SqlValue],
    ) -> Result<()> {
        let column = index.column_indices[0];
        let mut storage = txn.index_storage(index.index_id, false, vec![column]);
        for term in row_terms(index, row)? {
            let mut key = row.to_vec();
            key[column] = SqlValue::Text(term);
            storage.delete(&key, row_id)?;
        }
        Ok(())
    }

    pub(crate) fn on_update<'txn, S: KVStore + 'txn>(
        txn: &mut impl SqlTxn<'txn, S>,
        index: &IndexMetadata,
        row_id: u64,
        old_row: &[SqlValue],
        new_row: &[SqlValue],
    ) -> Result<()> {
        if old_row[index.column_indices[0]] == new_row[index.column_indices[0]] {
            return Ok(());
        }
        Self::on_delete(txn, index, row_id, old_row)?;
        Self::on_insert(txn, index, row_id, new_row)
    }
}

pub(crate) fn index_candidate_terms(
    index: &IndexMetadata,
    query: &fts::Query,
    budget: &mut crate::executor::memory::CheckedMemoryBudget,
) -> Result<Option<Vec<String>>> {
    fn visit<'a>(query: &'a fts::Query, f: &mut impl FnMut(&'a str)) -> bool {
        match query {
            fts::Query::Term {
                text,
                prefix: false,
            } => {
                f(text);
                true
            }
            fts::Query::And(a, b) | fts::Query::Or(a, b) | fts::Query::Phrase(a, b) => {
                visit(a, f) && visit(b, f)
            }
            _ => false,
        }
    }
    validate_analyzer(index)?;
    let mut count = 0;
    if !visit(query, &mut |_| count += 1) {
        return Ok(None);
    }
    let scratch = (count * size_of::<&str>()) as u64;
    budget.try_reserve(scratch)?;
    let mut terms = Vec::with_capacity(count);
    visit(query, &mut |term| terms.push(term));
    terms.sort_unstable();
    terms.dedup();
    let bytes = terms.len() * size_of::<String>() + terms.iter().map(|s| s.len()).sum::<usize>();
    let result = budget
        .try_reserve(bytes as u64)
        .map(|()| terms.iter().map(|s| (*s).to_owned()).collect());
    drop(terms);
    budget.release(scratch)?;
    result.map(Some)
}

struct SourceAdmission<'a>(RefCell<&'a mut CheckedMemoryBudget>);

impl ReadAdmission for SourceAdmission<'_> {
    fn reserve(&self, bytes: usize) -> alopex_core::Result<()> {
        let mut budget = self.0.borrow_mut();
        budget
            .try_reserve(bytes as u64)
            .map_err(|_| alopex_core::Error::MemoryLimitExceeded {
                limit: budget.limit_bytes().unwrap_or(u64::MAX) as usize,
                requested: budget.used_bytes().saturating_add(bytes as u64) as usize,
            })
    }

    fn release(&self, bytes: usize) {
        self.0
            .borrow_mut()
            .release(bytes as u64)
            .expect("paired storage admission");
    }
}

// JSON's canonicalizing decoder needs a separately bounded parse workspace.
// Keep the existing decoder for declared JSON, including nested JSON fields.
pub(crate) fn admits_rows(
    mode: alopex_core::types::TxnMode,
    budget: &CheckedMemoryBudget,
    table: &crate::catalog::TableMetadata,
) -> bool {
    fn has_json(ty: &crate::planner::ResolvedType) -> bool {
        use crate::planner::ResolvedType::*;
        match ty {
            Json => true,
            Array(t) => has_json(t),
            Map { key, value } => has_json(key) || has_json(value),
            Struct(fields) => fields.iter().any(|(_, t)| has_json(t)),
            _ => false,
        }
    }
    mode == alopex_core::types::TxnMode::ReadOnly
        && budget.limit_bytes().is_some()
        && table
            .columns
            .iter()
            .all(|column| !has_json(&column.data_type))
}

#[derive(Clone, Copy)]
pub(crate) enum RowLookup {
    Point,
    FirstFrom,
}

/// The caller takes ownership of the decoded capacity reservation with the values.
#[cfg(test)]
pub(crate) fn read_row<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    table: u32,
    row_id: u64,
    lookup: RowLookup,
    budget: &mut CheckedMemoryBudget,
) -> Result<Option<(u64, Vec<SqlValue>, usize)>> {
    read_projected_row(txn, table, row_id, lookup, &|_| true, budget)
}

pub(crate) fn read_projected_row<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    table: u32,
    row_id: u64,
    lookup: RowLookup,
    selected: &dyn Fn(usize) -> bool,
    budget: &mut CheckedMemoryBudget,
) -> Result<Option<(u64, Vec<SqlValue>, usize)>> {
    use crate::executor::memory::map_core_memory_error;
    use crate::storage::{RowCodec, codec::AdmittedDecodeError};
    let mut start = [0u8; 13];
    start[0] = 1;
    start[1..5].copy_from_slice(&table.to_be_bytes());
    start[5..].copy_from_slice(&row_id.to_be_bytes());
    let mut end = [0xff; 14];
    end[..5].copy_from_slice(&start[..5]);
    let selection = match lookup {
        RowLookup::Point => VisitSelection::Point(&start),
        RowLookup::FirstFrom => VisitSelection::Range(&start, &end),
    };
    let admission = SourceAdmission(RefCell::new(budget));
    let mut outcome = Ok(None);
    let visit =
        txn.inner_mut()
            .visit_entries_admitted(selection, true, &admission, &mut |key, value| {
                let key =
                    alopex_core::CanonicalRowKey::decode(key).map_err(|_| VisitError::Visitor)?;
                let bytes = value.ok_or(VisitError::Visitor)?;
                let mut granted = 0;
                outcome = match RowCodec::decode_projected_admitted(bytes, selected, |n| {
                    admission.reserve(n)?;
                    granted = n;
                    Ok(n)
                }) {
                    Ok(row) => {
                        let (values, bytes) = row.into_parts();
                        Ok(Some((key.row_id(), values, bytes)))
                    }
                    Err(err) => {
                        admission.release(granted);
                        Err(match err {
                            AdmittedDecodeError::Admission(e) => map_core_memory_error(e),
                            AdmittedDecodeError::Storage(e) => e.into(),
                            AdmittedDecodeError::Corrupt(reason) => {
                                crate::storage::StorageError::CorruptedData {
                                    reason: reason.into(),
                                }
                                .into()
                            }
                            AdmittedDecodeError::UnsupportedJson => {
                                crate::storage::StorageError::CorruptedData {
                                    reason: "JSON value in a table without JSON columns".into(),
                                }
                                .into()
                            }
                        })
                    }
                };
                Ok(VisitFlow::Break(()))
            });
    if let Err(err) = visit {
        if let Ok(Some((_, values, n))) = outcome {
            drop(values);
            admission.release(n);
        }
        return Err(match err {
            VisitError::AdmissionDenied { limit, requested } => {
                memory_limit_exceeded(requested as u64, limit as u64)
            }
            VisitError::Storage(e) => e.into(),
            other => invalid(format!("FTS row storage visit: {other:?}")),
        });
    }
    outcome
}

/// Count the visible rows of a row table by visiting its row keys only.
///
/// Values are never read or decoded, so `COUNT(*)` costs one key walk instead of
/// materializing every row. Returns `None` where the backend cannot serve a key-only
/// snapshot visit (read-write transactions, backends without admitted visits); the
/// caller then runs the ordinary aggregate.
pub(crate) fn count_table_rows<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    table: u32,
    budget: &mut CheckedMemoryBudget,
) -> Result<Option<u64>> {
    if txn.mode() != alopex_core::types::TxnMode::ReadOnly {
        return Ok(None);
    }
    // Row keys are namespace 0x01, table ID, then an 8-byte RowID.
    let mut start = [0u8; 5];
    start[0] = 1;
    start[1..5].copy_from_slice(&table.to_be_bytes());
    let mut end = [0xff; 14];
    end[..5].copy_from_slice(&start);
    let admission = SourceAdmission(RefCell::new(budget));
    let mut count = 0u64;
    let visit = txn.inner_mut().visit_entries_admitted(
        VisitSelection::Range(&start, &end),
        false,
        &admission,
        &mut |_, _| {
            count += 1;
            Ok(VisitFlow::Continue(()))
        },
    );
    match visit {
        Ok(_) => Ok(Some(count)),
        Err(VisitError::Unsupported) => Ok(None),
        Err(VisitError::AdmissionDenied { limit, requested }) => {
            Err(memory_limit_exceeded(requested as u64, limit as u64))
        }
        Err(VisitError::Storage(e)) => Err(e.into()),
        Err(other) => Err(invalid(format!("row count storage visit: {other:?}"))),
    }
}

pub(crate) fn lookup_term_postings_from<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    index: &IndexMetadata,
    term: &str,
    start_row_id: u64,
    limit: usize,
    with_stats: bool,
    budget: &mut CheckedMemoryBudget,
) -> Result<Vec<u64>> {
    validate_analyzer(index)?;
    // With stats, each row ID is followed by its packed posting stats.
    let width = if with_stats { 2 } else { 1 };
    if txn.mode() == alopex_core::types::TxnMode::ReadOnly {
        // Text index prefix: namespace, index ID, text tag, UTF-8 and terminator.
        let key_len = 7 + term.len() + 8;
        let bounds_bytes = (2 * key_len + 1) as u64;
        budget.try_reserve(bounds_bytes)?;
        let result = {
            let mut start = Vec::with_capacity(key_len);
            start.push(0x02);
            start.extend_from_slice(&index.index_id.to_be_bytes());
            start.push(0x05);
            start.extend_from_slice(term.as_bytes());
            start.push(0);
            let mut end = Vec::with_capacity(key_len + 1);
            end.extend_from_slice(&start);
            end.extend_from_slice(&[0xff; 9]);
            start.extend_from_slice(&start_row_id.to_be_bytes());
            // Caller has already granted limit * sizeof(u64), doubled when stats are wanted.
            let mut ids = Vec::with_capacity(width * limit);
            let visit = txn.inner_mut().visit_entries_admitted(
                VisitSelection::Range(&start, &end),
                with_stats,
                &SourceAdmission(RefCell::new(budget)),
                &mut |key, value| {
                    if key.len() == key_len {
                        ids.push(u64::from_be_bytes(key[key_len - 8..].try_into().unwrap()));
                        if with_stats {
                            ids.push(pack_posting_stats(value.and_then(decode_posting_stats)));
                        }
                    }
                    Ok(if ids.len() == width * limit {
                        VisitFlow::Break(())
                    } else {
                        VisitFlow::Continue(())
                    })
                },
            );
            visit.map(|_| ids)
        };
        budget.release(bounds_bytes)?;
        match result {
            Ok(found) => return Ok(found),
            Err(VisitError::AdmissionDenied { limit, requested }) => {
                return Err(memory_limit_exceeded(requested as u64, limit as u64));
            }
            Err(VisitError::Storage(err)) => return Err(err.into()),
            Err(VisitError::Unsupported) if budget.limit_bytes().is_none() => (),
            Err(err) => return Err(invalid(format!("FTS posting storage visit: {err:?}"))),
        }
    }
    let column = index.column_indices[0];
    let mut storage = txn.index_storage(index.index_id, false, vec![column]);
    let ids = storage.lookup_from(&SqlValue::Text(term.to_owned()), start_row_id, limit)?;
    if !with_stats {
        return Ok(ids);
    }
    // This path reads keys only: postings without stats send their rows to verification.
    Ok(ids
        .into_iter()
        .flat_map(|id| [id, NO_POSTING_STATS])
        .collect())
}

/// Packed `(term frequency, document tokens)` of one posting, or [`NO_POSTING_STATS`].
pub(crate) const NO_POSTING_STATS: u64 = u64::MAX;

fn pack_posting_stats(stats: Option<(u32, u32)>) -> u64 {
    match stats {
        Some((tf, len)) => ((tf as u64) << 32) | len as u64,
        None => NO_POSTING_STATS,
    }
}

pub(crate) fn validate_analyzer(index: &IndexMetadata) -> Result<()> {
    let name = config(index);
    let validation_error = |reason| ExecutorError::InvalidOperation {
        operation: "FTS index analyzer validation".into(),
        reason,
    };
    let expected = fts::analyzer_version(name).map_err(validation_error)?;
    let stored = index.get_option("fts_analyzer_version");
    let legacy = stored.is_none()
        && (name.eq_ignore_ascii_case("simple") || name.eq_ignore_ascii_case("english"));
    if !legacy && stored != Some(expected) {
        return Err(validation_error(format!(
            "incompatible analyzer '{name}'; rebuild the FTS index"
        )));
    }
    Ok(())
}

pub(crate) fn config(index: &IndexMetadata) -> &str {
    index
        .options
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("config"))
        .map_or("simple", |(_, value)| value)
}

fn row_terms(index: &IndexMetadata, row: &[SqlValue]) -> Result<BTreeSet<String>> {
    validate_analyzer(index)?;
    if index.get_option("fts_format_version") != Some(fts::INDEX_FORMAT_VERSION) {
        return Err(invalid(
            "unsupported or missing FTS index format version".into(),
        ));
    }
    match &row[index.column_indices[0]] {
        SqlValue::Null => Ok(BTreeSet::new()),
        SqlValue::Text(document) => Ok(fts::tokenize(config(index), document)
            .map_err(invalid)?
            .into_iter()
            .map(|token| token.text)
            .collect()),
        other => Err(ExecutorError::InvalidOperation {
            operation: "FTS index maintenance".into(),
            reason: format!("expected TEXT, found {}", other.type_name()),
        }),
    }
}

fn is_builtin(config: &str) -> bool {
    config.eq_ignore_ascii_case("simple") || config.eq_ignore_ascii_case("english")
}

/// Leading byte of a posting value that carries `(term frequency, document tokens)`.
const POSTING_STATS_V1: u8 = 1;

/// Encode a posting's ranking statistics: version byte, then both counts little-endian.
pub(crate) fn encode_posting_stats(term_frequency: u32, document_tokens: u32) -> Vec<u8> {
    let mut value = Vec::with_capacity(9);
    value.push(POSTING_STATS_V1);
    value.extend_from_slice(&term_frequency.to_le_bytes());
    value.extend_from_slice(&document_tokens.to_le_bytes());
    value
}

/// Decode a posting value written by [`encode_posting_stats`]. Postings written by
/// releases before the statistics existed have an empty value and decode to `None`, as
/// does any value this release does not understand; callers then score from the row.
pub(crate) fn decode_posting_stats(value: &[u8]) -> Option<(u32, u32)> {
    match value {
        [POSTING_STATS_V1, rest @ ..] if rest.len() == 8 => Some((
            u32::from_le_bytes(rest[..4].try_into().ok()?),
            u32::from_le_bytes(rest[4..].try_into().ok()?),
        )),
        _ => None,
    }
}

/// Each distinct document token with its occurrence count, and the document's token count.
fn row_term_counts(
    index: &IndexMetadata,
    row: &[SqlValue],
) -> Result<(std::collections::BTreeMap<String, u32>, u32)> {
    validate_analyzer(index)?;
    if index.get_option("fts_format_version") != Some(fts::INDEX_FORMAT_VERSION) {
        return Err(invalid(
            "unsupported or missing FTS index format version".into(),
        ));
    }
    let mut counts = std::collections::BTreeMap::new();
    match &row[index.column_indices[0]] {
        SqlValue::Null => Ok((counts, 0)),
        SqlValue::Text(document) => {
            let tokens = fts::tokenize(config(index), document).map_err(invalid)?;
            let doc_len = u32::try_from(tokens.len()).unwrap_or(u32::MAX);
            for token in tokens {
                let tf: &mut u32 = counts.entry(token.text).or_default();
                *tf = tf.saturating_add(1);
            }
            Ok((counts, doc_len))
        }
        other => Err(ExecutorError::InvalidOperation {
            operation: "FTS index maintenance".into(),
            reason: format!("expected TEXT, found {}", other.type_name()),
        }),
    }
}

fn invalid(reason: String) -> ExecutorError {
    ExecutorError::InvalidOperation {
        operation: "FTS index maintenance".into(),
        reason,
    }
}

#[cfg(test)]
mod admitted_storage_tests {
    use super::*;
    use crate::executor::memory::{MemoryPolicy, SpillPolicy};
    use crate::storage::{KeyEncoder, RowCodec, TxnBridge};
    use alopex_core::kv::memory::MemoryKV;
    use std::sync::Arc;

    fn dictionary_change_test_tokens(
        _config: &str,
        _text: &str,
    ) -> std::result::Result<Vec<crate::fts::Token>, String> {
        Ok(Vec::new())
    }

    fn index_with_options(options: Vec<(&str, &str)>) -> IndexMetadata {
        let mut index = IndexMetadata::new(1, "docs_body_fts", "docs", vec!["body".into()]);
        index.options = options
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        index
    }

    #[test]
    fn legacy_builtin_indexes_without_analyzer_version_remain_compatible() {
        for config in ["simple", "english"] {
            let index = index_with_options(vec![("config", config)]);
            validate_analyzer(&index).unwrap();
        }
    }

    #[test]
    fn changed_dictionary_version_requires_rebuilding_the_index() {
        crate::fts::register_analyzer(
            "dictionary_change_test",
            "dictionary-v2",
            dictionary_change_test_tokens,
        )
        .unwrap();
        let old = index_with_options(vec![
            ("config", "dictionary_change_test"),
            ("fts_analyzer_version", "dictionary-v1"),
        ]);
        let error = validate_analyzer(&old).unwrap_err().to_string();
        assert!(error.contains("incompatible analyzer 'dictionary_change_test'"));
        assert!(error.contains("rebuild the FTS index"));

        let current = index_with_options(vec![
            ("config", "dictionary_change_test"),
            ("fts_analyzer_version", "dictionary-v2"),
        ]);
        validate_analyzer(&current).unwrap();
    }

    #[test]
    fn point_and_range_deny_before_row_materialization() {
        let bridge = TxnBridge::new(Arc::new(MemoryKV::new()));
        let mut writer = bridge.begin_write().unwrap();
        let encoded = RowCodec::encode(&[SqlValue::Blob(vec![3; 65536])]);
        writer
            .inner_mut()
            .put(KeyEncoder::row_key(7, 19), encoded)
            .unwrap();
        writer.commit().unwrap();
        let mut read = bridge.begin_read().unwrap();
        let bytes = 65536 + size_of::<SqlValue>();
        let dir = tempfile::tempdir().unwrap();
        for spill in [
            SpillPolicy::FailFast,
            SpillPolicy::SpillToDisk {
                directory: dir.path().into(),
            },
        ] {
            for lookup in [RowLookup::Point, RowLookup::FirstFrom] {
                for limit in [bytes - 1, bytes, bytes + 1] {
                    let mut budget = CheckedMemoryBudget::new(Some(MemoryPolicy::new(
                        Some(limit as u64),
                        spill.clone(),
                    )));
                    let before = RowCodec::materializations();
                    let result = read_row(&mut read, 7, 19, lookup, &mut budget);
                    if limit < bytes {
                        assert!(matches!(
                            result,
                            Err(ExecutorError::ResourceExhausted { .. })
                        ));
                        assert_eq!(RowCodec::materializations(), before);
                    } else {
                        let (id, row, charge) = result.unwrap().unwrap();
                        assert_eq!(id, 19);
                        assert_eq!(charge, bytes);
                        assert_eq!(RowCodec::materializations(), before + 1);
                        assert_eq!(budget.used_bytes(), bytes as u64);
                        drop(row);
                        budget.release(charge as u64).unwrap();
                    }
                    assert_eq!(budget.used_bytes(), 0);
                }
            }
        }
    }
}
