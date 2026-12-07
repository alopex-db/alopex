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
        let column = index.column_indices[0];
        let mut storage = txn.index_storage(index.index_id, false, vec![column]);
        for term in row_terms(index, row)? {
            let mut key = row.to_vec();
            key[column] = SqlValue::Text(term);
            storage.insert(&key, row_id)?;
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

struct PostingAdmission<'a>(RefCell<&'a mut CheckedMemoryBudget>);

impl ReadAdmission for PostingAdmission<'_> {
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

pub(crate) fn lookup_term_postings_from<'txn, S: KVStore + 'txn>(
    txn: &mut impl SqlTxn<'txn, S>,
    index: &IndexMetadata,
    term: &str,
    start_row_id: u64,
    limit: usize,
    budget: &mut CheckedMemoryBudget,
) -> Result<Vec<u64>> {
    validate_analyzer(index)?;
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
            // Caller has already granted limit * sizeof(u64).
            let mut ids = Vec::with_capacity(limit);
            let visit = txn.inner_mut().visit_entries_admitted(
                VisitSelection::Range(&start, &end),
                false,
                &PostingAdmission(RefCell::new(budget)),
                &mut |key, _| {
                    if key.len() == key_len {
                        ids.push(u64::from_be_bytes(key[key_len - 8..].try_into().unwrap()));
                    }
                    Ok(if ids.len() == limit {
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
            Ok(ids) => return Ok(ids),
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
    Ok(storage.lookup_from(&SqlValue::Text(term.to_owned()), start_row_id, limit)?)
}

pub(crate) fn validate_analyzer(index: &IndexMetadata) -> Result<()> {
    let name = config(index);
    let expected = fts::analyzer_version(name).map_err(invalid)?;
    let stored = index.get_option("fts_analyzer_version");
    let legacy = stored.is_none()
        && (name.eq_ignore_ascii_case("simple") || name.eq_ignore_ascii_case("english"));
    if !legacy && stored != Some(expected) {
        return Err(invalid(format!(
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

fn invalid(reason: String) -> ExecutorError {
    ExecutorError::InvalidOperation {
        operation: "FTS index maintenance".into(),
        reason,
    }
}
