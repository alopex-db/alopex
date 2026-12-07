# UC-684: WAL append short-write recovery regression

Fixed: 2026-12-07

Related contract: Alopex issue #682, completion condition 2 (short write and
fsync failure must not cause partial commit or duplicate replay), with the
prior-success preservation requirement in condition 4.

- Actor: Alopex core maintainer validating the LSM WAL single-writer path.
- Trigger: a WAL append encounters a writer that returns a successful short
  write, or returns an I/O error after writing a prefix.
- Input: a committed baseline key followed by an uncommitted key and a WAL
  append under a narrow test-only write boundary.
- Output: short successful writes complete the entry; an I/O failure leaves
  the earlier committed key/LSN recoverable, the failed commit invisible, and
  the database reopenable and cleanable.
- Exposure boundary: private core unit tests and local fixture only; no public
  API or on-disk format changes.
- Failure behavior: a failed append poisons the live WAL writer; recovery must
  honor only the durable valid prefix and permit reopen/cleanup.
- Acceptance checks: distinguish `Ok(n < len)` followed by successful
  remainder from a prefix physically written to the WAL file followed by an
  I/O error; exercise LSM commit/recovery, preserving baseline key and LSN and
  hiding the incomplete commit; inspect the public cooperative cancellation
  contract and record its boundary without conflating rollback or visitor
  errors with cancellation.
- Follow-up acceptance check: explicitly roll back a pending overflow value,
  reopen and confirm it remains invisible while the earlier commit survives,
  then commit a new key, reopen again, and confirm both committed keys survive
  while the rolled-back key remains absent.
- Cancellation boundary: `KeySearchCancellation::cancel` requests a shared
  atomic flag; `KVTransaction::search_keys_with_cancellation` observes it and
  returns `Error::SearchCancelled`. LSM checks while collecting the search
  page. This contract does not define transaction rollback, and
  `VisitError::Visitor` is a separate visit callback failure.
- Next-cell boundary: any follow-up test of transaction cancellation must use
  the public `search_keys_with_cancellation` call path and assert
  `SearchCancelled` separately from transaction rollback and visitor errors.
- Execution boundary: local focused test when the shared Cargo slot is
  released; this task prepares fixture/tests and static evidence only.
