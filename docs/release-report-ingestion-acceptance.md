# Release report ingestion acceptance

## Use case: UC-431-RECEIVER-ACK-BEFORE-CLEANUP

The Alopex report publisher sends one immutable verification or publication-
failure bundle to the existing docs receiver. It supplies the exact source
run/attempt plus a unique dispatch correlation ID, waits for the matching docs
workflow on the selected ref to finish successfully, confirms every expected
public byte, and only then deletes the source branch. A rejected dispatch,
missing receiver run, failed run, timeout, or byte mismatch keeps the source
branch available for recovery. The candidate route must leave docs `main`
unchanged; the later main-ref route must prove the same receiver completion and
anonymous retrieval on docs `main`.

This issue has two distinct gates. The code change can be reviewed and handed
off without a product release or a merge to either repository's main branch.
The normal production-route check below is a later integration gate; it must not
be reported as passed based on local fixtures.

## Candidate acceptance (before main integration)

Use the saved successful verification artifact from run `47833218844` as the
source. Keep the original artifact private. Derive the allowlisted public JSON
and Markdown pair, preserving run identity and verification outcome, and check
that their SHA-256 values match the exact bytes supplied to the receiver
contract. The local Alopex and docs contract tests must also pass, including
workflow input construction, strict schema/path/inventory checks, idempotent
same-byte retry, and rejection of changed bytes, partial pairs, unsafe
diagnostics and run/attempt mismatches.

This gate validates the candidate code and saved evidence without publishing
to docs main. It is not the cross-repository Actions E2E gate below.

## Normal production-route integration gate

The Alopex publisher starts the docs receiver with `workflow_dispatch` on the
explicit `main` ref. The fine-grained token therefore needs only Actions write
permission on `alopex-db/docs`; no Contents write permission is needed for the
dispatch API. This gate exercises the new docs receiver only after that receiver
code is integrated into docs main. This is a docs integration requirement, not a
product release requirement.

## Normal route

For one successful producer run, record the immutable verification run ID,
attempt, version and SHA-256 of the public JSON/Markdown artifact pair. Confirm
that raw verifier logs and diagnostics remain in private run evidence and are
absent from both public files.

Then confirm the real route in this order:

1. The Alopex publisher validates the artifact against its producing run,
   writes the immutable report branch, and dispatches the docs workflow on
   `main` with exact `version`, `run_id`, `run_attempt`, and report kind
   (`verification` or `publication_failure`). It must receive HTTP 204, then
   wait for the docs workflow run correlated to that exact source run/attempt
   and verify its terminal success before checking bytes or deleting the source
   branch.
2. The docs receiver validates the event identity, selects only the one report
   or publication-failure branch named by that event, validates its source
   identity, and imports the JSON/Markdown pair together. A successful full
   scenario report may also update the canonical pair; otherwise the event
   produces only the per-run pair. An event-bound workflow run must never fan out to
   every pending branch for the version: unrelated stale
   or unsafe report branches must not block or enter a run-bound publication.
   Scheduled and explicitly unscoped maintenance scans may retain the
   all-pending behavior.
3. The docs main commit contains both per-run files, and each file's SHA-256
   equals the corresponding public artifact hash byte for byte.
4. Unauthenticated HTTP GETs of both committed raw files return those same
   bytes and hashes.
5. A missing receiver run, receiver failure, or receiver timeout fails closed
   and keeps the source report branch for retry. Only after receiver success
   and all checks above succeed does the Alopex publisher delete the source
   report branch.

The saved-artifact recovery workflow defaults to the existing docs candidate
branch. Its explicit `main` destination exercises the same
`workflow_dispatch` contract after the receiver change is on docs main; it
records the pre-run main SHA, publishes only the event-bound failure bundle,
checks every public byte, and removes the temporary Alopex evidence branch
only after confirmation.

## Publication failure and recovery

Keep the original verification result and publication result separate. Cause
or fixture each publication stage to fail independently: artifact retrieval,
report validation, source branch retention, event dispatch, docs ingestion and
source branch cleanup. For every case, verify that the original verification
outcome is unchanged and the recovery artifact preserves the original
evidence. If a historical original contains private logs, retain it privately
and publish only a regenerated, allowlisted pair with the same run identity and
verification outcome.

After a failure, retry through the docs receiver's workflow dispatch or
scheduled scan using the same version and immutable run/attempt pair. Identical
bytes must be idempotent; changed bytes, missing halves, extra files, unsafe
diagnostics and run/attempt mismatches must fail without partial writes. Source
branches remain available until anonymous retrieval and SHA-256 checks pass
for every expected original and publication-failure file.

## Evidence required for the integration gate

The integration record must link the producer run, docs receiver run, retained
artifact identities, docs main commit, anonymous retrieval results and all
per-file SHA-256 values. Record the normal and failure paths separately. Keep
this evidence separate from candidate acceptance; do not claim production-route
integration until each item is present.
