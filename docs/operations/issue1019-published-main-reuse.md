# Issue 1019: reuse published release verification on main

Use case fixed on 2026-12-16 before implementation changes.

| ID | Actor and purpose | Trigger and inputs | Expected result | Boundary | Failure behavior | Acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| UC-1019-A | Maintainer integrates an already published release into protected main without repeating its product matrix | Actual single merge push `before` and `after`, newly incorporated annotated stable tag, official GitHub Release, public scenario report, complete source-bound CI run, and compared product/build-input trees | Focused process and security checks run; duplicate product jobs skip with an exact-source receipt | All main push workflows | Any missing, ambiguous, stale, or mismatched evidence selects normal product CI | Local positive and negative Git fixtures, workflow contract tests, actual main job inventory on the next eligible release |
| UC-1019-B | Maintainer pushes ordinary product or mixed work | Actual `before` and `after` or PR base/head | Existing product verification runs | PR and main Actions | Release-like names, labels, or tags without complete proof cannot skip work | Fault cases and exact aggregate contract |

The existing `vX.Y.Z` tag identifies the qualified source. A second tag on the
main merge would appear after its push and cannot justify skipping jobs that the
push has already started. No new tag is introduced.

## Evidence and routing

The release reuse decision requires all of the following:

1. A single protected-main merge push: `after` has two parents and its first
   parent equals the actual push `before` SHA. A single stable annotated tag is
   newly contained in the merge's second parent and absent from `before`.
2. The tag has an official, published, non-draft, non-prerelease GitHub Release.
   A successful public scenario report in `alopex-db/docs@main` binds the same
   version, Python tag and peeled commit SHA. A completed, successful full
   composition CI run on that exact tagged SHA passes `check_qualification.py`.
3. Every product/build input in the merge result has the same Git tree entry as
   the tagged source: Cargo manifests and lockfile, Rust toolchain inputs,
   shipped crate and vendor sources, Python plugin sources, and the Nim parser
   build script and action. Main-only documentation, workflow contracts and
   test fixtures may differ; those surfaces retain focused checks. An unknown
   input path or a changed build input selects product CI.
4. The route receipt binds `before`, `after`, tag, tagged SHA, qualification run
   and report identity. The aggregate accepts skipped product jobs only when
   the release route was proven for its exact source SHA.

For a verified release merge, main CI retains source classifier fixtures,
process contracts and security audit. CLI, Python, native compatibility and
advisory product jobs skip. Parity and release process contract checks stay on;
parser asset hosts skip only when the qualified parser inputs are unchanged.
PR and `workflow_dispatch` qualification behavior remains unchanged.

## Verification order

1. Synthetic Git fixture: valid annotated tag and merge, then changed product
   source, Cargo manifest/lock, build action, missing/old tag, multi-commit push
   and wrong release evidence. Reject every negative case before workflow edits.
2. Local workflow/aggregate tests for every main push owner, then full affected
   consumer contracts. Parse all workflow YAML and check the committed diff.
3. Hosted PR CI for the implementation. After the next eligible public release
   merge, enumerate all exact main push runs and jobs before closing #1019.

Rollback uses a protected-main PR reverting the routing change. Missing proof
always restores the prior product CI job set, so a rollback must confirm those
jobs start on its actual push SHA.
