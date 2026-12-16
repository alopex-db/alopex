# Issue 1019: reuse published release verification on main

Use case fixed on 2026-12-16 before implementation changes.

| ID | Actor and purpose | Trigger and inputs | Expected result | Boundary | Failure behavior | Acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| UC-1019-A | Maintainer integrates an already published release into protected main without repeating its product matrix | Actual single merge push `before` and `after`, newly incorporated annotated stable tag, official GitHub Release, public scenario report, complete source-bound CI run, and compared product/build-input trees | Focused process and security checks run; duplicate product jobs skip with an exact-source receipt | All main push workflows | Missing, ambiguous, stale, or mismatched product evidence blocks local reuse; a separately declared product change takes normal owner and qualification checks | Local positive and negative Git fixtures, workflow contract tests, actual main job inventory on the next eligible release |
| UC-1019-B | Maintainer pushes ordinary product or mixed work | Actual `before` and `after` or PR base/head and verified domain declaration | PR owner tests run; main product push runs composition checks | PR and main Actions | Release-like names, labels, or tags without complete proof cannot skip work | Fault cases and exact aggregate contract |
| UC-1019-C | Maintainer pushes workflow or contract changes without using hosted CI as a trial run (added 2026-12-16 before preflight implementation) | Exact local commit, repository pre-push hook, and local or configured SSH toolchain | Run the same deterministic contract command as PR CI before allowing the push | Local checkout or an existing trusted SSH host; hosted CI remains the official record | Missing tools, unreachable host, failed tests, or changed workflow command blocks the push | Local hook failure/success fixtures and a complete contract suite on a capable SSH host |
| UC-1019-D | Maintainer pushes an already published release merge to main without rerunning product preflight (added 2026-12-16 before local routing implementation) | Actual main target ref, remote `before`, checked-out merge `after`, and existing stable release tag with complete public evidence | Use the same release proof as hosted CI; retain contract checks but skip local product checks only on verified reuse | Repository pre-push hook, not PR topic branches | A tag name alone, stale base, failed remote proof, or changed product input selects ordinary product preflight | Positive and negative route fixtures; actual historical release merge proof; ordinary PR remains product route |
| UC-1019-F | Maintainer integrates a release with changed files inside a published package (added 2026-12-16 before package-boundary correction) | Stable tag, merge result, and files actually included by a released crate or wheel | Reject verification reuse even if the changed file is a test or example inside the package; continue the owning domain's checks | Release-reuse proof and local pre-push decision | A previous path exemption must not hide changed package bytes | Cargo package list for the historical v0.8.17 merge plus positive/negative Git fixtures |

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
   test fixtures may differ; those surfaces retain focused checks. A changed
   build input rejects reuse. An unowned input path blocks domain admission.
4. The route receipt binds `before`, `after`, tag, tagged SHA, qualification run
   and report identity. The aggregate accepts skipped product jobs only when
   the release route was proven for its exact source SHA.

The product/build-input comparison includes every file under publishable crate
roots, including tests, examples and README files when Cargo packages them.
It also compares root Cargo files and lockfile, toolchain inputs, vendor and
plugin trees, the Nim build script, parser asset manifest and toolchain action.
Changes outside those product/build domains do not become product changes only
because their paths are new. Their owning workflow contracts still run.

For a verified release merge, main CI retains domain selector fixtures,
process contracts and security audit. CLI, Python, native compatibility and
advisory product jobs skip. Parity and release process contract checks stay on;
parser asset hosts skip only when the qualified parser inputs are unchanged.
PR verification uses declared owners and affected consumers; explicit
`workflow_dispatch` still runs full qualification.
Each product workflow uses the same reusable proof job. Its failure or missing
output permits product jobs to run and prevents a green aggregate; an ordinary
`reuse=false` result selects the original product job set.

## Verification order

1. Synthetic Git fixture: valid annotated tag and merge, then changed product
   source, Cargo manifest/lock, build action, missing/old tag, multi-commit push
   and wrong release evidence. Reject every negative case before workflow edits.
2. Local workflow/aggregate tests for every main push owner, then full affected
   consumer contracts. Parse all workflow YAML and check the committed diff.
3. Hosted PR CI for the implementation. After the next eligible public release
   merge, enumerate all exact main push runs and jobs before closing #1019.

For contract and workflow changes, install the repository's pre-push hook with
`bash scripts/ci/install-prepush-hook.sh`. It runs the same
`scripts/ci/run-verification.sh contracts` command as the Release Process
Contract PR job against a clean archive of the commit being pushed. The gate
requires Python 3.11+, Ruby, Cargo and GNU `grep`/`stat` locally or on a reachable SSH alias in
the user's SSH configuration. It discovers a capable alias automatically; the
optional `alopex.preflightHost` Git setting pins one. Missing capability, a
changed workflow command, or a failed test blocks the push and keeps a local
log. The GitHub runner remains the source of official CI evidence and runs its
platform-specific product jobs independently.

The hook passes the real remote `before` and target ref to the local route. Only
an actual `main` merge that passes `check_published_main_reuse.py` uses
`published-reuse`; that route still runs the contract suite and skips the
local package owner check. Other pushes validate `Verification-Domains` against
the complete diff before running local contracts and selected owner checks.
An unowned path is rejected; it is never assumed to be a product input.
The owner command is shared with PR CI through `scripts/ci/run-pr-owner.sh`.

Rollback uses a protected-main PR reverting the routing change. Missing proof
always restores the prior product CI job set, so a rollback must confirm those
jobs start on its actual push SHA.

## Historical rehearsal

The published v0.8.17 tag peels to `62e890258a775a33f1e7d1fb823a6ac621938a88`.
The actual post-release merge `ba60238903c579723e809cfbba6188dbcc80f970`
has first parent `dfcdf0d7623624f7371a553cc262981151319c90`. An earlier
rehearsal incorrectly returned `reuse=true`: it ignored changes to
`crates/alopex-core/tests/perf_deterministic_regression.rs` and other crate
tests. `cargo package --list -p alopex-core` on the merged tree confirms that
file is included in the released crate. The corrected proof must return
`reuse=false` for this historical merge. Its published tag, full CI run
`48931931328`, and public report `run-48962549653-1.json` remain valid
publication evidence, but do not authorize reusing checks for different
package contents. The first eligible new merge is still needed for the positive
hosted case.
