# Development owns verification

UC-DEV-LOCAL-VERIFICATION, fixed 2026-12-14 before implementation, supersedes
the provisional admission-only UC-DEV-ADMISSION. The goal is to complete as much
verification as possible during development and avoid heavy repeated PR CI.
Research and adoption rationale: [project evidence](development-verification-research.md).

## Stage contracts

| Stage / owner | Input → output | Admission and pass | Stop / next action |
| --- | --- | --- | --- |
| Development / implementer | UC, diff, failure reproduction → fixed behavior and regression | Real boundary assertion, focused tests, affected consumers, lint, faults/edges, shared-interface review | Diagnose locally; no trial pushes |
| Local verification / implementer | Selected source/profile/tools → executed commands and private receipt | Shared executable profiles; selected checks all pass; source unchanged; record unavailable platform checks | Missing tool/failure is incomplete, never a pass |
| Review / reviewer and implementer | Diff + local evidence → resolved findings and integration scope | User behavior, test depth, dependencies and risks reviewed; fix locally | No CI substitution for implementation review |
| PR / CI owner | Locally ready reviewed source → fast official contracts and platform evidence | Existing required aggregate validates jobs assigned to PR, builds/security and source-bound functional gates | Preserve failure, audit affected downstream path locally before retry |
| Candidate composition / integration owner | Dependency-ordered PRs → exact candidate SHA and full integration evidence | Full workspace/toolchain/coverage tests on composed source; no dropping OS/architecture coverage | Different candidate invalidates qualification; PR greens alone insufficient |
| Release qualification / release owner | Exact candidate and pinned assets → compatibility/performance/functional acceptance | Complete all pre-release criteria before RC/stable publication | Never defer to shipped-product reports |
| Publication / maintainer | Qualified candidate + separate decision → approved tags/assets | Normal release process and actual authorization | Local success/CI admission does not authorize publication |
| Follow-up / original owner | Official run and delivery → issue acceptance and evidence | Own CI to completion, read back result, retain compact evidence and reclaim obsolete outputs | Keep unresolved criteria at their issue owner |

Development includes preparing dependencies, toolchains, native parser, Python
extension and runtime loaders; reproducing faults, testing affected consumers,
reviewing the diff and making repairs. The developer owns these until they pass.
A test author also owns the test's oracle and boundary: a mocked external tool
result cannot establish real interoperability. A source-bound failing assertion
is retained when a product defect is exposed and routed through the release lane.

## Implementation and acceptance contract

Add shared executable verification profiles for clippy, full workspace tests,
coverage and isolated Python Rust tests. CI and local execution use the same
commands. Add a local driver that invokes existing `run-lane-ci.sh` preparation,
serializes the shared target per host and writes a private receipt only on a
successful unchanged-source run. A focused profile remains available during
iteration; the implementer must expand to affected consumers before review.

Move repeated beta clippy, full workspace compatibility tests, coverage and full
current-surface verification from
per-PR execution to main/integration/release composition pushes. PRs retain
stable clippy, formatting, formal checks, builds, security and native smoke checks. Preserve the complete moved
commands at candidate stage and the final aggregate's failure behavior. No
protected check name, ruleset, assertion, release gate or publication requirement
is removed. CI still owns independent official evidence at its actual boundary.

Tests must execute actual entrypoints against temporary Git repositories and
literal expected commands/conditions. Cover missing profiles/tools, failing
commands, dirty/changed source, source-bound receipts and existing busy-host
lock. Verify PR/candidate aggregate outcomes for every failed/skipped dependency,
and mutation of stage policy. Run full existing workflow contract consumers.
A local driver's success does not prove another OS, hosted allocation or release
qualification. Receipt is private preparation evidence, not a forgeable shortcut
to a protected official check.

## Evidence reuse and admission

Reuse Cargo build outputs through the existing shared target and fixed profiles.
Receipts bind source tree, profile and tools. Do not reuse successful test results
across changed inputs, toolchains, platform, features or environment. Source
unchanged alone does not prove unchanged external dependencies. No new shared
cache service or receipt-upload security boundary is introduced.

Before CI-triggering push/PR/merge/dispatch, the integration owner reviews every
matching workflow, matrix expansion, exact labels, fresh paginated queued/running
observations, budgets, shared lane order and queue deadline. Run counts are not
runner slots. Existing concurrency cancellation does not reserve capacity. Keep
independent work local during backlog; do not repeatedly poll unchanged state or
submit duplicates. Never cancel/retry unrelated runs. Queue observations and raw
logs stay private; public reports contain only allowlisted conclusions.

## Lifecycle, rollout and rollback

| Path/artifact | Action / target responsibility | Verification / removal |
| --- | --- | --- |
| `scripts/run-lane-ci.sh` | Keep dependency/native/Python preparation | Existing consumers retained |
| `scripts/ci/run-verification.sh` | Add shared executable commands | Literal command contracts and real local execution |
| `scripts/verify-development.py` | Add local source-bound verification runner | Entrypoint failures, source mutation and lock tests |
| `ci.yml` + aggregate helper | Move heavy repetition to composition; keep official PR decision | Exhaustive aggregate outcomes and stage conditions |
| `scripts/local-ci.sh` / `container-ci.sh` | Keep optional act debugging; not readiness authority | No deletion/behavior change |
| provisional `development_gate.py` | Delete before adoption; superseded proposal | No references or consumers remain |
| private receipt/log | Store locally, never publish host paths/tool diagnostics | Delete obsolete raw outputs after accepted evidence retained |

Adopt local profiles first; validate workflow contracts before submitting one
reviewable change. Reconcile prior candidate workflow fixes before integration.
PRs continue under current protection settings. Candidate composition must run
full moved checks and the existing qualification workflow before publication.
Rollback reverts the local entrypoints, stage conditions and aggregate together;
it restores the previous expensive PR behavior, never discards official evidence
or cancels active runs. No tags/releases/public infrastructure/security changes.

## Daily development entrypoints

The development owner selects checks from the behavior and affected consumers,
not from a fixed promise that a small test is always enough. For a Rust change:
reproduce with `focused`, verify affected packages/shared helpers, then run the
host's full `surface` or `workspace` profile where the impact crosses packages.
Run coverage for branch/boundary gaps, fault replay for failure behavior, and
beta clippy when changing compatibility-sensitive code. Missing target platforms
remain explicit candidate checks; a successful local native run cannot replace
their ABI/loader evidence.

```sh
# Fast workflow/script contract change; no native compilation.
python3 scripts/verify-development.py contracts --receipt "$PRIVATE_LOG_DIR/contracts.json"
# Local affected package, then affected consumers.
python3 scripts/verify-development.py focused --receipt "$PRIVATE_LOG_DIR/core.json" -- alopex-core
# Same full suite and flags as the official compatibility job.
python3 scripts/verify-development.py workspace --receipt "$PRIVATE_LOG_DIR/workspace.json"
python3 scripts/verify-development.py clippy --receipt "$PRIVATE_LOG_DIR/msrv.json"
python3 scripts/verify-development.py clippy --toolchain beta --receipt "$PRIVATE_LOG_DIR/beta.json"
python3 scripts/verify-development.py coverage --receipt "$PRIVATE_LOG_DIR/coverage.json"
python3 scripts/verify-development.py surface --receipt "$PRIVATE_LOG_DIR/surfaces.json"
```

`PRIVATE_LOG_DIR` is an operator-selected private directory outside the source
checkout. The driver uses the existing shared Cargo target, two build jobs and
no incremental/debug outputs, and locks participating local profile runs. Other
build entrypoints still require host-owner coordination; this is not a global
scheduler. Provision the selected Rust toolchain and `cargo-llvm-cov`/`nextest`
when the selected profile requires them. Parser/Python preparation reuses
`run-lane-ci.sh`; the receipt-producing driver defaults to the native host backend; Docker remains
an explicit fallback where it can produce compatible native outputs. Local surface
execution runs the real controlled parser failure and validates/stages its native
bytes before invoking the unchanged surface verifier. It never creates a fake
failure proof. Contracts run without native preparation.

Receipts include the actual command, source-content digest (including dirty and
untracked source), observed tool versions and the effective prepared profile environment. Receipt-producing
Rust profiles rebuild the native parser for the selected source rather than
trusting mtimes, and record digests of the actual generated libraries/sidecars.
Prepared runtime is checked again after execution. They do not
cache a passing result or authorize an official check to be skipped. A new run
removes its previous receipt first; failed commands, source mutation or a busy
lock produce no passing receipt. Investigate a leftover lock against the owning
process before removal. The log and receipt are private because they can contain
local tool paths and environment details.

## Initial hosted work reduction

For a product PR, core CI previously expanded into fourteen jobs: scope,
fmt, formal, two clippy jobs, two compatibility test
jobs, coverage, security, three build jobs, one surface gate, and the aggregate
(the HNSW job adds one when selected). The new PR policy removes five expensive
job instances: beta clippy, two full workspace compatibility jobs, instrumented
coverage, and the full current-surface gate. All five remain on product composition
pushes and explicit full-qualification dispatches with the same commands/matrices. Stable lint, formal, security and three
native build/smoke jobs remain official PR checks. Count is a static workflow
expansion, not a measured speedup or a concurrency-slot claim.

Other matching workflows (Python bindings, CLI E2E, historical compatibility,
parser hosts, trusted audit) still contribute their own jobs. This change does
not claim to eliminate those or platform-specific testing. The next reduction
must map their claims and local equivalents before moving work; required
pre-release coverage cannot be removed. Aggregate locally ready changes into a
coherent reviewed candidate before requesting full qualification; intermediate
product candidate pushes still trigger full work and must follow the shared admission
queue. Avoid redundant merge/push cycles, not just redundant individual jobs.

### Explicit full qualification for a process-only candidate

UC-DEV-LOCAL-VERIFICATION amendment fixed before implementation: non-product
pushes must keep their short lane, rather than turning every documentation or
workflow merge into a heavy qualification. Keep automatic full verification on
product composition pushes. Add `workflow_dispatch` to the existing CI workflow
for an explicitly selected full candidate, including a candidate whose last diff
is process-only. This reuses the existing CI surface and creates no new workflow.
The qualification consumer inspects the actual required jobs for push or
manual full runs; event or green aggregate alone is insufficient. PR success
cannot qualify publication. Test both events and refuse partial manual evidence.

## Tracking flow improvements

Apply the `development-process` label to an `alopex-db/alopex` issue or pull
request when the change is meant to alter PR lead time, the `ci.yml` PR lane,
runner allocation, or retries.

- The [Development flow](https://alopex-db.github.io/development/flow/) dashboard
  reads items carrying `development-process` as its single source of truth to
  mark landing dates on `main` and compute 14-day before/after comparisons.
- Marker resolution uses the merge date into `main` of the labeled PR or of the
  closing/linked PR for a labeled issue, falling back to the issue close date
  when no linked PR merged into `main`.
- Do not label umbrella trackers with mixed unrelated PRs (label the specific
  flow-changing issue or PR instead), and leave measurement-only or
  release-delivery-only items unlabeled.
- The Development flow page is a dashboard, not a documentation page. It is a
  standalone screen in `alopex-db/alopex-db.github.io` without the
  documentation header, sidebar or article frame, so the current value sits at
  the top of the screen. When linking to it or describing it, call it the
  dashboard and do not ask for it to follow the documentation page layout. Its
  browser test in that repository checks the layout at 1280px and 375px.
