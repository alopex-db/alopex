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

Move repeated beta clippy, full workspace compatibility tests and coverage from
per-PR execution to main/integration/release composition pushes. PRs retain
stable clippy, formatting, formal checks, builds, security and the existing
source-bound functional release-surface gate. Preserve the complete moved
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
