# Alopex command checklist

Use these as patterns, substituting the target version and approved worktree. Keep `rtk` on every shell segment.

Create one milestone-scoped release tracker issue before running release commands. Copy
the checkpoints below into it and attach evidence as each item completes. Required-CI
failure returns ownership to an implementation issue; it is not a release-phase repair.

## Performance acceptance ownership

Performance acceptance belongs to its owning issue, does not block release, and must
be completed before that issue is closed. Codex must dispatch the performance workflow
with the issue number, then comment the workflow URL and result on that issue. Scheduled
performance runs are advisory monitoring only; no performance runner availability or
performance result is a required CI, pre-tag, tag, publication, or release-tracker gate.

## Checkpoint 0 — tracker and candidate

- [ ] Create the release tracker in the target milestone before release work.
- [ ] Record target version, milestone, worktree, branch, base SHA, and head SHA.
- [ ] Record the complete target milestone issue inventory. Give each issue an independently verifiable deliverable. Close it when its own evidence is complete. Assign final-composition and distribution checks to the tracker.

## Checkpoint 1 — implementation and review

- [ ] Every target issue has implementation, regression tests, and an issue comment.
- [ ] Push the exact candidate SHA to a pull request.
- [ ] Require all required CI, coverage, and target-version implementation-surface checks on that SHA.
- [ ] On failure, keep the tracker open, create or reopen the owning implementation issue, fix it, and rerun focused, full, and remote checks.
- [ ] Confirm that no target-version implementation issue remains open.

## Checkpoint 2 — immutable candidate and RC qualification

- [ ] Record the exact candidate SHA; do not use branch membership as release eligibility.
- [ ] Require all required CI checks on that exact candidate SHA.
- [ ] Run candidate verification, formatting, clippy, release checks, and `safe-tag.sh`.
- [ ] Create `v<version>-rc.N` at that SHA and record its artifact-qualification evidence.
- [ ] For v0.8.18, verify that #915 is open in open milestone 34, all other required issues are closed, and no other milestone issue is open.
- [ ] Verify that the future stable tag will target the same peeled SHA as the approved RC tag.
- [ ] Confirm that the target tags and registry versions do not already exist.
- [ ] Confirm explicit user authorization before creating or publishing a tag.

## Checkpoint 3 — publication

- [ ] Create and push the annotated Rust tag at the recorded RC-qualified SHA; let `prepare-python-release.sh` create the independent Python tag at that same SHA.
- [ ] Record both workflow URLs and require every publish job to succeed.
- [ ] Verify GitHub Release assets, all crates.io packages, and PyPI wheels/sdist independently.
- [ ] If publication fails or is cancelled before any public artifact exists, cancel active workflows, independently verify that no public artifact exists, delete every unpublished release tag immediately, record the rollback, then return to the corrected-candidate tagging step.

## Checkpoint 4 — public verification and close

- [ ] Record tag SHAs, workflow conclusions, registry evidence, and public verifier evidence.
- [ ] Merge the approved PR only after Stable Delivery and public verification; do not retarget a release tag during that integration.
- [ ] Verify worktree/branch state, generated-artifact cleanup, and the 50 GiB limit.
- [ ] Verify release ancestry and required main checks. Reconcile the kickoff inventory with the issues already accepted and closed on the release candidate.
- [ ] Close the release tracker only after every preceding item has evidence.
- [ ] Close the target milestone and run the read-only check in RELEASING.md. Any open item or milestone keeps the release incomplete.

## State and hygiene

```bash
rtk git -C alopex status --short --branch
rtk git -C alopex worktree list
rtk scripts/check-rust-cache-budget.sh --check
```

Before handoff, run:

```bash
rtk scripts/cleanup-generated-artifacts.sh --force
rtk scripts/check-rust-cache-budget.sh --check
```

## Surface verification

Set `NIM_SQL_PARSER_LIB_DIR`/`NIM_SQL_PARSER_DIR` and Python library paths as required by the checked-out environment. The canonical v0.8 verifier is:

```bash
rtk bash crates/alopex-tools/v08/verify-v08-surfaces.sh
```

Also run the repository's candidate verifier, then the focused test suites for any changed contract. Before and after Cargo/maturin work, perform the hygiene commands above.

## Reference compatibility gate

Apply `docs/reference-compatibility-development-policy.md` before approving or
implementing any compatibility-sensitive API.

- [ ] The inventory names the canonical reference project for each observable contract.
- [ ] The inventory pins the exact version and full commit, not only `main`, `current`, `stable`, or `latest`.
- [ ] The design records the upstream implementation path and upstream test file/case inspected by the implementer.
- [ ] Each item is classified as `ported`, `extended`, `diverged`, `not-yet-implemented`, `unsupported`, or `alopex-native`.
- [ ] Every compatibility fixture has machine-readable project/version/commit/source/test provenance and a reproducible generation command.
- [ ] Every fixture derived from a reference and extended by Alopex names its base case, exact change, reason, and expected difference.
- [ ] Handwritten expectations are marked `handwritten-regression` and are excluded from conformance evidence.
- [ ] The curated reference/differential cases for the changed contract run in required CI without skip.
- [ ] Licensing and attribution permit any copied or adapted test material.

Block approval, implementation completion, and release when any applicable item is unchecked.

## spec-workflow approval sequence

Call the guide first, then complete one spec in this order:

```text
mcp__spec_workflow__spec_workflow_guide
  → requirements.md → approvals(request) → approvals(status) → approvals(delete)
  → design.md       → approvals(request) → approvals(status) → approvals(delete)
  → tasks.md        → approvals(request) → approvals(status) → approvals(delete)
  → spec_status → task [-] → implement/test → log_implementation → task [x]
```

For every approval request:

- Set `projectPath` to `/home/roomtv/works/alopex-db`.
- Set `category: "spec"`, `categoryName: "<spec-name>"`, and `type: "document"`.
- Pass only the relative `filePath` (never document content).
- Generate a new request; do not reuse an old `approvalId`.
- Treat only dashboard `approved` as approval. If `needs-revision`, revise and create a new request.
- Delete the exact completed request and stop if deletion fails.

The three documents have different boundaries: requirements define observable outcomes, design maps approved outcomes to implementation contracts, and tasks divide the design into small executable work. Implementation details belong in design/tasks and implementation logs, not requirements. At version kickoff, read and snapshot the roadmap before writing requirements; enumerate every roadmap module/crate and every inherited prior-version surface, then assign each an anchor and status (new, inherited, deferred, or explicitly out of scope). Map every row through requirements → design → task → test/evidence; do not defer this to a later audit or leave a row unclassified. Requirements must explicitly inventory all SQL statements/functions and CLI commands in scope and keep feature outcomes separate from cross-phase policy/gate criteria. Compare rough effort and surface size across phases, reject back-loaded or monolithic phases, and treat features as tasks under broad phases. `tasks.md` status markers are `- [ ]` pending, `- [-]` in progress, and `- [x]` complete.

For the phase-level pattern and approval-blocking completeness checks, read
`references/phase-requirements.md`. Use the approved v0.8.0 shape as the default
starting point: cluster metadata/operations, distributed-read SQL/CLI, DataFrame
streaming/expressions, and Python local surfaces. Adapt the names to the target
roadmap, but preserve exact per-surface enumeration, one owning phase per row,
explicit support/rejection classification, target-version gate coverage, and the
full requirements → design → task → test/evidence crosswalk.

Implementation logs are mandatory searchable evidence. Include task ID, summary, files, line statistics, tests, reference project/version/commit, upstream implementation and test locations, relationship classification, and all relevant structured artifacts; do not submit an empty `artifacts` object. Search prior logs before adding endpoints, functions, classes, components, or integrations.

## Release safety and tags

```bash
rtk bash scripts/release/safe-tag.sh v<version> <core-sha>
rtk bash scripts/release/safe-tag.sh alopex-py-v<version> <python-sha>
rtk git tag -a v<version> -m "Release v<version>" <intended-commit>
rtk git push origin v<version>
CORE_RUN_ID=<core-run-id> GH_TOKEN=<token> rtk bash scripts/release/prepare-python-release.sh
```

Run `safe-tag.sh` from the branch it requires and treat every failure as blocking. The Python tag script checks Core publication, ancestry, matching version, CI evidence, and tag absence before creating the tag.

## Post-release evidence

Record all of the following:

- Rust and Python workflow URLs and final conclusions.
- `git show` output for both annotated tags and `git ls-remote` dereferenced SHAs.
- GitHub Release URLs and expected platform assets.
- Each published crate (`alopex-core`, `alopex-sql`, `alopex-dataframe`, `alopex-cluster`, `alopex-embedded`, `alopex-server`, `alopex-cli`) at the target version.
- PyPI target version, all expected wheel platforms, and sdist.
- Clean main/release worktrees and measured workspace size.

If GitHub API rate limits prevent polling, use the public workflow/release pages and crates.io sparse index, then state the evidence source explicitly.
