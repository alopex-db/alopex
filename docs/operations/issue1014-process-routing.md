# Issue 1014: main push routing

Historical record: the path allowlist described below was replaced by the
source-bound domain declaration in [Issue 965](issue965-domain-verification.md).
Unknown paths now block admission until they have an owner. Product packages
are derived from publishable manifests; main and PR checks use declared domains.

Use case recorded 2026-12-16T02:34:29Z, before implementation edits.

| ID | Actor and purpose | Trigger and inputs | Expected result | Exposure boundary | Failure behavior | Acceptance check |
| --- | --- | --- | --- | --- | --- | --- |
| UC-1014-A | Maintainer pushes a process change to main to validate procedures and harnesses quickly | Push `before` and `after` SHAs and their complete Git diff | Focused process checks run for the exact source SHA; product build and test jobs do not start | GitHub Actions on main | Missing, malformed, or unknown diff selects product verification | Synthetic diff cases and main Actions job inventory |
| UC-1014-B | Maintainer pushes a product or mixed change to main outside a process-only change | Same SHAs and diff, including rename and multi-commit changes | Product verification jobs run under the current routing contract | GitHub Actions on main | A description cannot override changed files | Product, mixed, deceptive, and malformed fixtures in GitHub Actions |
| UC-1014-C | Reviewer checks a PR before merge | PR base and head SHAs and changed files | The changed-file classifier selects the verification lane independently of labels | PR CI | Ambiguity selects product verification | PR CI fixtures and required check result |
| UC-1014-D | Reviewer checks a PR explicitly labeled `development-process` | PR label plus the actual base/head diff | Reject the PR when any product-owned path is changed; a label must not turn that PR into a normal product merge | Required PR CI | Missing or malformed diff fails closed; process-only PR continues to focused checks | Product, mixed, malformed, and process-only label fixtures plus aggregate rejection |

Before closing the issue, record the exact process-only main SHA and all of its push workflow jobs. Exercise negative diff and aggregate cases in GitHub Actions using synthetic fixtures. A live product or mixed main push is not an acceptance prerequisite for process-only routing. Rollback is a revert of the routing commits, with a matching-tree rehearsal before publication.

## Routing contract

`scripts/ci/classify_change_scope.py` accepts only the named development documents, CI controller and contract files, selected development workflow definitions, and parity runner files. Release and publication workflows are product inputs and are excluded. Every other path, both sides of a cross-boundary rename, an unexpected status, a missing base, an invalid SHA, a non-ancestor base, and an empty diff select product verification. Labels, titles, branch names, and commit messages are not classifier inputs. A push compares its actual `before` and `after` commits; a PR compares its base SHA and checked-out merge SHA. A PR explicitly labeled `development-process` fails the required CI when the classifier finds any product path or an unknown diff. The label does not override the diff.

On a verified process diff, `CI Success` requires `Change scope` and `Process contract` to pass and all product jobs to be skipped. On a product diff without the process PR label, it requires `Process contract` to be skipped and all product jobs to pass. It checks that classification ran on the source SHA. The process job checks document formatting and local links, workflow routing, and parity harness contracts. The separate Release Process Contract workflow retains its workflow and report checks.

## Pre-publication evidence

- Local synthetic Git fixtures cover procedure, harness, workflow, product, mixed, unknown and release-input paths; multi-commit pushes; process and cross-boundary renames; a deceptive process label and message; invalid or missing SHAs; and unexpected or truncated statuses.
- The focused unit suite includes a deliberately broken document fixture. It fails the document checker, whose nonzero result fails the `Process contract` job and therefore `CI Success`.
- On current main, the synthetic classifier fixture, 18 focused tests (including the exact stage aggregate), and the process document checker passed.
- All 20 workflow YAML files parsed; `git diff --check` passed. Branch protection currently requires `CI Success` and `Trusted Security Audit`; neither check name is changed.
- The complete workflow contract suite has 22 tests. Three existing tests require Ruby, which is unavailable on this local host; the other 19 passed. The prior 15-test suite passed on the original base. A reverse patch check against the committed routing change passed as a rollback rehearsal.
- PR #1016 at `d9c39a0484cf541b72b2407aa125107a0d3f54f5`: [CI run 49705992133](https://github.com/alopex-db/alopex/actions/runs/49705992133) and [Release Process Contract run 49705992166](https://github.com/alopex-db/alopex/actions/runs/49705992166) succeeded. `Change scope`, `Process contract`, `Security Audit`, and `CI Success` passed; product matrix jobs were skipped. No Compatibility run was reported for this PR SHA. Both required checks passed. This is PR evidence, not yet main-push evidence.

## Main verification and rollback

The first main merge of PR #1016 produced `0011a3163b54ad0f0957ba07d5678e463a193ba6`. Its actual first-parent diff was classified `production=false`, `security=true`, `hnsw_contract=false`. [Release Process Contract run 49720100320](https://github.com/alopex-db/alopex/actions/runs/49720100320) and [CI run 49720100209](https://github.com/alopex-db/alopex/actions/runs/49720100209) succeeded. An unscoped [Performance Advisory run 49720100440](https://github.com/alopex-db/alopex/actions/runs/49720100440) was queued; it was cancelled before any measurement job started. This is a failed positive routing observation and motivated the advisory scope gate.

The second process-only main merge `609f51260a43383f958bb49cda1ad1e30d0ab8b8` produced three push runs. [CI run 49721969744](https://github.com/alopex-db/alopex/actions/runs/49721969744) succeeded: Change scope, Process contract, Security Audit, and CI Success passed; all product build, test, coverage, formatting, Clippy, SQL, HNSW, and v0.8 jobs were skipped. Its Change scope job passed the synthetic product, mixed, malformed, deceptive, rename, multi-commit and aggregate-rejection fixtures. [Release Process Contract run 49721969758](https://github.com/alopex-db/alopex/actions/runs/49721969758) succeeded with parser asset jobs skipped. [Alopex Python Performance Advisory run 49721969696](https://github.com/alopex-db/alopex/actions/runs/49721969696) succeeded with measurement and persistence jobs skipped. No other push workflow was reported for this SHA.

The product and mixed negative cases are synthetic diffs run by the Change scope job in GitHub Actions. They prove those inputs cannot select the focused process-only route. A live product or mixed main push is not needed for this process-only acceptance. An explicitly labeled process PR containing product paths must fail instead of proceeding through product verification. The separate post-release integration route is not changed here: skipping duplicate product verification there requires a source-bound qualification check for the exact merged product inputs.

To roll back, revert the routing commits through the normal protected-main PR path. Keep the same required checks. A disposable local worktree at `609f5126` cleanly applied `git revert --no-commit -m 1 609f5126 0011a316` and its staged tree matched the pre-routing `82ae2bab^{tree}` (`e326709cb369bb71e66f5cb00dd66d3bf96a4e26`). Verify the actual revert's main-push job set if rollback is published.
