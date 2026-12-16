# Issue 1014: main push routing

Use case recorded 2026-12-16T02:34:29Z, before implementation edits.

| ID | Actor and purpose | Trigger and inputs | Expected result | Exposure boundary | Failure behavior | Acceptance check |
| --- | --- | --- | --- | --- | --- | --- |
| UC-1014-A | Maintainer pushes a process change to main to validate procedures and harnesses quickly | Push `before` and `after` SHAs and their complete Git diff | Focused process checks run for the exact source SHA; product build and test jobs do not start | GitHub Actions on main | Missing, malformed, or unknown diff selects product verification | Synthetic diff cases and main Actions job inventory |
| UC-1014-B | Maintainer pushes a product or mixed change to main to retain product coverage | Same SHAs and diff, including rename and multi-commit changes | Product verification jobs run | GitHub Actions on main | A process label or description cannot override changed files | Product, mixed, deceptive, and malformed fixtures plus Actions evidence |
| UC-1014-C | Reviewer checks a PR before merge | PR base and head SHAs and changed files | The same classifier verifies any process label against the diff | PR CI | Ambiguity selects product verification | PR CI fixtures and required check result |

Before closing the issue, record the exact main SHA and all push workflow jobs for positive and negative cases. Rollback is a revert of the routing commit, followed by verification that the product jobs start on the revert SHA.

## Routing contract

`scripts/ci/classify_change_scope.py` accepts only the named development documents, CI controller and contract files, workflow definitions, and parity runner files. The native parser workflow is a product build input and is excluded. Every other path, both sides of a cross-boundary rename, an unexpected status, a missing base, an invalid SHA, a non-ancestor base, and an empty diff select product verification. Labels, titles, branch names, and commit messages are not inputs. A push compares its actual `before` and `after` commits; a PR compares its base SHA and checked-out merge SHA.

On a verified process diff, `CI Success` requires `Change scope` and `Process contract` to pass and all product jobs to be skipped. On a product diff, it requires `Process contract` to be skipped and all product jobs to pass. It checks that classification ran on the source SHA. The process job checks document formatting and local links, workflow routing, and parity harness contracts. The separate Release Process Contract workflow retains its workflow and report checks.

## Pre-publication evidence

- Local synthetic Git fixtures cover procedure, harness, workflow, product, mixed, unknown and release-input paths; multi-commit pushes; process and cross-boundary renames; a deceptive process label and message; invalid or missing SHAs; and unexpected or truncated statuses.
- The focused unit suite includes a deliberately broken document fixture. It fails the document checker, whose nonzero result fails the `Process contract` job and therefore `CI Success`.
- On current main, the synthetic classifier fixture, 18 focused tests (including the exact stage aggregate), and the process document checker passed.
- All 20 workflow YAML files parsed; `git diff --check` passed. Branch protection currently requires `CI Success` and `Trusted Security Audit`; neither check name is changed.
- The complete workflow contract suite has 22 tests. Three existing tests require Ruby, which is unavailable on this local host; the other 19 passed. The prior 15-test suite passed on the original base. A reverse patch check against the committed routing change passed as a rollback rehearsal.

## Main verification and rollback

After a process-only commit reaches main, use its exact SHA to enumerate **all push-triggered workflow runs and their jobs**. Record successful focused jobs, skipped product jobs, and the absence of running product build/test matrix jobs. Compare a product or mixed push SHA and verify that product jobs actually ran. Record the run URLs and job conclusions here before closing #1014.

To roll back, revert the routing commit through the normal protected-main PR path. Keep the same required checks. Verify the revert's exact push SHA and confirm product verification jobs start again. The reverse patch must apply cleanly in a local rollback rehearsal before publishing.
