# Development and official verification

Contract fixed 2026-12-14: UC-DEV-ADMISSION.

A contributor prepares a reviewable source revision locally. The integration
owner admits it to GitHub only after checking local evidence, review, automatic
workflow fan-out and the shared submission order. The release owner qualifies
the composed candidate before the maintainer decides publication. Passing a
local gate is preparation evidence, never GitHub or release qualification.

## Stage contracts

| Stage / owner | Input → output | Entry / pass | Stop / next action |
| --- | --- | --- | --- |
| Development / contributor | UC, base, working changes → diagnosis and patch | Reproduce the claim at its real boundary; retain failing assertion | Diagnose locally; no exploratory push |
| Local readiness / contributor | Clean head, explicit claim-to-check plan → executed-check receipt | Every named check exits zero on unchanged base/head and unchanged plan | Missing tool, failure or source change invalidates readiness |
| Review / reviewer, integration owner | Diff, claims, receipt → review rationale in plan | No unresolved findings; every claim names an observable check and its limits | Fix and repeat affected checks; changing the plan invalidates receipt |
| Admission / integration owner | Receipt, review, fresh complete run snapshot, workflow list, coordinated lane → admission | No duplicate active source/event; queue within declared budget; all automatic workflows inventoried | Keep work local; owner reassesses at queue deadline |
| Official PR verification / CI owner | Admitted PR revision → source-bound required checks | Existing required checks and review pass at actual PR merge/head revision | Audit failure and downstream path locally before retry; never use CI bisection |
| Candidate composition / integration owner | Reviewed PRs and dependencies → exact candidate SHA, integration results | Compose in dependency order; check shared interfaces and affected consumers | PR evidence alone does not qualify a different composed tree |
| Release qualification / release owner | Exact candidate, pinned tools/assets → functional, compatibility and performance evidence | All pre-release acceptance criteria pass before RC/stable publication | Keep qualification open; no deferral to shipped-product reports |
| Publication / maintainer | Qualified candidate and release decision → approved assets/tag | Separate publication authorization, normal release process | Admission grants no publication or security authority |
| Delivery follow-up / original owner | Official result and delivered version → acceptance/issue state | Read back results, preserve evidence, remove obsolete local outputs | Report unresolved criteria at their owning issue |

## Existing automation and evidence boundaries

`ci.yml` runs on PRs and main/integration/release pushes. Its scope job classifies
product/security/HNSW changes and its final CI Success job joins results.
`alopex-py.yml`, `alopex-cli.yml`, `compatibility.yml`, `parity-harness.yml`, and
`release-process.yml` add path-filtered automatic work. Read their actual branch,
path and job/matrix conditions for **both** the PR and subsequent merge before
admission. Integration/release pushes preserve their evidence, so a merge may
add work even after a PR passed. Concurrency supersession is not admission.
Manual stress, compatibility and performance qualification belong to their
candidate/release decisions; they are not automatic responses to every PR.
Trusted security audit has a separate trusted boundary; never execute PR code
there to manufacture local readiness.

A workflow edit can change job dependencies, runner labels, matrix expansion,
permissions and artifacts. Inventory all of them in the plan's `fanout` rationale.
Do not reduce coverage or change protected required-check names to save capacity.
This change adds a fast gate regression to the existing CI scope job; it creates
no workflow and removes no check. It proves the gate's behavior, not that every
contributor used it. Branch protection/rulesets remain unchanged.

Evidence reuse requires the same source, check inputs, tools and boundary.
The receipt binds the full head/base and plan; it deliberately does not reuse
results across different SHAs. Candidate qualification additionally binds the
composed candidate and assets. Later optimizations may reuse dependency evidence
with explicit dependency fingerprints, never by assuming two green PRs compose.

## Local admission tool

Use `python3 scripts/ci/development_gate.py` from a clean task checkout. Store
plans, receipts, snapshots and raw diagnostics outside tracked source. Public
outputs must contain only allowlisted conclusions, never local paths or raw logs.
The plan is a reviewed execution contract, not a replacement for tests:

```json
{
  "repository": "alopex-db/alopex",
  "base": "<40 hex commit>",
  "head": "<40 hex commit>",
  "branch": "ci/example",
  "event": "pull_request",
  "claims": [{"claim": "stale readiness is rejected", "checks": ["gate"], "limit": "does not prove provider capacity"}],
  "checks": [{"id": "gate", "argv": ["python3", "-m", "unittest", "scripts.ci.test_development_gate"]}],
  "review": {"owner": "reviewer", "result": "passed", "rationale": "reviewed claims and changed boundaries"},
  "fanout": {"workflows": ["ci.yml"], "rationale": "include every matching workflow and matrix/runner budget for this event and subsequent merge"},
  "coordination": {"owner": "integration owner", "lane": "development-process", "rationale": "agreed submission order", "queue_deadline": "<UTC ISO timestamp>"}
}
```

`prepare --plan PLAN --receipt RECEIPT` executes checks without a shell, records
exit codes, and refuses dirty or changed source. A failed check produces no
passing receipt. It captures no raw output in the receipt; check diagnostics stay
on the operator's private console/log.

`check --plan PLAN --receipt RECEIPT --snapshot SNAPSHOT` validates admission.
Snapshot schema: `repository`, UTC `observed_at`, `complete: true`, and `runs`,
where runs are raw GitHub run records (`id`, `head_sha`, `event`, `status`).
Include all pages for queued, in_progress, waiting, pending and requested states;
record inability to establish completeness as `complete: false`. Snapshot is a
trusted operator observation, not cryptographic provider proof. Default maximum
age is 300 seconds and default queued-run budget is zero. Run counts are not
runner slots. Raising the budget requires observed runner-label headroom and a
coordinated plan, not a guessed account limit. A fresh empty snapshot still does
not guarantee allocation. The check never cancels or retries existing work.

`push` takes the same inputs plus `--remote origin`; after validation it holds a
repository-common lock through the exact `HEAD:refs/heads/<plan branch>` push.
It disallows main/integration/release destinations. It uses a persistent
source/event reservation to reject another submission after a successful push
or an ambiguous push response; reconcile the remote ref and run before removing
the reservation manually. A failure before remote sending may safely be fixed
locally. The lock coordinates linked worktrees on this host only. Other hosts
and PR creation/merge/dispatch must use the same shared integration owner and
fresh `check`; this tool does not intercept arbitrary git/API clients.

## Rollout, recovery and lifecycle

| Path / artifact | Responsibility / migration | Removal / verification |
| --- | --- | --- |
| `scripts/local-ci.sh` | Keep as optional act executor; not readiness authority | No deletion; platform workflows still need real provider evidence |
| `scripts/ci/development_gate.py` | Add explicit prepare/check/push entrypoint | Revert tool and its CI test step together to roll back |
| gate regression tests / CI scope step | Guard admission behavior in existing fast job | Remove together on rollback; existing required checks retained |
| private plan/receipt/snapshot | Canonical local preparation and admission inputs | Retain compact accepted evidence; delete obsolete diagnostics after reconciliation |
| common Git admission lock/reservations | Serialize local sends and prevent uncertain duplicate send | Never delete unresolved reservations just to retry |

Adopt first in the process-improvement lane, then other owners' submission
commands. No global hooks, branch protection, tags, releases or public
infrastructure are changed. Rollback restores previous submission practice;
it must not discard official evidence or cancel runs. A direct-client bypass is
an explicit limitation, to be evaluated after adoption rather than concealed.

Acceptance: real temporary Git repositories exercise dirty/stale revisions,
failed commands, plan mutation, missing/review inputs, incomplete/stale queue
snapshots, backlog and duplicate runs. A local bare remote exercises successful
push plus repeat rejection; existing classifier and workflow contracts remain
passing. Admission cannot prove platform allocation, actual required checks or
release acceptance; those stay at their named downstream boundaries.
