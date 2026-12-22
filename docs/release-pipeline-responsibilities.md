# Commit and tag identity release pipeline

## Target invariant and source of truth

The release identity is an exact commit SHA, never branch membership. Development
CI and Extended Verification produce machine-readable evidence for that SHA. An
immutable `vX.Y.Z-rc.N` tag binds the SHA to qualified bytes listed in
`candidate-manifest.json`. A stable `vX.Y.Z` tag may only promote those same
bytes when it peels to the approved RC SHA.

Human-readable Markdown and GitHub summaries are views. They never authorize a
transition. Stable Delivery never rebuilds, retests, or reinterprets software
correctness.

Development workflows check topic branches through pull requests. Push events
run those workflows only for `main`, `integration/**`, and `release/**`, so a
topic-branch update does not start the same checks twice. A topic branch without
an open pull request receives its development checks when its pull request is
opened. These event filters determine when checks start; acceptance and release
evidence remain tied to the exact commit SHA.

## Failure ownership

| Failure | Owner | Required response |
|---|---|---|
| behavior, execution path, fast resource/performance policy | Development CI | change the commit |
| broad compatibility, stress, durability, statistical performance | Extended Verification | change the commit or versioned policy |
| archive/package/install/manifest/digest qualification | RC Qualification | create a new immutable RC after a fix |
| failed or cancelled publication before any public artifact exists | Stable Delivery | cancel active workflows, verify no public artifact exists, delete every unpublished release tag immediately, then return to corrected-candidate tagging |
| publication or public reachability after any public artifact exists | Stable Delivery | retry or repair-forward the same stable release |

## Workflow job inventory

Every job has exactly one responsibility. A workflow trigger does not change the
job's owner.

Post-release Verification executes the published packages as a downstream
observation, after Development/Extended and RC qualification. It does not
reauthorize publication or replace released bytes. Scenario failures identify
both the package and verifier commit so stale harness expectations can be
separated from product failures. A focused recheck may retain successful
scenario records only when the reviewed baseline digest, public tag, toolchain
and unchanged scenario/product inputs are checked; each retained step keeps its
original run/attempt and verifier identity.

| Job | Responsibility | Canonical evidence or output |
|---|---|---|
| `published-main-reuse.yml:proof` | Development CI | exact source and public release proof, or false on other events |
| `alopex-cli.yml:release-reuse` | Development CI | source-bound published-main reuse decision or false on other events |
| `alopex-cli.yml:domain-scope` | Development CI | source-bound CLI native matrix selection; test-only changes skip the target matrix |
| `alopex-cli.yml:cli-check` | Development CI | exact-SHA CLI compile/lint result |
| `alopex-cli.yml:functional-tests` | Development CI | exact-SHA CLI behavior result |
| `alopex-cli.yml:streaming-fallback-test` | Development CI | exact-SHA execution-path result |
| `alopex-cli.yml:signal-handling-test` | Development CI | exact-SHA process-lifecycle result |
| `alopex-cli.yml:s3-compatibility-test` | Development CI | exact-SHA S3 behavior result |
| `alopex-cli.yml:cli-success` | Development CI | status-only owner join |
| `alopex-performance.yml:inventory` | Extended Verification | encrypted read-only host inventory, without qualification |
| `alopex-performance.yml:hnsw_release_admission` | Extended Verification | #681 exact-source and storage admission before checkout, with a fixed result and no build or measurement |
| `alopex-performance.yml:hnsw_release_measure` | Extended Verification | #681 precondition-vs-SUT separated hosted paired measurement (1k/10k/100k commit/rollback) with OIDC authentication and independently audited public JSON export |
| `alopex-performance.yml:qualification` | Extended Verification | exact-SHA same-runner native acceptance; for #712, the pinned four-case server/client SQL matrix or paired stage diagnostic; for #684, selected Docker CLI offline wire capture after acceptance, each with separate encrypted evidence |
| `alopex-performance.yml:wal_cost_682` | Extended Verification | #682 hosted release-profile four-cell Python KV/SQL WAL overflow cost comparison with stage budgets, early-stop, and independently audited public JSON export (no CMS or Docker) |
| `alopex-performance.yml:s04_inspect` | Extended Verification | read-only selected-host Docker endpoint and CLI inspection for #684; encrypted private receipt, no container creation or performance qualification |
| `alopex-performance.yml:s04_socket_inventory` | Extended Verification | read-only selected Unix socket path, ACL, context and daemon metadata for #684; encrypted private receipt before any S04 connection, without performance qualification |
| `alopex-performance.yml:public_native_build` | Extended Verification | #712 exact-source native server and wheel build with verified public asset export |
| `alopex-py-release.yml:linux` | RC Qualification | qualified Linux wheels |
| `alopex-py-release.yml:macos` | RC Qualification | qualified macOS wheels |
| `alopex-py-release.yml:windows` | RC Qualification | qualified Windows wheels |
| `alopex-py-release.yml:japanese-bundle` | RC Qualification | verified offline Japanese analyzer bundles for Linux, macOS, and Windows |
| `alopex-py-release.yml:sdist` | RC Qualification | qualified source distribution |
| `alopex-py-release.yml:candidate-release` | RC Qualification | complete qualified wheel, sdist, and three-target Japanese bundle set verified on the core release (build jobs attach directly) |
| `alopex-py-release.yml:publish-pypi` | Stable Delivery | exact wheel/sdist publication |
| `alopex-py-release.yml:github-release` | Stable Delivery | exact wheel/sdist and Japanese bundle promotion |
| `alopex-py-release.yml:final-release-join` | Stable Delivery | publication identity join |
| `alopex-py.yml:rust-check` | Development CI | exact-SHA binding lint result |
| `alopex-py.yml:release-reuse` | Development CI | source-bound published-main reuse decision or false on other events |
| `alopex-py.yml:domain-scope` | Development CI | source-bound Python native matrix selection; Python test-only changes skip target builds |
| `alopex-py.yml:test` | Development CI | exact-SHA binding behavior result |
| `alopex-py.yml:polars-test` | Development CI | exact-SHA Polars compatibility result |
| `alopex-py.yml:server-e2e` | Development CI | exact-SHA client/server behavior result |
| `alopex-py.yml:typecheck` | Development CI | exact-SHA public typing result |
| `alopex-py.yml:benchmarks` | Development CI | fast exact-SHA benchmark policy result |
| `alopex-py.yml:ci-success` | Development CI | status-only owner join |
| `ci.yml:scope` | Development CI | exact-SHA change classification |
| `ci.yml:release-reuse` | Development CI | source-bound published-main reuse decision or false on other events |
| `ci.yml:process-checks` | Development CI | exact-SHA process format, link, workflow, and harness contracts |
| `ci.yml:pr-owner` | Development CI | declared component's Rust, Nim or Python tests and affected local consumers on PR or focused main push |
| `ci.yml:hnsw-contract` | Development CI | exact-SHA bounded HNSW public harness contract tests |
| `ci.yml:fmt` | Development CI | exact-SHA formatting result |
| `ci.yml:formal` | Development CI | exact-SHA bounded model result |
| `ci.yml:clippy` | Development CI | exact-SHA lint result |
| `ci.yml:clippy-beta` | Development CI | exact-SHA Rust beta lint result |
| `ci.yml:test` | Development CI | exact-SHA behavior result |
| `ci.yml:coverage` | Development CI | exact-SHA coverage result |
| `ci.yml:security-audit` | Development CI | exact-SHA dependency policy result |
| `trusted-security-audit.yml:trusted-security-audit` | Main PR Verification | base-controlled dependency and RustSec result required independently of PR-controlled CI |
| `ci.yml:build` | Development CI | exact-SHA cross-platform build result |
| `ci.yml:v08-release-gate` | Development CI | exact-SHA implementation-surface result |
| `ci.yml:ci-success` | Development CI | required status-only join |
| `compatibility.yml:domain-scope` | Compatibility | exact-source product domain selection for main push |
| `main-merge-scope.yml:main-merge-scope` | Development CI | PR-to-main product change scope result (RELEASING.md) |
| `compatibility.yml:historical-contract` | Extended Verification | historical API matrix result; builds and tests the historical parser in the same job |
| `compatibility.yml:current-windows-full` | Extended Verification | Windows full-workspace result |
| `compatibility.yml:windows-overflow-public` | Extended Verification | manually selected Windows public overflow, fault/exit recovery and published old-reader receipts; source identity and cleanup |
| `compatibility.yml:windows-overflow-pilot` | Extended Verification | bounded 30-minute Windows overflow pilot attestation preceding full `windows-overflow-public` acceptance, verifying storage capacity, timing extrapolation, and clean teardown |
| `compatibility.yml:native` | Development CI | exact-SHA native compatibility result |
| `compatibility.yml:release-reuse` | Development CI | source-bound published-main reuse decision or false on other events |
| `compatibility.yml:compatibility-success` | Development CI | exact ordinary or reused native and WASM job set |
| `compatibility.yml:wasm` | Development CI | exact-SHA WASM compatibility result |
| `issue681-hosted-qualify.yml:qualify` | Extended Verification | #681 Draft PR head and selected Linux host admission with a fixed qualification result, without performance measurement |
| `parity-harness.yml:contract` | Development CI | benchmark harness contract result |
| `parity-performance.yml:hosted-capability` | Extended Verification | read-only hosted kernel, counter and local runtime capability outcome with fixed failure codes |
| `parity-performance.yml:selected-inventory` | Extended Verification | private-repository-only read-only selected runner inventory, encrypted private evidence and fixed public outcome; no performance acceptance |
| `parity-performance.yml:performance` | Extended Verification | exact-SHA public v4 numeric JSON/Markdown and fixed run-status pair; private debug remains on the runner |
| `parity-performance.yml:retain-run-outcome` | Extended Verification | runner-independent exact-SHA terminal run outcome |
| `notify-release-site.yml:notify` | Stable Delivery | request a family release-history site rebuild after publication or release workflow completion |
| `native-evidence-expiry.yml:recipients` | Extended Verification | scheduled read-only recipient certificate renewal-deadline check for candidate and frozen comparator |
| `public-release-verification.yml:verify` | Post-release Verification | full seventeen-step published-package scenarios tied to public tag and verifier SHA |
| `public-release-verification.yml:validate-request` | Stable Delivery | select and constrain the branch-scoped Issue 431 recovery route before any publisher runs |
| `public-release-verification.yml:recheck` | Post-release Verification | dispatch a source-bound focused Embedded recheck independently of a full run's publisher |
| `public-release-embedded-recheck.yml:verify` | Post-release Verification | reviewed baseline digest, sixteen retained successes and eleven rechecked Embedded scenarios |
| `public-release-embedded-recheck.yml:publish` | Stable Delivery | immutable composed JSON/Markdown with per-step execution provenance |
| `publish-public-report.yml:publish` | Stable Delivery | source-run-bound JSON/Markdown published on a data-only branch based on current main; no workflow commits transported |
| `public-release-verification.yml:publish-retained` | Stable Delivery | publish an existing qualified report from its git transfer branch without rerunning scenarios |
| `public-release-verification.yml:publish` | Stable Delivery | immutable public run report |
| `public-release-verification.yml:publish-vector-benchmark` | Stable Delivery | selected successful run authentication and byte-identical public pair in docs |
| `public-release-verification.yml:notify-vector-benchmark-failure` | Stable Delivery | version-scoped benchmark publication failure notification |
| `public-release-verification.yml:publish-publication-failure-report` | Stable Delivery | retain original verification report after report publication failure without rewriting its outcome |
| `public-release-verification.yml:recover-publication` | Stable Delivery | replay a preserved publication-recovery report through the docs receiver and clean source branches only after every public byte matches |
| `public-release-verification.yml:notify-publication-failure` | Stable Delivery | report-publication failure notification |
| `public-release-verification.yml:notify-scheduled-failure` | Post-release Verification | scheduled public-package scenario failure notification |
| `release-process.yml:contract` | Development CI | workflow contract tests |
| `release-process.yml:nim-tests` | Development CI | changed Nim parser test cases and harness on the exact source |
| `release-process.yml:release-reuse` | Development CI | source-bound published-main reuse decision or false on other events |
| `test-env.yml:contracts` | Development CI | tiny container-controller and observer regressions; no image builds or load tests |
| `release-process.yml:parser-host` | Development CI | four native hosts: parser regression tests, real shared/static archives, strict target verification and native load smoke |
| `release-process.yml:parser-manifest` | Development CI | complete target-matrix completeness gate tied to the workflow source SHA and run; each parser-host job publishes its record to its job summary; not release qualification |
| `release-process.yml:state-model` | Development CI | legal transition model result |
| `release.yml:ci-gate` | Stable Delivery | immutable tag and exact-SHA CI identity check |
| `release.yml:create-rc-draft` | RC Qualification | RC draft release created once for direct matrix asset staging |
| `release.yml:build-release` | RC Qualification | qualified CLI and parser assets attached directly to the RC draft release |
| `release.yml:create-release` | RC Qualification | immutable RC GitHub asset attachment |
| `release.yml:package-crates` | RC Qualification | exact `.crate` archives and API metadata |
| `release.yml:qualify-python` | RC Qualification | immutable Python artifact qualification dispatch |
| `release.yml:record-candidate-manifest` | RC Qualification | full candidate artifact digest manifest |
| `release.yml:promote-release` | Stable Delivery | RC-manifest identity verification |
| `release.yml:publish-crate` | Stable Delivery | exact crate-byte publication |
| `release.yml:create-stable-release` | Stable Delivery | exact candidate-byte GitHub Release promotion |
| `release.yml:dispatch-python-release` | Stable Delivery | exact Python artifact publication dispatch |
| `stress-tests.yml:stress-tests` | Extended Verification | exact-SHA stress result |
| `stress-tests.yml:sanitizer-lane` | Extended Verification | exact-SHA sanitizer result |
| `stress-tests.yml:fuzz-lane` | Extended Verification | exact-SHA fuzz result |
| `stress-tests.yml:perf-lane` | Extended Verification | exact-SHA resource/performance result |

Rows naming current `release.yml` build responsibilities describe migration
ownership. Those rows disappear when the jobs move to the RC workflow; the
contract test then requires their new workflow-qualified names.

## File and artifact lifecycle

| Path or artifact | Current role | Target role | Action | Delete when | Proof |
|---|---|---|---|---|---|
| `.github/workflows/ci.yml` | named-branch Development CI | branch-independent exact-SHA Development CI | replace | named branch filters are absent | workflow contract test |
| `.github/workflows/release.yml` | build, qualify, and publish stable tag | Stable Delivery only | shrink | build/test commands are absent | workflow contract test and stable dry-run |
| `.github/workflows/release-candidate.yml` | absent | RC artifact build and qualification | replace | stable workflow consumes its manifest | RC dry-run and manifest test |
| `.github/workflows/alopex-py-release.yml` | build and publish together | RC build plus stable promotion jobs | move | stable jobs consume candidate bytes | wheel digest comparison |
| `scripts/release/safe-tag.sh` | main/worktree gate | commit-object and immutable-tag gate | replace | branch checks are absent | `test_safe_tag.sh` |
| `candidate-manifest.json` | absent | canonical qualified artifact inventory | replace | never; retention is release evidence | schema and digest replay tests |
| post-publication functionality demos | published-package scenario observation | source-bound full scenarios with separately identified focused rechecks | retain | immutable reports and per-step provenance are stored in public docs | scenario, baseline-digest and input-invariance tests |
| `parity-performance-public-*` | absent; legacy `parity-performance-*` mixes raw and public measurements | exact-SHA public v4 numeric JSON/Markdown plus fixed status pair; private debug files and process logs remain owner-only on the runner | replace | 30-day Actions retention expires after docs byte verification | exact 4/2-file inventory, schema, run identity and render-hash validation |
| `parity-performance-outcome-*` | absent | runner-independent exact-SHA run ID/attempt and terminal outcome | replace | 90-day Actions retention expires | dependent-job contract and outcome schema test |
| `reports/vector-benchmarks/vX.Y.Z.{json,md}` | absent | public version view of retained exact-SHA evidence | replace | source evidence is withdrawn with a recorded correction | docs public-surface and byte comparison |

## Operations and rollback

- A failed Development or Extended check requires a new commit.
- A failed RC tag is never moved or recreated; the corrected candidate uses a
  new RC number.
- A stable tag is not created until an approved RC manifest exists for the same
  peeled SHA.
- Before any public artifact exists, a failed or cancelled tag-triggered
  workflow requires cancelling active workflows, verifying the absence of public
  artifacts, and deleting every unpublished release tag immediately.
- After any public artifact exists, stable partial publication uses
  repair-forward only. No source rebuild or qualification rerun may replace
  already-published bytes.
- Candidate views can be regenerated from `candidate-manifest.json`; Markdown is
  never an input.

## Optional Intel delivery (v0.8.17 onward)

| Job | Responsibility | Evidence |
|---|---|---|
| `alopex-py-advisory.yml:release-reuse` | Select source-bound published-main reuse route or false on other events | Exact release receipt or false |
| `alopex-py-release.yml:intel-qualify` | Build and execute the optional Intel CLI/parser/wheel and a published-crate consumer from the same immutable Core source, in an independent `mode=intel` run | Sealed Intel set on the per-run `intel-transfer/<run_id>-<attempt>` Git branch with exact digests and four native smoke logs |
| `alopex-py-release.yml:intel-publish` | Reverify the qualification run and frozen Core identity, compare existing PyPI/GitHub bytes, then publish only missing Intel artifacts | Versioned Intel manifest; byte-identical retries reuse the qualification run without rebuilding |

Neither job is in the primary Core/RC/Python dependency graph. Primary Linux,
Windows, and Apple Silicon jobs remain mandatory. The optional workflow uses
stable Core assets and can run after primary delivery; queued, running, or failed
Intel jobs do not change primary qualification or publication status.

For review of WAL measurements and historical encrypted artifacts, see the [public evidence criteria](release/wal-measurement-evidence.md).

## Python performance advisory

| Job | Responsibility | Evidence |
|---|---|---|
| `alopex-py-advisory.yml:scope` | Select advisory measurement from the exact main before/after diff while preserving full scheduled, tag and manual runs | Source-bound product/process route |
| `alopex-py-advisory.yml:measure` | Run the pinned Python measurement, validate public records and transfer evidence via a per-run git branch | Audited current record, comparison, rendered report and pipeline status |
| `alopex-py-advisory.yml:persist` | Update canonical history and release reports for trusted refs and notify advisory regressions | Idempotent history commits, release measurement or missing-measurement reports |
| `alopex-py-advisory.yml:persist-public-record` | Persist only the minimal public measurement record for the intended source commit, then verify the committed bytes | Public record in `advisory-public-records`, source identity check and Git readback equality; independent of optional runtime debug output |
| `alopex-py-advisory.yml:cleanup-transfer` | Delete the per-run advisory transfer branch after both persistence jobs succeed | Transfer branch removed; retained on failure for recovery |

## Work evidence

| Job | Responsibility | Evidence |
|---|---|---|
| `work-evidence.yml:validate` | Validate explicitly supplied PR work evidence | Schema validation result |

## Release completion after Stable Delivery

Before v0.8.18 tagging and publication, require milestone 34 and its tracker #915 open, every other required issue closed, and no other open issue in that milestone.

The release owner verifies publication, the release commit's integration into main,
and required main checks. Reconcile the original milestone inventory against
issue acceptance records. Close each individual issue on its own deliverable evidence. The tracker aggregates closed issues’ evidence and verifies the final composition. The tracker alone owns main integration and all subsequent obligations.
Close the release tracker after all other milestone issues, then close the
milestone. Record the successful read-only milestone check from
[RELEASING.md](../RELEASING.md#リリース完了の判定). An open milestone or issue
keeps the release incomplete.
