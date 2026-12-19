# Issue 965: domain-owned PR verification

Use cases fixed on 2026-12-16 before changing the selector or workflows.

| ID | Actor and goal | Trigger and inputs | Expected result | Boundary and failure | Acceptance |
| --- | --- | --- | --- | --- | --- |
| UC-965-A | Developer submits a focused product package change | Complete PR base/head diff, published package manifests, and a `Verification-Domains` commit trailer | Run the package owner's focused PR checks and its affected consumers; keep cross-platform full builds for composition | A missing or inaccurate declaration blocks admission before expensive jobs; an unowned file requires an explicit owner, not a default product classification | Synthetic package/consumer fixtures, local pre-push check, PR job inventory |
| UC-965-B | Developer changes CI, release orchestration, docs or harnesses | Same diff and explicit domain declaration; existing `development-process` label may mirror process intent | Run that domain's contract checks and security where relevant, without the product build matrix | Product package or build inputs cannot be hidden by a process declaration; mixed changes must declare every affected domain | Positive process/release/docs and mixed-product negative fixtures |
| UC-965-C | Maintainer integrates a qualified published release | Actual main push `before`/`after`, existing stable `vX.Y.Z` tag and #1019 source-bound proof | Reuse already qualified product-domain jobs only for identical released inputs; run the changed process/release/security domain contracts | A tag alone is insufficient; mismatched packaged bytes select the owning product checks | #1019 exact-tree and hosted main-push evidence |
| UC-965-D | Maintainer composes a release candidate | Exact candidate source and all domain receipts | Run the full OS, compatibility, coverage and release qualification matrix once for the composed source | A short PR receipt never qualifies a release | Candidate aggregate rejects missing/partial jobs |
| UC-965-E (2026-12-16) | Developer changes Rust, Nim or Python product source, tests or harnesses | Complete base/head diff, package producer inputs, and declared verification domains | Distinguish product behavior, test cases, harness and build inputs in each language; run the owner and affected consumers | A Cargo package root does not turn every contained test into product behavior, and Nim source can produce a shipped library even when excluded from a crate archive | Fixtures for Rust/Nim/Python source, tests, harnesses, manifests and mixed changes; exact domain receipt and job outcomes |
| UC-965-F (2026-12-16) | Maintainer reviews a process-only main push | Actual before/after and declared domains | Run release/CI contracts and security as applicable, without Rust, Nim or Python product builds | A workflow path or the implementation language of a contract test cannot by itself select a native OS matrix | Reproduce #1020 main diff locally; hosted main push on the correction skips native product jobs |
| UC-965-G (2026-12-18) | Developer records a local native verification receipt | Requested Rust toolchain, prepared host Nim/Nimble, exact source and profile | Record the compiler and parser tools used by the command, with a passing receipt only when requested and effective toolchains agree | A PATH executable may ignore `RUSTUP_TOOLCHAIN`; a parser probe using different variable names can attest the wrong binary. Fail closed before a passing receipt | Real tool identity check and injected wrong compiler/parser executable cases |
| UC-965-H (2026-12-18) | Development CI owner evaluates native CLI artifact handoff and build reuse | Exact checkout tree, successful trusted producer job, target environment, build inputs, downloaded CLI bytes and evidence record | Upload the produced CLI on every supported OS; compare independent source/environment/digest expectations in observation mode; account for native and compatibility cost separately | A missing artifact or mismatch prevents reuse and selects normal verification. A PR merge ref or reduced job count alone cannot qualify a release or prove latency gain | Existing #1011 run artifacts and digest, local missing/mismatch fault cases, main integration jobs, baseline versus observed latency and runner time |

## Routing contract

The declaration uses `Verification-Domains: ...` in the tip commit. Local
pre-push validates it against the complete diff before a hosted PR run. A GitHub
PR label can describe intent, but cannot replace the source-bound declaration
or change the computed owners. Each published Cargo package is a domain derived
from its manifest; build inputs, dependency security, CI, release, documentation
and harness inputs have explicit owners. Manifest and security policy changes
also declare `security`. New paths without an owner block selection with a clear
diagnostic. They do not silently become product code or trigger every build.

PR checks execute the changed owner and local consumers on Linux; a build
input change selects its producer and affected consumers. A release workflow
only change runs release contracts without a product build or dependency
audit. The CLI, Python and compatibility matrices run on push qualification,
not on PRs. Full
cross-platform, compatibility, coverage and performance checks belong to the
composition or selected verification stage. The existing stable release tag is the source
identity for #1019; this change does not introduce a new Git tag namespace.

## Corrected responsibility boundary

The earlier `crate:*`/`build` classification followed Cargo roots. It detected
many Nim and Python files only because they were inside a crate, and treated
test-only changes there as product changes. The correction uses **three
independent facts**: (1) which producer and consumer own a file, (2) whether it
is product behavior, a test case, a test harness or a build input, and (3)
whether its bytes or generated bytes participate in a published artifact.
Package identity is checked separately from test selection.

| Input example | Verification owner | Local/PR check | Main/candidate or release check |
| --- | --- | --- | --- |
| `crates/*/src`, Rust build scripts and Rust-facing API | Rust product; affected Cargo consumers | Changed package and consumers on Linux, lint when relevant | Target-sensitive build/tests at composition; official product checks on ordinary product main pushes |
| `crates/*/tests`, Rust test targets and fixtures | Rust test case | Changed package tests and test oracle | No full product matrix solely for a test edit; candidate still qualifies its exact source |
| Nim parser `src`, toolchain, native vendor assets | Nim product/build; Rust SQL and Python wheel consumers | Parser test and native Linux smoke, affected interface consumers | Native archive/link/load on each supported target only for changed native inputs or candidate qualification |
| Nim parser `tests` and `scripts/test-nim-parser.sh` | Nim test case or harness | Nim test suite and harness failure contracts | No macOS build solely for a test/harness edit |
| `crates/alopex-py/python/alopex` and wheel input | Python product; Rust extension when its source changes | Python behavior tests, type contract and affected extension tests | Target wheel/import/ABI checks when those inputs change or at candidate qualification |
| `crates/alopex-py/tests` and Python test fixtures | Python test case | Selected Python suite and test oracle | No full wheel matrix solely for a test edit |
| `scripts/release/tests` and release workflow | Release contract, implemented in Python or YAML | Relevant contract tests once on Linux | Actual event/permission route on main or release; no native build solely due implementation language |

The source-bound `Verification-Domains` declaration must encode these owners
explicitly, including all sides of a mixed change. An unowned path fails
admission. A file included in a published archive may still be a test case for
execution routing: #1019's exact-source reuse proof rejects changed packaged
bytes, while the new validation plan selects the test owner instead of assuming
that every changed byte needs every product build. A candidate must still
qualify the exact resulting artifacts before publication.

The declaration keeps `crate:<name>` as the **package identity**, but never
interprets it alone as a product-change verdict. Role tags name the
**component being verified**, not the language used to implement its tests:
`product:<component>`, `test:<component>`, `harness:<component>` and
`build:<component>`. Rust crates use their package name. Additional components
include `nim-parser`, `alopex-py-python`, `alopex-py-extension`,
`alopex-py-wheel`, `alopex-fts-japanese` and `plugin-api`. Existing `ci`,
`release`, `docs`, `harness` and `security` name process owners. Examples:

| Change | Exact role declaration |
| --- | --- |
| Rust SQL implementation | `crate:alopex-sql,product:alopex-sql` |
| Rust SQL integration test only | `crate:alopex-sql,test:alopex-sql` |
| Nim parser source | `crate:alopex-sql,product:nim-parser` |
| Nim parser test only | `crate:alopex-sql,test:nim-parser` |
| Shipped Python module | `crate:alopex-py,product:alopex-py-python` |
| Python package test only | `crate:alopex-py,test:alopex-py` |
| Python test support | `crate:alopex-py,harness:alopex-py` |
| Rust extension implementation | `crate:alopex-py,product:alopex-py-extension` |
| FTS packaging test written in Python | `crate:alopex-fts-japanese,test:alopex-fts-japanese` |
| Release workflow routing | `release` |

The selector verifies these against both sides of renames and all commits in
the diff. A mixed change declares the union. A missing or unfamiliar role
fails before CI. The selected test package, native target or Python suite is
an output of the owner map; a test's implementation language does not select
another component's product matrix. Component-specific `build:*` replaces the
ambiguous generic `build` tag. The consumer graph connects the Nim parser to
Rust SQL and Python wheels, and shared Rust crates to CLI and Python bindings;
the plan tests those consumers without redefining them as the producer.
Nim `tests/support` and `tests/fixtures` are harness inputs. Python
`tests/support/test_*.py` are test cases; the other support modules and
fixtures are harness inputs.

The CI package-owner job runs affected Rust crates and Python binding tests.
The Release Process Contract workflow owns Nim parser tests on PRs and main;
the package-owner job does not repeat them. The Python and CLI native matrices
select their own target-sensitive producer inputs on main. Nim source and
native build inputs select both consumers; Python extension or wheel inputs
select the Python matrix. Pure Python modules and tests run the Python owner
tests on Linux; test-only edits do not select a native OS build. Candidate
branches still qualify the complete composed source across supported targets.

The 2026-12-16 correction retires these earlier decisions: `crate:*` alone
implying product code, generic `build` selecting every product build, a single
`production` boolean selecting the Rust matrix for Nim/Python/test-only edits,
and `.github/workflows/release-process.yml` being a native parser input merely
because it contains that job. Existing PR #1020 is already merged; this
correction replaces its verification selection in a new PR rather than treating
the old green checks as acceptance of the revised contract.

For macOS, the claim is the target-specific native library/wheel: compilation,
linking, archive contents, dynamic loading and runtime behavior that Linux
cannot establish. Ordinary Python unit tests and release orchestration
contracts do not establish that claim and run once at their contract owner.

## Verification order for the correction

1. Synthetic Git fixtures for Rust/Nim/Python product source, test files,
   support harnesses, manifests, shipped asset changes, mixed changes, rename
   sides, and missing/mismatched trailers. Assert both role tags and selected
   test owners. In particular, test-only edits must have no product verdict.
2. Local contract tests for the exact owner plan, affected consumers and every
   workflow aggregate. A selected test must run on a capable local environment;
   a missing language tool is preparation work, not a green test.
3. Validate that a release-workflow routing edit and the #1020 main diff select
   no Rust/Nim/Python product builds; native parser source or vendor changes
   still select native build/load, and Python package source changes still
   select its wheel/runtime checks. Keep fail-closed behavior for unavailable
   Git history or an unowned path.
4. After local checks, submit one new PR and inspect its exact-SHA jobs. The
   correction's actual main push must show the owner contract jobs passing and
   unrelated product matrices skipped. A future eligible published-release
   integration remains #1019's separate positive reuse proof.

## Native build handoff and cost observation (2026-12-18)

The existing #1011 run `49494353895` attempt 3 succeeded and contains all
three actual CLI files: macOS Mach-O arm64 (36,649,736 bytes), Linux ELF x86-64
(46,800,576 bytes), and Windows PE x86-64 (43,317,248 bytes). The Linux file's
SHA-256 is `7bcedcf2730fdf2069b6f1d4ff0c49ae2f6937bcf485a9844e2204139dccd711`,
matching the separately downloaded build record. That record names the PR merge
commit `f9fb7f0ab672c9b0584b24521d568fa697d4919c`; its tree is
`88d4d8ee3c2c62523d4eae3960ecdef2f645bc4c`. The Linux producer was the
successful Build job in attempt 1; the run's later attempt 3 success and the
artifact's presence alone would not identify that producer. The observation
command compares GitHub run, job, commit, and artifact API objects separately
against the downloaded CLI and a locally checked Git tree. It does not select
or skip a job. New main integration must establish its own exact-source result.

The historical composed push `3d485497` used 15.9, 36.5, and 56.0 runner
minutes for Linux, macOS, and Windows native Build respectively (108.4 total).
Its separate Compatibility push used about 15.2 runner minutes across the six
executed jobs; the workflow's wall time was about 7 hours because of queueing.
The #1011 PR run's three native builds used 13.0, 28.1, and 88.6 runner
minutes (129.7 total) under the older PR route. The process-only `859658f7`
main push completed CI in about 4.6 minutes with product matrices skipped.
These are different sources and routing regimes, so they account for cost but
do not establish a same-source end-to-end latency reduction. Before changing
build selection, compare a trusted successful producer, actual checkout tree,
target and build command, and retrieved artifact digest under the same source
and measure queue delay, critical-path latency, and runner time against a
comparable normal-build run. Missing or mismatched evidence selects the normal
build; candidate qualification retains its complete exact-source job set.
