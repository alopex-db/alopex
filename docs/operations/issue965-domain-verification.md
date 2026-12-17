# Issue 965: domain-owned PR verification

Use cases fixed on 2026-12-16 before changing the selector or workflows.

| ID | Actor and goal | Trigger and inputs | Expected result | Boundary and failure | Acceptance |
| --- | --- | --- | --- | --- | --- |
| UC-965-A | Developer submits a focused product package change | Complete PR base/head diff, published package manifests, and a `Verification-Domains` commit trailer | Run the package owner's focused PR checks and its affected consumers; keep cross-platform full builds for composition | A missing or inaccurate declaration blocks admission before expensive jobs; an unowned file requires an explicit owner, not a default product classification | Synthetic package/consumer fixtures, local pre-push check, PR job inventory |
| UC-965-B | Developer changes CI, release orchestration, docs or harnesses | Same diff and explicit domain declaration; existing `development-process` label may mirror process intent | Run that domain's contract checks and security where relevant, without the product build matrix | Product package or build inputs cannot be hidden by a process declaration; mixed changes must declare every affected domain | Positive process/release/docs and mixed-product negative fixtures |
| UC-965-C | Maintainer integrates a qualified published release | Actual main push `before`/`after`, existing stable `vX.Y.Z` tag and #1019 source-bound proof | Reuse already qualified product-domain jobs only for identical released inputs; run the changed process/release/security domain contracts | A tag alone is insufficient; mismatched packaged bytes select the owning product checks | #1019 exact-tree and hosted main-push evidence |
| UC-965-D | Maintainer composes a release candidate | Exact candidate source and all domain receipts | Run the full OS, compatibility, coverage and release qualification matrix once for the composed source | A short PR receipt never qualifies a release | Candidate aggregate rejects missing/partial jobs |

## Routing contract

The declaration uses `Verification-Domains: ...` in the tip commit. Local
pre-push validates it against the complete diff before a hosted PR run. A GitHub
PR label can describe intent, but cannot replace the source-bound declaration
or change the computed owners. Each published Cargo package is a domain derived
from its manifest; build inputs, dependency security, CI, release, documentation
and harness inputs have explicit owners. Manifest and security policy changes
also declare `security`. New paths without an owner block selection with a clear
diagnostic. They do not silently become product code or trigger every build.

PR checks execute the changed package and local consumers on Linux; a build
input change selects the Linux workspace test. A release workflow only change
runs release contracts without a product build or dependency audit. The CLI,
Python and compatibility matrices run on push qualification, not on PRs. Full
cross-platform, compatibility, coverage and performance checks belong to the
composition or selected verification stage. The existing stable release tag is the source
identity for #1019; this change does not introduce a new Git tag namespace.
