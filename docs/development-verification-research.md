# Moving verification into development

Research date: 2026-12-14. Question: which mechanisms let development complete
heavy verification and avoid repeating it on every hosted PR, while preserving
integration and pre-release confidence?

One observation is one documented project mechanism. Sources are official docs
and source; no frequency/popularity inference is made. Database fault testing,
compiler workflow separation, and input-keyed reuse were chosen as distinct
mechanisms. This is a purposive sample of four projects, biased toward mature
infrastructure projects; it does not measure their costs or Alopex speedup.

| Source / observed mechanism | Decision for Alopex / limit |
| --- | --- |
| [Rust: CI](https://rustc-dev-guide.rust-lang.org/tests/ci.html): PR checks are a subset; full tests run on the proposed merge; most steps call platform-independent scripts. [Local tests](https://rustc-dev-guide.rust-lang.org/tests/running.html) support focused tests and cache successful results. | Put executable test commands outside workflow YAML. Development runs affected suites and their consumers; PRs retain fast feedback and platform checks. Full instrumentation and toolchain expansion belong to candidate integration, before publication. Rust still uses substantial CI: this is evidence for separating stages, not proof that all CI can disappear. |
| [SQLite: testing](https://www.sqlite.org/testing.html): development uses its TCL harness, faults include OOM/I/O/crash, and a defect needs a regression case before it is fixed. | Development owns reproduction, fault behavior and regression evidence, rather than handing these to CI. Keep different oracles where they test distinct claims. We do not adopt SQLite's coverage claims or proprietary harness. |
| [TigerBeetle: VOPR](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md): production logic in deterministic simulation; seed and commit reproduce failures locally; explicit checkers assert state. | Preserve seeds, source identity and failure assertions in local diagnosis. Prefer bounded replay during development over repeated hosted random trials. Simulation cannot prove real OS/disk or delivery behavior; those stay on their actual boundary. No new simulator is claimed in this change. |
| [Bazel: remote caching](https://bazel.build/remote/caching): actions declare inputs/commands/environment and reuse content-keyed results; external tools and changing inputs can invalidate correctness. | Reuse only evidence keyed by source, selected profile, commands, platform and tool identities. Do not implement a new cache service or let an unsigned local receipt satisfy a protected GitHub check. Initially rely on Cargo's build reuse and local receipts; no cross-source test-result reuse. |

## Synthesis and counterexamples

The working hypothesis is supported for workflow structure: local execution
parity, focused regression followed by affected consumers, and batching full
integration on a composed candidate can reduce repeated hosted work. It is not
supported for replacing every platform/security check with a local success.
Platform-specific loaders, ABI, provider permissions and event routing depend on
where they run. A complete local suite does not prove them. Nor can a local
receipt authorize publication or silently turn failed/missing checks green.

Alopex's existing `run-lane-ci.sh` can already bootstrap parser/Python and run
arbitrary commands; adding a second generic admission framework would add
operator paperwork without moving heavy testing. The initial admission-only
proposal is therefore withdrawn. Keep the existing queue procedure, and first
make local verification executable and CI stage ownership explicit.
