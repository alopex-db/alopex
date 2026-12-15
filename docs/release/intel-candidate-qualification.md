# Intel candidate artifact qualification (#686)

`qualify_intel_candidate.py` is an executable qualification entry with no tag,
release, upload, repository-dispatch or ref-cleanup operation. Its input is an
already-built Intel candidate CLI, native parser and wheel, each pinned by a
SHA256 from the artifact producer, plus the full candidate commit and version.
It does not infer source identity from artifact filenames. The evaluator must
bind the producer's source/build receipts to that SHA before calling it.

```sh
python3 scripts/release/qualify_intel_candidate.py \
  --source FULL_CANDIDATE_SHA --version 0.8.18 \
  --cli CLI --cli-sha256 CLI_SHA256 \
  --parser PARSER_DYLIB --parser-sha256 PARSER_SHA256 \
  --wheel WHEEL --wheel-sha256 WHEEL_SHA256 \
  --public-output qualification.json --debug-directory PRIVATE_NEW_DIRECTORY
```

Use an actual Intel Mac with Python 3.11, an available pinned NumPy 2.2.1 wheel
and sufficient isolated install space. Non-Intel hosts and Apple Silicon under
translation are rejected. Paths must refer to regular non-symlink files, all
three digests must match, and existing public outputs are never overwritten.
The script checks CLI version, actual parser contract, wheel parser bytes and
Mach-O linkedit, then installs the wheel in a fresh venv and runs the existing
public vector/HNSW/streaming scenario. Any failure prevents a passing record.

The public record contains only schema, source, version, target, artifact
hashes and the outcome. Process output and the venv belong to the separate
private directory; no debug retention requirement is imposed. After inspecting
failure details or preserving a compact private result, remove that owned
venv and regenerable install output. Never upload the private directory as a
public report.

This entry establishes native artifact functionality. It does not establish
strict packaged crate consumer installation, candidate build reproducibility,
all release acceptance conditions, or Intel publication. Those remain separate
#686 checks. In particular, do not call the existing `intel` publication mode
as a shortcut: it has downstream upload behavior. A passing local record is
not permission to create tags, publish assets or modify released bytes.

## Candidate producer (no publication)

The existing Python release workflow has a separate `intel-candidate` mode.
Dispatch it on the exact selected workflow/source commit, with `core_run_id=0`,
`source_ref=FULL_WORKFLOW_SHA`, and empty tag/publication-retry inputs. Only the
native Intel candidate job runs; all delivery modes are excluded. Its receipt
labels the result `native-functional-only`, not full release qualification.

The source's actual workspace version is used. During v0.8.18 development the
checkout may still declare 0.8.17: do not relabel these artifacts 0.8.18. Repeat
qualification on the final versioned candidate before accepting the release.

The candidate checkout supplies the three primary targets in
`scripts/release/parser-primary/parser-vendor-manifest-v<VERSION>.json`.
Check in the canonical v2 manifest from the primary parser build for that
workspace version. Stage compares its bytes to the selected Git commit, checks
the three-target set, and recomputes the parser source tree before using it.
The 0.8.17 input comes from the [v0.8.17 primary parser manifest](https://github.com/alopex-db/alopex/releases/download/v0.8.17/parser-vendor-manifest-v0.8.17.json)
(SHA256 `3d7159a2849a888a1d6a51ed935f6e2bfb6cbe5d4e64ebd417c903085d06a9bc`).
During the version change, add the new primary manifest produced by that
candidate's three primary parser builders. Missing inputs stop staging. The
existing vendor manifest path remains the resolver's destination. The receipt
records its original digest separately from the source-bound primary digest.

The producer builds the pinned parser source, verifies its target record/archive,
and generates a candidate-only vendor manifest adding that Intel record. The
strict resolver's manifest pin and Python native sidecars are staged accordingly;
no local-build override or fictional stable tag is used. `build-inputs.json`
binds the original source/tree/lock, original and staged parser manifest, target
record/archive, and staged resolver pin. Other tracked product edits fail sealing.
This records the generated build inputs explicitly instead of claiming that the
staged working tree is identical to the source tree.

The artifact contains the CLI, parser library/target record, wheel, generated
manifest, input receipt and functional qualification only. Debug logs and the
isolated environment are separate and are not uploaded. Owned build outputs are
removed before upload; a failed build, qualification, seal or cleanup cannot
produce a passing artifact. Strict seven-crate packaging/independent consumers
remain a separate #686 condition and are not proved by this job.

Native/translated detection uses [Apple’s sysctl.proc_translated contract](https://developer.apple.com/documentation/apple-silicon/about-the-rosetta-translation-environment/): ENOENT means native; other probe errors are refused.

## Failure diagnostics after cleanup

Each build/stage command writes raw output to the separate debug directory.
`candidate_diagnostics.py` emits only source, fixed stage, outcome, fixed reason
and exit code to `.issue686-status/status.jsonl` and the Actions console. It
never copies unknown exception text, paths or environment data to that record.
Cleanup removes owned build/debug files; the public status is outside those
roots and an `always()` artifact step retains that file even when a command or
cleanup fails. This is failure evidence, not a passing qualification record.
Debug retention is not an acceptance condition. A generic `command_failed`
identifies the failing owner and exit code; it does not establish the compiler's
internal cause. Raw debug output is never uploaded by this workflow.

The functional bundle also retains the verified parser target archive and static library. Sealing re-verifies the archive and its static-library digest, so a later packaged-crate consumer can reuse those exact inputs without rebuilding the parser. Their presence does not prove that the independent consumer has run.
