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
