# Reproducing the v0.8.18 paired measurements

Select the candidate commit after composition. Record its full Git SHA and the independently obtained artifact manifest or receipt digest for each target. Use a fresh output filename for every run. Keep private runner observations and debug logs outside the public result.

## Search distributions (#922)

Use the wheel and Japanese analyzer archive distributed for v0.8.17 on the selected target. For the candidate, use the wheel and archive from the same passing #892 qualification receipt. Obtain its digest from the qualification record. Install each wheel into its own Python environment on the target. The comparison verifies the installed extension against its wheel and checks the example corpus before timing.

After the candidate is fixed, generate its receipt separately on each target. Take the source SHA, wheel version and both expected artifact hashes from the candidate build record. Install that exact wheel offline into the target environment and use the corpus from the selected source checkout. Under the same offline conditions used for distribution qualification, run:

```sh
python scripts/release/qualify_fts_distribution.py \
  --python "$CANDIDATE_PYTHON" --wheel "$CANDIDATE_WHEEL" \
  --wheel-sha256 "$CANDIDATE_WHEEL_SHA256" --bundle "$CANDIDATE_BUNDLE" \
  --bundle-sha256 "$CANDIDATE_BUNDLE_SHA256" --version "$CANDIDATE_VERSION" \
  --source-sha "$CANDIDATE_SHA" --target "$TARGET" \
  --corpus plugins/tests/japanese_corpus.py --public-result "$CANDIDATE_RECEIPT" \
  --debug-log "$PRIVATE_DEBUG_LOG" --show-progress
```

Record the successful receipt and its SHA-256 in the qualification record. Supply that recorded digest to the comparison below. The three v0.8.17 verification results identify the released reference distribution; each candidate requires its own source-bound receipts.

Run the following from the repository root containing the #941 driver. Supply the paths and identifiers for one target at a time. The target values are `aarch64-apple-darwin`, `x86_64-unknown-linux-gnu` and `x86_64-pc-windows-msvc`. On Windows use the corresponding environment's Python executable.

```sh
python scripts/performance/qualify_fts_pair.py \
  --target "$TARGET" --candidate-source "$CANDIDATE_SHA" \
  --baseline-python "$BEFORE_PYTHON" --baseline-wheel "$BEFORE_WHEEL" \
  --baseline-bundle "$BEFORE_BUNDLE" \
  --candidate-python "$CANDIDATE_PYTHON" --candidate-wheel "$CANDIDATE_WHEEL" \
  --candidate-bundle "$CANDIDATE_BUNDLE" --candidate-receipt "$CANDIDATE_RECEIPT" \
  --receipt-sha256 "$RECEIPT_SHA256" --output "$RESULT_JSON"
```

Use `--rehearsal` for a four-round protocol check. For the final comparison, omit it and retain the 30 paired rounds for each target. Check the distribution identities, passing correctness record, pair order, raw samples and recomputed uncertainty intervals. Report throughput and latency separately from correctness. #922 establishes a baseline without imposing a speed threshold.

## Transaction begin (#684)

Use the original before manifest pinned by the #934 driver and the source-matching manifest for the final candidate. Prepare the plan without starting any measurements.

```sh
python scripts/ops/linux_begin_pair.py prepare \
  --candidate-source "$CANDIDATE_SHA" \
  --before-manifest "$BEFORE_MANIFEST" --before-sha256 "$BEFORE_SHA256" \
  --candidate-manifest "$CANDIDATE_MANIFEST" --candidate-sha256 "$CANDIDATE_SHA256" \
  --output "$PAIR_JSON"
```

The workflow in `.github/workflows/test-env.yml` provides offline wire capture, socket inventory and read-only inspection. Its capture job can verify the current job's #804 proof. Final execution also requires a live S04 collector validating all fourteen admission predicates for the same job, run attempt and pinned profile, including the current pilot and cleanup reserve. The existing workflow has no such execution entry. The measurement owner must establish that evidence before calling the 54-cell executor.

Once the admitted run has produced its collection, independently verify it against the digest recorded when the pair was prepared. Supply the run's export directory and private evidence archive.

```sh
python scripts/ops/linux_begin_pair.py audit \
  --pair "$PAIR_JSON" --pair-sha256 "$PAIR_SHA256" \
  --archive "$EVIDENCE_ARCHIVE" --export "$RUN_EXPORT" --output "$AUDIT_JSON"
```

Preserve the arm, case, cold/warm phase, repetitions and raw order for each comparison. Report regressions and noise-limited cells under the predeclared tolerance and three-MAD rule. Historical rehearsals and comparisons with missing raw pairs remain insufficient for a final verdict.
