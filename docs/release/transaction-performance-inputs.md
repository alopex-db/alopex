# Transaction performance input inventory (#684)

`inventory_transaction_raw.py` recomputes medians of trial medians and MAD
across trials from the historical transaction runner's JSONL files. It does
not qualify a release: historical unpaired trials remain unpaired even if
three repetitions are present. Source SHAs are explicit provenance inputs,
not identities inferred from directory names.

```sh
python3 scripts/release/inventory_transaction_raw.py \
  --before BEFORE_RAW --after AFTER_RAW \
  --before-source FULL_BEFORE_SHA --after-source FULL_CANDIDATE_SHA \
  --public-output inventory.json --debug-output diagnostics.json
```

The public inventory contains only fixed case labels, aggregate timings,
source SHAs and fixed status codes. Paths and rejected-file diagnostics go to
the optional separate debug output; debug retention is not an acceptance
condition. Unknown query text is rejected rather than copied to public output.

The historical before source is `b5ad28540edcd8aacb91ff0d2d3dae8f4fd873bf`;
the historical after source is `2e97da4d3da19c991cfe516626d1349efa4346fe`.
Their joined inventory has 198 metric/phase groups; 192 have fewer than three
trials in at least one arm. These inputs cannot establish the required paired
comparison or qualify the current candidate. Archived run artifact lists being
empty does not establish why those inputs are unavailable.

Completion requires paired before/exact-candidate measurements with audited
asset identities, the required repetition count, row-integrity checks and the
issue's performance/noise criteria. Missing arms, rejected records, insufficient
repetitions and unpaired historical inputs must remain visible as unmet work.
A successful inventory command is not a performance pass and must not unblock
the release closure gate.
