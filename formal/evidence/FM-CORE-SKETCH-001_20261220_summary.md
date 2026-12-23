# Evidence: FM-CORE-SKETCH-001 (design stage)

> Superseded by `FM-CORE-SKETCH-001_20261223_summary.md` after the review of alopex-db/alopex#1046 (2026-12-23). Kept as the record of the first run; its rule names and results do not match the current model.

## Date

2026-12-20 (Asia/Tokyo)

## Working Tree

Branch `formal/1042-1044-sketch`, parent `dd48f16d` (main). Design stage for alopex-db/alopex#1044; no implementation exists (#507 has none either).

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), from `formal/tla/core`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SketchSummaryMaintenance.tla`

Ablations with `-workers 1`.

## Bounds

Rows {1, 2, 3} (rows 1 and 3 share a value), up to five commits (each row inserted at most once and deleted at most once), one crash (two in `Crash2`).

## Results

| Config | Invariants | Result | Distinct states | Depth / trace |
|---|---|---|---|---|
| `SketchSummaryMaintenance.cfg` | TypeOK, MemUnion, ServeUnion, MemCount, ServeCount | no counterexample (complete) | 148,254 | 15 |
| `SketchSummaryMaintenanceCrash2.cfg` | same | no counterexample (complete) | 247,090 | 16 |
| `unsafe/…_frontier_first.cfg` | MemUnion | counterexample | 916 | Insert, Apply, Persist (frontier only), Crash, Recover |
| `unsafe/…_reapply.cfg` | MemCount | counterexample | 152 | Insert, Insert, Apply, Apply (the first delta again) |
| `unsafe/…_reapply_union.cfg` | MemUnion | counterexample | 915 | Insert, Delete, Rebuild, Insert, Apply (the first insert again) |
| `unsafe/…_delete_as_delta.cfg` | MemUnion | counterexample | 213 | Insert, Delete, Apply, Apply |
| `unsafe/…_no_retain.cfg` | MemUnion | counterexample | 60 | Insert, Truncate, Apply (skips the removed insert) |
| `unsafe/…_serve_stale.cfg` | ServeUnion | counterexample | 12 | Insert, Serve |

## Reading

- With every rule on, the summary equals the sketch of the base table at its frontier, and every answer equals the sketch at the query's snapshot, through deletes, truncation and crashes.
- `reapply_union` is the finding of this model: here the union class is not protected by idempotence. An insert re-applied after a rebuild that already took in its delete brings the deleted value back, so R-DELTA-AFTER is needed for HLL as well. In the distributed merge (FM-SQL-SKETCH-001) the inputs are fixed at one fence, which is why the union class tolerates a repeated input there.

## Follow-up

Keep the rule names in #1044's design on #507; name the implementation tests in the scenario table then.
