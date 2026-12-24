# Evidence: FM-SQL-SKETCH-001 (design stage)

> Superseded by `FM-SQL-SKETCH-001_20261223_summary.md` after the review of alopex-db/alopex#1046 (2026-12-23). Kept as the record of the first run; its rule names and results do not match the current model.

## Date

2026-12-20 (Asia/Tokyo)

## Working Tree

Branch `formal/1042-1044-sketch`, parent `dd48f16d` (main). Design stage for alopex-db/alopex#1042; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), from `formal/tla/sql`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SketchPartialMerge.tla`

Ablations with `-workers 1`.

## Bounds

Rows {1, 2, 3} (rows 1 and 3 share a value, so the union and the count differ), two ranges, two replicas, commit timestamps up to 3, two attempts per range, at most two accepted inputs per range.

## Results

| Config | Invariants | Result | Distinct states | Depth / trace |
|---|---|---|---|---|
| `SketchPartialMerge.cfg` | TypeOK, UnionExact, CountExact, FailedNoResult | no counterexample (complete) | 79,931 | 20 |
| `SketchPartialMergeUnionOnly.cfg` (R-RANGE-ONCE and R-COVER off) | TypeOK, UnionExact, FailedNoResult | no counterexample (complete) | 194,903 | 22 |
| `unsafe/…_no_range_once.cfg` | CountExact | counterexample | 12,336 | Commit, Replicate, Plan, Dispatch, Dispatch, Deliver ×3, Prepare |
| `unsafe/…_overlap.cfg` | CountExact | counterexample | 7,654 | Commit, Replicate, Plan, Dispatch, Dispatch, Deliver ×2, Prepare |
| `unsafe/…_no_fence.cfg` | UnionExact | counterexample | 5,028 | Commit, Plan, Dispatch, Dispatch, Deliver ×2, Prepare |
| `unsafe/…_no_all_ranges.cfg` | UnionExact | counterexample | 44 | Commit, Plan, Prepare |
| `unsafe/…_no_fail_closed.cfg` | UnionExact | counterexample | 18,459 | Commit, Replicate, Plan, Dispatch ×3, GiveUp, Deliver ×2, Prepare |

(Deliver appears as `DeliverSome` in the TLC trace.)

## Reading

- With every rule on, both classes give the state of the table at the fence.
- The union class still does with R-RANGE-ONCE and R-COVER off; the additive class breaks without either. So the existing range dedup (`DuplicateRange`) and the planner's coverage check are what keep KLL, Count-Min and the other additive sketches correct; the accumulator itself does not have to be idempotent.
- R-FENCE, R-ALL-RANGES and R-FAIL-CLOSED are needed for both classes.

## Follow-up

Name the implementation tests in the scenario table when #1042 lands, and move the status to active.
