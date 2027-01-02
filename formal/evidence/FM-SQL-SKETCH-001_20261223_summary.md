# Evidence: FM-SQL-SKETCH-001 (design stage)

## Date

2026-12-23 (Asia/Tokyo)

## Working Tree

Branch `formal/1042-1044-sketch` after merging main `2ee98397` (merge `59bba9f6`), with the review changes of alopex-db/alopex#1046 in the commit that adds this file; the model and config files are unchanged after that commit. Design stage; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), OpenJDK 21, from `formal/tla/sql`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SketchPartialMerge.tla`

Ablations with `-workers 1`. CI does not run these configs; this file is the record of the local run.

## Bounds

Rows {1, 2, 3} (rows 1 and 3 share a value, so the union and the bag differ), two ranges, two replicas, commit timestamps up to 3, two attempts per range, at most two accepted inputs per range.

## Results

| Config | Invariants | Result | Distinct states | Depth / trace |
|---|---|---|---|---|
| `SketchPartialMerge.cfg` | TypeOK, UnionExact, BagExact, FailedNoResult | no counterexample (complete) | 79,931 | 20 |
| `SketchPartialMergeUnionOnly.cfg` (R-RANGE-ONCE and R-COVER-DISJOINT off) | TypeOK, UnionExact, FailedNoResult | no counterexample (complete) | 194,903 | 22 |
| `unsafe/…_gap.cfg` (R-COVER-COMPLETE off) | UnionExact | counterexample | 6,766 | Commit, Replicate, Plan, Dispatch, Dispatch, Deliver ×2, Prepare |
| `unsafe/…_overlap.cfg` (R-COVER-DISJOINT off) | BagExact | counterexample | 7,654 | Commit, Replicate, Plan, Dispatch, Dispatch, Deliver ×2, Prepare |
| `unsafe/…_gap_overlap.cfg` (both off) | CountSeesEveryError | counterexample | 19,468 | Commit ×2, Replicate ×2, Plan, Dispatch ×2, Deliver ×2, Prepare; rows 2 and 3 at the fence, result bag ⟨0, 0, 2⟩: total 2 = 2 rows, bag wrong |
| `unsafe/…_no_range_once.cfg` | BagExact | counterexample | 12,336 | Commit, Replicate, Plan, Dispatch, Dispatch, Deliver ×3, Prepare |
| `unsafe/…_no_fence.cfg` | UnionExact | counterexample | 5,028 | Commit, Plan, Dispatch, Dispatch, Deliver ×2, Prepare |
| `unsafe/…_no_all_ranges.cfg` | UnionExact | counterexample | 44 | Commit, Plan, Prepare |
| `unsafe/…_no_fail_closed.cfg` | UnionExact | counterexample | 18,459 | Commit, Replicate, Plan, Dispatch ×3, GiveUp, Deliver ×2, Prepare |

(Deliver appears as `DeliverSome` in the TLC trace.)

## Reading

- With every rule on, both classes give the state of the table at the fence, compared row by row for the additive class.
- Complete coverage is needed by both classes: with a gap the union misses a value. The earlier claim that the union class holds without R-COVER was wrong; it holds without disjointness only.
- The union class still holds with R-RANGE-ONCE and R-COVER-DISJOINT off; the additive class breaks without either. So the existing range dedup (`DuplicateRange`) and the planner's overlap check are what keep KLL, Count-Min and the other additive sketches correct; the accumulator itself does not have to be idempotent.
- A check of the total row count alone is too weak: with a gap and an overlap together, one row is missing and another is taken twice, and the total is still right (`gap_overlap`).
- R-FENCE, R-ALL-RANGES and R-FAIL-CLOSED are needed for both classes.
- The state counts of the safe configs are the same as on 2026-12-20: replacing the count by a per-row bag does not add states, because each input's bag is fixed by the rows it saw.

## Follow-up

Name the implementation tests in the scenario table when #1042 lands, and move the status to active.
