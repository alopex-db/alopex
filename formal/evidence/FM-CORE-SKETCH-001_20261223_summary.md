# Evidence: FM-CORE-SKETCH-001 (design stage)

## Date

2026-12-23 (Asia/Tokyo)

## Working Tree

Branch `formal/1042-1044-sketch` after merging main `2ee98397` (merge `59bba9f6`), with the review changes of alopex-db/alopex#1046 in the commit that adds this file; the model and config files are unchanged after that commit. Design stage; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), OpenJDK 21, from `formal/tla/core`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SketchSummaryMaintenance.tla`

Ablations and reachability witnesses with `-workers 1`. CI does not run these configs; this file is the record of the local run.

## Bounds

Rows {1, 2, 3} (rows 1 and 3 share a value), up to five commits (each row inserted at most once and deleted at most once), one crash (two in `Crash2`); a rebuild is two steps, so commits and truncation can happen while it runs.

## Results

| Config | Invariants | Result | Distinct states | Depth / trace |
|---|---|---|---|---|
| `SketchSummaryMaintenance.cfg` | TypeOK, MemUnion, ServeUnion, MemCount, ServeCount | no counterexample (complete) | 952,815 | 23 |
| `SketchSummaryMaintenanceCrash2.cfg` | same | no counterexample (complete) | 1,574,126 | 24 |
| `SketchSummaryMaintenanceTruncAny.cfg` (log retention off) | same | no counterexample (complete) | 1,682,706 | 21 |
| `SketchSummaryMaintenanceTruncAnyReachApply.cfg` | NextDeltaPresent | violated (witness) | 13 | Insert, Truncate: the next delta is gone, Apply is blocked |
| `SketchSummaryMaintenanceTruncAnyReachRecover.cfg` | DurableLoadable | violated (witness) | 75 | Insert, Truncate, Crash: the durable summary cannot be loaded |
| `SketchSummaryMaintenanceReachApply.cfg` (log retention on) | NextDeltaPresent | violated (witness) | 7,943 | StartRebuild, Insert, Apply, Persist, FinishRebuild, Truncate: the rebuild finished behind the durable frontier |
| `unsafe/…_frontier_first.cfg` | MemUnion | counterexample | 1,163 | Insert, Apply, Persist (frontier only), Crash, Recover |
| `unsafe/…_reapply.cfg` | MemCount | counterexample | 202 | Insert, Insert, Apply, Apply (the first delta again) |
| `unsafe/…_reapply_union.cfg` | MemUnion | counterexample | 4,255 | Insert, Delete, StartRebuild, Insert, FinishRebuild, Apply (the insert before the delete again) |
| `unsafe/…_delete_as_delta.cfg` | MemUnion | counterexample | 263 | Insert, Delete, Apply, Apply |
| `unsafe/…_rebuild_late_frontier.cfg` | MemCount | counterexample | 145 | StartRebuild, Insert, FinishRebuild (frontier 1, sketch of snapshot 0) |
| `unsafe/…_skip_missing.cfg` (R-NO-SKIP off, retention on) | MemUnion | counterexample | 22,117 | StartRebuild, Insert, Apply, Persist, FinishRebuild, Truncate, Apply (skip) |
| `unsafe/…_skip_missing_trunc_any.cfg` (both off) | MemUnion | counterexample | 75 | Insert, Truncate, Apply (skip) |
| `unsafe/…_serve_stale.cfg` | ServeUnion | counterexample | 14 | Insert, Serve |

(Insert and Delete appear as `InsertSome` and `DeleteSome` in the TLC trace.)

## Reading

- With every rule on, the summary and every answer equal the sketch of the base table at their frontier or snapshot, for both classes, with retention on and off.
- R-NO-SKIP is the safety rule; log retention is not. With retention off, R-NO-SKIP alone keeps both classes correct (`TruncAny`), and the witnesses show that both of its guards act. The review of #1046 found the guard dead in the earlier model, where a rebuild was atomic and retention made `trunc <= durF <= mem.f` hold; with a two-step rebuild the guard acts even with retention on (`ReachApply`), and turning it off breaks the union class (`skip_missing`).
- R-REBUILD-SNAPSHOT is new: a rebuild that takes the commit at its end as its frontier marks a commit made during the rebuild as included.
- R-DELTA-AFTER is needed by the union class here too (`reapply_union`), unlike the distributed merge in FM-SQL-SKETCH-001.
- The review reproduced 327,552 states for the earlier atomic-rebuild model with truncation free; that model is replaced, so the numbers here are not comparable to it.

## Follow-up

Name the implementation tests in the scenario table when #1044 lands on #507, and move the status to active. Multi-delta commits, UPDATE as one commit and re-insert after delete are listed under "Not covered" in the inventory.
