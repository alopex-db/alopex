# FM-CORE-SKETCH-001 inventory

- Purpose: verify, at design time for alopex-db/alopex#1044, that a stored sketch summary maintained from the commits of its base table equals the sketch of the base table at its frontier, and that every answer equals the sketch of the base table at the query's snapshot, across deletes, log truncation, a crash and restart
- Design source: alopex-db/docs `design/probabilistic-sketch-implementation-study.md` §5.1 and §7.2, rules R-FRONTIER, R-DELTA-AFTER, R-DELETE-REBUILD, R-RETAIN, R-SERVE (same names in the model; one constant switches each off)
- Precedents: alopex-db/alopex#481 (CommitDelta, DerivedState as rebuildable derived state, StateFrontier `valid_through_commit`), #507 (DerivedState/StateFrontier, checkpoint/replay/rebuild, MIN/MAX delete semantics), ClickHouse materialized views with AggregatingMergeTree and Druid ingestion-time rollup (docs#61 `02-oss-engines.md` L159, `03-oss-platforms-and-rust-crates.md` L105); a value cannot be removed from an HLL (docs#61 `01-techniques.md` §1)
- Target implementation: none; #507 has no implementation yet and #1044 builds on it
- Invariants: `TypeOK`, `MemUnion`, `ServeUnion` (union class: HLL), `MemCount`, `ServeCount` (additive class: the count of rows summarized)
- Tool: TLA+ (TLC v1.7.4 as pinned in `.github/workflows/ci.yml`), because the question is about the order of commits, delta application, rebuild, durable writes, truncation, crash, restart and queries
- Model/config: `formal/tla/core/SketchSummaryMaintenance.tla` with `SketchSummaryMaintenance.cfg` (every rule on, both classes, one crash) and `SketchSummaryMaintenanceCrash2.cfg` (two crashes)
- Rule ablations: `formal/tla/core/unsafe/SketchSummaryMaintenance_*.cfg`, 6 configs; each must give a counterexample. `reapply_union` turns R-DELTA-AFTER off and checks only the union class: unlike the distributed merge (FM-SQL-SKETCH-001), the union class needs R-DELTA-AFTER here, because re-applying an insert from before a delete that a rebuild already took in brings the deleted value back
- Scenario: `formal/scenarios/FM-CORE-SKETCH-001.md`
- Verification: `java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -config <cfg> SketchSummaryMaintenance.tla` from `formal/tla/core`; ablations with `-workers 1`
- Evidence: `formal/evidence/FM-CORE-SKETCH-001_20261220_summary.md`
- Status: draft (design stage; becomes active when #1044 is implemented on #507)
- Change policy: as FM-SQL-SKETCH-001
- Not covered: more than one summary or group; updates (an update is a delete and an insert); MVCC readers at older snapshots (a query reads the current snapshot); a crash in the middle of a durable write (a write is atomic); the single-file contract after process exit (FM-STORAGE-003); the bytes and accuracy of the sketch; more than three rows, five commits and two crashes; liveness (a stale summary may stay stale; queries then read the base table)
