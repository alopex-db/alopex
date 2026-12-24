# FM-CORE-SKETCH-001 scenario

| Rule | Model | Owner (design) | Ablation |
|---|---|---|---|
| R-FRONTIER | `Persist` writes state and frontier in one step | #481 StateFrontier, #507 DerivedState checkpoint | `frontier_first`: frontier durable before the state, crash, restart loads an old state with a new frontier |
| R-DELTA-AFTER | `Apply` takes only `log[mem.f + 1]` | #507 replay after the frontier | `reapply` (additive) and `reapply_union` (union): a delta at or before the frontier applied again |
| R-DELETE-REBUILD | `Apply` never takes a delete; a rebuild reads the base table | #507 MIN/MAX delete semantics; a value cannot leave an HLL | `delete_as_delta`: the deleted value stays |
| R-REBUILD-SNAPSHOT | `FinishRebuild` sets the frontier to the snapshot `StartRebuild` took | #507 rebuild at a snapshot | `rebuild_late_frontier`: a commit during the rebuild is marked as included but is not |
| R-NO-SKIP | `Apply` is blocked when the next delta is gone; `Recover` does not load a summary whose next deltas are gone; a rebuild moves it on | #481 checkpoint + delta replay, rebuild from base | `skip_missing` (retention on) and `skip_missing_trunc_any` (retention off): a removed delta is passed over |
| R-SERVE | `Serve` uses the summary only when `mem.f = seq` | #1044 R3 | `serve_stale`: a summary behind the snapshot answers |

Log retention (`RRetainLog`) is not in this table: it only saves rebuilds. `TruncAny` turns it off and stays correct; the `*Reach*` witnesses show that both guards of R-NO-SKIP act, with retention off and, after a rebuild that finishes behind the durable frontier, with retention on.

Implementation tests to name when #1044 lands: the differential test against snapshot recomputation, deletes and updates forcing a rebuild, commits during a rebuild, truncation past a summary's frontier forcing a rebuild, crash/restart between commit and maintenance.
