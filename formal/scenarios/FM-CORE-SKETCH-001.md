# FM-CORE-SKETCH-001 scenario

| Rule | Model | Owner (design) | Ablation |
|---|---|---|---|
| R-FRONTIER | `Persist` writes state and frontier in one step | #481 StateFrontier, #507 DerivedState checkpoint | `frontier_first`: frontier durable before the state, crash, restart loads an old state with a new frontier |
| R-DELTA-AFTER | `Apply` takes only `log[mem.f + 1]` | #507 replay after the frontier | `reapply` (additive) and `reapply_union` (union): a delta at or before the frontier applied again |
| R-DELETE-REBUILD | `Apply` never takes a delete; `Rebuild` reads the base table at the current snapshot | #507 MIN/MAX delete semantics; a value cannot leave an HLL | `delete_as_delta`: the deleted value stays |
| R-RETAIN | `Truncate` stops at the durable frontier; a summary whose next delta is gone is rebuilt, not loaded | #481 checkpoint + delta replay, rebuild from base | `no_retain`: deltas removed past the frontier are skipped |
| R-SERVE | `Serve` uses the summary only when `mem.f = seq` | #1044 R3 | `serve_stale`: a summary behind the snapshot answers |

Implementation tests to name when #1044 lands: the differential test against snapshot recomputation, deletes and updates forcing a rebuild, crash/restart between commit and maintenance.
