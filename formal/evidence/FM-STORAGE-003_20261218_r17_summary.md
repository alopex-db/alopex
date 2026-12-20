# Evidence: FM-STORAGE-003 (design r17)

## Date

2026-12-18 (Asia/Tokyo), design r17

## Working Tree

Branch `formal/920-single-file-storage`, parent `aec742f5` (design r16). Design stage for alopex-db/alopex#920; no implementation exists. The r16 evidence stays in `FM-STORAGE-003_20261218_summary.md`.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), from `formal/tla/storage`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SidecarConvergence.tla`

Ablation configs were run with `-workers 1`, so their counts repeat exactly.

## Bounds

Configs with every rule on: keys {1, 2}, timestamps up to 3 (the start state's own writes included), four tables, three new-version opens, one v0.8.17 write session, one failing sync (`MaxErr` 1), ingestion and compaction on. Kills and power losses are counted separately:

- process kills only: `MaxKill` 2, `MaxPower` 0
- power losses only: `MaxKill` 0, `MaxPower` 2
- one kill and one power loss: `MaxKill` 1, `MaxPower` 1, in either order

Start states: `x` (an `X.alopex` written and closed by v0.8.17), `v2` (a version-2 sidecar that a v0.8.17 kill left beside it), `fresh` (no database).

## What r17 adds to the model

- Names: the manifest, `checkpoint.meta`, `lsm.wal` and `X.alopex` each have the value the same OS shows and the value the media holds. A rename or unlink becomes durable at the directory sync (`SyncDir`); a power loss reverts every name to its media value, and an `X.alopex` rename that is not durable brings back the previous inode and may bring back `X.alopex.tmp`.
- A failing sync (`ErrStop`): the writer stops and keeps everything, then ends (`StopEnd`), like the shipped poison.
- `X.alopex.tmp`: R-A-REWRITE is two steps (`RwTmp`, `RwRename`); open removes its own staging file (R-STAGE).
- Pruning is three steps: `PruneWal`, the parent directory sync, `PruneRest` (R-PRUNE second part).
- Invariant `UnitCopyAfterClose`: once close has returned success, `X.alopex` on the media, copied alone, opens and shows exactly the acknowledged state, whatever becomes of the sidecar afterwards. `SingleFileAtRest` now also requires that no `X.alopex.tmp` remains.

## Result

Configs with every rule on, no error:

| Config | Start | Faults | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|---|
| `SidecarConvergenceKill.cfg` | `x` | kills only (2) | 15,321,101 | 12,336,877 | 67 | 1 min 52 s |
| `SidecarConvergencePower.cfg` | `x` | power losses only (2) | 130,383,111 | 44,570,038 | 67 | 9 min 40 s |
| `SidecarConvergenceKillPower.cfg` | `x` | one kill and one power loss | 139,663,890 | 52,195,229 | 67 | 15 min 9 s |
| `SidecarConvergenceV2KillPower.cfg` | `v2` | one kill and one power loss | 62,065,700 | 23,467,718 | 65 | 4 min 46 s |
| `SidecarConvergenceFreshKillPower.cfg` | `fresh` | one kill and one power loss | 131,801,614 | 57,608,259 | 72 | 10 min 54 s |

Times are from the design environment (4 cores, four workers) and change with the machine.

Rule ablations (`formal/tla/storage/unsafe/`, 19 configs), each gives a counterexample. Each keeps only key 1 and the faults and features its counterexample needs, so the trace is short; every one allows one failing sync. The traces are the action sequences TLC printed, initial state omitted:

| Config | Rule switched off | Start, faults | Violated invariant | Distinct | Trace |
|---|---|---|---|---|---|
| `no_fence` | R-FENCE (version) | `x`, 1 kill | `OldNeverWrong` | 28 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, Kill: v0.8.17 reads the sidecar alone and misses the data in `X.alopex` |
| `fence_wal_first` | R-FENCE (order) | `x`, 1 kill | `RecoverOpens` | 21 | OpenNoWal, SyncDir, FenceWal, Kill, OpenWal: `lsm.wal` exists without a manifest |
| `mig_reads_manifest` | R-MIG | `v2`, 1 kill | `AckedSurvive` | 74 | OpenV2, SyncDir, MigMan, Kill, OldSession, OpenV2: the stale manifest hides the write v0.8.17 made after the kill |
| `no_manifest` | R-MAN | `fresh`, 1 kill, compaction | `AckedSurvive` | 9,141 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, FlushCkpt, SyncDir, FlushReclaim, Write, FlushStart, FlushMan, FlushCkpt, SyncDir, FlushReclaim, CompactStart, CompactPublish, Kill, OpenWal: a compaction input left in `sst/` returns a replaced value |
| `ckpt_before_manifest` | R-FLUSH (manifest first) | `x`, 1 kill | `AckedSurvive` | 178 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushCkpt, Kill, OpenWal: the table is in no set and the WAL is no longer replayed |
| `reclaim_first` | R-FLUSH (reclaim last) | `x`, 1 kill | `AckedSurvive` | 173 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushReclaim, Kill, OpenWal: the write is in neither the set nor the WAL |
| `loc_by_manifest` | R-A-APPEND | `x`, 1 kill | `UniqueRest` | 16,427 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, RwRename, Kill, OpenWal, SyncDir, Rerecord, SyncDir, CloseBegin, AppSec, AppSync1, AppIdx, AppIdxSync, AppFoot: the footer lists one table twice |
| `sync_before_index` | R-A-SYNC1 (r15 position) | `x`, 1 power loss | `RecoverOpens` | 440 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Power, OpenWal: the footer survives and its SectionIndex is torn |
| `no_sync_before_footer` | R-A-SYNC1 | `x`, 1 power loss | `RecoverOpens` | 440 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Power, OpenWal: the footer survives and its SectionIndex is torn |
| `no_base_fallback` | R-A-OPEN (fall back to L) | `x`, 1 kill | `RecoverOpens` | 208 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, Kill, OpenWal: no footer at the end, and the open does not use L |
| `no_open_sync` | R-A-OPEN (sync before L) | `x`, 1 kill, 1 power loss | `RecoverOpens` | 6,969 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Kill, OpenWal, SyncDir, Rerecord, SyncDir, Power, OpenWal: L names a footer the power loss removed |
| `no_rerecord` | R-A-OPEN (rewrite L) | `x`, 2 kills | `RecoverOpens` | 21,518 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, RwRename, Kill, OpenWal, SyncDir, CloseBegin, AppSync1, AppIdx, Kill, OpenWal: the old L names no footer in the rewritten file |
| `prune_before_sync` | R-PRUNE (sync before `lsm.wal` goes) | `x`, 1 power loss | `UnitCopyAfterClose` | 295 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2: close reaches its success point without the sync; `X.alopex` on the media alone does not open |
| `prune_rest_early` | R-PRUNE (rest after the `lsm.wal` unlink is durable) | `x`, 1 power loss | `RecoverOpens` | 369 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, RwRename, SyncDir, PruneWal, PruneRest, Power, OpenWal: the power loss undoes only the `lsm.wal` unlink; a new-version `lsm.wal` without a manifest |
| `no_open_dir_sync` | R-PUB (open makes observed names durable) | `x`, 1 kill, 1 power loss | `OldNeverWrong` | 137 | OpenNoWal, FenceMan, SyncDir, FenceWal, Kill, OpenWal, Write, Power: the second open accepts a write over an `lsm.wal` name that is not durable; the power loss removes the name and v0.8.17 reads `X.alopex` without the acknowledged write |
| `delete_inputs_early` | R-PUB (inputs go after the manifest is durable) | `x`, 1 power loss, compaction | `RecoverOpens` | 2,457 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CompactStart, CompactPublish, CompactDel, Power, OpenWal: the power loss restores the previous manifest, which names the deleted inputs |
| `no_stage` | R-STAGE | `x`, 1 kill | `SingleFileAtRest` | 1,770 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, Kill, OpenWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2, PruneWal, SyncDir, PruneRest: the `X.alopex.tmp` of the interrupted rewrite stays after a completed append close |
| `wal_format_new` | R-VER | `x`, no fault | `OldReadsAtRest` | 172 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, RwRename, SyncDir, PruneWal, SyncDir, PruneRest: v0.8.17 refuses the Metadata WAL version |
| `no_materialize` | R-MAT | `x`, no fault, ingestion | `UnitCopyAfterClose` | 847 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, IngestCommit, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, RwRename, SyncDir: `X.alopex` alone shows the ingested rows at time 0, not at their acknowledged time |

## Reproduction of the r15 review's group A in the r16 rules

The four design holes of docs#60 review 6408376897 group A (comments 4975832863, 4975832870, 4975832878, 4975832918) were reproduced before the r17 rules were chosen: in the model with names, failing syncs and `X.alopex.tmp` added, the configs that switch off an r17 rule are the r16 rules. `no_open_dir_sync` and `delete_inputs_early` reproduce 4975832863 (names relied on before their directory sync), `prune_before_sync` with `UnitCopyAfterClose` reproduces 4975832870 (the close contract), `no_stage` reproduces 4975832878 (the leftover staging file), `prune_rest_early` reproduces 4975832918 (switching the authoritative copy and making that switch durable at one point).

## What the model establishes

- With every rule on, from a v0.8.17 file, from a v0.8.17 crash sidecar and from no database, through two kills, two power losses, or one of each, and one failing sync: every open the new version makes succeeds and shows the newest acknowledged value of every key; v0.8.17 never returns a wrong value, it either reads correctly or is refused; once close has succeeded, `X.alopex` alone reads the acknowledged state; after the sidecar is pruned only `X.alopex` remains, the new version and v0.8.17 both read it, and its footer lists each table once.
- Each of the twelve rules that has a switch is needed in these bounds: switching off any one of them, or reversing an order the rule fixes, gives a counterexample. R-A-FOOT and R-A-REWRITE are transitions themselves and have no switch.
- `OldReadsAtRest` and `OldNeverWrong` hold for a v0.8.17 reader modeled as restoring values from idealized table entries and checking the stored WAL format version. Byte compatibility with the published binaries is checked in the implementation tests.

## Counterexample

None for the configs with every rule on. Each ablation's trace is reproduced by running its config.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-003.md`.
- The remaining twelve findings of review 6408376897 (record self-check, the shipped `converge()` contract, close and commit admission, uncertain ingestion, measurement) are open for r18.
