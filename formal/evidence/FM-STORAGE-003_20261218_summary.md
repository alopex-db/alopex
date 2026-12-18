# Evidence: FM-STORAGE-003

## Date

2026-12-18 (Asia/Tokyo), design r16

## Working Tree

Branch `formal/920-single-file-storage`, parent `840b61f1` (design r15). Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), from `formal/tla/storage`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SidecarConvergence.tla`

Ablation configs were run with `-workers 1`, so their counts repeat exactly.

## Bounds

Configs with every rule on: keys {1, 2}, timestamps up to 3 (the start state's own writes included), four tables, three new-version opens, one v0.8.17 write session, ingestion and compaction on. Kills and power losses are counted separately:

- process kills only: `MaxKill` 2, `MaxPower` 0
- power losses only: `MaxKill` 0, `MaxPower` 2
- one kill and one power loss: `MaxKill` 1, `MaxPower` 1, in either order

Start states: `x` (an `X.alopex` written and closed by v0.8.17), `v2` (a version-2 sidecar that a v0.8.17 kill left beside it), `fresh` (no database).

## Result

Configs with every rule on, no error:

| Config | Start | Faults | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|---|
| `SidecarConvergenceKill.cfg` | `x` | kills only (2) | 2,379,395 | 2,042,177 | 49 | 22 s |
| `SidecarConvergencePower.cfg` | `x` | power losses only (2) | 12,322,389 | 7,756,322 | 49 | 1 min 32 s |
| `SidecarConvergenceKillPower.cfg` | `x` | one kill and one power loss | 15,052,626 | 9,031,253 | 49 | 1 min 46 s |
| `SidecarConvergenceV2KillPower.cfg` | `v2` | one kill and one power loss | 6,907,068 | 3,816,040 | 45 | 44 s |
| `SidecarConvergenceFreshKillPower.cfg` | `fresh` | one kill and one power loss | 19,647,787 | 8,930,126 | 50 | 1 min 49 s |

Times are from the design environment with four workers and change with the machine.

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample. Each keeps only key 1 and the faults and features its counterexample needs, so the trace is short. The traces are the action sequences TLC printed, initial state omitted:

| Config | Rule switched off | Start, faults | Violated invariant | Distinct | Trace |
|---|---|---|---|---|---|
| `no_fence` | R-FENCE (version) | `x`, 1 kill | `OldNeverWrong` | 11 | OpenNoWal, FenceMan, FenceWal, Kill: v0.8.17 reads the sidecar alone and misses the data in `X.alopex` |
| `fence_wal_first` | R-FENCE (order) | `x`, 1 kill | `RecoverOpens` | 12 | OpenNoWal, FenceWal, Kill, OpenWal: `lsm.wal` exists without a manifest |
| `mig_reads_manifest` | R-MIG | `v2`, 1 kill | `AckedSurvive` | 42 | OpenV2, MigMan, Kill, OldSession, OpenV2: the stale manifest hides the write v0.8.17 made after the kill |
| `no_manifest` | R-MAN | `fresh`, 1 kill, compaction | `AckedSurvive` | 3,458 | OpenNoWal, FenceMan, FenceWal, Write, FlushStart, FlushMan, FlushCkpt, FlushReclaim, Write, FlushStart, FlushMan, FlushCkpt, FlushReclaim, CompactStart, CompactPublish, Kill, OpenWal: a compaction input left in `sst/` returns a replaced value |
| `ckpt_before_manifest` | R-FLUSH (manifest first) | `x`, 1 kill | `AckedSurvive` | 96 | OpenNoWal, FenceMan, FenceWal, Write, FlushStart, FlushCkpt, Kill, OpenWal: the table is in no set and the WAL is no longer replayed |
| `reclaim_first` | R-FLUSH (reclaim last) | `x`, 1 kill | `AckedSurvive` | 96 | OpenNoWal, FenceMan, FenceWal, Write, FlushStart, FlushReclaim, Kill, OpenWal: the write is in neither the set nor the WAL |
| `loc_by_manifest` | R-A-APPEND | `x`, 1 kill | `UniqueRest` | 2,925 | OpenNoWal, FenceMan, FenceWal, Write, FlushStart, FlushMan, FlushCkpt, FlushReclaim, CloseBegin, AppRewrite, Kill, OpenWal, Rerecord, CloseBegin, AppSec, AppSync1, AppIdx, AppIdxSync, AppFoot: the footer lists one table twice |
| `sync_before_index` | R-A-SYNC1 (r15 position) | `x`, 1 power loss | `RecoverOpens` | 305 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Power, OpenWal: the footer survives and its SectionIndex is torn |
| `no_sync_before_footer` | R-A-SYNC1 | `x`, 1 power loss | `RecoverOpens` | 305 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Power, OpenWal: the footer survives and its SectionIndex is torn |
| `no_base_fallback` | R-A-OPEN (fall back to L) | `x`, 1 kill | `RecoverOpens` | 128 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppSync1, AppIdx, Kill, OpenWal: no footer at the end, and the open does not use L |
| `no_open_sync` | R-A-OPEN (sync before L) | `x`, 1 kill, 1 power loss | `RecoverOpens` | 2,352 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Kill, OpenWal, Rerecord, Power, OpenWal: L names a footer the power loss removed |
| `no_rerecord` | R-A-OPEN (rewrite L) | `x`, 2 kills | `RecoverOpens` | 5,035 | OpenNoWal, FenceMan, FenceWal, Write, FlushStart, FlushMan, FlushCkpt, FlushReclaim, CloseBegin, AppRewrite, Kill, OpenWal, CloseBegin, AppSync1, AppIdx, Kill, OpenWal: the old L names no footer in the rewritten file |
| `prune_before_sync` | R-PRUNE | `x`, 1 power loss | `NewReadsAtRest` | 436 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2, PruneWal, Power: Sync2 does not sync; an incomplete tail remains with neither `lsm.wal` nor a usable footer |
| `wal_format_new` | R-VER | `x`, no fault | `OldReadsAtRest` | 45 | OpenNoWal, FenceMan, FenceWal, CloseBegin, AppRewrite, PruneWal, PruneRest: v0.8.17 refuses the Metadata WAL version |
| `no_materialize` | R-MAT | `x`, no fault, ingestion | `OldNeverWrong` | 269 | OpenNoWal, FenceMan, FenceWal, IngestCommit, FlushStart, FlushMan, FlushCkpt, FlushReclaim, CloseBegin, AppRewrite, PruneWal, PruneRest: v0.8.17 reads the ingested rows at time 0 and returns the older value |

## Reproduction in the r15 model

Before the r16 rules were chosen, the design holes reported in review 6408307276 were reproduced as counterexamples in the r15 model (`840b61f1`), one worker:

- After R-A-REWRITE and a reopen, close appends a table that is already in `X.alopex`, and the footer lists it twice: `UniqueRest` added to the r15 model, 9,752 distinct states (Open, Write, Flush, CloseBegin, AppRewrite, Kill, Open, CloseBegin, AppSec, AppSync1, AppFoot, Sync2, PruneWal, PruneRest, CloseEnd).
- A footer that only a kill left at the end is recorded as L without a sync, and a later power loss removes it: `RecoverOpens`, 649 distinct states with the append method (Open, CloseBegin, AppSync1, AppFoot, Kill, Open, Power, Open) and 4,425 with the free-block method.
- With the SectionIndex as a record separate from the footer, a sync only after the sections lets a power loss keep the footer and tear the SectionIndex: `RecoverOpens`, 232 distinct states (Open, CloseBegin, AppSync1, AppIdx, AppFoot, Power, Open).

Each is closed by an r16 rule, and switching that rule off gives the same shape of counterexample (`loc_by_manifest`, `no_open_sync`, `sync_before_index`).

## What the model establishes

- With every rule on, from a v0.8.17 file, from a v0.8.17 crash sidecar and from no database, through two kills, two power losses, or one of each: every open the new version makes succeeds and shows the newest acknowledged value of every key; v0.8.17 never returns a wrong value, it either reads correctly or is refused; after a completed close only `X.alopex` remains, the new version and v0.8.17 both read it, and its footer lists each table once.
- Each of the ten rules that has a switch is needed in these bounds: switching off any one of them, or reversing an order the rule fixes, gives a counterexample. R-A-FOOT and R-A-REWRITE are transitions themselves and have no switch.
- `OldReadsAtRest` and `OldNeverWrong` hold for a v0.8.17 reader modeled as restoring values from idealized table entries and checking the stored WAL format version. Byte compatibility with the published binaries is checked in the implementation tests.

## Counterexample

None for the configs with every rule on. Each ablation's trace is reproduced by running its config.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-003.md`, including the separate publication of names, interruptions inside an ingestion, and concurrent flush and commit.
- The free-block method with two headers that r15 compared is no longer in the model; its r15 configs and evidence stay in history at `840b61f1`.
