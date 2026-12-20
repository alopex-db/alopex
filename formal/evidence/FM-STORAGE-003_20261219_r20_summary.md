# Evidence: FM-STORAGE-003 (design r20)

## Date

2026-12-19 (Asia/Tokyo), design r20

## Working Tree

Branch `formal/920-single-file-storage`, parent `39ffb7f2` (design r19). Design stage for alopex-db/alopex#920; no implementation exists. Earlier evidence stays in `FM-STORAGE-003_20261219_r19_summary.md` (r19), `FM-STORAGE-003_20261219_r18_summary.md` (r18), `FM-STORAGE-003_20261218_r17_summary.md` (r17) and `FM-STORAGE-003_20261218_summary.md` (r16).

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar` SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), from `formal/tla/storage`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SidecarConvergence.tla`

Ablation configs were run with `-workers 1`, so their counts repeat exactly. All 24 ablations were run with the r20 model. Of the configs with every rule on, r20 re-ran the two with `converge()` (`ConvKillPower`, `Tiny`) with the r20 model. The other six have `Conv` FALSE, so `cv` is never TRUE and the only branch r20 added is unreachable: their state space is the r19 one, and their rows below are the r19 runs (`FM-STORAGE-003_20261219_r19_summary.md`).

## Bounds

Configs with every rule on: timestamps up to 3 (the start state's own writes included), four tables, three new-version opens, one v0.8.17 write session, one failing sync (`MaxErr` 1), ingestion and compaction on, the comparison constant `RSync1` set to `"none"`. Keys {1, 2} except where noted. Kills and power losses are counted separately:

- process kills only: `MaxKill` 2, `MaxPower` 0
- power losses only: `MaxKill` 0, `MaxPower` 2
- one kill and one power loss: `MaxKill` 1, `MaxPower` 1, in either order

`converge()` while running (`Conv`) and appended table bytes that look like a footer (`Forge`) grow the state space, so they have their own configs with key {1}; `Tiny` turns both on with timestamps up to 2 and three tables.

Start states: `x` (an `X.alopex` written and closed by v0.8.17), `v2` (a version-2 sidecar that a v0.8.17 kill left beside it), `fresh` (no database).

## What r20 changes in the model

- A `converge()` with nothing to write writes nothing (R-CONV). In r19, `CloseNoop` sent `converge()` to `Rebase`, which replaced the manifest even when L was unchanged; no data was lost, and `ReturnAfterDurable` held after the extra sync. In r20, when the durable manifest already records the current end as L, the tables read from `X.alopex` are the live set and no rewrite is in progress (`CvSettled`), `CloseNoop` returns `converge()` success at once (`ret = "conv"`) without entering `Rebase`. The close path of `CloseNoop` is unchanged.
- The new branch is reachable: an action property that forbids it fails after 9 states (OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CvBegin, CloseNoop) with no faults, key 1, `converge()` on. The model does not count bytes, so the zero-byte write is measured in the design's §13.4.

## What r19 changes in the model

- Where success is returned. A close that appends returns after the sync that follows the footer (`Sync2`); a close that rewrites returns after the directory sync that makes the rename durable (`RwSynced`, new); `converge()` returns after the manifest that records the new end as L is durable (`CvRet`, new). In r18 a rewrite close returned at the rename and `converge()` before recording L.
- A variable `ret` holds the window from a return until the next convergence starts; `UnitCopyAfterClose` now checks that window, and the new invariant `ReturnAfterDurable` requires the name `X.alopex` durable in it and, after `converge()`, the durable manifest's L at the end of `X.alopex`.
- The switch `RReturnDurable` (R-PRUNE first part and R-CONV) and its ablation `return_early`.
- Before the change, `ReturnAfterDurable` added to the r18 model gave counterexamples with no faults, key 1, `converge()` on: a rewrite close returning at `RwRename` (80 distinct states: OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, SyncDir, RwRename) and `converge()` returning before L (158 distinct states: OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CvBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2). In both, every other invariant held up to the violating state.

## What r18 added to the model

- Numbering and ownership: timestamps, `checkpoint.meta`, the manifest's flushed position (`ap`), and which table or the MemTable holds each row. Invariants `MonoTs` and `NoDoubleOwn`.
- Commit admission: commits between the steps of close and `converge()` (`Admit`), commits after close returns, a close with nothing to do (`CloseNoop`), Drop's re-convergence (`DropReconverge`), and `converge()` itself (`CvBegin`, `Rebase`, `RebaseDel`).
- Footer positions: the open with `lsm.wal` uses only the recorded L and the rewrite target that R-A-REWRITE writes to the manifest before its rename; appended table bytes may look like a footer (`Forge`); after using the rewrite target the open records L durably (`Rerecord`).
- Uncertain ingestion: an ingestion record whose sync fails (`IngestFail`); recovery decides it only after the `lsm.wal` holding it is durable.
- Removed in r18: R-A-SYNC1 and the end-footer adoption with its fallbacks (`RBaseFallback`, `ROpenSync`) and their four ablations.

## Result

Configs with every rule on:

| Config | Start | Faults | Scope | Generated | Distinct | Depth | Time | Result |
|---|---|---|---|---|---|---|---|---|
| `SidecarConvergenceKill.cfg` | `x` | kills only (2) | keys 2 | 39,104,699 | 30,448,080 | 79 | 7 min 17 s | no error, state space exhausted |
| `SidecarConvergencePower.cfg` | `x` | power losses only (2) | keys 2 | 145,899,565 | 45,476,004 | — | 15 min 1 s | no error in 15 min 1 s; stopped by the time limit, not exhausted |
| `SidecarConvergenceKillPower.cfg` | `x` | one kill and one power loss | keys 2 | 144,858,047 | 50,312,345 | — | 15 min | no error in 15 min; stopped by the time limit, not exhausted |
| `SidecarConvergenceV2KillPower.cfg` | `v2` | one kill and one power loss | keys 2 | 143,550,069 | 50,979,812 | — | 15 min 1 s | no error in 15 min 1 s; stopped by the time limit, not exhausted |
| `SidecarConvergenceFreshKillPower.cfg` | `fresh` | one kill and one power loss | keys 2 | 120,977,697 | 58,692,903 | — | 15 min | no error in 15 min; stopped by the time limit, not exhausted |
| `SidecarConvergenceConvKillPower.cfg` | `x` | one kill and one power loss | key 1, `converge()` | 134,404,900 | 40,078,791 | — | 15 min 1 s | no error in 15 min 1 s; stopped by the time limit, not exhausted |
| `SidecarConvergenceForgeKillPower.cfg` | `x` | one kill and one power loss | key 1, footer-shaped bytes | 175,758,873 | 33,685,233 | — | 15 min | no error in 15 min; stopped by the time limit, not exhausted |
| `SidecarConvergenceTiny.cfg` | `x` | one kill and one power loss | key 1, timestamps 2, tables 3, both | 114,007,969 | 43,619,416 | — | 15 min 1 s | no error in 15 min 1 s; stopped by the time limit, not exhausted |

Times are from the design environment (4 cores, four workers) and change with the machine. One of the eight configs exhausted its state space; the others were stopped at the time limit shown, and show only that no counterexample exists in the states they reached. `ConvKillPower` and `Tiny` were run with the r20 model; the other six rows are the r19 runs, whose state space r20 does not change.

Rule ablations (`formal/tla/storage/unsafe/`, 24 configs), each gives a counterexample. Each keeps only key 1 and the faults and features its counterexample needs, so the trace is short; every one allows one failing sync, and `no_open_dir_sync`, `no_stage` and `prune_rest_early` use timestamps up to 2 and three tables. The traces are the action sequences TLC printed, initial state omitted:

| Config | Rule switched off | Start, faults | Violated invariant | Distinct | Trace |
|---|---|---|---|---|---|
| `no_fence` | R-FENCE (version) | `x`, 1 kill | `OldNeverWrong` | 28 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, Kill: v0.8.17 reads the sidecar alone and misses the data in `X.alopex` |
| `fence_wal_first` | R-FENCE (order) | `x`, 1 kill | `RecoverOpens` | 21 | OpenNoWal, SyncDir, FenceWal, Kill, OpenWal: `lsm.wal` exists without a manifest |
| `no_init_pos` | R-SEQ (start positions) | `x`, 1 kill | `MonoTs` | 44 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, Kill, OpenWal: after the kill the next timestamp starts below a timestamp `X.alopex` already acknowledged |
| `no_applied` | R-SEQ (flushed position) | `x`, 1 kill, ingestion | `NoDoubleOwn` | 294 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, Kill, OpenWal: recovery replays a record the flushed manifest already holds; the rows are owned by a live table and by the MemTable |
| `mig_reads_manifest` | R-MIG | `v2`, 1 kill | `AckedSurvive` | 74 | OpenV2, SyncDir, MigMan, Kill, OldSession, OpenV2: the stale manifest hides the write v0.8.17 made after the kill |
| `no_manifest` | R-MAN | `fresh`, 1 kill, compaction | `NoDoubleOwn` | 130 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, Kill, OpenWal: the set taken from the `sst/` listing holds a flushed table whose rows the WAL replays again |
| `ckpt_before_manifest` | R-FLUSH (manifest first) | `x`, 1 kill | `AckedSurvive` | 197 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushCkpt, Kill, OpenWal: the table is in no set and the WAL is no longer replayed |
| `reclaim_first` | R-FLUSH (reclaim last) | `x`, 1 kill | `AckedSurvive` | 192 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushReclaim, Kill, OpenWal: the write is in neither the set nor the WAL |
| `no_commit_lock` | R-ADMIT | `x`, 1 kill | `UnitCopyAfterClose` | 668 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, Write, AppIdx, AppIdxSync, AppFoot, Sync2: a write acknowledged during close is not in the `X.alopex` that close reports complete |
| `loc_by_manifest` | R-A-APPEND | `x`, 1 kill | `UniqueRest` | 37,147 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, SyncDir, RwRename, Kill, OpenWal, SyncDir, Rerecord, SyncDir, CloseBegin, AppSec, AppSync1, AppIdx, AppIdxSync, AppFoot: the footer lists one table twice |
| `adopt_end_footer` | R-A-OPEN (recorded positions only) | `x`, 1 kill, footer-shaped bytes | `RecoverOpens` | 2,395 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, AppSec, Kill, OpenWal: the open takes the appended table bytes for a footer and cannot open |
| `no_rerecord` | R-A-OPEN (record L after the rewrite target, durably) | `x`, 2 kills | `RecoverOpens` | 45,504 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, SyncDir, RwRename, Kill, OpenWal, SyncDir, CloseBegin, AppSync1, AppIdx, Kill, OpenWal: the old L names no footer in the rewritten file |
| `converge_mark_only` | R-CONV | `x`, no fault, `converge()` | `UnitCopyAfterClose` | 27 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, CvBegin: `converge()` returns while `X.alopex` lacks an acknowledged write |
| `return_early` | R-PRUNE (1) and R-CONV (where success is returned) | `x`, no fault, `converge()` | `ReturnAfterDurable` | 103 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, SyncDir, RwRename: close returns right after the rewrite rename, before the directory sync makes the name durable (the r18 order) |
| `prune_before_sync` | R-PRUNE (sync before `lsm.wal` goes) | `x`, 1 power loss | `NewReadsAtRest` | 1,313 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2, PruneWal, SyncDir, Power: `lsm.wal` is removed before `X.alopex` is synced; the power loss removes the footer and `X.alopex` alone does not open |
| `prune_rest_early` | R-PRUNE (rest after the `lsm.wal` unlink is durable) | `x`, 1 power loss | `RecoverOpens` | 232 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, CloseNoop, PruneWal, PruneRest, Power, OpenWal: the power loss undoes only the `lsm.wal` unlink; a new-version `lsm.wal` without a manifest |
| `drop_not_current` | R-PRUNE (prune only while current) | `x`, no fault | `OldNeverWrong` | 164 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, CloseNoop, Write, PruneWal, SyncDir, PruneRest: Drop prunes after a commit that followed close; v0.8.17 reads `X.alopex` without the acknowledged write |
| `no_open_dir_sync` | R-PUB (open makes observed names durable) | `x`, 1 kill, 1 power loss | `OldNeverWrong` | 143 | OpenNoWal, FenceMan, SyncDir, FenceWal, Kill, OpenWal, Write, Power: the second open accepts a write over an `lsm.wal` name that is not durable; the power loss removes the name and v0.8.17 reads `X.alopex` without the acknowledged write |
| `delete_inputs_early` | R-PUB (inputs go after the manifest is durable) | `x`, 1 power loss, compaction | `RecoverOpens` | 3,717 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, Write, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CompactStart, CompactPublish, CompactDel, Power, OpenWal: the power loss restores the previous manifest, which names the deleted inputs |
| `delete_uncertain` | R-UNC (keep the table) | `x`, no fault, ingestion | `RecoverOpens` | 75 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, IngestFail, StopEnd, OpenWal: the table of an ingestion whose record sync failed is deleted; recovery replays the record and cannot open |
| `decide_before_sync` | R-UNC (decide after `lsm.wal` is durable) | `x`, 1 power loss, ingestion | `AckedSurvive` | 340 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, IngestFail, StopEnd, OpenWal, Power, OpenWal: recovery decides the replayed ingestion before the `lsm.wal` name is durable; the power loss removes it |
| `no_stage` | R-STAGE | `x`, 1 kill | `SingleFileAtRest` | 1,092 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, RwTmp, Kill, OpenWal, SyncDir, CloseBegin, CloseNoop, PruneWal, SyncDir, PruneRest: the `X.alopex.tmp` of the interrupted rewrite stays after a completed close |
| `wal_format_new` | R-VER | `x`, no fault | `OldReadsAtRest` | 407 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, CloseBegin, AppSync1, AppIdx, AppIdxSync, AppFoot, Sync2, PruneWal, SyncDir, PruneRest: v0.8.17 refuses the Metadata WAL version |
| `no_materialize` | R-MAT | `x`, no fault, ingestion | `UnitCopyAfterClose` | 1,928 | OpenNoWal, SyncDir, FenceMan, SyncDir, FenceWal, SyncDir, IngestCommit, FlushStart, FlushMan, SyncDir, FlushCkpt, SyncDir, FlushReclaim, CloseBegin, RwTmp, SyncDir, RwRename, SyncDir, RwSynced: `X.alopex` alone shows the ingested rows at time 0, not at their acknowledged time |

## Reproduction of the r15 review's remaining findings in the r17 rules (r18)

The seven remaining findings of docs#60 review 6408376897 that a model can show were reproduced before the r18 rules were chosen: in the model with numbering, ownership, commit admission, footer-shaped bytes and failing ingestion syncs added, the configs that switch off an r18 rule are the r17 rules. `adopt_end_footer` reproduces 4975832850, `no_rerecord` and `loc_by_manifest` 4975832790, `no_init_pos` 4975832885, `no_applied` 4975832825, `converge_mark_only` 4975832858, `no_commit_lock` and `drop_not_current` 4975832910, `delete_uncertain` 4975832895. The extended model also found a hole in the first r18 rules, `decide_before_sync`, which R-UNC's second part closes. The four record-format findings (4975832802, 4975832809, 4975832817, 4975832948) are byte rules (R-REC, R-SST, R-VER) outside the model, except the version fence that `wal_format_new` checks; the measurement finding (4975832929) is in the design's measurement plan.

## What the model establishes

- With every rule on, from a v0.8.17 file, from a v0.8.17 crash sidecar and from no database, through two kills, two power losses, or one of each, and one failing sync, in the states reached (all of them where the table says exhausted): every open the new version makes succeeds and shows the newest acknowledged value of every key; timestamps never go back; no table or row is owned twice; close and `converge()` return success only once the name `X.alopex` is durable, and `converge()` only once the durable manifest's L is the new end; v0.8.17 never returns a wrong value, it either reads correctly or is refused; from the moment close or `converge()` has succeeded, `X.alopex` alone reads what was acknowledged before it returned; after the sidecar is pruned only `X.alopex` remains, the new version and v0.8.17 both read it, and its footer lists each table once.
- Each of the fifteen rules that has a switch is needed in these bounds: switching off any one of its 24 switches gives a counterexample. R-A-FOOT and R-A-REWRITE are transitions themselves and have no switch.
- `OldReadsAtRest` and `OldNeverWrong` hold for a v0.8.17 reader modeled as restoring values from idealized table entries and checking the stored WAL format version. Byte compatibility with the published binaries is checked in the implementation tests.

## Counterexample

None for the configs with every rule on. Each ablation's trace is reproduced by running its config.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-003.md`, including R-REC and R-SST.
