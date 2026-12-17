# Evidence: FM-STORAGE-001

## Date

2026-12-16 and 2026-12-17 (Asia/Tokyo)

## Working Tree

Branch `formal/920-single-file-storage` on `main` at `2659e81`, with the model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`, reports `TLC2 Version 2.19 of 08 August 2024 (rev: 5a47802)`), 4 workers:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -config <cfg> formal/tla/storage/SingleFileStore.tla`

for each config below.

## Result

Positive configs, no error:

| Config | Bounds | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `SingleFileStore.cfg` | 4 blocks, 2 writes, 4 checkpoint generations, power loss twice | 13,039,638 | 5,229,365 | 26 | 2 min 38 s |
| `SingleFileStoreCompact.cfg` | as above with compaction, power loss once | 10,014,568 | 3,268,324 | 24 | 1 min 10 s |
| `SingleFileStoreReader.cfg` | compaction and a reader, 3 writes, no power loss | 92,972,768 | 19,946,704 | 28 | 3 min 34 s |

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct states to the violation | Depth |
|---|---|---|---|---|
| `SingleFileStore_reuse_durable.cfg` | F5: blocks of the synced checkpoint | `AckedSurvive` | 15,017 | 8 |
| `SingleFileStore_reuse_pending.cfg` | F5: blocks of the written but unsynced checkpoint | `AckedSurvive` | 375,913 | 14 |
| `SingleFileStore_reuse_reader.cfg` | F5/F7: blocks of a reader's version | `ReaderStable` | 7,660 | 10 |
| `SingleFileStore_table_unsynced.cfg` | F6: sync tables before the checkpoint | `RecoverOpens` | 535 | 6 |
| `SingleFileStore_no_open_flush.cfg` | F8: flush and checkpoint before accepting writes | `AckedSurvive` | 17,603 | 8 |
| `SingleFileStore_ack_unreserved.cfg` | F2/F3: acknowledge only from journal blocks a synced checkpoint lists | `AckedSurvive` | 18,759 | 9 |
| `SingleFileStore_no_epoch.cfg` | F1/F8: epoch on journal records | `NoResurrection` | 56,841 | 11 |

## Invariants

`TypeOK`, `RecoverOpens`, `AckedSurvive`, `NoResurrection`, `CommitOrderPrefix`, `OneRowPerLsn`, `ReaderStable`, `VersionIntact`.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config; the traces are the evidence that each rule is needed.

## Follow-up

- Not in the model: ingest of external tables (design D3) and the `pending_outputs` window (the model writes an output and installs it in one step), which legacy rows an import selects, caches, more than one record per journal block, growing or shrinking the file, media damage in the middle of the journal (treated as the journal's end, as in SQLite LSM1).
- The bounds are small (four blocks, at most three writes, at most four checkpoint generations).
- When the implementation lands, fill the implementation column of `formal/scenarios/FM-STORAGE-001.md` with the fault-injection tests of design section 13.1 and move the inventory to active.
