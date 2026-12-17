# Evidence: FM-STORAGE-001

## Date

2026-12-17 (Asia/Tokyo), design r12

## Working Tree

Branch `formal/920-single-file-storage` at `c437d5a7` (r11, which merges `main`), with the r12 model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists. The r11 results are in this file at `c437d5a7`.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`, reports `TLC2 Version 2.19 of 08 August 2024 (rev: 5a47802)`):

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers <n> -config <cfg> formal/tla/storage/SingleFileStore.tla`

for each config below, with 1 to 4 workers as listed (the largest also with `-gzip -checkpoint 0`, which keeps the state queue on disk small and changes nothing that is checked). All configs use 4 blocks and at most 4 checkpoint generations, except the two with ingest and compaction, which use 3.

## Result

Positive configs, no error:

| Config | Bounds | Workers | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|---|
| `SingleFileStore.cfg` | 2 writes, kill or power loss twice | 1 | 17,099,278 | 6,172,730 | 25 | 11 min 00 s |
| `SingleFileStoreCompact.cfg` | compaction, 2 writes, one fault | 1 | 10,844,007 | 3,535,334 | 24 | 4 min 00 s |
| `SingleFileStoreReader.cfg` | compaction and a reader, 3 writes, no fault | 1 | 92,972,768 | 19,946,704 | 28 | 13 min 32 s |
| `SingleFileStoreIngest.cfg` | ingest, 2 writes or ingests, two faults | 2 | 88,272,753 | 29,143,535 | 27 | 30 min 06 s |
| `SingleFileStoreIngestCompact.cfg` | ingest and compaction, 3 writes or ingests, 3 checkpoint generations, one fault | 4 | 205,035,047 | 50,125,125 | 31 | 21 min 40 s |

A fault is a process kill (memory lost, page cache kept) or a power loss (unsynced writes lost).

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct states | Trace length |
|---|---|---|---|---|
| `SingleFileStore_ack_unreserved.cfg` | F2/F3: acknowledge only from journal blocks a synced checkpoint lists | `AckedSurvive` | 25,540 | 9 |
| `SingleFileStore_reuse_durable.cfg` | F5: blocks of the synced checkpoint | `AckedSurvive` | 19,989 | 8 |
| `SingleFileStore_reuse_pending.cfg` | F5: blocks of the written but unsynced checkpoint | `AckedSurvive` | 576,488 | 14 |
| `SingleFileStore_reuse_reader.cfg` | F5/F7: blocks of a reader's version | `ReaderStable` | 8,317 | 10 |
| `SingleFileStore_ingest_unheld.cfg` | F5: an ingested table while its commit record lies in the journal of any version | `AckedSurvive` | 749,017 | 12 |
| `SingleFileStore_table_unsynced.cfg` | F6: sync tables before the checkpoint | `RecoverOpens` | 357 | 5 |
| `SingleFileStore_no_open_flush.cfg` | F8: flush and checkpoint before accepting writes | `AckedSurvive` | 23,905 | 8 |
| `SingleFileStore_no_open_sync.cfg` | F8: sync the file before reading it at open | `RecoverOpens` | 2,378 | 6 |
| `SingleFileStore_no_open_sync_acked.cfg` | F8: the same, checking only `AckedSurvive` (the reviewer's kill-then-power-loss trace) | `AckedSurvive` | 218,556 | 11 |
| `SingleFileStore_no_epoch.cfg` | F1/F8: epoch on journal records | `NoResurrection` | 131,615 | 11 |
| `SingleFileStore_ingest_unsynced.cfg` | S10/section 5.3: sync the ingested table before its commit record | `AckedSurvive` | 6,578 | 6 |
| `SingleFileStore_ingest_early_tabs.cfg` | Section 5.3: an ingested table joins the table set at the next flush, not at its commit | `CommitOrderPrefix` | 17,877 | 8 |
| `SingleFileStore_no_ingest_ts.cfg` | Section 5.3: keep the ingested table's commit time (`ingest_ts`) in the checkpoint | `CommitOrderPrefix` | 13,920 | 7 |

## Invariants

`TypeOK`, `RecoverOpens`, `AckedSurvive`, `NoResurrection`, `CommitOrderPrefix`, `OneRowPerLsn`, `ReaderStable`, `VersionIntact`.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config; the traces are the evidence that each rule is needed. `no_open_sync_acked` is the reviewer's trace on #1021: a kill after an acknowledged write, a recovery that reads the unsynced journal from the page cache and accepts writes, then a power loss.

## Holes found while r12 was written

- The r11 model had one fault that lost unsynced data, so the kill-then-power-loss path could not happen. With kill and power loss apart, open must sync the file before it reads it (F8, `no_open_sync`, `no_open_sync_acked`).
- Ingest was not in r11. An ingested table joins the table set at the next flush, after the rows written before its commit (`ingest_early_tabs`), the checkpoint keeps its commit time (`no_ingest_ts`), and its blocks stay held while its commit record lies in the journal of any version (`ingest_unheld`). The model's recovery had brought an ingested table back by copying its rows, unlike design section 5.3; it now reinstates the table itself, and the checkpoint at open requires that no ingested table still waits for the next flush.
- `ingest_unheld` gives no counterexample with 2 writes: the ingested table's block can be reused only after a later write, flush and compaction. Its config and `SingleFileStoreIngestCompact.cfg` therefore use 3 writes and one fault. With 4 checkpoint generations the positive config did not finish within the run's time and disk (no error in the 53,683,696 distinct states it reached, breadth-first to depth 20); with 3 generations the hole is still reached (12 states) and the positive config finishes.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-001.md`, among them the `pending_outputs` window (the model writes an output and installs it in one step), the key-range check and index writes of an ingest, more than one ingest in flight, legacy table extents that do not start or end on a block boundary, the checkpoint body in data blocks, caches, more than one record per journal block, growing or shrinking the file, and media damage in the middle of the journal (treated as the journal's end, as in SQLite LSM1).
- The bounds are small (four blocks, at most three writes or ingests, at most four checkpoint generations (three with ingest and compaction), at most two faults).
- When the implementation lands, fill the implementation column of `formal/scenarios/FM-STORAGE-001.md` with the fault-injection tests of design section 13.1 and move the inventory to active.
