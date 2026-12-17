# Evidence: FM-STORAGE-002

## Date

2026-12-17 (Asia/Tokyo), design r12

## Working Tree

Branch `formal/920-single-file-storage` at `c437d5a7` (r11, which merges `main`), with the r12 model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists. The r11 results are in this file at `c437d5a7`.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`):

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers <n> -config <cfg> formal/tla/storage/SingleFileOpen.tla`

for each config below (the larger positive runs added `-gzip -checkpoint 0` to keep the state queue on disk small; neither changes what is checked). The positive configs use two new-version processes, at most five opens, one v0.8.8-v0.8.17 process that may open once and write, and at most one power loss; a process crash can end any open. The ablations use the bounds in their config files (two to five opens, zero to two old-binary opens).

## Result

Positive configs, no error:

| Config | Start state | Workers | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|---|
| `SingleFileOpen.cfg` | legacy directory `X.alopex.d/` and `X.alopex.lock` | 3 | 214,495,531 | 56,670,586 | 89 | 25 min 26 s |
| `SingleFileOpenLegacyFile.cfg` | legacy container and `X.alopex.lock` | 2 | 76,336,912 | 19,080,442 | 81 | 9 min 51 s |
| `SingleFileOpenLegacyBoth.cfg` | legacy container, live sidecar and `X.alopex.lock` | 1 | 87,377,869 | 20,894,617 | 78 | 20 min 19 s |
| `SingleFileOpenLegacyMarker.cfg` | v0.8.7 marker and directory, no lock file | 3 | 479,415,789 | 131,414,404 | 90 | 56 min 08 s |
| `SingleFileOpenNew.cfg` | current-format `X.alopex` | 2 | 1,820,231 | 381,740 | 45 | 16 s |

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample (1 worker):

| Config | Rule switched off | Violated invariant | Distinct states | Trace length |
|---|---|---|---|---|
| `SingleFileOpen_no_recheck.cfg` | O3: recheck the name after each lock | `OneWriter` | 23,697 | 21 |
| `SingleFileOpen_no_journal.cfg` | O4: write the journal before changing the file | `DataReachable` | 2,223 | 12 |
| `SingleFileOpen_no_journal_sync.cfg` | O4: sync the journal and the directory before changing the file | `DataReachable` | 2,931 | 13 |
| `SingleFileOpen_journal_header_only.cfg` | O4: save the whole first sector unit, not only the 64-byte header | `DataReachable` | 64,958 | 25 |
| `SingleFileOpen_no_sync_before_commit.cfg` | O4: sync the file before the commit point | `DataReachable` | 6,088 | 16 |
| `SingleFileOpen_journal_commit.cfg` | O4: with a live sidecar, the commit point is unlinking `lsm.wal` and syncing `X.alopex.d/`, not deleting the journal | `NoStrandedSidecar` | 34,157 | 15 |
| `SingleFileOpen_no_side_sync.cfg` | O4/O6: sync `X.alopex.d/` after unlinking `lsm.wal` | `NoStrandedSidecar` | 10,441 | 18 |
| `SingleFileOpen_no_dir_sync.cfg` | O4: sync the directory after deleting the journal, before removing legacy names | `AckedSurvive` | 10,439 | 18 |
| `SingleFileOpen_drop_legacy_early_adopt.cfg` | O4: remove legacy names only after the commit point | `DataReachable` | 2,227 | 12 |
| `SingleFileOpen_keep_container_rows.cfg` | O4: with a live sidecar, take no rows from the container | `NoResurrection` | 4,758 | 15 |
| `SingleFileOpen_keep_leftover.cfg` | O5: a writable open of the current format removes `X.alopex.new` | `SingleFileAtRest` | 1,658,053 | 38 |
| `SingleFileOpen_no_lock_new.cfg` | O6: lock `X.alopex.new` before the rename | `WriterHoldsLock` | 9,471 | 18 |
| `SingleFileOpen_no_rename_sync.cfg` | O6: sync the directory after the rename, before the commit point | `DataReachable` | 5,730 | 16 |
| `SingleFileOpen_drop_legacy_early.cfg` | O6: remove the legacy directory only after the commit point | `DataReachable` | 2,897 | 13 |
| `SingleFileOpen_no_truncate.cfg` | O7: cut the file to its old length in a rollback | `DataReachable` | 53,783 | 24 |
| `SingleFileOpen_no_journal_ident.cfg` | O7: act only on a journal whose inode and section index and footer bytes match the file | `AckedSurvive` | 1,494,410 | 35 |
| `SingleFileOpen_delete_unreadable.cfg` | O7: fail the open, deleting nothing, when the journal cannot be read | `DataReachable` | 26,046 | 21 |
| `SingleFileOpen_keep_old_lock.cfg` | O8: unlink a lock file left by an old binary | `SingleFileAtRest` | 4,542 | 10 |
| `SingleFileOpen_no_legacy_lock.cfg` | O9: take the old binary's lock while legacy names exist | `OldAlone` | 753 | 7 |
| `SingleFileOpen_no_open_sync.cfg` | O10: sync the file, the sidecar and the directory before deciding | `NoStrandedSidecar` | 79,773 | 26 |

## Invariants

`TypeOK`, `OneWriter`, `WriterHoldsLock`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `OldAlone`, `OldOnlyOnLegacy`, `DataReachable`, `AckedSurvive`, `OldAckedReadable`, `NoResurrection`, `SingleFileAtRest`, `LeftoversExplained`, `NoStrandedSidecar`.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config. The r11 model, run against the reviewer's trace on #1021, reproduced the old binary writing after the switch to the new format in 16 states; the r12 model has no such state (`OldOnlyOnLegacy`, `OldAlone`).

## Holes found while r12 was written

- Kill and power loss were one fault in r11. Apart, a kill can leave a sidecar whose `lsm.wal` is only in the page cache; open must sync the file, the sidecar and the directory before it decides what is on disk (O10, `no_open_sync`).
- With a live sidecar, deleting the adoption journal is not the commit point: a power loss can bring `lsm.wal` back beside a committed file. The commit point is unlinking `lsm.wal` and syncing `X.alopex.d/` (`journal_commit`, `no_side_sync`), and the container's own rows are not taken (`keep_container_rows`).
- The old binary's lock and its open were one step in r11. Modeled as separate steps (open the lock file, lock it, open the database and fail on the new header), the old binary could hold its lock beside a new writer. O9 and O8 keep that window safe (`no_legacy_lock`, `keep_old_lock`).
- A rollback could act on a journal left for an earlier inode of the same name; the journal now records the inode and the section index and footer bytes (`no_journal_ident`, `journal_header_only`), and an unreadable journal fails the open instead of being deleted (`delete_unreadable`).
- The positive `SingleFileOpenLegacyMarker.cfg` found that a power loss after O4 step 7 unlinked the legacy names, but before the directory sync, brought back an `X.alopex.new` left by an earlier interrupted copy, and it survived a clean close. O5, which had been dropped earlier in r12, is restored: a writable open of the current format removes `X.alopex.new` and syncs the directory (`keep_leftover`).

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-002.md`: what the appended area holds (FM-STORAGE-001 covers the file once its first checkpoint is synced), the content of the legacy tables and of a replayed legacy WAL beyond one acknowledged row of each kind, the name `X.alopex.tmp`, a v0.8.7 or older binary, which takes no lock and cannot be excluded, and a v0.8.17 binary with `ConvergePolicy::Never`.
- The bounds are small (two new-version processes, five opens, one old-binary open, one power loss).
