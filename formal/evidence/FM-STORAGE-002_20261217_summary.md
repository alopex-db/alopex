# Evidence: FM-STORAGE-002

## Date

2026-12-17 (Asia/Tokyo)

## Working Tree

Branch `formal/920-single-file-storage` at `bfa3809` (which merges `main` at `2659e81`), with the r11 model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), 4 workers:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -config <cfg> formal/tla/storage/SingleFileOpen.tla`

for each config below. All configs use two new-version processes, at most five opens and at most one power loss. The positive configs also let one v0.8.8-v0.8.17 process open once.

## Result

Positive configs, no error:

| Config | Start state | Generated | Distinct | Depth |
|---|---|---|---|---|
| `SingleFileOpen.cfg` | legacy directory `X.alopex.d/` and `X.alopex.lock` | 7,199,871 | 1,963,558 | 72 |
| `SingleFileOpenLegacyFile.cfg` | legacy container and `X.alopex.lock` | 9,932,861 | 2,576,573 | 70 |
| `SingleFileOpenLegacyBoth.cfg` | legacy container, live sidecar and `X.alopex.lock` | 10,212,607 | 2,506,445 | 70 |
| `SingleFileOpenLegacyMarker.cfg` | v0.8.7 marker and directory, no lock file | 7,199,871 | 1,963,558 | 72 |
| `SingleFileOpenNew.cfg` | current-format `X.alopex` | 149,672 | 38,382 | 36 |

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct states | Trace length |
|---|---|---|---|---|
| `SingleFileOpen_no_recheck.cfg` | O3: recheck the name after locking | `OneWriter` | 3,469 | 14 |
| `SingleFileOpen_no_journal.cfg` | O4: write the journal before the new area | `DataReachable` | 1,421 | 11 |
| `SingleFileOpen_no_journal_sync.cfg` | O4: sync the journal before the new area | `DataReachable` | 1,882 | 12 |
| `SingleFileOpen_no_sync_before_commit.cfg` | O4: sync the file before deleting the journal | `DataReachable` | 4,968 | 15 |
| `SingleFileOpen_no_dir_sync.cfg` | O4: sync the directory after deleting the journal | `AckedSurvive` | 8,525 | 17 |
| `SingleFileOpen_drop_legacy_early_adopt.cfg` | O4: remove the sidecar only after the commit point | `DataReachable` | 1,496 | 11 |
| `SingleFileOpen_no_open_dir_sync.cfg` | O5: sync the directory at a writable open | `AckedSurvive` | 31,860 | 23 |
| `SingleFileOpen_no_lock_new.cfg` | O6: lock `X.alopex.new` before the rename | `OneWriter` | 3,938 | 14 |
| `SingleFileOpen_drop_legacy_early.cfg` | O6: remove the legacy directory only after the commit point | `DataReachable` | 835 | 10 |
| `SingleFileOpen_no_truncate.cfg` | O7: cut the file to its old length in a rollback | `DataReachable` | 26,950 | 22 |
| `SingleFileOpen_no_journal_ident.cfg` | O7: roll back only a journal that records this inode | `DataReachable` | 105,075 | 20 |
| `SingleFileOpen_keep_old_lock.cfg` | O8: unlink a lock file left by an old binary | `SingleFileAtRest` | 783 | 7 |
| `SingleFileOpen_no_legacy_lock.cfg` | O9: take the old binary's lock while legacy files exist | `OldAlone` | 123 | 5 |

Each counterexample was read and follows the path the rule is there to stop, for example `no_journal_ident`: adoption writes the journal and crashes, an old binary rebuilds a sidecar and converges into a new container inode, and a rollback applied to that inode tears its header.

## Invariants

`TypeOK`, `OneWriter`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `OldAlone`, `DataReachable`, `AckedSurvive`, `SingleFileAtRest`, `CrashLeftovers`.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config.

## Holes the model found while r11 was written

- A process crash after the journal was deleted but before the directory sync, then a writable open and a power loss, brought the journal back and rolled back acknowledged writes. Fixed by O5 (`no_open_dir_sync`).
- A new process skipped the old binary's lock once the layout read as current, while a crash had left a live sidecar; an old binary then ran on the sidecar beside it. Fixed by O9 taking the lock while `X.alopex.lock` or `X.alopex.d/` exists, not only while the layout is legacy.
- A process that opened `X.alopex.lock` after another had unlinked it recreated the file and left it after the last clean close. Fixed by O8 unlinking it at any close when an exclusive lock on it succeeds without waiting.
- An `X.alopex.new` left by an interrupted copy survived an in-place adoption. Fixed by O4 removing it with the sidecar.

## Follow-up

- Remove-on-close of `X.alopex.lock` (O8) relies on unlinking it only while the current format is on disk and no legacy directory exists, so an old binary that locks an unlinked lock file finds nothing it can open. The model checks this with the old binary's open as one step; the real open-then-lock window is argued in design section 5.7.
