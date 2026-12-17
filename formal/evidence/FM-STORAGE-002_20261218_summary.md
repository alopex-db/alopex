# Evidence: FM-STORAGE-002

## Date

2026-12-18 (Asia/Tokyo), design r13

## Working Tree

Branch `formal/920-single-file-storage` at `35482e78` (r12), with the r13 model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists. The r12 results are in `formal/evidence/FM-STORAGE-002_20261217_summary.md` at `35482e78`.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`), 4 workers:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -gzip -checkpoint 0 -metadir <tmp> -config <cfg> formal/tla/storage/SingleFileOpen.tla`

for each config below (`-gzip -checkpoint 0 -metadir` only keep the state queue small and outside the tree; they do not change what is checked). The positive configs use two new-version processes, at most five opens, one run of a v0.8.17 binary with one acknowledged update, and one power loss; process crashes are unbounded.

## Result

Positive configs, no error:

| Config | Start state | Generated | Distinct | Depth | Time |
|---|---|---|---|---|---|
| `SingleFileOpen.cfg` | legacy directory `X.alopex.d/` and `X.alopex.lock` | 52,661,647 | 11,919,281 | 67 | 3 min 58 s |
| `SingleFileOpenLegacyFile.cfg` | legacy container and `X.alopex.lock` | 39,659,597 | 9,151,971 | 69 | 3 min 04 s |
| `SingleFileOpenLegacyFileNoLock.cfg` | legacy container only, no `X.alopex.lock` | 56,783,306 | 12,885,320 | 66 | 4 min 20 s |
| `SingleFileOpenLegacyBoth.cfg` | legacy container, live sidecar and `X.alopex.lock` | 61,980,391 | 14,114,057 | 71 | 4 min 46 s |
| `SingleFileOpenLegacyMarker.cfg` | v0.8.7 marker and directory, no lock file | 70,088,884 | 16,932,721 | 68 | 5 min 29 s |
| `SingleFileOpenNew.cfg` | current-format `X.alopex` | 1,052,635 | 212,072 | 36 | 6 s |

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct states | Trace length |
|---|---|---|---|---|
| `SingleFileOpen_no_recheck.cfg` | O3: recheck the name after each lock | `WriterOnLiveFile` | 26,733 | 13 |
| `SingleFileOpen_no_mr0_sync.cfg` | O4 (1): sync MR0 before writing the area | `DataReachable` | 31,808 | 14 |
| `SingleFileOpen_no_mr_recheck.cfg` | O4 (2): a writer without `X.alopex.lock` checks again after MR0 is synced | `OldAlone` | 17,668 | 12 |
| `SingleFileOpen_no_area_sync.cfg` | O4 (4): sync the area before MR1 | `DataReachable` | 62,284 | 16 |
| `SingleFileOpen_no_prep_sync.cfg` | O4 (6): sync MR1 before the commit | `DataReachable` | 86,633 | 18 |
| `SingleFileOpen_header_before_commit.cfg` | O4 (9): write the first sector unit only after the commit | `DataReachable` | 42,915 | 16 |
| `SingleFileOpen_header_image_only.cfg` | O4 (9), O7 (d): MR1 holds the image of the whole first sector unit | `DataReachable` | 85,698 | 18 |
| `SingleFileOpen_no_side_sync.cfg` | O4 (8), O6 (5): sync `X.alopex.d/` after unlinking `lsm.wal` | `NoStrandedSidecar` | 127,115 | 20 |
| `SingleFileOpen_keep_container_rows.cfg` | O4: with a live sidecar, take no rows from the container | `NoResurrection` | 86,951 | 17 |
| `SingleFileOpen_drop_legacy_early_adopt.cfg` | O4: remove legacy names only after the commit | `NoResurrection` | 17,253 | 13 |
| `SingleFileOpen_no_stale_check.cfg` | O5: a writer without `X.alopex.lock` checks before its first write | `OneWriter` | 848,971 | 24 |
| `SingleFileOpen_no_dir_sync_x_dir.cfg` | O6 (1): sync the parent directory after creating `X.alopex` | `DataReachable` | 40,211 | 15 |
| `SingleFileOpen_drop_legacy_early.cfg` | O6: remove the legacy directory only after the commit | `DataReachable` | 10,757 | 11 |
| `SingleFileOpen_no_side_ident.cfg` | O7 (e), (g): commit only if the sidecar matches the identity recorded in MR1 or the built body | `OldAckedReadable` | 1,406,559 | 30 |
| `SingleFileOpen_keep_old_lock.cfg` | O8: close removes `X.alopex.lock` and an `X.alopex.d/` without `lsm.wal` | `SingleFileAtRest` | 2,311 | 9 |
| `SingleFileOpen_no_legacy_lock.cfg` | O9: lock `X.alopex.lock` when it exists | `OldAlone` | 1,028 | 7 |
| `SingleFileOpen_no_dir_lock.cfg` | O9: create and lock `X.alopex.lock` while a live v0.8.x directory is the data | `OldAlone` | 754 | 7 |
| `SingleFileOpen_no_open_sync.cfg` | O10: sync before deciding | `DataReachable` | 779,914 | 23 |

Trace length is the number of states in the trace TLC prints.

## Invariants

`TypeOK`, `OneWriter`, `WriterHoldsLock`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `OldAlone`, `OldOnlyOnLegacy`, `DataReachable`, `AckedSurvive`, `OldAckedReadable`, `NoResurrection`, `SingleFileAtRest`, `NoOwnNamesAtRest`, `XAloneAtRest`, `NoStrandedSidecar`.

`NoOwnNamesAtRest` (P1) and `XAloneAtRest` (P2) state the outward contract of the storage layer: when no process runs, however the last one ended, no name the new version made for itself is left beside `X.alopex`, and unless a live v0.8.x directory holds the data, `X.alopex` read alone gives every acknowledged write, now and after a power loss. They replace r12's `LeftoversExplained`, which allowed the journal of an interrupted migration to stay.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config.

The r12 model (`35482e78`) with `NoOwnNamesAtRest` and `XAloneAtRest` added gives counterexamples: an error stop leaves `X.alopex-journal` (11 states, 8,906 distinct), and after a power loss `X.alopex` alone cannot be read (13 states, 28,015 distinct). This is why r13 moves the migration records into `X.alopex`.

## Holes and coarse spots found while r13 was written

- A writable open of a legacy container without `X.alopex.lock` could be overtaken by a v0.8.17 binary that started later, created the lock file, ran on a sidecar and renamed a new container onto `X.alopex`: first `OneWriter` (14 states), then, after a first fix, `WriterOnLiveFile` (14 states). Rule O5 fixes it; r12's model had no lock-less container start.
- Three ablations first gave no counterexample, each because the model was too coarse. (1) The O5 check and the MR0 write were one transition, so the O4 (2) recheck looked unnecessary; an implementation cannot make them one operation, so they are now separate steps, and `no_mr_recheck` gives a counterexample. Splitting them showed that an MR0 written after `X.alopex` was replaced was applied to the new file; it now goes to the unlinked file and changes nothing. (2) `OldAlone` did not see a reader that reads a live v0.8.x directory through a marker or a container; the model now records that (`rdDir`), and `no_legacy_lock` and `no_dir_lock` give counterexamples. Without O9 a writer is still stopped by O5, so no writer-side counterexample exists, but a v0.8.x directory could then never be adopted; the model checks safety only. (3) `no_dir_sync_x` changed nothing from the v0.8.7 marker start, where `X.alopex` exists from the beginning; only the directory start (`no_dir_sync_x_dir`) is kept.
- Removing the legacy names at the end of O4 (11) and O6 (6) is not needed by any invariant: with it switched off (start `LegacyFileNoLock`) TLC finds no error, because the names left are v0.8.x names and close removes them (O8). The design keeps the step so that P3 holds without waiting for a close.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-002.md`.
- The bounds are small (two new-version processes, five opens, one old-binary run with one update, one power loss).
