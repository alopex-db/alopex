# Evidence: FM-STORAGE-002

## Date

2026-12-16 (Asia/Tokyo)

## Working Tree

Branch `formal/920-single-file-storage` on `main` at `2659e81`, with the model and configs of this change uncommitted. Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`, SHA-1 `bee4a54f3ee3d4afc347c3240ec2d9e93b075104`, rev `5a47802`), 4 workers:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -config <cfg> formal/tla/storage/SingleFileOpen.tla`

for each config below. All configs use two processes and at most five opens.

## Result

Positive configs, no error:

| Config | Start state | Generated | Distinct | Depth |
|---|---|---|---|---|
| `SingleFileOpen.cfg` | legacy directory `X.alopex.d/` only | 31,683 | 9,916 | 24 |
| `SingleFileOpenLegacyFile.cfg` | legacy single file only | 25,303 | 7,876 | 24 |
| `SingleFileOpenLegacyBoth.cfg` | legacy file and directory | 31,683 | 9,916 | 24 |
| `SingleFileOpenNew.cfg` | new-format `X.alopex` | 2,385 | 693 | 15 |

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct states to the violation | Depth |
|---|---|---|---|---|
| `SingleFileOpen_no_recheck.cfg` | O3: recheck the name after locking | `OneWriter` | 811 | 10 |
| `SingleFileOpen_no_lock_new.cfg` | O4: lock `X.alopex.new` before the rename | `OneWriter` | 636 | 10 |
| `SingleFileOpen_drop_legacy_early.cfg` | O5: remove the legacy files only after the commit point | `DataReachable` | 74 | 6 |

## Invariants

`TypeOK`, `OneWriter`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `DataReachable`, `SingleFileAtRest`, `CrashLeftovers`.

## Counterexample

None for the positive configs. Each ablation's trace is reproduced by running its config.

## Follow-up

- `drop_legacy_early` gives no counterexample from the legacy single-file start, as expected: there the rename itself replaces the legacy file.
- A crash during the one-time import leaves `X.alopex.new` (or, after the commit point, `X.alopex.d/`) until the next writable open; `CrashLeftovers` states that bound.
- What an import copies is covered by FM-STORAGE-001 for the new file and by the legacy fixtures of design section 13.1, not here.
