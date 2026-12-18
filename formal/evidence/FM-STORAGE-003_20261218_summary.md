# Evidence: FM-STORAGE-003

## Date

2026-12-18 (Asia/Tokyo), design r15

## Working Tree

Branch `formal/920-single-file-storage`, parent `6a99d961`. Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`), 4 workers, from `formal/tla/storage`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SidecarConvergence.tla`

Every config: items {1, 2} besides the legacy item 0, four tables, three data blocks, three new-version opens. Kill configs allow two process kills, power configs one power loss. The start state is a database written and closed by v0.8.17: one table and a footer at the end.

## Result

Configs with every rule on, no error:

| Config | Generated | Distinct | Depth |
|---|---|---|---|
| `SidecarConvergenceAppendKill.cfg` | 185,303 | 117,249 | 34 |
| `SidecarConvergenceAppendPower.cfg` | 94,873 | 57,938 | 34 |
| `SidecarConvergenceFreelistKill.cfg` | 87,418 | 48,229 | 34 |
| `SidecarConvergenceFreelistPower.cfg` | 45,211 | 24,815 | 34 |

Coverage (`-coverage`, `SidecarConvergenceAppendKill.cfg`, distinct states reached by each action): `Open` 11,264, `Write` 672, `Flush` 1,498, `Compact` 10,864, `CloseBegin` 13,874, `AppSec` 15,930, `AppSync1` 10,303, `AppFoot` 6,253, `Sync2` 6,253, `AppRewrite` 6,937, `PruneWal` 9,018, `PruneRest` 7,907, `CloseEnd` 7,219, `Kill` 27,264, `OldOpen` 50,046. `Power`, `FlWrite` and `FlHdr` are 0 in this config and are taken in the power and freelist configs.

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample. Counts are from a run with one worker (`-workers 1`), so they repeat exactly:

| Config | Rule switched off | Violated invariant | Distinct | Trace |
|---|---|---|---|---|
| `SidecarConvergence_append_no_fence.cfg` | R-FENCE | `AckedSurvive` | 16 | Open, Kill, v0.8.17 opens the sidecar alone and misses the legacy data |
| `SidecarConvergence_append_no_base_fallback.cfg` | R-A-OPEN (fallback to L) | `RecoverOpens` | 143 | Open, Write, Flush, close appends a section, Kill, Open finds no footer at the end |
| `SidecarConvergence_append_no_base_rerecord.cfg` | R-A-OPEN (record the end again) | `RecoverOpens` | 1,703 | Open, Write, Flush, close rewrites the file (R-A-REWRITE), Kill before `lsm.wal` is removed, Open, close appends a section, Kill, Open: the recorded L names no footer in the rewritten file |
| `SidecarConvergence_append_no_sync_before_footer.cfg` | R-A-SYNC1 | `RecoverOpens` | 587 | ... section, footer, power loss keeps the footer and tears the section |
| `SidecarConvergence_append_prune_before_sync.cfg` | R-PRUNE | `RecoverOpens` | 234 | Open, close, footer, `lsm.wal` removed before the sync, power loss loses the footer and the new version has nothing to open |
| `SidecarConvergence_freelist_no_fence.cfg` | R-FENCE | `AckedSurvive` | 15 | Open, Kill, v0.8.17 opens the sidecar alone |
| `SidecarConvergence_freelist_no_sync_before_header.cfg` | R-B-SYNC1 | `RecoverOpens` | 637 | ... block, header, power loss keeps the header and tears the block |
| `SidecarConvergence_freelist_no_deferred_reuse.cfg` | R-B-REUSE | `RecoverOpens` | 240 | Open, Write, Flush, Compact, close writes into the block the compaction freed, Kill, the newest header still names that block |
| `SidecarConvergence_freelist_prune_before_sync.cfg` | R-PRUNE | `SingleFileAtRest` | 2,041 | ... header, `lsm.wal` and sidecar removed, close completes, power loss loses the header |

With four workers TLC can stop at a different first counterexample (for `append_prune_before_sync` it also reports `OldNeverErr`), but every ablation config gives one on every run.

## What the comparison shows

- Both methods keep every acknowledged write through kills and one power loss, and the new version always opens again, when their rules are on.
- `append` needs four rules (R-FENCE, R-A-SYNC1, R-A-OPEN, R-PRUNE). After a completed close the file is one that v0.8.8-v0.8.17 read (`OldReadsAtRest` holds); after a crash v0.8.17 is refused by the WAL version, never shown a partial state.
- `freelist` needs five (R-FENCE, R-B-SYNC1, R-B-REUSE, R-PRUNE and the two header slots of R-B-HDR). Its container has a new format version, so v0.8.17 is refused even after a clean close, and a v0.8.x file must first be converted once (not modeled).
- R-A-OPEN reads the footer at a length the sidecar recorded instead of scanning backwards for the newest footer, as CouchDB and btree.c do. The model does not check bytes, so it cannot show the reason for this choice: table bytes may look like a footer to a scan. That reason is in the design document.

## Counterexample

None for the configs with every rule on. Each ablation's trace is reproduced by running its config.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-003.md`.
- FM-STORAGE-001 and FM-STORAGE-002 (design r11-r13) are removed in this change; their evidence stays in history at `c24928f2`.
