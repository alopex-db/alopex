# Evidence: FM-STORAGE-003

## Date

2026-12-18 (Asia/Tokyo), design r15

## Working Tree

Branch `formal/920-single-file-storage`, parent `c24928f2`. Design stage for alopex-db/alopex#920; no implementation exists.

## Command

TLC v1.7.4 as pinned in `.github/workflows/ci.yml` (`tla2tools.jar`), 4 workers, from `formal/tla/storage`:

`java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 4 -metadir <tmp> -config <cfg> SidecarConvergence.tla`

Every config: items {1, 2} besides the legacy item 0, four tables, three data blocks, three new-version opens. Kill configs allow two process kills, power configs one power loss. The start state is a database written and closed by v0.8.17: one table and a footer at the end.

## Result

Configs with every rule on, no error:

| Config | Generated | Distinct | Depth |
|---|---|---|---|
| `SidecarConvergenceAppendKill.cfg` | 182,199 | 114,862 | 34 |
| `SidecarConvergenceAppendPower.cfg` | 93,715 | 57,168 | 34 |
| `SidecarConvergenceFreelistKill.cfg` | 87,418 | 48,229 | 34 |
| `SidecarConvergenceFreelistPower.cfg` | 45,211 | 24,815 | 34 |

Coverage (`-coverage`, `SidecarConvergenceAppendKill.cfg`, distinct states reached by each action): `Open` 4,044, `Write` 587, `Flush` 672, `Compact` 2,383, `AppSec` 15,930, `AppFoot` 6,253, `AppRewrite` 2,305, `PruneWal` 7,907, `CloseEnd` 6,027, `Kill` 19,334, `OldOpen` 22,757. In the power and freelist configs `Power`, `FlWrite` and `FlHdr` are taken in the same way.

Rule ablations (`formal/tla/storage/unsafe/`), each gives a counterexample:

| Config | Rule switched off | Violated invariant | Distinct | Trace |
|---|---|---|---|---|
| `SidecarConvergence_append_no_fence.cfg` | R-FENCE | `AckedSurvive` | 40 | Open, Kill, v0.8.17 opens the sidecar alone and misses the legacy data |
| `SidecarConvergence_append_no_newest_footer.cfg` | R-A-SCAN | `RecoverOpens` | 212 | Open, Write, Flush, close appends a section, Kill, Open finds no footer at the end |
| `SidecarConvergence_append_no_sync_before_footer.cfg` | R-A-SYNC1 | `RecoverOpens` | 792 | ... section, footer, power loss keeps the footer and tears the section |
| `SidecarConvergence_append_prune_before_sync.cfg` | R-PRUNE | `OldNeverErr` | 447 | Open, close, footer, `lsm.wal` removed before the sync, power loss, v0.8.17 reads a torn end |
| `SidecarConvergence_freelist_no_fence.cfg` | R-FENCE | `AckedSurvive` | 42 | Open, close begins, Kill, v0.8.17 opens the sidecar alone |
| `SidecarConvergence_freelist_no_sync_before_header.cfg` | R-B-SYNC1 | `RecoverOpens` | 586 | ... block, header, power loss keeps the header and tears the block |
| `SidecarConvergence_freelist_no_deferred_reuse.cfg` | R-B-REUSE | `RecoverOpens` | 198 | Open, Write, Flush, Compact, close writes into the block the compaction freed, Kill, the newest header still names that block |
| `SidecarConvergence_freelist_prune_before_sync.cfg` | R-PRUNE | `SingleFileAtRest` | 2,084 | ... header, `lsm.wal` and sidecar removed, close completes, power loss loses the header |

## What the comparison shows

- Both methods keep every acknowledged write through kills and one power loss, and the new version always opens again, when their rules are on.
- `append` needs four rules (R-FENCE, R-A-SYNC1, R-A-SCAN, R-PRUNE). After a completed close the file is one that v0.8.8-v0.8.17 read (`OldReadsAtRest` holds); after a crash v0.8.17 is refused by the WAL version, never shown a partial state.
- `freelist` needs five (R-FENCE, R-B-SYNC1, R-B-REUSE, R-PRUNE and the two header slots of R-B-HDR). Its container has a new format version, so v0.8.17 is refused even after a clean close, and a v0.8.x file must first be converted once (not modeled).

## Counterexample

None for the configs with every rule on. Each ablation's trace is reproduced by running its config.

## Follow-up

- Not in the model: everything under "Not covered" in `formal/inventory/FM-STORAGE-003.md`.
- FM-STORAGE-001 and FM-STORAGE-002 (design r11-r13) are removed in this change; their evidence stays in history at `c24928f2`.
