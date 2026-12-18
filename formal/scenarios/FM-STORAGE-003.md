# FM-STORAGE-003 design and implementation scenarios

Design rules are in alopex-db/docs `design/storage-layer-boundaries-design.md` r15. Implementation evidence is empty until #920 is implemented.

| Model transition or invariant | Design rule | Ablation that breaks it | Implementation evidence |
| --- | --- | --- | --- |
| `Open` | R-FENCE: an open that finds no `lsm.wal` reads `X.alopex` in place and creates the sidecar, durably, with a WAL version v0.8.17 rejects, before the first commit | `SidecarConvergence_append_no_fence.cfg`, `SidecarConvergence_freelist_no_fence.cfg` violate `AckedSurvive` (v0.8.17 opens a sidecar that holds only the change and misses the data in `X.alopex`) | not yet |
| `Open` (with `lsm.wal`) | shipped D7: `lsm.wal` present means the sidecar is the authority, here together with `X.alopex` read as R-A-OPEN or R-B-HDR says | | v0.8.17 source |
| `Flush`, `Compact` | shipped flush to sidecar `sst/` and `checkpoint.meta`; flush no longer converges; compaction records which tables of `X.alopex` it supersedes | | not yet |
| `AppSec` | R-A-APPEND: each sidecar table is appended to `X.alopex` as a section after the current end | | not yet |
| `AppSync1` | R-A-SYNC1: sync `X.alopex` before the footer | `SidecarConvergence_append_no_sync_before_footer.cfg` violates `RecoverOpens` (power loss keeps the footer and loses a section it names) | not yet |
| `AppFoot` | R-A-FOOT: append Metadata, SectionIndex and FileFooter for the new live set at the end | | not yet |
| `Open` (creating the sidecar), `NewAppendRead`, `FooterPos` | R-A-OPEN: the new sidecar records the length L of `X.alopex` it was created on; an open with `lsm.wal` takes the footer at the exact end if it is valid, else the footer ending at L, else fails; a valid footer that names a damaged section is an error, not a reason to fall back | `SidecarConvergence_append_no_base_fallback.cfg` violates `RecoverOpens` (a kill during the append leaves sections after the last footer) | not yet |
| `Open` (with `lsm.wal`) | R-A-OPEN: an open that used the footer at the exact end records that end as the new L | `SidecarConvergence_append_no_base_rerecord.cfg` violates `RecoverOpens` (a kill after the R-A-REWRITE rename and before `lsm.wal` is removed, then a kill during the next append: the old L no longer names a footer) | not yet |
| `AppRewrite` | R-A-REWRITE: space is reclaimed by the shipped full convergence (`X.alopex.tmp`, sync, rename, directory sync) | | v0.8.17 source |
| `FlWrite`, `FlSync1` | R-B-SYNC1: write changed tables into free blocks, sync before the header | `SidecarConvergence_freelist_no_sync_before_header.cfg` violates `RecoverOpens` | not yet |
| `FlHdr`, `NewestHdr` | R-B-HDR: the header goes to the slot that is not the newest; an open takes the valid header with the higher iteration | | not yet |
| `Protected`, `FreeBlocks` | R-B-REUSE: a block freed since the last synced header is reused only after the next header is synced | `SidecarConvergence_freelist_no_deferred_reuse.cfg` violates `RecoverOpens` (a kill after a compacted block was overwritten leaves the newest header pointing at other data) | not yet |
| `Sync2`, `PruneWal`, `PruneRest`, `CloseEnd` | R-PRUNE: sync `X.alopex` after the footer or header, then remove `lsm.wal` and sync the directory (commit point), then the rest of the sidecar (shipped D8 order) | `SidecarConvergence_append_prune_before_sync.cfg` violates `RecoverOpens` (with four TLC workers it can stop first at `OldNeverErr`); `SidecarConvergence_freelist_prune_before_sync.cfg` violates `SingleFileAtRest` | v0.8.17 source |
| `OldOpen`, `OldAppendRead` | Environment: v0.8.17 rejects a WAL version above 2 and a container version above 0.2.0, otherwise restores the footer at the exact end (`container.rs` L417-L510, `wal.rs` L278-L283) | | v0.8.17 source |
| `Kill`, `Power` | Fault model: a kill keeps the page cache; a power loss keeps, drops or tears each unsynced record or block and each unsynced header | | not yet |
| `AckedSurvive` | every open that succeeds, by either version, shows every acknowledged write | | not yet |
| `RecoverOpens` | after any kill or power loss the new version opens (it never fails because of the method) | | not yet |
| `OldNeverErr` | v0.8.17 either reads everything or is refused by the version fence; it never reads a damaged state | | not yet |
| `SingleFileAtRest` | after a completed close only `X.alopex` holds the data and it holds every acknowledged write | | not yet |
| `OldReadsAtRest` | append only: after a completed close v0.8.8-v0.8.17 reads `X.alopex` with every acknowledged write | | not yet |
