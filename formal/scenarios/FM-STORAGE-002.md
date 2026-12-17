# FM-STORAGE-002 design and implementation scenarios

Design rules are in alopex-db/docs `design/storage-layer-boundaries-design.md` r10. Implementation evidence is empty until #920 is implemented.

| Model transition or invariant | Design rule | Ablation that breaks it | Implementation evidence |
| --- | --- | --- | --- |
| `Target`, `Begin` | O1: the lock target is `X.alopex`, else the legacy `X.alopex.d/` | | not yet |
| `Lock` | O2: exclusive lock to write, shared lock to read, otherwise wait | | not yet |
| `Recheck` | O3: after locking, the target must still be the file at the name; otherwise unlock and retry | `SingleFileOpen_no_recheck.cfg` violates `OneWriter` | not yet |
| `Build`, `Rename` | O4: legacy import builds `X.alopex.new`, locks it, then renames it onto `X.alopex`; the rename with file and directory sync is the commit point; legacy files are only read | `SingleFileOpen_no_lock_new.cfg` violates `OneWriter`; `SingleFileOpen_drop_legacy_early.cfg` violates `DataReachable` | not yet |
| `Finish`, `Recheck` on a new-format file | O5: after the commit point `X.alopex.d/` is removed; leftovers are removed under the lock at the next writable open | | not yet |
| `Close`, `SingleFileAtRest` | O6: close checkpoints inside `X.alopex` (FM-STORAGE-001) and unlocks | | not yet |
| `Crash`, `CrashLeftovers` | Fault model: a crash drops the process's locks and keeps the names | | not yet |
