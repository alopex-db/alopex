# FM-STORAGE-002 design and implementation scenarios

Design rules are in alopex-db/docs `design/storage-layer-boundaries-design.md` r11. Implementation evidence is empty until #920 is implemented.

| Model transition or invariant | Design rule | Ablation that breaks it | Implementation evidence |
| --- | --- | --- | --- |
| `Target`, `Begin` | O1: the lock target is `X.alopex`, else the legacy `X.alopex.d/` | | not yet |
| `Lock` | O2: exclusive lock to write, shared lock to read, otherwise wait | | not yet |
| `Recheck` | O3: after each lock, the target must still be the file at the name; otherwise unlock and lock the new target | `SingleFileOpen_no_recheck.cfg` violates `OneWriter` | not yet |
| `Adopt` | O4: a legacy container is adopted in place: journal written and synced, new area appended, new header written, file synced, journal deleted (commit point), directory synced, sidecar removed, `X.alopex.lock` unlinked | `SingleFileOpen_no_journal.cfg`, `SingleFileOpen_no_journal_sync.cfg`, `SingleFileOpen_no_sync_before_commit.cfg`, `SingleFileOpen_drop_legacy_early_adopt.cfg` violate `DataReachable`; `SingleFileOpen_no_dir_sync.cfg` violates `AckedSurvive` | not yet |
| `Decide` on a current-format file | O5: a writable open syncs the directory first, then removes leftovers under the locks | `SingleFileOpen_no_open_dir_sync.cfg` violates `AckedSurvive` | not yet |
| `Build`, `Rename`, `Finish` | O6: a legacy directory without a container is copied into `X.alopex.new`, which is locked, then renamed onto `X.alopex` (commit point); legacy files are only read until then | `SingleFileOpen_no_lock_new.cfg` violates `OneWriter`; `SingleFileOpen_drop_legacy_early.cfg` violates `DataReachable` | not yet |
| `ContainerView`, `Rollback` | O7: a valid journal that records this container's inode is rolled back (old header restored, file cut to the old length, synced, journal deleted); any other journal is deleted | `SingleFileOpen_no_truncate.cfg` and `SingleFileOpen_no_journal_ident.cfg` violate `DataReachable` | not yet |
| `Close`, `SingleFileAtRest` | O8: close checkpoints inside `X.alopex` (FM-STORAGE-001); if `X.alopex.lock` exists while the layout is current and no legacy directory exists, and an exclusive lock on it succeeds without waiting, it is unlinked | `SingleFileOpen_keep_old_lock.cfg` violates `SingleFileAtRest` | not yet |
| `NeedLegacyLock`, `LegacyOpen`, `LockLegacy`, `OldAlone` | O9: while `X.alopex.lock` or `X.alopex.d/` exists or the layout is legacy, a new process also locks `X.alopex.lock` (created if missing) the same way, then rechecks | `SingleFileOpen_no_legacy_lock.cfg` violates `OldAlone` | not yet |
| `OldOpen`, `OldClose`, `OldCrash` | Environment: a v0.8.8-v0.8.17 binary as read at v0.8.17 `62e89025` (lock file, sidecar, converge by temp file and rename) | | v0.8.17 source |
| `Crash`, `PowerLoss`, `CrashLeftovers` | Fault model: a crash drops the process's locks and keeps names and page cache; power loss keeps, drops or tears each unsynced change | | not yet |
