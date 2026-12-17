# FM-STORAGE-002 inventory

- Purpose: verify, at design time for alopex-db/alopex#920, that one process at a time writes the database, that a legacy v0.8 layout becomes the current format without rewriting its tables and without a moment where the data cannot be reached, that an old v0.8.8-v0.8.17 binary started at the same time never runs beside a new process, and that only `X.alopex` exists after the last writer closes
- Design source: alopex-db/docs `design/storage-layer-boundaries-design.md` r11, rules O1-O9
- Target implementation: none yet; #920 storage-layer work starts after the design review passes
- Invariants: `OneWriter`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `OldAlone`, `DataReachable`, `AckedSurvive`, `SingleFileAtRest`, `CrashLeftovers`
- Tool: TLA+, because the questions are about how processes of two versions interleave lock, journal, header, rename, remove, crash and power-loss steps
- Model/config: `formal/tla/storage/SingleFileOpen.tla` with `SingleFileOpen.cfg` (legacy directory only), `SingleFileOpenLegacyFile.cfg` (legacy container), `SingleFileOpenLegacyBoth.cfg` (legacy container and live sidecar), `SingleFileOpenLegacyMarker.cfg` (v0.8.7 marker and directory), `SingleFileOpenNew.cfg` (current format)
- Rule ablations: `formal/tla/storage/unsafe/SingleFileOpen_*.cfg`, one rule switched off each; each must give a counterexample
- Scenario: `formal/scenarios/FM-STORAGE-002.md`
- Verification: `tlc formal/tla/storage/SingleFileOpen.tla`, then `tlc -config <cfg> formal/tla/storage/SingleFileOpen.tla` for the other four starts and each ablation config, with TLC v1.7.4 as pinned in `.github/workflows/ci.yml`
- Evidence: `formal/evidence/FM-STORAGE-002_20261217_summary.md`
- Status: draft (design stage; becomes active when the implementation lands and the scenario table names its tests)
- Change policy: change the model in the same change as rules O1-O9 in the design document, keep the rule names the same in both, and rerun every config including the ablations
- Retirement: only when a successor model covers the same open, lock and legacy-adoption boundary
- Not covered: what the appended area holds (FM-STORAGE-001 covers the file once its first checkpoint is synced); the content of the legacy tables and of a replayed legacy WAL; `X.alopex.tmp` left by an old binary's interrupted close and the empty `X.alopex.d/` left by an old binary's failed open after adoption (removed by O5, or the empty `X.alopex.d/` by O8 when it has no `lsm.wal`; names not modeled); a v0.8.7 or older binary, which takes no lock and cannot be excluded; the small bounds (two new processes, at most five opens, one old-binary open, one power loss)
