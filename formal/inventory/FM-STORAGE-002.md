# FM-STORAGE-002 inventory

- Purpose: verify, at design time for alopex-db/alopex#920, that one process at a time writes the database, that a legacy v0.8 layout becomes the single `X.alopex` file without a moment where the data cannot be reached, and that only `X.alopex` exists after the last writer closes
- Design source: alopex-db/docs `design/storage-layer-boundaries-design.md` r10, rules O1-O6
- Target implementation: none yet; #920 storage-layer work starts after the design review passes
- Invariants: `OneWriter`, `WriterOnLiveFile`, `NoReaderBesideWriter`, `DataReachable`, `SingleFileAtRest`, `CrashLeftovers`
- Tool: TLA+, because the questions are about how two processes interleave lock, rename, remove and crash steps
- Model/config: `formal/tla/storage/SingleFileOpen.tla` with `SingleFileOpen.cfg` (legacy directory), `SingleFileOpenLegacyFile.cfg`, `SingleFileOpenLegacyBoth.cfg`, `SingleFileOpenNew.cfg`
- Rule ablations: `formal/tla/storage/unsafe/SingleFileOpen_*.cfg`, one rule switched off each; each must give a counterexample
- Scenario: `formal/scenarios/FM-STORAGE-002.md`
- Verification: `tlc formal/tla/storage/SingleFileOpen.tla`, then `tlc -config <cfg> formal/tla/storage/SingleFileOpen.tla` for the other three starts and each ablation config
- Evidence: `formal/evidence/FM-STORAGE-002_20261217_summary.md`
- Status: draft (design stage; becomes active when the implementation lands and the scenario table names its tests)
- Change policy: change the model in the same change as rules O1-O6 in the design document, keep the rule names the same in both, and rerun every config including the ablations
- Retirement: only when a successor model covers the same open, lock and legacy-import boundary
- Not covered: what an import copies (FM-STORAGE-001 covers the new file after the rename); a crash during the one-time import leaves `X.alopex.new` until the next writable open, and `CrashLeftovers` states that bound
