# FM-STORAGE-001 inventory

- Purpose: verify, at design time for alopex-db/alopex#920, that one `X.alopex` file holding every table, the journal and two checkpoint slots keeps every acknowledged write and never brings back a discarded one across power loss and torn writes
- Design source: alopex-db/docs `design/storage-layer-boundaries-design.md` r11, rules F1-F8 (the model's action comments name the rule each action models)
- Target implementation: none yet; #920 storage-layer work starts after the design review passes
- Invariants: `RecoverOpens`, `AckedSurvive`, `NoResurrection`, `CommitOrderPrefix`, `OneRowPerLsn`, `ReaderStable`, `VersionIntact`
- Tool: TLA+, because the questions are about the order of writes, syncs, checkpoints, crashes and reopen
- Model/config: `formal/tla/storage/SingleFileStore.tla`, `formal/tla/storage/SingleFileStore.cfg` (power loss twice, no compaction or reader), `formal/tla/storage/SingleFileStoreCompact.cfg` (compaction, power loss once), `formal/tla/storage/SingleFileStoreReader.cfg` (compaction and a reader, three writes, no power loss)
- Rule ablations: `formal/tla/storage/unsafe/SingleFileStore_*.cfg`, one rule switched off each; each must give a counterexample
- Scenario: `formal/scenarios/FM-STORAGE-001.md`
- Verification: `tlc formal/tla/storage/SingleFileStore.tla`, then the same with `-config` set to `SingleFileStoreCompact.cfg` and to `SingleFileStoreReader.cfg`, then each ablation config, with TLC v1.7.4 as pinned in `.github/workflows/ci.yml`
- Evidence: `formal/evidence/FM-STORAGE-001_20261217_summary.md`
- Status: draft (design stage; becomes active when the implementation lands and the scenario table names its tests)
- Change policy: change the model in the same change as rules F1-F8 in the design document, keep the rule names the same in both, and rerun every config including the ablations
- Retirement: only when a successor model covers the same single-file durability boundary
- Not covered: ingest of external tables (design D3), the `pending_outputs` window (the model writes an output and installs it in one step), a file adopted from a legacy container (O4): its first checkpoint lists the legacy tables where they are and its journal is empty, which is a state this model reaches after writes and a synced checkpoint, but legacy table extents that do not start or end on a block boundary, and freeing only blocks no table extent touches, are not modeled; caches, more than one record per journal block, media damage in the middle of the journal (treated as the journal's end, as in SQLite LSM1), growing or shrinking the file, the small bounds (four blocks, at most three writes, at most four checkpoint generations)
