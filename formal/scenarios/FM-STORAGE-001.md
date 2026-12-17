# FM-STORAGE-001 design and implementation scenarios

Design rules are in alopex-db/docs `design/storage-layer-boundaries-design.md` r12. Implementation evidence is empty until #920 is implemented.

| Model transition or invariant | Design rule | Ablation that breaks it | Implementation evidence |
| --- | --- | --- | --- |
| `Write` | F1: a commit appends one record (lsn, epoch, id, checksum) to the next reserved journal block | | not yet |
| `Ack`, `DurableRow` | F2: acknowledge in lsn order once the record is synced in a journal block a synced checkpoint lists, or its row is in a synced listed table | `SingleFileStore_ack_unreserved.cfg` violates `AckedSurvive` | not yet |
| `Reserve` | F3: journal blocks come from free space and count for acknowledgement only after a checkpoint lists them | `SingleFileStore_ack_unreserved.cfg` | not yet |
| `Flush`, `FlushTo` | F4: the whole memtable, and every ingested table committed since the last flush, goes into the table list; the covered journal positions leave the in-memory version | | not yet |
| `InUse`, `Free`, `IngHeld` | F5: a block is free only when no version uses it: in-memory, synced checkpoint, pending checkpoint, reader; an ingested table is in use while its commit record is in any of those versions' journals | `SingleFileStore_reuse_durable.cfg`, `SingleFileStore_reuse_pending.cfg`, `SingleFileStore_ingest_unheld.cfg` violate `AckedSurvive`; `SingleFileStore_reuse_reader.cfg` violates `ReaderStable` | not yet |
| `Checkpoint`, `SyncMeta` | F6: sync the listed tables, write the checkpoint into the older slot, sync it; this is the commit point of physical changes | `SingleFileStore_table_unsynced.cfg` violates `RecoverOpens` | not yet |
| `Compact`, `ReaderOpen`, `ReaderClose` | F7: readers keep their version; compaction writes into a free block and applies each ingested table's timestamp to its rows | `SingleFileStore_reuse_reader.cfg` | not yet |
| `Restart`, `Replay`, `Best`, `RecIng` | F8: sync the file first; open the valid slot with the highest generation, replay the journal from flushed+1 with the slot's epoch and consecutive lsn, put replayed ingested tables back without copying rows, start a new epoch, flush and checkpoint before accepting writes | `SingleFileStore_no_open_sync.cfg` violates `RecoverOpens`; `SingleFileStore_no_open_sync_acked.cfg` violates `AckedSurvive`; `SingleFileStore_no_epoch.cfg` violates `NoResurrection`; `SingleFileStore_no_open_flush.cfg` violates `AckedSurvive` | not yet |
| `IngestStage`, `SyncBlock` | Ingest step 2: write the ingested table into a free block and sync it before its commit record (S10) | `SingleFileStore_ingest_unsynced.cfg` violates `AckedSurvive` | not yet |
| `IngestCommit` | Ingest steps 4-5: the commit record names the table; the table joins the in-memory version beside the memtable and enters the table list at the next flush (difference D3) | `SingleFileStore_ingest_early_tabs.cfg` violates `CommitOrderPrefix` | not yet |
| `Ck.ots`, `Resolve` | The checkpoint keeps each ingested table's timestamp until compaction rewrites it (S17) | `SingleFileStore_no_ingest_ts.cfg` violates `CommitOrderPrefix` | not yet |
| `Kill` | Fault model: a process kill keeps everything written in the page cache; nothing new reaches the media | | not yet |
| `Crash` | Fault model: a power loss leaves every unsynced block or slot with its old bytes, the new bytes or torn bytes that fail their checksum | | not yet |
