# FM-STORAGE-001 design and implementation scenarios

Design rules are in alopex-db/docs `design/storage-layer-boundaries-design.md` r10. Implementation evidence is empty until #920 is implemented.

| Model transition or invariant | Design rule | Ablation that breaks it | Implementation evidence |
| --- | --- | --- | --- |
| `Write` | F1: a commit appends one record (lsn, epoch, id, checksum) to the next reserved journal block | | not yet |
| `Ack`, `DurableRow` | F2: acknowledge in lsn order once the record is synced in a journal block a synced checkpoint lists, or its row is in a synced listed table | `SingleFileStore_ack_unreserved.cfg` violates `AckedSurvive` | not yet |
| `Reserve` | F3: journal blocks come from free space and count for acknowledgement only after a checkpoint lists them | `SingleFileStore_ack_unreserved.cfg` | not yet |
| `Flush` | F4: the whole memtable goes into a table in a free block; the covered journal positions leave the in-memory version | | not yet |
| `InUse`, `Free` | F5: a block is free only when no version uses it: in-memory, synced checkpoint, pending checkpoint, reader | `SingleFileStore_reuse_durable.cfg`, `SingleFileStore_reuse_pending.cfg` violate `AckedSurvive`; `SingleFileStore_reuse_reader.cfg` violates `ReaderStable` | not yet |
| `Checkpoint`, `SyncMeta` | F6: sync the listed tables, write the checkpoint into the older slot, sync it; this is the commit point of physical changes | `SingleFileStore_table_unsynced.cfg` violates `RecoverOpens` | not yet |
| `Compact`, `ReaderOpen`, `ReaderClose` | F7: readers keep their version; compaction writes into a free block | `SingleFileStore_reuse_reader.cfg` | not yet |
| `Restart`, `Replay`, `Best` | F8: open the valid slot with the highest generation, replay the journal from flushed+1 with the slot's epoch and consecutive lsn, start a new epoch, flush and checkpoint before accepting writes | `SingleFileStore_no_epoch.cfg` violates `NoResurrection`; `SingleFileStore_no_open_flush.cfg` violates `AckedSurvive` | not yet |
| `Crash` | Fault model: every unsynced block or slot keeps its old bytes, gets the new bytes or is torn; torn bytes fail their checksum | | not yet |
