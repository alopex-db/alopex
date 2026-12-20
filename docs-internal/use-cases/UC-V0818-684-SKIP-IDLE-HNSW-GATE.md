# UC-V0818-684-SKIP-IDLE-HNSW-GATE: Skip idle HNSW publication and empty-graph loads

- **Actor:** Embedded Python caller of native begin, query, rollback, and autocommit. The #684 cells are this actor. HTTP SQL does not use this gate.
- **Purpose:** Avoid the HNSW write gate, epoch bump, and catalog write lock when a transaction cannot change HNSW or the catalog. Avoid loading an empty HNSW graph for a nearest-neighbor search.
- **Trigger:** `OwnedEmbeddedTransaction::commit`, `OwnedEmbeddedTransaction::rollback`, `Transaction::commit`, `Transaction::rollback`, `Transaction::rollback_in_place`, and `HnswBridge::search_knn`. Python begin, query, rollback, and autocommit use the owned transaction.
- **Inputs:** The transaction after its in-commit mutations, including overlay persistence and range-journal staging. Search receives the index name, query, k, and optional ef.
- **Expected output:** A read or an empty write set commits user data without taking the HNSW write gate and without advancing `hnsw_cache_epoch`. An index whose stored node count is 0 returns no hits and does not place a graph in `sql_hnsw`. A cold load of a non-empty index is still published on rollback.
- **Exposure boundary:** Embedded transactions and the SQL HNSW search bridge. Publication of a non-empty unmodified cold load stays. A write set that cannot be proved empty keeps the existing gate.
- **Failure behavior:** If the write-set visit cannot prove emptiness, or any write, catalog deletion, direct HNSW index, or publishable load exists, commit uses the existing gate. Search metadata errors propagate as they do for a failed graph load. Rollback of a publishable load still publishes that load.
- **Acceptance checks:** Read-only commit does not signal the write-gate hook and does not bump the epoch; a following read-write put does both. Empty-index search leaves `sql_hnsw` empty and the cache at zero entries. `owned_rollback_reuses_unmodified_cold_hnsw_load`, `empty_hnsw_loads_skip_write_set_visit`, and `cached_hnsw_reads_skip_write_set_visit` stay green. No wall-clock assertion in PR CI.
- **Contract fixed:** 2026-12-20, before the implementation commit.
