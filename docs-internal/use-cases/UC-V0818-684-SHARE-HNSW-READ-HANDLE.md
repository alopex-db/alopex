# UC-V0818-684-SHARE-HNSW-READ-HANDLE: Share a cached HNSW read handle

- **Actor:** Embedded Python caller of native `Database.begin` on a database whose HNSW cache already holds one or two indexes. The #684 explicitly warmed read-only noop cells are this actor. HTTP SQL is not this actor.
- **Purpose:** A read-only begin that captures the shared cache must not allocate a new index name, statistics vector, compaction mutex, or compaction condvar per cached index.
- **Trigger:** `HnswIndex::clone_for_read`, called by `Database::hnsw_cache_snapshot` while `Database::begin` holds the cache gate.
- **Inputs:** A cache entry produced by `warm_hnsw_index` or an earlier publication. The graph inside that entry is already behind `Arc`.
- **Expected output:** The transaction's `sql_hnsw` entry still contains the index name and shares the graph, name, statistics, storage name, compaction mutex, and compaction condvar with the cache entry. `fork_owned` still returns an independent graph and independent wait objects. Search through the shared handle returns the same nearest neighbor. A contended begin still records the pre-begin epoch and an empty snapshot.
- **Exposure boundary:** `clone_for_read` and the embedded begin snapshot. Writers still fork before mutation. Empty-cache begin is unchanged. Rollback publication rules are unchanged.
- **Failure behavior:** Poisoned cache or graph locks still panic as they do today. A read handle must not be the only owner of a graph that a writer mutates in place; mutation continues to go through `fork_owned`.
- **Acceptance checks:** `clone_for_read_shares_graph_name_stats_and_wait_objects` shows pointer identity for the shared parts and pointer inequality after `fork_owned`. Existing `uncontended_begin_reuses_cached_graphs` and contended-begin tests stay green. No wall-clock assertion in PR CI.
- **Contract fixed:** 2026-12-20, before the implementation commit.
