# v0.8.11 reference compatibility

These ledgers separate externally verified behavior, Alopex extensions, known
divergences, and APIs that have not been implemented. A feature being present is
not by itself a claim of drop-in compatibility.

| Surface | Canonical reference | Immutable revision | Ledger |
|---|---|---|---|
| DataFrame | Polars 1.43.2 | `ae588a9f2c91171f45bace43a99fb7b80b90847b` | `polars-v1.43.2.json` |
| HNSW parameters/search | hnswlib 0.8.0 | `3f3429661187e4c24a490a0f148fc6bc89042b3d` | `hnsw-v0.8.11.json` |
| HNSW database semantics | pgvector 0.8.0 | `2627c5ff775ae6d7aef0c430121ccf857842d2f2` | `hnsw-v0.8.11.json` |
| SQL base | SQLite 3.46.1 | `f3d536d37825302e31ed0eddd811c689f38f85a3` | `sql-v0.8.11.json` |
| PostgreSQL-derived SQL | PostgreSQL 16.14 | `0d1c00c624fa7367d4a895f44381887757289682` | `sql-v0.8.11.json` |
| Analytical SQL | DuckDB 1.4.0 / DataFusion 50.0.0 | `b8a06e4a22672e254cd0baa68a3dbed2eb51c56e` / `d0a0c5a7d5867da949161b6065642d15293806de` | `sql-v0.8.11.json` |

Polars 1.43.2 is the v0.8.11 canonical version because the release was current
when the ledger was introduced and provides `LazyFrame.collect_batches`. To
update it, change the exact version and commit in the ledger, the pinned install
in `alopex-py.yml`, the live differential assertion, and the performance
contract in one pull request. Then run:

```bash
python scripts/validate_v0811_ledgers.py
python -m unittest scripts.test_validate_v0811_ledgers
pytest crates/alopex-py/tests/test_polars_1432_reference.py
```

The HNSW ledger claims algorithm and observable-contract conformance only where
the row links a pinned oracle. Alopex-specific statistics, metadata, and
compaction remain extensions. The SQL ledger similarly records SQLite as the
base dialect and selects PostgreSQL, DuckDB, or DataFusion per feature; it does
not claim wholesale compatibility with any one database.

## Execution routes

DB-API conformance and Polars conformance are separate routes with separate
comparison peers and result forms. `execute_sql`'s `list[dict]` is a
compatibility and convenience form that belongs to neither. See
[`execution-routes.md`](execution-routes.md).

## Vector capability coverage

The HNSW ledger's `capabilities` is the sole declaration of query breadth,
path controls, search statistics, ordered batch reads, and atomic batch
writes across core, embedded, SQL, Python, HTTP, and gRPC. HTTP/gRPC SQL routes
are distinct from their dedicated table-vector APIs (`HTTP.raw`/`gRPC.raw`).
The latter may use a SQL transaction internally but are not SQL endpoints or
KV-key HNSW APIs. A single-key HNSW upsert is not a batch operation. SQL
multi-row INSERT alone does not prove a dedicated batch API's atomicity.

`covered` links the owning behavior test and its observation; it does not
record a passing run. Candidate acceptance still requires that test's exact
commit-bound result. `unverified` blocks the existing ledger validator.
`unsupported` records a capability gap, while `not-applicable` records an API
boundary; both require an explanation and owning issue. Neither means PASS.
The validator checks schema and link consistency only. Its reference check
does not prove that a selector is executable or that its assertions cover a
claim. Review must confirm the owning test's actual assertions; PASS requires
a fixed-selector run that executes the test, rejecting skips and zero tests.
The existing Python/server/core/SQL tests own those observations.

## Performance evidence coverage

`performance-v0.8.11.json` maps every tabular and SQL evidence ID to the exact
ledger claims executed by that workload. Measurement JSON repeats the executed claims as
`covered_claims`; the gate rejects missing, extra, or reordered claims. The
ledger validator also rejects a claim that points to an evidence ID whose
workload does not cover it. Functional evidence remains separate: one aggregate
query cannot stand in for transaction, prepared-statement, or DDL performance.
