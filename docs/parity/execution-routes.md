# Execution routes: DB-API and Polars are separate

Decision (maintainer, 2026-12-23): conformance to Python DB-API (PEP 249) and
conformance to Polars are **separate routes**. A result form belongs to exactly
one route, and each route is compared only with peers that return the same form.
This page records the design. It does not change a ledger row, a performance
contract, or a threshold; those change with the implementation that backs them.

## Routes

| Route | Public surface | Result form | Canonical reference | Comparison peers | State at v0.8.18 candidate |
|---|---|---|---|---|---|
| DB-API | `connect`, cursor, `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, `description`, `rowcount` | tuple rows by default; dict rows as an option (row factory) | PEP 249 | sqlite3, DuckDB, psycopg | **Not implemented.** Design only. |
| Polars | `DataFrame`, `LazyFrame`, `collect`, `collect_batches`, Arrow batches | Polars frames and Arrow record batches | Polars 1.43.2 (`polars-v1.43.2.json`) | Polars, DataFusion, DuckDB (Arrow) | DataFrame and LazyFrame implemented per the Polars ledger. **No SQL result is returned as Arrow batches.** |
| Convenience | `Database.execute_sql`, `Transaction.execute_sql`, `execute_sql_stream` / `SqlResultStream` | `list[dict]` / one dict per row | none (Alopex-specific) | none | Implemented. Kept for compatibility and ease of use. |

The convenience route's `list[dict]` return was introduced to deliver the
public guide's usage (#27, `25c1774`, 2026-07-13). It is neither DB-API nor
Polars shaped, and this page does not claim either for it. It stays supported
and is **not a performance-condition measurement target**. Existing ledger rows
that name it (`streaming query`, `sql-streaming`) keep their current content
until a replacement route exists to carry the evidence.

## Comparison rule

A comparison is valid only when both sides produce the same result form, and the
consumption cost of that form is inside the timed region on both sides.

| Route | Alopex side | Peer side (same form) |
|---|---|---|
| DB-API, tuple rows | cursor `fetchall` / `fetchmany` loop | sqlite3 `fetchall`, DuckDB `fetchall`, psycopg `fetchall` |
| DB-API, dict rows | cursor with dict row factory | sqlite3 / DuckDB rows zipped with `description`, psycopg `dict_row` |
| Polars, Arrow batches | `collect_batches` / Arrow batch return | DataFusion `execute_stream` record batches, DuckDB Arrow reader, Polars `collect_batches` |

Counting the rows of an Arrow batch on one side and building Python rows on the
other is not an equivalent comparison on either route.

## DB-API route: difference from the existing surface

| Element | Existing | Needed for the route | Difference |
|---|---|---|---|
| Entry point | `alopex.connect(target)` returns a `Database` (embedded) or `RemoteDatabase` (server); `Database.new` / `Database.open` | a connection object with `cursor`, `commit`, `rollback`, `close` | add a connection wrapper; reuse the target resolution in `connect` |
| Cursor object | none; `execute_sql` returns the full result, `execute_sql_stream` returns an iterator of dicts | cursor with `execute`, `fetchone`, `fetchmany(size)`, `fetchall`, `arraysize`, `close` | add |
| Parameters | `?` placeholders in `execute_sql(sql, params)` | `paramstyle = "qmark"` | reuse, declare |
| Result description | not exposed; dict keys carry column names | `description` (7-tuple per column; name, type code where known) | add |
| Row count | `int` return for DML | `rowcount` attribute | add |
| `executemany` | none | `executemany(sql, seq_of_params)` | add |
| Row form | dict per row | tuple per row by default, dict through a row factory | add tuple conversion; dict stays available |
| Transactions | `begin()` returns `Transaction`; `execute_sql` auto-commits | `commit`, `rollback`, autocommit rules | map onto `Transaction` |
| Exceptions | `AlopexError` with stable `code`, plus `ValueError` / `TypeError` | `Error` > `DatabaseError` > `ProgrammingError` / `OperationalError` / `IntegrityError` ... | add hierarchy; keep `code` |
| Module globals | none | `apilevel = "2.0"`, `threadsafety`, `paramstyle` | add |
| Streaming | `SqlResultStream` with status, cancel, resource limit | `fetchmany` over the same native stream | reuse the native stream |
| Async | `alopex.asyncio` | not part of PEP 249 | out of scope |

The engine already yields a native row (`columns` plus `Vec<SqlValue>`) before
the dict is built, so a tuple row needs no new engine capability. The cost to
resolve is how rows cross into Python: the per-row dict path is where the
convenience route spends its time (see the local diagnostic below).

## Local diagnostic (not a gate result)

Local development machine, unpinned peer versions, 17,125 rows of
`SELECT id, value`, median of 21 runs. It only locates cost. Gate evidence comes
from the pinned measurement.

| Lane | ms |
|---|---:|
| DataFusion Arrow batches | 0.19 |
| DataFusion tuple rows | 0.93 |
| DataFusion dict rows (`to_pylist`) | 1.35 |
| DuckDB tuple rows (`fetchall`) | 1.31 |
| DuckDB dict rows | 3.18 |
| sqlite3 tuple rows (`fetchall`) | 2.73 |
| sqlite3 dict rows | 4.48 |
| Alopex `execute_sql` (full `list[dict]`) | 2.37 |
| Alopex `execute_sql_stream` (dict per `next`) | 7.08 |
| Python: build 17,125 dicts / tuples from existing values | 0.65 / 0.40 |

Building the Python rows costs well under a millisecond; the streaming iterator
costs about 4.7 ms more than returning the same rows in bulk. A cursor that
converts native rows in chunks has room to land near the bulk figure, and
building tuples instead of dicts saves a further fraction of a millisecond.
That is an expectation to verify after implementation, not a result.

## Scope boundaries

- No ledger row, performance contract, fixture, or threshold changes in the
  change that adds this page.
- The 2x preliminary criterion is unchanged.
- The server (`HTTP.sql`, `gRPC.sql`) and CLI SQL routes keep their current
  contracts; this page covers the Python embedded surface. The server's stream
  carries no column metadata (`docs/python-server-client.md`), so a DB-API
  cursor over a server target needs its own decision and is not assumed here.
