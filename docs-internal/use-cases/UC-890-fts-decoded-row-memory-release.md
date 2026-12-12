# UC-890: Release decoded FTS row memory after evaluation

- **Actor / trigger:** SQL caller consumes FTS search rows; a decoded table row is evaluated for a match, then is either projected or discarded.
- **Input / output:** A decoded `Vec<SqlValue>` with a memory-budget reservation; output is a queued result row or no result.
- **Exposure boundary:** Internal SQL FTS scan iterator and its checked memory budget.
- **Failure behavior:** Budget or evaluation errors propagate while releasing reservations owned by the decoded row. On successful evaluation, both decoded elements and their vector allocation are dropped before the reservation is released/transferred.
- **Acceptance checks:** FTS streaming memory tests preserve bounded-budget behavior and result ranking; Rust formatting and stable/beta Clippy pass with warnings denied. The buffer allocation must not remain resident after evaluation.
- **Contract fixed:** 2026-12-09, before the implementation adjustment for PR 896 beta Clippy.
