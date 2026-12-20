# FM-SQL-SKETCH-001 scenario

| Rule | Model | Implementation today (alopex@dd48f16) | Ablation |
|---|---|---|---|
| R-COVER | `Owner <- OwnerCover`; `OwnerOverlap` puts row 3 in both ranges | planner rejects incomplete or overlapping coverage (`alopex-cluster/src/distributed_read/planner.rs`) | `overlap`: `CountExact` breaks (row 3 counted twice) |
| R-FENCE | `Dispatch` reads at `fence` and needs `applied[n] >= fence` | `ReadFence` shared by every target; `compatible_failover` only to fence-compatible replicas (`planner.rs` L52-L106) | `no_fence`: a replica that has not applied the fence returns a state without a row |
| R-RANGE-ONCE | `Deliver` ignores a second input for a range | `push_range` returns `DuplicateRange` (`alopex-sql/src/distributed_read/assembler.rs` L325-L342) | `no_range_once`: the same input accepted twice doubles the count |
| R-ALL-RANGES | `Prepare` needs `accN[r] > 0` for every range | `prepare` checks every expected range (`assembler.rs` L344-L362) | `no_all_ranges`: a result before any input |
| R-FAIL-CLOSED | `Prepare` with a failed input gives `failed` and no result | `prepare` discards payloads on every error (`assembler.rs` L344-L362) | `no_fail_closed`: a failed range counted as empty |

Implementation tests to name when #1042 lands: Single equals Partial/Final for union-class functions over precision, cardinality and partitioning; additive-class results within the declared error; a duplicated range input rejected; a missing or failed range gives no result.
