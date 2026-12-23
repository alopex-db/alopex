# FM-SQL-SKETCH-001 scenario

| Rule | Model | Implementation today (alopex@2ee98397) | Ablation |
|---|---|---|---|
| R-COVER-COMPLETE | `Owner <- OwnerCover`; `OwnerGap` puts row 2 in no range | `planner.rs` L251-L271 rejects a gap (`IncompleteOrOverlappingCoverage`) | `gap`: `UnionExact` breaks (the value of row 2 is missing) |
| R-COVER-DISJOINT | `Owner <- OwnerCover`; `OwnerOverlap` puts row 3 in both ranges | the same loop rejects an overlap | `overlap`: `BagExact` breaks (row 3 taken twice); `gap_overlap` (both off): the row count is right and the bag is wrong |
| R-FENCE | `Dispatch` reads at `fence` and needs `applied[n] >= fence` | `planner.rs` `range_target` L328-L362 keeps only replicas with `applied_through_epoch >= data_epoch`; `transport.rs` `validate_before_open` L89-L107 and `range_fence_digest` L120-L143 bind the request to the fence; `worker.rs` `FencedRangeReadBackend::open_read_at` L26-L37 opens exactly that read point | `no_fence`: a replica that has not applied the fence returns a state without a row |
| R-RANGE-ONCE | `Deliver` ignores a second input for a range | `assembler.rs` `push_range` L325-L342 returns `DuplicateRange` | `no_range_once`: the same input accepted twice doubles a row |
| R-ALL-RANGES | `Prepare` needs `accN[r] > 0` for every range | `assembler.rs` `validate_range_terminals` L410-L445 returns `MissingRangeEnd` for a range without a terminal | `no_all_ranges`: a result before any input |
| R-FAIL-CLOSED | `Prepare` with a failed input gives `failed` and no result | `validate_range_terminals` returns `RangeFailed`; `prepare` L346-L362 discards the payloads on every error | `no_fail_closed`: a failed range counted as empty |

Implementation tests to name when #1042 lands: Single equals Partial/Final for union-class functions over precision, cardinality and partitioning; additive-class results within the declared error; a duplicated range input rejected; a missing or failed range gives no result.
