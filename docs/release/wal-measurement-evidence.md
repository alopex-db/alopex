# WAL measurement and public evidence

For the four-cell comparison, run the `wal_cost_682` workflow job. Its public
entry point is `scripts/performance/issue682_hosted_wal_cost.py`. It builds the
pinned arms, times the public KV and SQL operations, validates two independent
reopens per write, excludes warmup, and exports one plaintext
`issue682-wal-cost-public.json`. It records the source pins, comparison
conditions, per-cell medians, threshold and candidate/baseline ratios.
The export gate rejects extra files, links, unexpected fields and inconsistent
ratios. On a measurement failure the job returns a fixed error and skips the
upload. Quick comparisons retain their status-only output.

For private diagnosis, use the Python interpreter with the installed Alopex
package and run `scripts/performance/issue682_debug_wal_cost.py --directory
NEW_PRIVATE_DIRECTORY --surface kv --size 16 --native-sha EXPECTED_SHA256`.
Choose KV or SQL and 16 or 2048 bytes to reproduce a particular cell. The
directory must be new. The runner retains the database fixture and a private
`trials.jsonl` recording each child phase, return code, observations, overflow
statistics and error output. Give that directory only to the investigating
operator. This entry point has no upload step.

## Reviewing earlier measurements

Only reader-accessible plaintext sufficient to recompute a claim counts as
public measurement evidence. Apply this rule to all measurements. Reject every
encrypted measurement placed in a public artifact, including ciphertext with
a published digest. A fixed status receipt supports only its stated outcome.

| Earlier workflow or record | Public review treatment |
| --- | --- |
| WAL qualification, frozen comparator, signed indexes and wrapper | Reject each CMS file. For the historical four-cell ratios use the original plaintext report from run 46106358352 and its source provenance. |
| SQL four-case qualification and stage diagnostics (#712) | Reject encrypted trial data. Require plaintext inputs and outputs sufficient to reproduce each public numerical claim. |
| Selected-environment inventory, socket inventory, offline wire capture and inspector (#684) | Reject encrypted inventories and captures. Public status receipts do not establish the 54-cell performance comparison. |
| Windows overflow compatibility and selected parity inventory | Reject encrypted diagnostics. Review the independent plaintext result against the particular claim. |
| HNSW transaction memory and release-wheel measurements (#681, #693) | Reject encrypted samples and diagnostics. Require plaintext per-arm statistics and definitions for numerical comparisons. Review wheel identity and functional checks separately. |
| Release tracker and test-environment receipts (#690, #804) | Follow each claim to its original plaintext result. An encrypted bundle or its digest cannot substantiate the numerical claim. |
| Certificate rotation and transport checks | These establish properties of transport or certificate handling. They do not establish a measured value. |

The historical WAL comparison used baseline `d995c550` and candidate
`09e95da3`. Divide each candidate commit median by the corresponding baseline
commit median. The four published ratios, rounded to four decimal places, are
0.1554 and 0.9651 for KV and 0.1863 and 1.0461 for SQL, in ascending value
size. Current release qualification requires its own source-bound evidence.

The [original plaintext report](https://github.com/alopex-db/alopex/blob/0dfc4bacc2a51c77e72101f77d69ba83dcdfeeee/docs/release/wal-cost-46106358352/issue682-wal-cost-public.json)
and its [source and artifact provenance](https://github.com/alopex-db/alopex/blob/0dfc4bacc2a51c77e72101f77d69ba83dcdfeeee/docs/release/wal-cost-46106358352/provenance.json)
are pinned to the historical evidence commit.
