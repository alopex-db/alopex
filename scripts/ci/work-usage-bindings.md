# Join T3 usage to completed work attempts

`work_usage_bindings.py` converts explicit, private session bindings into a
publishable `flow-work-usage-v1` snapshot. It does not infer the worker from the
provider, allocate provider totals, or reconstruct missing historical boundaries.

Use case: a maintainer needs to compare an accepted work item with its measured
tokens, API estimate and elapsed time. Record the work/attempt/agent and start
when work starts, then record the end, PR number and full commit SHA. A dedicated
session or an explicitly bounded part of a session is required. Include every
binding for a shared session in the same manifest so overlapping scopes are
rejected before publication.

The private manifest has this shape (the values below are examples, not evidence):

```json
{
  "schema": "flow-work-bindings-v1",
  "repository": "owner/repository",
  "bindings": [{
    "repository": "owner/repository",
    "pr": 123,
    "commit_shas": ["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
    "work_id": "example-work",
    "attempt_id": "example-attempt",
    "agent_id": "explicit-worker-id",
    "provider": "codex",
    "session_id": "explicit-session-id",
    "started_at": "2027-01-01T00:00:00Z",
    "ended_at": "2027-01-01T00:10:00Z"
  }]
}
```

For a new Codex session absent from the scan cache, the binding may contain a
private `session_log` path. Its first `session_meta` record must identify the
same session. Only usage after the cache watermark is read; repeated cumulative
usage notifications are ignored. Session IDs and paths never appear in the public
output. Keep the manifest and raw logs outside Git and do not upload them.

```sh
python scripts/ci/work_usage_bindings.py \
  --bindings /private/work-bindings.json --repository owner/repository \
  --t3-userdata-dir /private/t3/userdata --output /private/work-usage-public.json
python scripts/ci/prepare_work_body.py \
  --record /private/work-record.json --body /private/pr-description.md \
  --usage-snapshot /private/work-usage-public.json --output /private/pr-body.md
```

The exporter can be called again by the existing collection process after new
usage is scanned. It atomically replaces its snapshot instead of appending usage.
Invalid input or unavailable explicit logs leave the previous snapshot intact.
It does not install a scheduler or modify T3 state.

The public snapshot contains `schema`, `repository`, `generated_at`, an optional
`pricing_updated_at`, and `records`. Each record retains explicit identity,
repository, PR, full commit SHAs and start/end. Time uses `[start, end)` so a turn
on a shared boundary belongs to one attempt only. `elapsed_seconds` measures that
explicit interval, not active thinking time or PR lead time. Observed records add:

- `tokens`: noncached input plus output, without adding reasoning twice.
- `usage_source: t3_session`, `cost_basis: api_estimate`, `priced_turns`,
  `unpriced_turns`, `priced_tokens`, `unpriced_tokens`, and `unpriced_ratio`.
- `cost` and `currency: USD` only when at least one turn can be priced. A nonzero
  cache component requires its own known rate; no rate is substituted. This is
  an API estimate, not an invoice. Its unpriced share must remain visible.

No observed turns means missing tokens/cost, not zero. Interventions remain a
separate explicit observation; the exporter does not infer them from messages.

Before attaching a snapshot to a PR, `prepare_work_body.py` requires one matching
work/attempt/agent, the repository and PR, at least one shared full SHA, and exactly
the same time boundaries. It rejects duplicates and conflicting existing values.
Review and CI acceptance are still verified by the collector. Creating a PR or
recording usage alone does not establish accepted work.

The pull request CI verifies the binding, telemetry, measurement, and work-body contract suites.
