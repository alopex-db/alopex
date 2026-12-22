## Changes

## Verification

## Work evidence

Record the work at its start. In the PR body add a `flow-work-evidence` JSON code block with `work_id`, `attempt_id`, `agent_id`, `kind`, `difficulty`, `risk`, `started_at`, `acceptance_conditions`, and `acceptance_result`. Use `pending` until independently confirmed. Add `ended_at` and `attempt_index` when known.

Include measured `elapsed_seconds`, `tokens`, `cost` and `currency`, and `interventions` only when available. Omit unknown values. Never infer the agent from the model provider or publish private logs. CLI/API callers must supply the body explicitly and read it back after creation.


