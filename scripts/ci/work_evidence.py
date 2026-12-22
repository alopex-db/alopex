"""Extract explicitly supplied work evidence from a PR body. Never infer an agent."""
import json
import re
import sys

BLOCK = re.compile(r"```flow-work-evidence\s*\n(.*?)\n```", re.S)
FIELDS = ("work_id", "attempt_id", "agent_id", "kind", "difficulty", "risk", "started_at",
          "ended_at", "acceptance_conditions", "acceptance_result", "review_rounds",
          "interventions", "tokens", "cost", "currency", "elapsed_seconds", "followup", "attempt_index")


def extract(body, number, sha):
    match = BLOCK.search(body or "")
    if not match:
        return None
    row = json.loads(match.group(1))
    required = FIELDS[:10]
    if not isinstance(row, dict):
        raise ValueError("Work evidence must be an object")
    missing = [k for k in required if not row.get(k)]
    if missing:
        raise ValueError("Missing work evidence fields: " + ", ".join(missing))
    if row["acceptance_result"] not in ("accepted", "rejected", "pending"):
        raise ValueError("Invalid acceptance result")
    if row.get("cost") is not None and not row.get("currency"):
        raise ValueError("Cost requires currency")
    if row.get("attempt_index") is not None and (type(row["attempt_index"]) is not int or row["attempt_index"] < 1):
        raise ValueError("Invalid attempt index")
    return {**{k: row[k] for k in FIELDS if k in row}, "pr": number, "sha": sha}


if __name__ == "__main__":
    import os
    event = json.loads(open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8").read())
    pr = event["pull_request"]
    row = extract(pr.get("body"), pr["number"], pr["head"]["sha"])
    if row is None:
        print("::warning::Work evidence missing. For API creation use scripts/ci/prepare_work_body.py "
              "with the actual work record and read back the PR body. Add a flow-work-evidence JSON block; "
              "include work_id, attempt_id, agent_id, kind, difficulty, risk, started_at, "
              "ended_at, acceptance_conditions and acceptance_result. Omit unknown measurements.")
