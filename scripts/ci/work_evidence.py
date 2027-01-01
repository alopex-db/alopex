"""Extract explicitly supplied work evidence from a PR body. Never infer an agent."""
import json
import re
import sys

BLOCK = re.compile(r"```flow-work-evidence\s*\n(.*?)\n```", re.S)
FIELDS = ("work_id", "attempt_id", "agent_id", "kind", "difficulty", "risk", "started_at",
          "ended_at", "acceptance_conditions", "acceptance_result", "review_rounds",
          "interventions", "tokens", "cost", "currency", "cost_basis", "unpriced_ratio",
          "unpriced_tokens", "priced_turns", "unpriced_turns", "elapsed_seconds",
          "followup", "attempt_index", "commit_shas", "repository", "usage_source")


def extract(body, number, sha):
    match = BLOCK.search(body or "")
    if not match:
        return None
    row = json.loads(match.group(1))
    required = ("work_id", "attempt_id", "agent_id", "kind", "difficulty", "risk",
                "started_at", "acceptance_conditions", "acceptance_result")
    if not isinstance(row, dict):
        raise ValueError("Work evidence must be an object")
    missing = [k for k in required if not row.get(k)]
    if missing:
        raise ValueError("Missing work evidence fields: " + ", ".join(missing))
    if row["acceptance_result"] not in ("accepted", "rejected", "pending"):
        raise ValueError("Invalid acceptance result")
    if row.get("repository") is not None and (not isinstance(row["repository"], str) or
            not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", row["repository"])):
        raise ValueError("Invalid repository")
    if row.get("usage_source") is not None and row["usage_source"] != "t3_session":
        raise ValueError("Invalid usage_source")
    if number and row.get("pr") is not None and row["pr"] != number:
        raise ValueError("Work evidence PR mismatch")
    from datetime import datetime
    import math
    for field in ("started_at", "ended_at"):
        if row.get(field):
            value = datetime.fromisoformat(row[field].replace("Z", "+00:00"))
            if value.tzinfo is None:
                raise ValueError(field + " requires timezone")
    for field in ("tokens", "cost", "elapsed_seconds"):
        if row.get(field) is not None and (type(row[field]) not in (int, float) or not math.isfinite(row[field]) or row[field] < 0):
            raise ValueError("Invalid " + field)
    if row.get("ended_at") and datetime.fromisoformat(row["ended_at"].replace("Z", "+00:00")) < datetime.fromisoformat(row["started_at"].replace("Z", "+00:00")):
        raise ValueError("ended_at precedes started_at")
    for field in ("interventions", "followup"):
        if row.get(field) is not None and not isinstance(row[field], list):
            raise ValueError("Invalid " + field)
    if row.get("interventions") is not None:
        for event in row["interventions"]:
            if not isinstance(event, dict) or event.get("kind") not in ("review", "correction", "return", "other"):
                raise ValueError("Invalid intervention kind")
            if event.get("weight") not in ("minor", "major", "unknown"):
                raise ValueError("Invalid intervention weight")
    if row.get("cost") is not None and not row.get("currency"):
        raise ValueError("Cost requires currency")
    if row.get("cost_basis") is not None and row["cost_basis"] not in ("api_estimate", "reported"):
        raise ValueError("Invalid cost_basis")
    if row.get("unpriced_ratio") is not None and (
            type(row["unpriced_ratio"]) not in (int, float) or not math.isfinite(row["unpriced_ratio"])
            or not 0 <= row["unpriced_ratio"] <= 1):
        raise ValueError("Invalid unpriced_ratio")
    if row.get("unpriced_tokens") is not None and (
            type(row["unpriced_tokens"]) not in (int, float) or not math.isfinite(row["unpriced_tokens"])
            or row["unpriced_tokens"] < 0):
        raise ValueError("Invalid unpriced_tokens")
    for field in ("priced_turns", "unpriced_turns"):
        if row.get(field) is not None and (type(row[field]) is not int or row[field] < 0):
            raise ValueError("Invalid " + field)
    if row.get("commit_shas") is not None:
        if not isinstance(row["commit_shas"], list) or any(
                not isinstance(sha_val, str) or not re.fullmatch(r"[0-9a-fA-F]{7,40}", sha_val)
                for sha_val in row["commit_shas"]):
            raise ValueError("Invalid commit_shas")
    if row.get("attempt_index") is not None and (type(row["attempt_index"]) is not int or row["attempt_index"] < 1):
        raise ValueError("Invalid attempt index")
    result = {**{k: row[k] for k in FIELDS if k in row}, "pr": number, "sha": sha}
    # Only explicit work boundaries can supply elapsed execution time.
    if result.get("elapsed_seconds") is None and row.get("ended_at"):
        start = datetime.fromisoformat(row["started_at"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(row["ended_at"].replace("Z", "+00:00"))
        result["elapsed_seconds"] = (end - start).total_seconds()
    return result


if __name__ == "__main__":
    import os
    event = json.loads(open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8").read())
    pr = event["pull_request"]
    row = extract(pr.get("body"), pr["number"], pr["head"]["sha"])
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write("## Work evidence" + chr(10) * 2)
            summary.write("Record: " + ("present" if row else "missing") + chr(10) * 2)
            if row:
                for field in ("tokens", "cost", "elapsed_seconds", "interventions", "attempt_index"):
                    summary.write("- " + field + ": " + ("provided" if row.get(field) is not None else "unknown") + chr(10))
            summary.write("Acceptance is verified by the collector after merge." + chr(10))
    if row is None:
        print("::warning::Work evidence missing. For API creation use scripts/ci/prepare_work_body.py "
              "with the actual work record and read back the PR body. Add a flow-work-evidence JSON block; "
              "include work_id, attempt_id, agent_id, kind, difficulty, risk, started_at, "
              "ended_at, acceptance_conditions and acceptance_result. Omit unknown measurements.")

