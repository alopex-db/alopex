"""Render explicit work evidence for API-created pull requests."""
import argparse
import json
import os
from pathlib import Path
from work_evidence import extract


def prepare(body, record):
    if "```flow-work-evidence" in body:
        raise ValueError("Body already contains work evidence")
    result = body.rstrip() + "\n\n```flow-work-evidence\n" + json.dumps(record, ensure_ascii=False, indent=2) + "\n```\n"
    extract(result, 0, "")
    return result


def merge_measurement(record, measurement):
    """Attach only measurements from the exact same work attempt and agent."""
    identity = ("work_id", "attempt_id", "agent_id")
    if not isinstance(measurement, dict) or any(
            not record.get(key) or record[key] != measurement.get(key) for key in identity):
        raise ValueError("Measurement identity does not match work attempt")
    result = dict(record)
    for key in ("started_at", "ended_at", "elapsed_seconds", "tokens", "cost",
                "currency", "cost_basis", "unpriced_ratio", "unpriced_tokens",
                "priced_turns", "unpriced_turns", "interventions", "commit_shas", "usage_source"):
        if key in measurement:
            result[key] = measurement[key]
    return result


def merge_usage_snapshot(record, snapshot):
    """Join a single explicit attempt without replacing conflicting measurements."""
    from t3_usage_telemetry import _parse_iso_ms
    if not isinstance(snapshot, dict) or snapshot.get("schema") != "flow-work-usage-v1":
        raise ValueError("Expected flow-work-usage-v1")
    repository = record.get("repository")
    if not repository or snapshot.get("repository") != repository:
        raise ValueError("Work usage repository mismatch")
    records = snapshot.get("records")
    if not isinstance(records, list):
        raise ValueError("Invalid work usage records")
    matches = [row for row in records if isinstance(row, dict) and
               all(record.get(key) and row.get(key) == record[key]
                   for key in ("work_id", "attempt_id", "agent_id"))]
    if len(matches) != 1:
        raise ValueError("Missing or ambiguous work usage identity")
    usage = matches[0]
    if usage.get("repository") != repository or type(record.get("pr")) is not int or record["pr"] <= 0 or usage.get("pr") != record["pr"]:
        raise ValueError("Work usage PR mismatch")
    import re
    def full_shas(values):
        if not isinstance(values, list) or any(not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{40}", v) for v in values):
            raise ValueError("Full commit SHAs required")
        return set(values)
    if not full_shas(record.get("commit_shas")) & full_shas(usage.get("commit_shas")):
        raise ValueError("Work usage commit mismatch")
    for field in ("started_at", "ended_at"):
        value = _parse_iso_ms(record.get(field))
        if value is None or value != _parse_iso_ms(usage.get(field)):
            raise ValueError("Work usage time window mismatch")
    # The measurement identity and interval are already fixed above. Do not
    # overwrite an explicit report with a different source or a larger scope.
    fields = ("tokens", "cost", "currency", "cost_basis", "unpriced_ratio", "unpriced_tokens",
              "priced_turns", "unpriced_turns", "usage_source", "elapsed_seconds")
    result = dict(record)
    for field in fields:
        if field in usage:
            if field in record and record[field] != usage[field]:
                raise ValueError("Conflicting work measurement: " + field)
            result[field] = usage[field]
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--body", type=Path, required=True)
    parser.add_argument("--record", type=Path, required=True)
    parser.add_argument("--measurement", type=Path, default=os.environ.get("ALOPEX_WORK_MEASUREMENT"),
                        help="Output of measure_work.py for this attempt")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--usage-snapshot", type=Path,
                        help="flow-work-usage-v1; exact repository/PR/SHA/attempt/window match required")
    args = parser.parse_args()
    record = json.loads(args.record.read_text(encoding="utf-8"))
    if args.measurement:
        record = merge_measurement(record, json.loads(args.measurement.read_text(encoding="utf-8")))
    if args.usage_snapshot:
        record = merge_usage_snapshot(record, json.loads(args.usage_snapshot.read_text(encoding="utf-8")))
    args.output.write_text(prepare(args.body.read_text(encoding="utf-8"), record), encoding="utf-8")

