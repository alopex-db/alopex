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
                "priced_turns", "unpriced_turns", "interventions", "commit_shas"):
        if key in measurement:
            result[key] = measurement[key]
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--body", type=Path, required=True)
    parser.add_argument("--record", type=Path, required=True)
    parser.add_argument("--measurement", type=Path, default=os.environ.get("ALOPEX_WORK_MEASUREMENT"),
                        help="Output of measure_work.py for this attempt")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    record = json.loads(args.record.read_text(encoding="utf-8"))
    if args.measurement:
        record = merge_measurement(record, json.loads(args.measurement.read_text(encoding="utf-8")))
    args.output.write_text(prepare(args.body.read_text(encoding="utf-8"), record), encoding="utf-8")
