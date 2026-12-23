"""Run a work command and write a local measurement for explicit PR publication.
Optional usage and intervention JSON must identify the same work, attempt and agent.
Only whitelisted measurements are copied; invalid telemetry leaves the timing record intact.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


def read_scoped_telemetry(path, identity):
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or any(data.get(key) != value for key, value in identity.items()):
        raise ValueError("Telemetry identity does not match the work attempt")
    return data


def attach_usage(record, usage):
    values = {}
    for field in ("tokens", "cost"):
        value = usage.get(field)
        if value is not None:
            if type(value) not in (int, float) or not 0 <= value < float("inf"):
                raise ValueError("Invalid " + field)
            values[field] = value
    if "cost" in values:
        if not re.fullmatch(r"[A-Z]{3}", str(usage.get("currency", ""))):
            raise ValueError("Cost requires an ISO currency code")
        values["currency"] = usage["currency"]
    record.update(values)


def attach_events(record, payload):
    events = payload.get("interventions")
    if not isinstance(events, list):
        raise ValueError("Interventions must be a list")
    clean = []
    for event in events:
        if not isinstance(event, dict) or event.get("kind") not in ("correction", "review", "return", "other"):
            raise ValueError("Invalid intervention kind")
        weight = event.get("weight", "unknown")
        if weight not in ("minor", "major", "unknown"):
            raise ValueError("Invalid intervention weight")
        clean.append({"kind": event["kind"], "weight": weight})
    record["interventions"] = clean


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--work-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--usage-json", default=os.environ.get("ALOPEX_WORK_USAGE_JSON"),
                        help="Local telemetry JSON scoped to work_id, attempt_id and agent_id")
    parser.add_argument("--events-json", default=os.environ.get("ALOPEX_WORK_EVENTS_JSON"),
                        help="Local intervention events scoped to the same work attempt")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("command required")
    start = datetime.now(timezone.utc).isoformat()
    clock = time.monotonic()
    try:
        exit_code = subprocess.run(command, check=False).returncode
    except OSError as error:
        # Keep the failed attempt without publishing command arguments.
        print(f"Work command could not start: {type(error).__name__}", file=sys.stderr)
        exit_code = 127
    record = {"started_at": start, "ended_at": datetime.now(timezone.utc).isoformat(),
              "elapsed_seconds": round(time.monotonic() - clock, 3),
              "exit_code": exit_code, "work_id": args.work_id,
              "attempt_id": args.attempt_id, "agent_id": args.agent_id}
    identity = {key: record[key] for key in ("work_id", "attempt_id", "agent_id")}
    for label, path, attach in (("usage", args.usage_json, attach_usage),
                                ("interventions", args.events_json, attach_events)):
        if not path:
            continue
        try:
            attach(record, read_scoped_telemetry(path, identity))
        except (OSError, ValueError, TypeError) as error:
            # Preserve timing and exit status even when optional telemetry is invalid.
            reason = ("file_unavailable" if isinstance(error, OSError) else
                      "invalid_or_mismatched_record")
            print(f"{label} telemetry: {reason}", file=sys.stderr)
    # Publish a complete file only after all measurements have been processed.
    output = Path(args.output)
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(record, indent=2, allow_nan=False), encoding="utf-8")
    temporary.replace(output)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
