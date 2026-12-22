"""Run a work command and write a local measurement for explicit PR publication."""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--work-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--usage-json", help="Explicit local usage telemetry JSON")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("command required")
    start = datetime.now(timezone.utc).isoformat()
    clock = time.monotonic()
    result = subprocess.run(command, check=False)
    record = {"started_at": start, "ended_at": datetime.now(timezone.utc).isoformat(),
              "elapsed_seconds": round(time.monotonic() - clock, 3),
              "exit_code": result.returncode, "work_id": args.work_id,
              "attempt_id": args.attempt_id, "agent_id": args.agent_id}
    if args.usage_json:
        usage = json.loads(Path(args.usage_json).read_text(encoding="utf-8"))
        for field in ("tokens", "cost"):
            value = usage.get(field)
            if value is not None:
                if type(value) not in (int, float) or not 0 <= value < float("inf"):
                    raise ValueError("Invalid " + field)
                record[field] = value
        if "cost" in record:
            if not isinstance(usage.get("currency"), str) or not usage["currency"]:
                raise ValueError("Cost requires currency")
            record["currency"] = usage["currency"]
    Path(args.output).write_text(json.dumps(record, indent=2), encoding="utf-8")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
