"""Render explicit work evidence for API-created pull requests."""
import argparse
import json
from pathlib import Path
from work_evidence import extract


def prepare(body, record):
    if "```flow-work-evidence" in body:
        raise ValueError("Body already contains work evidence")
    result = body.rstrip() + "\n\n```flow-work-evidence\n" + json.dumps(record, ensure_ascii=False, indent=2) + "\n```\n"
    extract(result, 0, "")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--body", type=Path, required=True)
    parser.add_argument("--record", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(prepare(args.body.read_text(encoding="utf-8"),
                                   json.loads(args.record.read_text(encoding="utf-8"))), encoding="utf-8")
