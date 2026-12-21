"""Evaluate release issue closure against the reviewed controller's contract."""
import argparse
import json
from pathlib import Path
import re
import sys

CONTRACTS = Path(__file__).with_name("issue_closure_contracts.json")


def release_contract(version):
    contract = json.loads(CONTRACTS.read_text()).get(version)
    if not isinstance(contract, dict):
        raise ValueError("no reviewed issue contract for release")
    milestone = contract.get("milestone")
    required = contract.get("required_issues")
    if (type(milestone) is not int or milestone < 1 or not isinstance(required, list)
            or not required or any(type(n) is not int or n < 1 for n in required)
            or len(required) != len(set(required))):
        raise ValueError("invalid reviewed issue contract")
    return {"version": version, "milestone": milestone, "required_issues": required}


def check(version, sha, contract, snapshot):
    if contract != release_contract(version):
        raise ValueError("release issue contract mismatch")
    if not re.fullmatch("[0-9a-f]{40}", sha) or snapshot.get("source_sha") != sha:
        raise ValueError("invalid release source")
    if snapshot.get("complete") is not True:
        raise ValueError("incomplete API pagination")
    issues = snapshot["issues"]
    by_number = {row["number"]: row for row in issues}
    if len(by_number) != len(issues):
        raise ValueError("duplicate issue")
    for number in contract["required_issues"]:
        row = by_number.get(number)
        if not row or row.get("pull_request") or row.get("state") != "closed":
            raise ValueError(f"required issue not closed: {number}")
    for row in issues:
        if row["milestone"] == contract["milestone"] and not row["pull_request"] and row["state"] != "closed":
            raise ValueError(f"open milestone issue: {row['number']}")
    return {"version": version, "source_sha": sha, "outcome": "pass"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for arg in ("contract", "snapshot", "version", "sha"):
        parser.add_argument("--" + arg, required=True)
    args = parser.parse_args()
    try:
        result = check(args.version, args.sha, json.loads(Path(args.contract).read_text()),
                       json.loads(Path(args.snapshot).read_text()))
        print(json.dumps(result))
    except (ValueError, KeyError, TypeError) as error:
        sys.exit(f"release blocked: {error}")
