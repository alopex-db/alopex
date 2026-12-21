"""Read-only GitHub adapter. Run from a reviewed controller, never candidate code."""
import argparse
import base64
import json
import os
import tomllib
import urllib.request

from gate import check, release_contract


def get(path):
    request = urllib.request.Request(
        "https://api.github.com/repos/alopex-db/alopex/" + path,
        headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"]},
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def evaluate(version, sha):
    contract = release_contract(version)
    manifest = get("contents/Cargo.toml?ref=" + sha)
    actual = tomllib.loads(base64.b64decode(manifest["content"]).decode())["workspace"]["package"]["version"]
    if actual != version:
        raise ValueError("candidate manifest version mismatch")
    number = contract["milestone"]
    milestone = get(f"milestones/{number}")
    if milestone["number"] != number or milestone["title"] != "v" + version:
        raise ValueError("release milestone identity mismatch")

    issues = {}
    for page in range(1, 100):
        batch = get(f"issues?state=all&milestone={number}&per_page=100&page={page}")
        if not isinstance(batch, list):
            raise ValueError("invalid issue page")
        for row in batch:
            if row["milestone"]["number"] != number or row["number"] in issues:
                raise ValueError("inconsistent milestone page")
            issues[row["number"]] = row
        if len(batch) < 100:
            break
    else:
        raise RuntimeError("pagination incomplete")
    for required in contract["required_issues"]:
        if required not in issues:
            row = get(f"issues/{required}")
            if row["number"] != required:
                raise ValueError("required issue identity mismatch")
            issues[required] = row
    snapshot = {
        "source_sha": sha, "complete": True,
        "issues": [{"number": row["number"], "state": row["state"],
                    "milestone": (row["milestone"] or {}).get("number"),
                    "pull_request": "pull_request" in row} for row in issues.values()],
    }
    return check(version, sha, contract, snapshot)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sha", required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    print(json.dumps(evaluate(args.version, args.sha)))
