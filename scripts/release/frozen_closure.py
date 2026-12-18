"""Verify the allowlisted closure result passed by the release workflow."""
import json
import os
import re


def verify(raw, *, tag, sha, run_id):
    match = re.fullmatch(r"v(\d+\.\d+\.\d+)(?:-rc\.[1-9]\d*)?", tag)
    if not match or not re.fullmatch(r"[0-9a-f]{40}", sha) or not re.fullmatch(r"[1-9]\d*", run_id):
        raise ValueError("invalid release identity")
    expected = {"version": match[1], "source_sha": sha, "outcome": "pass",
                "core_run_id": run_id, "core_tag": tag}
    if json.loads(raw) != expected:
        raise ValueError("release closure evidence does not match this run")
    return match[1]


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", required=True)
    parser.add_argument("--sha", required=True)
    args = parser.parse_args()
    version = verify(os.environ["RELEASE_CLOSURE_RESULT"], tag=os.environ["RELEASE_CLOSURE_TAG"],
                     sha=args.sha, run_id=os.environ["RELEASE_CLOSURE_RUN_ID"])
    if version != args.version:
        raise ValueError("release closure version mismatch")
