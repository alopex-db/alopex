"""Compare native Linux CLI evidence with independently supplied expectations.

Exit 1 from compare requests a normal build. A match is advisory until an
authenticated workflow consumer supplies the expectations and verifies the run.
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime
from pathlib import Path


PRODUCER_KEYS = ("GITHUB_REPOSITORY", "GITHUB_WORKFLOW_REF", "GITHUB_RUN_ID",
                     "GITHUB_RUN_ATTEMPT", "GITHUB_JOB", "GITHUB_SHA")
ENVIRONMENT_KEYS = ("RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion",
                        "RUSTFLAGS", "CARGO_INCREMENTAL")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def capture(binary):
    actual_commit = output("git", "rev-parse", "HEAD")
    if actual_commit != os.environ["GITHUB_SHA"]:
        raise ValueError("unexpected checkout")
    return {
        "version": 1,
        "source": output("git", "rev-parse", "HEAD^{tree}"),
        "producer": {key: os.environ[key] for key in PRODUCER_KEYS},
        "environment": {
            **{key: os.environ[key] for key in ENVIRONMENT_KEYS},
            "rustc": output("rustc", "-vV"),
            "cargo": output("cargo", "--version"),
            "python": output("python", "--version"),
        },
        "build": "cargo build --release --all-features",
        "binary_sha256": digest(binary),
    }


def matches(record, expected, binary):
    keys = {"version", "source", "producer", "environment", "build", "binary_sha256"}
    if not isinstance(record, dict) or set(record) != keys or record != expected:
        return False
    producer = record["producer"]
    environment = record["environment"]
    for fields, required in ((producer, set(PRODUCER_KEYS)),
                             (environment, {*ENVIRONMENT_KEYS, "rustc", "cargo", "python"})):
        if not isinstance(fields, dict) or set(fields) != required:
            return False
        if not all(isinstance(value, str) and value for value in fields.values()):
            return False
    return (type(record["version"]) is int and record["version"] == 1
            and isinstance(record["source"], str)
            and re.fullmatch(r"[0-9a-f]{40}", record["source"]) is not None
            and re.fullmatch(r"[0-9a-f]{40}", producer["GITHUB_SHA"]) is not None
            and producer["GITHUB_JOB"] == "build"
            and environment["RUNNER_OS"] == "Linux"
            and record["build"] == "cargo build --release --all-features"
            and record["binary_sha256"] == digest(binary))


def observe(record, binary, run, job, commit, artifact, expected_tree):
    """Read-only decision from independently retrieved GitHub API objects."""
    try:
        producer = record["producer"]
        environment = record["environment"]
        source_sha = producer["GITHUB_SHA"]
        run_head = run["head_sha"]
        repository = run["repository"]["full_name"]
        event_ref = (f"refs/pull/{run['pull_requests'][0]['number']}/merge"
                     if run["event"] == "pull_request" else run["head_branch"])
        if run["event"] != "pull_request":
            event_ref = f"refs/heads/{event_ref}"
        workflow_ref = f"{repository}/.github/workflows/ci.yml@{event_ref}"
        started = datetime.fromisoformat(job["started_at"].replace("Z", "+00:00"))
        created = datetime.fromisoformat(artifact["created_at"].replace("Z", "+00:00"))
        completed = datetime.fromisoformat(job["completed_at"].replace("Z", "+00:00"))
        return (
            matches(record, record, binary)
            and run["conclusion"] == "success" and run["path"] == ".github/workflows/ci.yml"
            and producer["GITHUB_REPOSITORY"] == repository == "alopex-db/alopex"
            and producer["GITHUB_WORKFLOW_REF"] == workflow_ref
            and producer["GITHUB_RUN_ID"] == str(run["id"])
            and producer["GITHUB_RUN_ATTEMPT"] == str(job["run_attempt"])
            and job["workflow_name"] == "CI" and job["name"] == "Build (ubuntu-latest)"
            and job["conclusion"] == "success" and job["head_sha"] == run_head
            and commit["sha"] == source_sha
            and (source_sha == run_head or run_head in {parent["sha"] for parent in commit["parents"]})
            and commit["tree"]["sha"] == record["source"] == expected_tree
            and environment["RUNNER_ARCH"] == "X64" and environment["ImageOS"].startswith("ubuntu")
            and artifact["name"] == "alopex-ubuntu-latest" and not artifact["expired"]
            and artifact["workflow_run"]["head_sha"] == run_head
            and started <= created <= completed
        )
    except (KeyError, IndexError, TypeError, ValueError):
        return False


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("capture", "compare"):
        command = commands.add_parser(name)
        command.add_argument("binary", type=Path)
        command.add_argument("record", type=Path)
        if name == "compare":
            command.add_argument("expected", type=Path)
    observation = commands.add_parser("observe")
    for name in ("binary", "record", "run", "job", "commit", "artifact"):
        observation.add_argument(name, type=Path)
    observation.add_argument("expected_tree")
    args = parser.parse_args()
    try:
        if args.command == "capture":
            args.record.write_text(json.dumps(capture(args.binary), sort_keys=True) + "\n")
            return 0
        record = json.loads(args.record.read_text())
        if args.command == "observe":
            objects = [json.loads(getattr(args, name).read_text())
                       for name in ("run", "job", "commit", "artifact")]
            return 0 if observe(record, args.binary, *objects, args.expected_tree) else 1
        expected = json.loads(args.expected.read_text())
        return 0 if matches(record, expected, args.binary) else 1
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError):
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
