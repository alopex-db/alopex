#!/usr/bin/env python3
"""Request docs to import retained release report branches."""
from __future__ import annotations

import json
import re
import time
import urllib.request

DEFAULT_REPOSITORY = "alopex-db/docs"
E2E_BRANCH = "fix/431-report-failure-ingest"
DOCS_WORKFLOW = "publish-release-verification.yml"


def dispatch_url(repository: str, branch: str = "main") -> str:
    if repository != DEFAULT_REPOSITORY:
        raise ValueError("invalid docs repository")
    if branch not in {"main", E2E_BRANCH}:
        raise ValueError("invalid docs branch")
    return (f"https://api.github.com/repos/{repository}/actions/workflows/"
            f"{DOCS_WORKFLOW}/dispatches")


def dispatch(version: str, token: str, repository: str = DEFAULT_REPOSITORY,
             branch: str = "", failure_run_id: str = "",
             failure_attempt: str = "", run_id: str = "",
             run_attempt: str = "", record_kind: str = "") -> None:
    if not re.fullmatch(r"(?:[0-9]+\.[0-9]+\.[0-9]+|unknown)", version):
        raise ValueError("invalid report version")
    if not token:
        raise RuntimeError("DOCS_REPO_TOKEN is required to trigger docs ingestion")
    destination = branch or "main"
    url = dispatch_url(repository, destination)
    if destination == E2E_BRANCH:
        if run_id or run_attempt or record_kind:
            raise ValueError("candidate branch dispatch uses failure identity only")
        if (not re.fullmatch(r"[1-9][0-9]*", failure_run_id)
                or not re.fullmatch(r"[1-9][0-9]*", failure_attempt)):
            raise ValueError("branch E2E requires a valid failure run ID and attempt")
        payload = {"ref": destination, "inputs": {
            "version": version,
            "failure_run_id": failure_run_id,
            "failure_attempt": failure_attempt,
        }}
    else:
        if failure_run_id or failure_attempt:
            raise ValueError("failure identity is only valid for the branch E2E route")
        if (not re.fullmatch(r"[1-9][0-9]*", run_id)
                or not re.fullmatch(r"[1-9][0-9]*", run_attempt)):
            raise ValueError("docs workflow dispatch requires a valid source run ID and attempt")
        if record_kind not in {"verification", "publication_failure"}:
            raise ValueError("docs workflow dispatch requires a supported record kind")
        payload = {
            "ref": destination,
            "inputs": {
                "version": version,
                "run_id": run_id,
                "run_attempt": run_attempt,
                "record_kind": record_kind,
            },
        }
    payload["return_run_details"] = True
    body = json.dumps(payload).encode()
    request = urllib.request.Request(
        url,
        data=body,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        if response.status != 200:
            raise RuntimeError(f"docs workflow dispatch returned HTTP {response.status}")

        receiver_id = json.load(response).get("workflow_run_id")
    if type(receiver_id) is not int or receiver_id <= 0:
        raise ValueError("missing docs workflow run ID")
    wait_for_receiver(repository, destination, token, receiver_id)


def wait_for_receiver(repository: str, branch: str, token: str, run_id: int) -> None:
    """Keep the retained source available until this dispatch has been consumed."""
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repository}/actions/runs/{run_id}",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
    )
    print(f"Awaiting docs receiver run {run_id}", flush=True)
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        with urllib.request.urlopen(request, timeout=15) as response:
            run = json.load(response)
        if (run.get("id") != run_id or run.get("head_branch") != branch
                or run.get("event") != "workflow_dispatch"):
            raise ValueError("docs receiver identity mismatch")
        if run["status"] == "completed":
            if run["conclusion"] != "success":
                raise RuntimeError(f"docs receiver {run_id} ended with {run['conclusion']}")
            return
        time.sleep(10)
    raise TimeoutError(f"docs receiver {run_id} did not finish within ten minutes")


if __name__ == "__main__":
    import os
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("--repository", default=DEFAULT_REPOSITORY)
    parser.add_argument("--branch", default="")
    parser.add_argument("--failure-run-id", default="")
    parser.add_argument("--failure-attempt", default="")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--run-attempt", default="")
    parser.add_argument("--record-kind", default="")
    args = parser.parse_args()
    dispatch(args.version, os.environ.get("DOCS_REPO_TOKEN", ""),
             args.repository, args.branch, args.failure_run_id,
             args.failure_attempt, args.run_id, args.run_attempt,
             args.record_kind)
