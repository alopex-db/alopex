#!/usr/bin/env python3
"""Dispatch docs ingestion and wait for its exact receiver run to succeed."""
from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.request
import uuid

DEFAULT_REPOSITORY = "alopex-db/docs"
E2E_BRANCH = "fix/431-report-failure-ingest"
DOCS_WORKFLOW = "publish-release-verification.yml"
RECEIVER_WAIT_SECONDS = 1800
RECEIVER_POLL_SECONDS = 10


def dispatch_url(repository: str, branch: str = "main") -> str:
    if repository != DEFAULT_REPOSITORY:
        raise ValueError("invalid docs repository")
    if branch not in {"main", E2E_BRANCH}:
        raise ValueError("invalid docs branch")
    return (f"https://api.github.com/repos/{repository}/actions/workflows/"
            f"{DOCS_WORKFLOW}/dispatches")


def workflow_runs_url(repository: str, branch: str) -> str:
    query = urllib.parse.urlencode({
        "branch": branch,
        "event": "workflow_dispatch",
        "per_page": "100",
    })
    return (f"https://api.github.com/repos/{repository}/actions/workflows/"
            f"{DOCS_WORKFLOW}/runs?{query}")


def receiver_run_name(run_id: str, attempt: str, dispatch_id: str) -> str:
    return f"Alopex report ingest {run_id}-{attempt}-{dispatch_id}"


def _request_json(url: str, token: str, payload: dict | None = None) -> tuple[int, dict]:
    body = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=body,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
        method="POST" if payload is not None else "GET",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        content = response.read()
        return response.status, json.loads(content) if content else {}


def _latest_run_id(runs: list[dict]) -> int:
    ids = [int(run["id"]) for run in runs if str(run.get("id", "")).isdigit()]
    return max(ids, default=0)


def wait_for_receiver(token: str, repository: str, branch: str,
                      expected_run_name: str, after_run_id: int,
                      timeout_seconds: int = RECEIVER_WAIT_SECONDS,
                      poll_seconds: int = RECEIVER_POLL_SECONDS) -> int:
    if timeout_seconds <= 0 or poll_seconds <= 0:
        raise ValueError("receiver wait and polling intervals must be positive")
    url = workflow_runs_url(repository, branch)
    deadline = time.monotonic() + timeout_seconds
    while True:
        _, response = _request_json(url, token)
        runs = response.get("workflow_runs", [])
        matches = [
            run for run in runs
            if int(run.get("id", 0)) > after_run_id
            and run.get("event") == "workflow_dispatch"
            and run.get("head_branch") == branch
            and run.get("display_title") == expected_run_name
        ]
        if matches:
            receiver = min(matches, key=lambda run: int(run["id"]))
            run_id = int(receiver["id"])
            status = receiver.get("status")
            conclusion = receiver.get("conclusion")
            if status == "completed":
                if conclusion != "success":
                    raise RuntimeError(
                        f"docs receiver run {run_id} completed with {conclusion}"
                    )
                return run_id
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"docs receiver {expected_run_name!r} did not complete successfully "
                f"within {timeout_seconds} seconds"
            )
        time.sleep(min(poll_seconds, remaining))


def dispatch(version: str, token: str, repository: str = DEFAULT_REPOSITORY,
             branch: str = "", failure_run_id: str = "",
             failure_attempt: str = "", run_id: str = "",
             run_attempt: str = "", record_kind: str = "") -> int:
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
        source_run_id, source_attempt = failure_run_id, failure_attempt
        dispatch_id = uuid.uuid4().hex
        payload = {"ref": destination, "inputs": {
            "version": version,
            "failure_run_id": failure_run_id,
            "failure_attempt": failure_attempt,
            "dispatch_id": dispatch_id,
        }}
    else:
        if failure_run_id or failure_attempt:
            raise ValueError("failure identity is only valid for the branch E2E route")
        if (not re.fullmatch(r"[1-9][0-9]*", run_id)
                or not re.fullmatch(r"[1-9][0-9]*", run_attempt)):
            raise ValueError("docs workflow dispatch requires a valid source run ID and attempt")
        if record_kind not in {"verification", "publication_failure"}:
            raise ValueError("docs workflow dispatch requires a supported record kind")
        source_run_id, source_attempt = run_id, run_attempt
        dispatch_id = uuid.uuid4().hex
        payload = {
            "ref": destination,
            "inputs": {
                "version": version,
                "run_id": run_id,
                "run_attempt": run_attempt,
                "record_kind": record_kind,
                "dispatch_id": dispatch_id,
            },
        }

    runs_url = workflow_runs_url(repository, destination)
    _, before_dispatch = _request_json(runs_url, token)
    baseline_id = _latest_run_id(before_dispatch.get("workflow_runs", []))
    status, _ = _request_json(url, token, payload)
    if status not in {200, 204}:
        raise RuntimeError(f"docs workflow dispatch returned HTTP {status}")
    expected_run = receiver_run_name(source_run_id, source_attempt, dispatch_id)
    receiver_id = wait_for_receiver(
        token, repository, destination, expected_run, baseline_id
    )
    print(f"docs_receiver_run_id={receiver_id}")
    return receiver_id


if __name__ == "__main__":
    import argparse
    import os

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
