#!/usr/bin/env python3
"""Request docs to import retained release report branches."""
from __future__ import annotations

import json
import re
import sys
import urllib.request

DEFAULT_REPOSITORY = "alopex-db/docs"
E2E_BRANCH = "fix/431-report-failure-ingest"
DOCS_WORKFLOW = "publish-release-verification.yml"


def dispatch_url(repository: str, branch: str = "") -> str:
    if repository != DEFAULT_REPOSITORY:
        raise ValueError("invalid docs repository")
    if branch and branch != E2E_BRANCH:
        raise ValueError("invalid docs branch")
    if branch:
        return (f"https://api.github.com/repos/{repository}/actions/workflows/"
                f"{DOCS_WORKFLOW}/dispatches")
    return f"https://api.github.com/repos/{repository}/dispatches"


def dispatch(version: str, token: str, repository: str = DEFAULT_REPOSITORY,
             branch: str = "", failure_run_id: str = "",
             failure_attempt: str = "") -> None:
    if not re.fullmatch(r"(?:[0-9]+\.[0-9]+\.[0-9]+|unknown)", version):
        raise ValueError("invalid report version")
    if not token:
        raise RuntimeError("DOCS_REPO_TOKEN is required to trigger docs ingestion")
    url = dispatch_url(repository, branch)
    if branch:
        if (not re.fullmatch(r"[1-9][0-9]*", failure_run_id)
                or not re.fullmatch(r"[1-9][0-9]*", failure_attempt)):
            raise ValueError("branch E2E requires a valid failure run ID and attempt")
        payload = {"ref": branch, "inputs": {
            "version": version,
            "failure_run_id": failure_run_id,
            "failure_attempt": failure_attempt,
        }}
    else:
        if failure_run_id or failure_attempt:
            raise ValueError("failure identity is only valid for the branch E2E route")
        payload = {
            "event_type": "release-verification-ready",
            "client_payload": {"version": version},
        }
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
        if response.status not in {200, 204}:
            raise RuntimeError(f"docs repository dispatch returned HTTP {response.status}")


if __name__ == "__main__":
    import os

    if len(sys.argv) not in {2, 3, 4, 6}:
        raise SystemExit(
            "usage: dispatch_docs_ingestion.py VERSION [OWNER/REPOSITORY] "
            "[DOCS_BRANCH FAILURE_RUN_ID FAILURE_ATTEMPT]"
        )
    repository = sys.argv[2] if len(sys.argv) >= 3 else DEFAULT_REPOSITORY
    if len(sys.argv) == 4:
        raise SystemExit("branch E2E arguments require branch, run ID, and attempt")
    branch, run_id, attempt = (sys.argv[3:6] if len(sys.argv) == 6 else ("", "", ""))
    dispatch(sys.argv[1], os.environ.get("DOCS_REPO_TOKEN", ""),
             repository, branch, run_id, attempt)
