#!/usr/bin/env python3
"""Request docs to import retained release report branches."""
from __future__ import annotations

import json
import re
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
             failure_attempt: str = "", run_id: str = "",
             run_attempt: str = "", record_kind: str = "") -> None:
    if not re.fullmatch(r"(?:[0-9]+\.[0-9]+\.[0-9]+|unknown)", version):
        raise ValueError("invalid report version")
    if not token:
        raise RuntimeError("DOCS_REPO_TOKEN is required to trigger docs ingestion")
    url = dispatch_url(repository, branch)
    if branch:
        if run_id or run_attempt or record_kind:
            raise ValueError("candidate branch dispatch uses failure identity only")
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
        if (not re.fullmatch(r"[1-9][0-9]*", run_id)
                or not re.fullmatch(r"[1-9][0-9]*", run_attempt)):
            raise ValueError("repository dispatch requires a valid source run ID and attempt")
        if record_kind not in {"verification", "publication_failure"}:
            raise ValueError("repository dispatch requires a supported record kind")
        payload = {
            "event_type": "release-verification-ready",
            "client_payload": {
                "version": version,
                "run_id": run_id,
                "run_attempt": run_attempt,
                "record_kind": record_kind,
            },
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
