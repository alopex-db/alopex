#!/usr/bin/env python3
"""Request docs to import retained release report branches."""
from __future__ import annotations

import json
import re
import sys
import urllib.request

API_URL = "https://api.github.com/repos/alopex-db/docs/dispatches"


def dispatch(version: str, token: str) -> None:
    if not re.fullmatch(r"(?:[0-9]+\.[0-9]+\.[0-9]+|unknown)", version):
        raise ValueError("invalid report version")
    if not token:
        raise RuntimeError("DOCS_REPO_TOKEN is required to trigger docs ingestion")
    body = json.dumps({
        "event_type": "release-verification-ready",
        "client_payload": {"version": version},
    }).encode()
    request = urllib.request.Request(
        API_URL,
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
        if response.status != 204:
            raise RuntimeError(f"docs repository dispatch returned HTTP {response.status}")


if __name__ == "__main__":
    import os

    if len(sys.argv) != 2:
        raise SystemExit("usage: dispatch_docs_ingestion.py VERSION")
    dispatch(sys.argv[1], os.environ.get("DOCS_REPO_TOKEN", ""))
