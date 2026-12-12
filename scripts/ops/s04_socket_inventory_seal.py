#!/usr/bin/env python3
"""Validate socket observations, clean the receipt and export fixed public status."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil

from s04_inspect_seal import inspect_status, publish_status


def main() -> int:
    private = Path(os.environ["RUNNER_TEMP"]) / "alopex-s04-socket-inventory"
    export = Path("native-s04-socket-inventory-export")
    outcome = os.environ.get("COLLECT_OUTCOME", "failure")
    status, code = inspect_status(private, outcome, validate_failure=True)
    public = {"schema": "alopex.s04-socket-inventory-public/v1",
              "case": "S04_SOCKET_INVENTORY",
              "outcome": "collected_not_qualified" if code == 0 else "failed",
              "error_code": status["error_code"]}
    try:
        if private.is_dir() and not private.is_symlink() and private.lstat().st_uid == os.getuid():
            shutil.rmtree(private)
    except OSError:
        public.update(outcome="failed", error_code="CLEANUP_FAILED")
        code = 1
    try:
        publish_status(export, public)
    except OSError:
        print('{"case":"S04_SOCKET_INVENTORY","outcome":"evidence_failed"}')
        return 1
    print(json.dumps({key: public[key] for key in ("case", "outcome", "error_code")}, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
