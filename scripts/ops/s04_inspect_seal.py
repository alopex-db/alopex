#!/usr/bin/env python3
"""Validate the S04 inspector receipt and export fixed status."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import stat

MAX_PLAINTEXT = 1_048_576


def owner_only(path: Path) -> bool:
    info = path.lstat()
    return (stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and
            not stat.S_IMODE(info.st_mode) & 0o077)


def inspect_status(private: Path, inspect_outcome: str,
                *, validate_failure: bool = False) -> tuple[dict, int]:
    """Return allowlisted status and exit code; never return private exception text."""
    public = {"schema": "alopex.s04-readonly-inspect/v1", "case": "S04_INSPECT",
              "outcome": "failed", "error_code": "INCOMPLETE"}
    receipt = private / "inspector.private.json"
    try:
        if inspect_outcome != "success" and not validate_failure:
            public["error_code"] = "INSPECT_FAILED"
            return public, 1
        if not owner_only(private):
            public["error_code"] = "PRIVATE_MODE"
            return public, 1
        if not receipt.is_file() or receipt.is_symlink() or receipt.stat().st_size > MAX_PLAINTEXT:
            public["error_code"] = "RECEIPT_INVALID"
            return public, 1
        info = receipt.stat()
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
            public["error_code"] = "RECEIPT_MODE"
            return public, 1
        raw = json.loads(receipt.read_text())
        if not isinstance(raw, dict) or raw.get("read_only") is not True:
            public["error_code"] = "RECEIPT_INVALID"
            return public, 1
        if inspect_outcome != "success" and (raw.get("schema") !=
                "alopex.s04-socket-inventory-failure/v1" or
                raw.get("outcome") != "failed" or
                raw.get("stage") not in {"SOURCE", "CONTEXT", "MOUNTINFO", "PATH", "WRITE"} or
                raw.get("reason") not in {
                    "SOURCE_MISMATCH", "CONTEXT_OVERRIDE", "CONTEXT_SELECTION_INVALID",
                    "CONTEXT_METADATA_CARDINALITY",
                    "ENDPOINT_INVALID", "PATH_INVALID", "METADATA_TYPE", "METADATA_LIMIT",
                    "PATH_UNSUPPORTED", "PATH_LIMIT", "PATH_TYPE", "PATH_CHANGED",
                    "ACL_INCOMPLETE", "PRIVATE_DIRECTORY", "OUTPUT_LIMIT", "TIMEOUT",
                    "METADATA_INVALID", "OS_ERROR", "UNEXPECTED"} or len(raw) != 5):
            public["error_code"] = "RECEIPT_INVALID"
            return public, 1
        if inspect_outcome == "success":
            public.update(outcome="inspected_read_only", error_code=None)
            return public, 0
        public["error_code"] = "INSPECT_FAILED"
        return public, 1
    except (OSError, ValueError, TypeError, KeyError):
        public["error_code"] = "RECEIPT_INVALID"
        return public, 1


def inspect_and_clean(private: Path, inspect_outcome: str) -> tuple[dict, int]:
    public, code = inspect_status(private, inspect_outcome)
    # No plaintext inspector receipt enters an artifact, including failures.
    if private.name == "alopex-s04-inspect" and private.is_dir() and not private.is_symlink():
        try:
            if private.lstat().st_uid == os.getuid():
                shutil.rmtree(private)
        except OSError:
            public.update(outcome="failed", error_code="CLEANUP_FAILED")
            return public, 1
    return public, code


def publish_status(export: Path, public: dict) -> None:
    # A fresh directory binds the upload to this run even on a reused runner.
    export.mkdir(mode=0o700)
    fd = os.open(export / "public.json", os.O_WRONLY | os.O_CREAT |
                 os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(public, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as stream:
            stream.write("status_ready=true\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--inspect-outcome", required=True)
    args = parser.parse_args()
    public, code = inspect_and_clean(args.private, args.inspect_outcome)
    try:
        publish_status(args.export, public)
    except OSError:
        print('{"case":"S04_INSPECT","outcome":"evidence_failed"}')
        return 1
    print(json.dumps({"case": public["case"], "outcome": public["outcome"],
                      "error_code": public["error_code"]}, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
