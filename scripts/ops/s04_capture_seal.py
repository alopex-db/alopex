#!/usr/bin/env python3
"""Validate the offline wire receipt, remove it and publish fixed status."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import stat

from s04_inspect_seal import owner_only, publish_status


def capture_status(private: Path, capture_outcome: str) -> tuple[dict, int]:
    public = {"schema": "alopex.s04-wire-capture/v1", "case": "S04_WIRE_CAPTURE",
              "outcome": "failed", "error_code": "CAPTURE_FAILED"}
    receipt = private / "s04-wire.private.json"
    try:
        if not owner_only(private):
            public["error_code"] = "PRIVATE_MODE"
            return public, 1
        if not receipt.exists() and capture_outcome != "success":
            return public, 1
        info = receipt.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or \
                stat.S_IMODE(info.st_mode) != 0o600 or not 0 < info.st_size <= 1_048_576:
            public["error_code"] = "RECEIPT_INVALID"
            return public, 1
        data = json.loads(receipt.read_text())
        if data.get("fake_only") is not True or data.get("outcome") not in (
                "CAPTURE_COMPLETE", "CAPTURE_INCOMPLETE"):
            public["error_code"] = "RECEIPT_INVALID"
            return public, 1
        if capture_outcome == "success" and data["outcome"] == "CAPTURE_COMPLETE":
            public.update(outcome="captured_offline", error_code=None)
            return public, 0
        public["error_code"] = "CAPTURE_INCOMPLETE"
        return public, 1
    except (OSError, ValueError, TypeError, AttributeError):
        public["error_code"] = "RECEIPT_INVALID"
        return public, 1
    finally:
        try:
            if owner_only(private):
                receipt.unlink(missing_ok=True)
        except FileNotFoundError:
            pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--capture-outcome", required=True)
    args = parser.parse_args()
    try:
        public, code = capture_status(args.private, args.capture_outcome)
        publish_status(args.export, public)
    except OSError:
        print('{"case":"S04_WIRE_CAPTURE","outcome":"evidence_failed"}')
        return 1
    print(json.dumps({"case": public["case"], "outcome": public["outcome"],
                      "error_code": public["error_code"]}, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
