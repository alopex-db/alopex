#!/usr/bin/env python3
"""Select Nim tests and native asset builds from source-bound component roles."""

from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.ci.select_verification_domains import select  # noqa: E402


def selected(base: str, head: str, event: str, ref: str, repo: Path = ROOT) -> dict[str, bool]:
    if event not in {"push", "pull_request"}:
        raise ValueError(f"unsupported event: {event}")
    if event == "push" and ref.startswith(("refs/heads/integration/", "refs/heads/release/")):
        return {"native_assets": True, "nim_tests": True, "contracts": True}
    scope = select(repo, base, head)
    nim_change = "nim-parser" in set(scope["products"] + scope["builds"])
    return {
        "native_assets": event == "push" and ref == "refs/heads/main" and nim_change,
        "nim_tests": scope["nim_owner"],
        "contracts": bool(set(scope["domains"]) & {"release", "ci", "test:release"}),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("head")
    parser.add_argument("--event", required=True)
    parser.add_argument("--ref", required=True)
    args = parser.parse_args()
    try:
        decisions = selected(args.base, args.head, args.event, args.ref)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Nim owner selection failed: {error}", file=sys.stderr)
        return 1
    for name, value in decisions.items():
        print(f"{name}={str(value).lower()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
