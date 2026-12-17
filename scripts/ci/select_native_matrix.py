#!/usr/bin/env python3
"""Select target-specific native matrices from changed component roles."""

from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.ci.select_verification_domains import select


NATIVE_INPUTS = {
    "python": {"product:alopex-py-extension", "build:alopex-py-extension",
               "build:alopex-py-wheel", "product:nim-parser", "build:nim-parser"},
    "cli": {"product:alopex-cli", "build:alopex-cli", "build:rust-workspace",
            "product:nim-parser", "build:nim-parser"},
}


def selected(repo: Path, base: str, head: str, ref: str, owner: str) -> bool:
    if owner not in NATIVE_INPUTS:
        raise ValueError(f"unknown native matrix owner: {owner}")
    if ref.startswith(("refs/heads/integration/", "refs/heads/release/")):
        return True
    if ref != "refs/heads/main":
        raise ValueError(f"unsupported ref: {ref}")
    return bool(set(select(repo, base, head)["domains"]) & NATIVE_INPUTS[owner])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("owner", choices=sorted(NATIVE_INPUTS))
    parser.add_argument("base")
    parser.add_argument("head")
    parser.add_argument("--ref", required=True)
    args = parser.parse_args()
    try:
        result = selected(Path.cwd(), args.base, args.head, args.ref, args.owner)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"native matrix selection failed: {error}", file=sys.stderr)
        return 1
    print(f"native={str(result).lower()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
