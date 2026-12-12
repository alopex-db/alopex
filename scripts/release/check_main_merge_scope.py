#!/usr/bin/env python3
"""Reject unreleased product changes proposed for main.

Reads git objects only; the proposed head is never checked out or executed.
The rule and its exceptions are documented in RELEASING.md
("main へのマージの原則").

A changed product path is accepted when the merge would leave it
  * as the merge of base with a verified release newly contained in head
    (post-release integration), or otherwise
  * as it is in the newest published release already contained in base
    (restoring published state, e.g. reverting an accidental merge).
Anything else needs the maintainer's explicit exception.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

STABLE_TAG = re.compile(r"v(\d+)\.(\d+)\.(\d+)")
CRATE_NON_PRODUCT_DIRS = {"tests", "benches", "examples", "fuzz"}
CRATE_MANIFESTS = {"Cargo.toml", "Cargo.lock", "pyproject.toml", ".gitignore"}


def is_product(path: str) -> bool:
    """Unknown files under crates/ and vendor/ count as product code."""
    parts = path.split("/")
    if parts[0] not in {"crates", "vendor"} or path.endswith(".md"):
        return False
    if parts[:2] == ["crates", "alopex-tools"]:  # publish = false
        return False
    if parts[-1] in CRATE_MANIFESTS:
        return False
    if parts[0] == "vendor":
        return True
    inside = parts[2:]
    if inside[:2] == ["nim-sql-parser", "tests"]:
        return False
    return not (len(inside) > 1 and inside[0] in CRATE_NON_PRODUCT_DIRS)


def git(repo: Path, *args: str, ok: tuple[int, ...] = (0,)) -> tuple[int, str]:
    result = subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True
    )
    if result.returncode not in ok:
        raise RuntimeError(f"git {args[0]} failed: {result.stderr.strip()}")
    return result.returncode, result.stdout


def merged_tree(repo: Path, ours: str, theirs: str) -> str:
    # Exit status 1 means conflicts; the tree then holds conflict markers,
    # which can never equal a proposed or released file.
    _, out = git(repo, "merge-tree", "--write-tree", ours, theirs, ok=(0, 1))
    return out.split("\n", 1)[0]


def entries(repo: Path, treeish: str) -> dict[str, str]:
    _, out = git(repo, "ls-tree", "-r", "-z", "--full-tree", treeish)
    found = {}
    for item in out.split("\0"):
        if item:
            header, path = item.split("\t", 1)
            found[path] = header
    return found


def is_ancestor(repo: Path, commit: str, of: str) -> bool:
    code, _ = git(repo, "merge-base", "--is-ancestor", commit, of, ok=(0, 1))
    return code == 0


def unreleased_product_paths(
    repo: Path, base: str, head: str, published: list[str]
) -> list[str]:
    releases = sorted(
        (tag for tag in published if STABLE_TAG.fullmatch(tag)),
        key=lambda tag: tuple(map(int, STABLE_TAG.fullmatch(tag).groups())),
        reverse=True,
    )
    result = entries(repo, merged_tree(repo, base, head))
    before = entries(repo, base)
    changed = sorted(
        path
        for path in before.keys() | result.keys()
        if before.get(path) != result.get(path) and is_product(path)
    )
    if not changed:
        return []

    contained = next(
        (t for t in releases if is_ancestor(repo, f"refs/tags/{t}", base)), None
    )
    incoming = next(
        (
            t
            for t in releases
            if is_ancestor(repo, f"refs/tags/{t}", head)
            and not is_ancestor(repo, f"refs/tags/{t}", base)
        ),
        None,
    )
    conflicts: set[str] = set()
    released: dict[str, str] = {}
    if incoming:
        release_ref = f"refs/tags/{incoming}"
        expected = entries(repo, merged_tree(repo, base, release_ref))
        # A merge-tree conflict is not an admissible file. For those paths,
        # admit only the exact published entry as the resolution.
        _, conflict_output = git(
            repo, "merge-tree", "--write-tree", "--name-only", "--no-messages",
            base, release_ref, ok=(0, 1),
        )
        conflicts = set(conflict_output.splitlines()[1:])
        released = entries(repo, release_ref)
    elif contained:
        expected = entries(repo, f"refs/tags/{contained}")
    else:
        return changed

    return [
        path for path in changed
        if result.get(path) != expected.get(path)
        and not (path in conflicts and result.get(path) == released.get(path))
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument(
        "--published-releases",
        type=Path,
        required=True,
        help="stable tags already in base or verified for incoming integration",
    )
    parser.add_argument(
        "--maintainer-exception",
        action="store_true",
        help="report the paths but pass",
    )
    args = parser.parse_args(argv)

    published = args.published_releases.read_text(encoding="utf-8").split()
    paths = unreleased_product_paths(args.repo, args.base, args.head, published)
    if not paths:
        print("main merge scope: no unreleased product changes")
        return 0
    print("main merge scope: unreleased product changes:")
    for path in paths:
        print(f"  {path!r}")
    if args.maintainer_exception:
        print("accepted by the maintainer exception label")
        return 0
    print(
        "Target the integration/vX.Y.Z-candidate branch instead, or see "
        "RELEASING.md for the exceptions.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
