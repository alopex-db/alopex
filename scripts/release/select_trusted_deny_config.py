#!/usr/bin/env python3
"""Select the trusted deny.toml policy for Trusted Security Audit.

Never reads deny.toml from the proposed PR head commit.
Reads deny.toml exclusively from:
  1. The highest newly-integrated published stable release tag
     (refs/tags/vX.Y.Z where vX.Y.Z is a non-draft, non-prerelease GitHub
     Release whose commit is an ancestor of PR_HEAD_SHA and NOT yet an
     ancestor of PR_BASE_SHA), or
  2. The trusted base branch checkout (main's deny.toml) for all other PRs.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from pathlib import Path

STABLE_TAG_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")


def _git(repo: Path, *args: str, ok: tuple[int, ...] = (0,)) -> tuple[int, bytes]:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        check=False,
    )
    if proc.returncode not in ok:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git {' '.join(args)} failed ({proc.returncode}): {stderr}")
    return proc.returncode, proc.stdout


def _is_ancestor(repo: Path, commit: str, of: str) -> bool:
    code, _ = _git(repo, "merge-base", "--is-ancestor", commit, of, ok=(0, 1))
    return code == 0


def _resolve_tag_commit(repo: Path, tag: str) -> str | None:
    code, out = _git(
        repo, "rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}", ok=(0, 1)
    )
    if code != 0:
        return None
    sha = out.decode("ascii").strip()
    return sha if len(sha) == 40 else None


def select_trusted_deny_bytes(
    repo: Path,
    base: str,
    head: str,
    stable_tags: list[str],
) -> tuple[str, bytes]:
    candidates: list[tuple[tuple[int, int, int], str, str]] = []
    for raw_tag in stable_tags:
        tag = raw_tag.strip()
        match = STABLE_TAG_RE.match(tag)
        if not match:
            continue
        tag_commit = _resolve_tag_commit(repo, tag)
        if tag_commit is None:
            continue
        if _is_ancestor(repo, tag_commit, base):
            continue
        if not _is_ancestor(repo, tag_commit, head):
            continue
        semver = (int(match.group(1)), int(match.group(2)), int(match.group(3)))
        candidates.append((semver, tag, tag_commit))

    if candidates:
        candidates.sort(key=lambda item: item[0], reverse=True)
        _, tag, tag_commit = candidates[0]
        _, blob = _git(repo, "cat-file", "blob", f"refs/tags/{tag}:deny.toml")
        return f"tag:{tag} ({tag_commit[:12]})", blob

    base_deny = repo / "deny.toml"
    if not base_deny.is_file():
        raise RuntimeError(f"base deny.toml not found at {base_deny}")
    return f"base:{base[:12]}", base_deny.read_bytes()


def retire_resolved_width_skip(policy: bytes, lock: Path) -> bytes:
    """Remove only the reviewed width exception after its package leaves the lock."""
    with lock.open("rb") as source:
        packages = tomllib.load(source)["package"]
    if any(p["name"] == "unicode-width" and p["version"] == "0.1.14" for p in packages):
        return policy

    entry = (b'{ crate = "unicode-width@0.1.14", reason = "TUI test-stack convergence '
             b'is tracked by #196; remove this exact exception after migration." },')
    return b"".join(line for line in policy.splitlines(keepends=True) if line.strip() != entry)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--stable-releases", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--staged-lock", type=Path)
    args = parser.parse_args(argv)

    tags = [
        line.strip()
        for line in args.stable_releases.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    source, content = select_trusted_deny_bytes(
        repo=args.repo.resolve(),
        base=args.base,
        head=args.head,
        stable_tags=tags,
    )
    if args.staged_lock is not None:
        content = retire_resolved_width_skip(content, args.staged_lock)
    args.output.write_bytes(content)
    print(f"selected_trusted_deny_source={source}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
