#!/usr/bin/env python3
"""Reuse full CI only for the exact product inputs of a published release merge."""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.ci.check_qualification import qualified

SHA = re.compile(r"[0-9a-f]{40}\Z")
STABLE = re.compile(r"v(\d+)\.(\d+)\.(\d+)\Z")
SAFE_PREFIXES = (
    ".codex/", ".github/workflows/", ".github/ops/",
    ".github/actions/cargo-deny/", "docs/", "formal/", "scripts/ci/",
    "scripts/release/", "scripts/performance/", "scripts/compatibility/",
    "scripts/demo/", "scripts/parity/", "scripts/reference_tests/",
)
SAFE_FILES = {"README.md", "RELEASING.md", ".gitignore"}
BUILD_FILES = {
    "Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml",
    "pyproject.toml", "build.rs", ".gitattributes", ".gitmodules",
    "scripts/build-nim-parser.sh",
}
BUILD_PREFIXES = (
    ".cargo/", ".github/actions/setup-nim-parser-toolchain/", "plugins/",
    "vendor/",
)
CRATE_NON_BUILD = {"tests", "benches", "examples", "fuzz"}


def command(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def git(*args: str) -> str:
    return command("git", *args).strip()


def ancestor(older: str, newer: str) -> bool:
    return subprocess.run(
        ["git", "merge-base", "--is-ancestor", older, newer],
        capture_output=True,
    ).returncode == 0


def tree_entries(revision: str) -> dict[str, bytes]:
    raw = subprocess.run(
        ["git", "ls-tree", "-r", "-z", "--full-tree", revision],
        check=True, capture_output=True,
    ).stdout
    entries = {}
    for record in raw.split(b"\0"):
        if record:
            header, path = record.split(b"\t", 1)
            entries[path.decode("utf-8")] = header
    return entries


def build_input(path: str) -> bool:
    if path in BUILD_FILES or path.startswith(BUILD_PREFIXES):
        return True
    if path.startswith("crates/"):
        parts = path.split("/")
        if len(parts) < 3 or parts[1] == "alopex-tools":
            return False
        return not (parts[2] in CRATE_NON_BUILD or path.endswith(".md"))
    return False


def safe_overlay(path: str) -> bool:
    if path in SAFE_FILES or path.startswith(SAFE_PREFIXES):
        return True
    if path.startswith("crates/"):
        parts = path.split("/")
        return (
            len(parts) >= 3
            and (parts[1] == "alopex-tools" or parts[2] in CRATE_NON_BUILD or path.endswith(".md"))
        )
    return False


def matching_inputs(tag_sha: str, after: str) -> bool:
    released = tree_entries(tag_sha)
    merged = tree_entries(after)
    for path in released.keys() | merged.keys():
        if released.get(path) == merged.get(path):
            continue
        if build_input(path) or not safe_overlay(path):
            return False
    return True


def incoming_release(before: str, after: str) -> tuple[str, str]:
    if not SHA.fullmatch(before) or not SHA.fullmatch(after) or before == after:
        raise ValueError("invalid push SHAs")
    if git("rev-parse", "HEAD") != after:
        raise ValueError("checked-out source differs from push SHA")
    parents = git("rev-list", "--parents", "-n", "1", after).split()
    if len(parents) != 3 or parents[1] != before:
        raise ValueError("not a single release merge push")
    candidates = []
    for tag in git("tag", "--list").splitlines():
        if not STABLE.fullmatch(tag):
            continue
        ref = f"refs/tags/{tag}"
        if git("cat-file", "-t", ref) != "tag":
            continue
        tag_sha = git("rev-parse", f"{ref}^{{commit}}")
        if ancestor(tag_sha, parents[2]) and not ancestor(tag_sha, before):
            candidates.append((tag, tag_sha))
    if len(candidates) != 1:
        raise ValueError("missing or ambiguous newly integrated stable tag")
    if not matching_inputs(candidates[0][1], after):
        raise ValueError("merged product/build inputs differ from published source")
    return candidates[0]


def gh_json(*args: str):
    return json.loads(command("gh", *args))


def published_report(tag: str, tag_sha: str) -> str:
    directory = f"repos/alopex-db/docs/contents/reports/release-verification/{tag}?ref=main"
    listing = gh_json("api", directory)
    for item in listing:
        name = item.get("name", "")
        if item.get("type") != "file" or not re.fullmatch(r"run-[0-9]+-[0-9]+\.json", name):
            continue
        report = gh_json(
            "api", f"repos/alopex-db/docs/contents/reports/release-verification/{tag}/{name}?ref=main",
            "-H", "Accept: application/vnd.github.raw+json",
        )
        if (
            report.get("version") == tag[1:]
            and report.get("identity", {}).get("tag") == f"alopex-py-{tag}"
            and report.get("identity", {}).get("commit") == tag_sha
            and report.get("suite") == "scenarios"
            and report.get("outcome") == "success"
        ):
            return name
    raise ValueError("no successful source-bound public report")


def qualified_run(tag_sha: str) -> int:
    runs = gh_json(
        "run", "list", "--repo", "alopex-db/alopex", "--workflow", "ci.yml",
        "--commit", tag_sha, "--limit", "100", "--json",
        "databaseId,status,conclusion,event",
    )
    for item in runs:
        if (
            item.get("status") == "completed"
            and item.get("conclusion") == "success"
            and item.get("event") in {"push", "workflow_dispatch"}
        ):
            run_id = item.get("databaseId")
            if type(run_id) is not int or run_id <= 0:
                continue
            run = gh_json(
                "run", "view", str(run_id), "--repo", "alopex-db/alopex",
                "--json", "event,headSha,status,conclusion,jobs",
            )
            if qualified(run, tag_sha):
                return run_id
    raise ValueError("no complete source-bound product CI run")


def proof(before: str, after: str) -> dict[str, str]:
    tag, tag_sha = incoming_release(before, after)
    release = gh_json("api", f"repos/alopex-db/alopex/releases/tags/{tag}")
    if (
        release.get("tag_name") != tag or release.get("draft") is not False
        or release.get("prerelease") is not False or not release.get("published_at")
    ):
        raise ValueError("stable GitHub Release missing or unpublished")
    report = published_report(tag, tag_sha)
    run_id = qualified_run(tag_sha)
    return {
        "reuse": "true", "source_sha": after, "release_tag": tag,
        "release_sha": tag_sha, "qualification_run": str(run_id),
        "report": report,
    }


def main() -> int:
    try:
        if len(sys.argv) != 3:
            raise ValueError("expected before and after SHAs")
        result = proof(sys.argv[1], sys.argv[2])
    except (OSError, ValueError, KeyError, TypeError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f"published release reuse unavailable: {error}", file=sys.stderr)
        result = {"reuse": "false"}
    for key, value in result.items():
        print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
