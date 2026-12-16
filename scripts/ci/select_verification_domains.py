#!/usr/bin/env python3
"""Bind a declared verification domain set to the complete Git change."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib


SHA = re.compile(r"[0-9a-f]{40}\Z")
TRAILER = re.compile(r"^Verification-Domains: ([a-z0-9:,_-]+)$")
ROOT_BUILD = {"Cargo.toml", "Cargo.lock", "pyproject.toml", "rust-toolchain",
              "rust-toolchain.toml", ".gitattributes", ".gitmodules",
              "scripts/build-nim-parser.sh", "scripts/release/parser_asset_manifest.py"}
DOC_ROOT = {"README.md", "RELEASING.md", "LICENSE", "CHANGELOG.md"}
RELEASE_WORKFLOWS = {"release.yml", "alopex-py-release.yml",
                     "published-main-reuse.yml", "public-release-verification.yml",
                     "public-release-embedded-recheck.yml", "publish-public-report.yml"}
HNSW_PATHS = {"scripts/performance/phase_rss.py", "scripts/performance/tests/test_phase_rss.py"}
HARNESS_SCRIPTS = {
    "scripts/bench_v074_scalar_compare.sh", "scripts/container-ci.sh",
    "scripts/host_resources.py", "scripts/local-ci.sh", "scripts/output_budget.py",
    "scripts/run-lane-ci.sh", "scripts/run-performance-python.sh",
    "scripts/run-sanitizer-lane.sh", "scripts/run_issue577_verification.py",
    "scripts/run_lsm_tree_file_mode_regression.sh", "scripts/sql-demo.sh",
    "scripts/test-nim-parser.sh", "scripts/test_issue577_retired_entrypoint.py",
    "scripts/test_validate_v0811_ledgers.py", "scripts/test_verification_watchdog.py",
    "scripts/test_windows_host_observer.py", "scripts/tui-demo.sh",
    "scripts/validate_v0811_ledgers.py", "scripts/verification_results.py",
    "scripts/verification_watchdog.py", "scripts/windows_host_observer.ps1",
    "scripts/windows_job_bridge.py", "scripts/windows_job_checks.py",
    "scripts/windows_job_runner.ps1", "scripts/verify-development.py",
}


def git(repo: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(repo), *args],
                                   text=True, stderr=subprocess.DEVNULL).strip()


def changed_paths(repo: Path, base: str, head: str) -> list[str]:
    if not SHA.fullmatch(base) or not SHA.fullmatch(head) or base == head:
        raise ValueError("invalid source comparison")
    git(repo, "merge-base", "--is-ancestor", base, head)
    raw = subprocess.check_output(["git", "-C", str(repo), "diff", "--name-status",
                                   "-z", "--find-renames", base, head],
                                  stderr=subprocess.DEVNULL).split(b"\0")
    if not raw or raw[-1] != b"":
        raise ValueError("truncated diff")
    fields = raw[:-1]
    paths = []
    index = 0
    while index < len(fields):
        status = fields[index].decode("ascii")
        index += 1
        count = 2 if re.fullmatch(r"[RC][0-9]{3}", status) else 1
        if status not in {"A", "M", "D"} and count != 2:
            raise ValueError("unexpected diff status")
        if index + count > len(fields):
            raise ValueError("truncated rename")
        paths.extend(value.decode("utf-8") for value in fields[index:index + count])
        index += count
    if not paths:
        raise ValueError("empty diff")
    return paths


def declared_domains(repo: Path, base: str, head: str) -> set[str]:
    parents = git(repo, "rev-list", "--parents", "-n", "1", head).split()
    source = parents[2] if len(parents) == 3 else head
    lines = git(repo, "show", "-s", "--format=%B", source).splitlines()
    trailers = [match.group(1) for line in lines if (match := TRAILER.fullmatch(line))]
    if len(trailers) != 1:
        raise ValueError("one Verification-Domains trailer is required on the tip")
    values = trailers[0].split(",")
    if len(set(values)) != len(values) or any(not value for value in values):
        raise ValueError("duplicate or empty verification domain")
    return set(values)


def package_domain(repo: Path, base: str, head: str, path: str) -> set[str]:
    parts = path.split("/")
    if len(parts) < 3:
        raise ValueError(f"package path has no owner: {path}")
    manifest = "/".join(parts[:2]) + "/Cargo.toml"
    result: set[str] = set()
    seen_manifest = False
    for revision in (base, head):
        try:
            content = git(repo, "show", f"{revision}:{manifest}")
        except subprocess.CalledProcessError:
            continue
        seen_manifest = True
        package = tomllib.loads(content).get("package")
        if not isinstance(package, dict) or not isinstance(package.get("name"), str):
            raise ValueError(f"invalid package manifest: {manifest}")
        if package.get("publish") is False:
            result.add("harness")
        else:
            result.add(f"crate:{package['name']}")
    if not seen_manifest:
        raise ValueError(f"package manifest missing: {manifest}")
    if path == manifest:
        result.update({"build", "security"})
    return result


def owners(repo: Path, base: str, head: str, path: str) -> set[str]:
    if path.startswith("plugins/") and not path.startswith("plugins/alopex-fts-japanese/"):
        return {"build"}
    if path.startswith(("crates/", "plugins/")):
        return package_domain(repo, base, head, path)
    if path in ROOT_BUILD or path.startswith((".cargo/", "vendor/", ".github/actions/setup-nim-parser-toolchain/")):
        return {"build", "security"} if path in {"Cargo.toml", "Cargo.lock"} else {"build"}
    if path.startswith(".github/workflows/"):
        name = path.rsplit("/", 1)[-1]
        if name == "trusted-security-audit.yml":
            return {"ci", "security"}
        if name == "ci.yml":
            return {"ci", "security"}
        return {"release"} if name in RELEASE_WORKFLOWS or name.startswith("release-") else {"ci"}
    if path.startswith(("scripts/ci/", ".githooks/", ".github/actions/cargo-deny/",
                        ".github/actions/stress-upload/",
                        ".github/ops/", ".codex/", ".act/")) or path in {".actrc", ".tool-versions"}:
        return {"ci", "security"} if path.startswith(".github/actions/cargo-deny/") else {"ci"}
    if path.startswith("scripts/release/"):
        return {"release"}
    if path.startswith(("scripts/parity/", "scripts/performance/", "scripts/compatibility/",
                        "scripts/reference_tests/", "scripts/test-env/", "scripts/ops/",
                        "scripts/repro/", "scripts/demo/", "formal/", "tests/", "examples/")):
        return {"harness"}
    if path in DOC_ROOT or path.startswith(("docs/", "docs-internal/")) or path == "scripts/verification_watchdog.md":
        return {"docs"}
    if path in HARNESS_SCRIPTS:
        return {"harness"}
    if path in {"scripts/setup-hooks.sh", ".gitignore"}:
        return {"ci"}
    if path == "deny.toml":
        return {"security"}
    if path == "Makefile":
        return {"build"}
    if path == ".github/FUNDING.yml":
        return {"docs"}
    raise ValueError(f"verification domain owner missing: {path}")


def select(repo: Path, base: str, head: str) -> dict[str, object]:
    paths = changed_paths(repo, base, head)
    observed: set[str] = set()
    for path in paths:
        observed.update(owners(repo, base, head, path))
    declared = declared_domains(repo, base, head)
    if declared != observed:
        raise ValueError(f"domain tag mismatch: declared={sorted(declared)} observed={sorted(observed)}")
    packages = sorted(domain.removeprefix("crate:") for domain in observed if domain.startswith("crate:"))
    return {"domains": sorted(observed), "packages": packages,
            "product": bool(packages or "build" in observed),
            "security": "security" in observed,
            "hnsw_contract": any(path in HNSW_PATHS or
                                 path.startswith(("scripts/performance/issue681_",
                                                  "scripts/performance/tests/test_issue681_",
                                                  ".github/workflows/issue681-"))
                                 for path in paths)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("head")
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    args = parser.parse_args()
    try:
        print(json.dumps(select(args.repo, args.base, args.head), sort_keys=True))
    except (OSError, ValueError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f"verification domains rejected: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
