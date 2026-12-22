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
RUST_BUILD = {"Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml"}
NIM_BUILD = {"scripts/build-nim-parser.sh", "scripts/release/parser_asset_manifest.py"}
SHARED_BUILD = {".gitattributes", ".gitmodules", "Makefile"}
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
    published: set[str] = set()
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
            published.add(package["name"])
            result.add(f"crate:{package['name']}")
    if not seen_manifest:
        raise ValueError(f"package manifest missing: {manifest}")
    if path == manifest:
        result.update({f"build:{name}" for name in published})
        result.add("security")
        if parts[1] == "alopex-py":
            result.add("build:alopex-py-wheel")
        return result
    if not published:
        return result
    relative = "/".join(parts[2:])
    if parts[1] == "alopex-sql" and relative.startswith("nim-sql-parser/"):
        native = relative.removeprefix("nim-sql-parser/")
        if native.startswith(("src/", "vendor/")):
            result.add("product:nim-parser")
        elif native.startswith(("tests/support/", "tests/fixtures/")):
            result.add("harness:nim-parser")
        elif native.startswith("tests/"):
            result.add("test:nim-parser")
        elif native == "BUILD.md":
            result.add("docs")
        elif native in {"nim_sql_parser.nimble", "nimble.lock", "Dockerfile",
                        "PARSER_CONTRACT_VERSION", "CONTRACT_VERSION", "SHA256SUMS", ".gitignore"}:
            result.add("build:nim-parser")
        else:
            raise ValueError(f"Nim parser path has no owner: {path}")
    elif parts[1] == "alopex-py" and relative.startswith("python/alopex/"):
        result.add("product:alopex-py-python")
    elif relative.startswith("tests/"):
        if relative.startswith("tests/support/") and Path(relative).name.startswith("test_"):
            result.update({f"test:{name}" for name in published})
        elif relative.startswith(("tests/support/", "tests/fixtures/", "tests/benchmarks/")) or \
                relative in {"tests/conftest.py", "tests/mod.rs"}:
            result.update({f"harness:{name}" for name in published})
        else:
            result.update({f"test:{name}" for name in published})
    elif relative.startswith(("benches/", "examples/", "fuzz/")):
        result.update({f"harness:{name}" for name in published})
    elif relative.startswith("src/"):
        component = "alopex-py-extension" if parts[1] == "alopex-py" else None
        result.update({f"product:{component or name}" for name in published})
    elif relative == "build.rs":
        component = "alopex-py-extension" if parts[1] == "alopex-py" else None
        result.update({f"build:{component or name}" for name in published})
    elif relative == "pyproject.toml" and parts[1] == "alopex-py":
        result.add("build:alopex-py-wheel")
    elif relative == "build_support.rs" and parts[1] == "alopex-sql":
        result.add("test:alopex-sql")
    elif parts[1] == "alopex-fts-japanese" and relative == "package_offline.py":
        result.add("build:alopex-fts-japanese")
    elif relative in {"README.md", "CHANGELOG.md", "LICENSE"} or relative.endswith(".md") or \
            relative.startswith("licenses/"):
        result.add("docs")
    else:
        raise ValueError(f"package path has no verification role: {path}")
    return result


def owners(repo: Path, base: str, head: str, path: str) -> set[str]:
    if path.startswith("plugins/tests/"):
        return {"test:plugin-api"}
    if path.startswith("plugins/include/"):
        return {"product:plugin-api"}
    if path.startswith("plugins/") and not path.startswith("plugins/alopex-fts-japanese/"):
        raise ValueError(f"plugin path has no owner: {path}")
    if path.startswith(("crates/", "plugins/")):
        return package_domain(repo, base, head, path)
    if path in RUST_BUILD:
        result = {"build:rust-workspace"}
        if path in {"Cargo.toml", "Cargo.lock"}:
            result.update({"security", "build:alopex-py-extension"})
        if path == "Cargo.toml":
            result.add("build:nim-parser")
        return result
    if path in NIM_BUILD or path.startswith(".github/actions/setup-nim-parser-toolchain/"):
        result = {"build:nim-parser"}
        if path.startswith("scripts/release/"):
            result.add("release")
        if path.startswith(".github/actions/"):
            result.add("ci")
        return result
    if path in SHARED_BUILD:
        return {"build:rust-workspace", "build:nim-parser", "build:alopex-py-wheel"}
    if path.startswith((".cargo/", "vendor/")):
        return {"build:rust-workspace"}
    if path.startswith(".github/workflows/"):
        name = path.rsplit("/", 1)[-1]
        if name == "trusted-security-audit.yml":
            return {"ci", "security"}
        if name == "ci.yml":
            return {"ci", "security"}
        return {"release"} if name in RELEASE_WORKFLOWS or name.startswith("release-") else {"ci"}
    if path.startswith(("scripts/ci/", ".githooks/", ".github/actions/cargo-deny/",
                        ".github/actions/stress-upload/",
                        ".github/ops/", ".codex/", ".act/")) or path in {".actrc", ".tool-versions",
                                                                        ".github/pull_request_template.md"}:
        result = {"ci", "security"} if path.startswith(".github/actions/cargo-deny/") else {"ci"}
        if path.startswith("scripts/ci/test_"):
            result.add("test:ci")
        return result
    if path.startswith("scripts/release/"):
        return {"release", "test:release"} if path.startswith("scripts/release/tests/") else {"release"}
    if path == "scripts/test-nim-parser.sh":
        return {"harness:nim-parser"}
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
    if path == ".github/FUNDING.yml":
        return {"docs"}
    raise ValueError(f"verification domain owner missing: {path}")


def select(repo: Path, base: str, head: str) -> dict[str, object]:
    paths = changed_paths(repo, base, head)
    observed: set[str] = set()
    packages: set[str] = set()
    for path in paths:
        roles = owners(repo, base, head, path)
        observed.update(roles)
        for role in roles:
            if role.startswith("crate:"):
                package = role.removeprefix("crate:")
                python_or_plugin_test = package == "alopex-py" and path.startswith("crates/alopex-py/tests/") or \
                    package == "alopex-fts-japanese" and path.startswith("plugins/alopex-fts-japanese/tests/")
                rust_roles = {f"product:{package}", f"test:{package}",
                              f"harness:{package}", f"build:{package}"}
                extension_roles = {"product:alopex-py-extension", "build:alopex-py-extension"}
                if ((not python_or_plugin_test and bool(roles & rust_roles)) or
                        (package == "alopex-py" and bool(roles & extension_roles))):
                    packages.add(package)
    declared = declared_domains(repo, base, head)
    if declared != observed:
        raise ValueError(f"domain tag mismatch: declared={sorted(declared)} observed={sorted(observed)}")
    products = sorted(role.removeprefix("product:") for role in observed if role.startswith("product:"))
    tests = sorted(role.removeprefix("test:") for role in observed if role.startswith("test:"))
    harnesses = sorted(role.removeprefix("harness:") for role in observed if role.startswith("harness:"))
    builds = sorted(role.removeprefix("build:") for role in observed if role.startswith("build:"))
    active = set(products + tests + harnesses + builds)
    rust_owner = bool(packages or "rust-workspace" in active)
    # Nim's test owner is the Release Process Contract workflow; do not repeat
    # that suite in the generic Cargo/Python owner job.
    component_owner = bool(active - {"ci", "release", "nim-parser"})
    return {"domains": sorted(observed), "packages": sorted(packages),
            "products": products, "tests": tests, "harnesses": harnesses,
            "builds": builds, "product": bool(products or builds),
            "owner": component_owner, "rust_owner": rust_owner,
            "nim_owner": "nim-parser" in active,
            "python_owner": bool(active & {"alopex-py", "alopex-py-python", "alopex-py-extension", "alopex-py-wheel"}),
            "rust_product": (bool(set(packages) & set(products + builds)) or
                             bool(set(products + builds) & {"rust-workspace", "alopex-py-extension"})),
            "nim_product": "nim-parser" in set(products + builds),
            "python_product": bool(set(products + builds) & {"alopex-py-python", "alopex-py-extension", "alopex-py-wheel"}),
            "process": bool(observed & {"ci", "release", "docs", "harness", "security", "test:ci", "test:release"}),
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
