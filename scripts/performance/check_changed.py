#!/usr/bin/env python3
"""Diff-scoped performance quality check for changed Rust files only."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

PERF_CLIPPY_FLAGS = [
    "-W", "clippy::perf",
    "-W", "clippy::large_futures",
    "-W", "clippy::await_holding_lock",
    "-W", "clippy::mutex_atomic",
    "-W", "clippy::needless_collect",
    "-W", "clippy::inefficient_to_string",
    "-W", "clippy::unnecessary_to_owned",
]

DETERMINISTIC_TEST_CANDIDATES: dict[str, list[str]] = {
    "alopex-core": ["perf_deterministic_regression"],
    "alopex-sql": ["read_parquet_allocation", "async_dml_resources"],
}

HOT_PATH_BENCH_HINTS: list[tuple[str, str, str]] = [
    ("crates/alopex-core/src/kv/", "alopex-core", "lsm_kv_bench"),
    ("crates/alopex-core/src/lsm/", "alopex-core", "lsm_kv_bench"),
    ("crates/alopex-core/src/vector/hnsw/", "alopex-core", "hnsw_bench"),
    ("crates/alopex-core/src/vector/flat", "alopex-core", "vector_flat"),
    ("crates/alopex-core/src/columnar/", "alopex-core", "columnar_bench"),
    ("crates/alopex-sql/src/executor/", "alopex-sql", "storage_bench"),
    ("crates/alopex-py/src/", "alopex-py", "binding_overhead"),
]


def repo_root(start: Path | None = None) -> Path:
    cwd = start or Path.cwd()
    res = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode == 0 and res.stdout.strip():
        return Path(res.stdout.strip()).resolve()
    return Path(__file__).resolve().parents[2]


def collect_changed_rust_files(root: Path, base: str | None) -> list[str]:
    files: set[str] = set()
    cmds = [
        ["git", "diff", "--name-only", "--diff-filter=ACMR"],
        ["git", "diff", "--cached", "--name-only", "--diff-filter=ACMR"],
        ["git", "ls-files", "--others", "--exclude-standard"],
    ]
    if base:
        cmds.append(["git", "diff", "--name-only", "--diff-filter=ACMR", f"{base}...HEAD"])
    for cmd in cmds:
        res = subprocess.run(cmd, cwd=root, capture_output=True, text=True, check=False)
        if res.returncode != 0:
            continue
        for line in res.stdout.splitlines():
            rel = line.strip()
            if rel.endswith(".rs") and (root / rel).exists():
                files.add(rel)
    return sorted(files)


def crate_for_file(rel_path: str) -> str | None:
    parts = Path(rel_path).parts
    if len(parts) >= 3 and parts[0] == "crates" and parts[1] != "alopex-tools":
        return parts[1]
    return None


def group_files_by_crate(files: list[str]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {}
    for rel in files:
        crate = crate_for_file(rel)
        if crate:
            grouped.setdefault(crate, []).append(rel)
    return grouped


def cargo_env() -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("CARGO_INCREMENTAL", "0")
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    env.setdefault("CARGO_PROFILE_TEST_DEBUG", "0")
    env.setdefault("CARGO_BUILD_JOBS", "2")
    return env


def filter_clippy_diagnostics(
    json_lines: list[str], changed_files: set[str], root: Path
) -> tuple[list[str], list[str]]:
    """Return (changed_file_warnings, errors) from cargo --message-format=json."""
    warnings: list[str] = []
    errors: list[str] = []

    for line in json_lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("reason") != "compiler-message":
            continue
        msg = obj.get("message") or {}
        level = msg.get("level")
        rendered = (msg.get("rendered") or "").rstrip()
        if level == "error":
            if rendered:
                errors.append(rendered)
            continue
        if level != "warning":
            continue

        spans = msg.get("spans") or []
        matched = False
        for span in spans:
            fname = span.get("file_name") or ""
            if not fname:
                continue
            norm = fname.replace("\\", "/")
            # Handle both repo-relative paths and absolute paths.
            if norm in changed_files:
                matched = True
                break
            try:
                rel = Path(fname).resolve().relative_to(root).as_posix()
                if rel in changed_files:
                    matched = True
                    break
            except ValueError:
                pass
        if matched and rendered:
            warnings.append(rendered)

    return warnings, errors


def suggest_microbenches(files: list[str]) -> list[str]:
    suggestions: list[str] = []
    seen: set[tuple[str, str]] = set()
    for rel in files:
        for prefix, crate, bench in HOT_PATH_BENCH_HINTS:
            if rel.startswith(prefix) and (crate, bench) not in seen:
                seen.add((crate, bench))
                suggestions.append(
                    f"bash scripts/performance/run-microbench.sh --crate {crate} --bench {bench} --mode quick"
                )
    return suggestions


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run performance clippy and deterministic tests scoped to changed Rust files only."
    )
    parser.add_argument("--base", help="Optional git base ref (e.g. origin/main) in addition to working tree")
    parser.add_argument("--files", nargs="*", help="Explicit repo-relative .rs files to check")
    parser.add_argument("--skip-tests", action="store_true", help="Skip deterministic regression tests")
    parser.add_argument("--dry-run", action="store_true", help="Print planned commands without executing")
    args = parser.parse_args(argv)

    root = repo_root()
    files = sorted(set(args.files)) if args.files is not None else collect_changed_rust_files(root, args.base)
    if not files:
        print("No changed Rust files detected; skipping diff-scoped performance check.")
        return 0

    by_crate = group_files_by_crate(files)
    if not by_crate:
        print("No workspace crate .rs files changed; skipping.")
        return 0

    print(f"Changed Rust files ({len(files)}): {', '.join(files)}")
    env = cargo_env()
    changed_set = set(files)
    failed = False

    for crate, crate_files in sorted(by_crate.items()):
        clippy_cmd = [
            "cargo", "clippy", "-p", crate, "--lib", "--tests",
            "--message-format=json", "--", *PERF_CLIPPY_FLAGS,
        ]
        if args.dry_run:
            print(f"[dry-run] {' '.join(clippy_cmd)}")
        else:
            print(f"Checking perf clippy on changed files in {crate} ({len(crate_files)} file(s))...")
            res = subprocess.run(clippy_cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            warnings, errors = filter_clippy_diagnostics(res.stdout.splitlines(), changed_set, root)
            for err in errors:
                print(err, file=sys.stderr)
            for warn in warnings:
                print(warn, file=sys.stderr)
            if res.returncode != 0 or errors or warnings:
                if res.returncode != 0 and not errors and res.stderr:
                    print(res.stderr.strip(), file=sys.stderr)
                print(
                    f"FAILED: {len(warnings)} perf/async warning(s) and {len(errors)} error(s) in changed files of {crate}.",
                    file=sys.stderr,
                )
                failed = True
            else:
                print(f"OK: 0 perf/async warnings in changed files of {crate}.")

        if not args.skip_tests:
            for test_name in DETERMINISTIC_TEST_CANDIDATES.get(crate, []):
                test_file = root / "crates" / crate / "tests" / f"{test_name}.rs"
                if not test_file.exists():
                    continue
                test_cmd = ["cargo", "test", "-p", crate, "--test", test_name]
                if args.dry_run:
                    print(f"[dry-run] {' '.join(test_cmd)}")
                else:
                    print(f"Running deterministic perf test {crate}::{test_name}...")
                    tres = subprocess.run(test_cmd, cwd=root, env=env, check=False)
                    if tres.returncode != 0:
                        failed = True

    hints = suggest_microbenches(files)
    if hints:
        print("\nHot-path micro-bench suggestions (run if latency/throughput may be affected):")
        for hint in hints:
            print(f"  {hint}")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
