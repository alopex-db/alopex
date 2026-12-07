#!/usr/bin/env python3
"""Diff-scoped performance quality check for changed Rust hunks/files only."""

from __future__ import annotations

import argparse
import json
import os
import re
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

HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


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


def shared_target_dir(root: Path) -> Path:
    """Resolve the shared target directory from git common dir for worktrees."""
    res = subprocess.run(
        ["git", "rev-parse", "--git-common-dir"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode == 0 and res.stdout.strip():
        common = Path(res.stdout.strip())
        if not common.is_absolute():
            common = (root / common).resolve()
        else:
            common = common.resolve()
        if common.name == ".git":
            return common.parent / "target"
    return root / "target"


def parse_diff_hunks(diff_text: str) -> dict[str, list[tuple[int, int]]]:
    """Parse `git diff -U0` output into {rel_path: [(start_line, end_line), ...]}."""
    hunks: dict[str, list[tuple[int, int]]] = {}
    current_file: str | None = None
    for line in diff_text.splitlines():
        if line.startswith("+++ b/"):
            rel = line[6:].strip()
            current_file = rel if rel.endswith(".rs") else None
            if current_file:
                hunks.setdefault(current_file, [])
        elif line.startswith("+++ "):
            current_file = None
        elif current_file and line.startswith("@@ "):
            m = HUNK_RE.match(line)
            if m:
                start = int(m.group(1))
                count = int(m.group(2)) if m.group(2) is not None else 1
                if count > 0:
                    hunks[current_file].append((start, start + count - 1))
    return hunks


def collect_changed_rust_hunks(
    root: Path, base: str | None
) -> dict[str, list[tuple[int, int]] | None]:
    """Return {rel_path: [(start, end), ...] | None} where None means whole file."""
    changed: dict[str, list[tuple[int, int]] | None] = {}

    # Untracked .rs files: check the entire file.
    untracked = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if untracked.returncode == 0:
        for line in untracked.stdout.splitlines():
            rel = line.strip()
            if rel.endswith(".rs") and (root / rel).exists():
                changed[rel] = None

    diff_cmds = [
        ["git", "diff", "-U0", "--diff-filter=ACMR"],
        ["git", "diff", "--cached", "-U0", "--diff-filter=ACMR"],
    ]
    if base:
        diff_cmds.append(["git", "diff", "-U0", "--diff-filter=ACMR", f"{base}...HEAD"])

    for cmd in diff_cmds:
        res = subprocess.run(cmd, cwd=root, capture_output=True, text=True, check=False)
        if res.returncode != 0:
            continue
        for rel, ranges in parse_diff_hunks(res.stdout).items():
            if not (root / rel).exists():
                continue
            existing = changed.get(rel)
            if existing is None and rel in changed:
                continue
            if not ranges:
                continue
            changed.setdefault(rel, [])
            if changed[rel] is not None:
                changed[rel].extend(ranges)

    return dict(sorted(changed.items()))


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


def cargo_env(root: Path) -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("CARGO_INCREMENTAL", "0")
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    env.setdefault("CARGO_PROFILE_TEST_DEBUG", "0")
    env.setdefault("CARGO_BUILD_JOBS", "2")
    env.setdefault("CARGO_TARGET_DIR", str(shared_target_dir(root)))
    # Prevent parent RUSTFLAGS=-Dwarnings from turning untouched-file warnings into hard errors.
    rustflags = env.get("RUSTFLAGS", "")
    if rustflags:
        tokens = rustflags.split()
        cleaned: list[str] = []
        skip_next = False
        for i, tok in enumerate(tokens):
            if skip_next:
                skip_next = False
                continue
            if tok == "-D" and i + 1 < len(tokens) and tokens[i + 1] == "warnings":
                skip_next = True
                continue
            if tok == "-Dwarnings":
                continue
            cleaned.append(tok)
        if cleaned:
            env["RUSTFLAGS"] = " ".join(cleaned)
        else:
            env.pop("RUSTFLAGS", None)
    return env


def _span_overlaps(span: dict, ranges: list[tuple[int, int]] | None) -> bool:
    if ranges is None:
        return True
    s_start = int(span.get("line_start") or 0)
    s_end = int(span.get("line_end") or s_start)
    if s_start == 0:
        return False
    return any(s_start <= r_end and s_end >= r_start for r_start, r_end in ranges)


def _normalize_span_path(fname: str, root: Path) -> str:
    norm = fname.replace("\\", "/")
    if not Path(fname).is_absolute():
        return norm
    try:
        return Path(fname).resolve().relative_to(root).as_posix()
    except ValueError:
        return norm


def filter_clippy_diagnostics(
    json_lines: list[str],
    changed_hunks: dict[str, list[tuple[int, int]] | None],
    root: Path,
) -> tuple[list[str], list[str]]:
    """Return (changed_hunk_perf_warnings, errors) from cargo --message-format=json."""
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

        code = (msg.get("code") or {}).get("code") or ""
        if code and not code.startswith("clippy::"):
            continue

        spans = msg.get("spans") or []
        primary_spans = [s for s in spans if s.get("is_primary")] or spans
        matched = False
        for span in primary_spans:
            fname = span.get("file_name") or ""
            if not fname:
                continue
            rel = _normalize_span_path(fname, root)
            if rel in changed_hunks and _span_overlaps(span, changed_hunks[rel]):
                matched = True
                break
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
        description="Run performance clippy and deterministic tests scoped to changed Rust hunks only."
    )
    parser.add_argument("--base", help="Optional git base ref (e.g. origin/main) in addition to working tree")
    parser.add_argument("--files", nargs="*", help="Explicit repo-relative .rs files to check (whole file)")
    parser.add_argument("--skip-tests", action="store_true", help="Skip deterministic regression tests")
    parser.add_argument("--dry-run", action="store_true", help="Print planned commands without executing")
    args = parser.parse_args(argv)

    root = repo_root()
    if args.files is not None:
        changed_hunks: dict[str, list[tuple[int, int]] | None] = {
            f: None for f in sorted(set(args.files))
        }
    else:
        changed_hunks = collect_changed_rust_hunks(root, args.base)

    files = sorted(changed_hunks.keys())
    if not files:
        print("No changed Rust hunks detected; skipping diff-scoped performance check.")
        return 0

    by_crate = group_files_by_crate(files)
    if not by_crate:
        print("No workspace crate .rs files changed; skipping.")
        return 0

    print(f"Changed Rust files ({len(files)}): {', '.join(files)}")
    env = cargo_env(root)
    failed = False

    for crate, crate_files in sorted(by_crate.items()):
        clippy_cmd = [
            "cargo", "clippy", "-p", crate, "--all-targets",
            "--message-format=json", "--", *PERF_CLIPPY_FLAGS,
        ]
        if args.dry_run:
            print(f"[dry-run] {' '.join(clippy_cmd)}")
        else:
            print(f"Checking perf clippy on changed hunks in {crate} ({len(crate_files)} file(s))...")
            res = subprocess.run(clippy_cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            warnings, errors = filter_clippy_diagnostics(res.stdout.splitlines(), changed_hunks, root)
            for err in errors:
                print(err, file=sys.stderr)
            for warn in warnings:
                print(warn, file=sys.stderr)
            if res.returncode != 0 or errors or warnings:
                if res.returncode != 0 and not errors and res.stderr:
                    print(res.stderr.strip(), file=sys.stderr)
                print(
                    f"FAILED: {len(warnings)} perf/async warning(s) and {len(errors)} error(s) in changed hunks of {crate}.",
                    file=sys.stderr,
                )
                failed = True
            else:
                print(f"OK: 0 perf/async warnings in changed hunks of {crate}.")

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
