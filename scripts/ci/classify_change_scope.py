#!/usr/bin/env python3
"""Classify the complete before/after diff; uncertainty selects product CI."""

import re
import subprocess
import sys


PROCESS_PREFIXES = ("scripts/parity/runner/",)
HNSW_FILES = {
    "scripts/performance/phase_rss.py",
    "scripts/performance/tests/test_phase_rss.py",
}
PROCESS_FILES = {
    ".github/workflows/alopex-cli.yml",
    ".github/workflows/alopex-py.yml",
    ".github/workflows/alopex-py-advisory.yml",
    ".github/workflows/ci.yml",
    ".github/workflows/compatibility.yml",
    ".github/workflows/parity-harness.yml",
    ".github/workflows/trusted-security-audit.yml",
    "docs/ci-build-responsibility.md",
    "docs/operations/issue1014-process-routing.md",
    "docs/operations/issue1019-published-main-reuse.md",
    "docs/reference-compatibility-development-policy.md",
    "docs/release-pipeline-responsibilities.md",
    "scripts/ci/classify-change-scope.sh",
    "scripts/ci/classify_change_scope.py",
    "scripts/ci/check_process_intent.py",
    "scripts/ci/check_reused_job_set.py",
    "scripts/ci/test_classify_change_scope.sh",
    "scripts/ci/test_classify_change_scope.py",
    "scripts/ci/check_process_docs.py",
    "scripts/ci/check_verification_stage.py",
    "scripts/ci/test_check_process_docs.py",
    "scripts/ci/test_verification_stages.py",
    "scripts/release/tests/test_ci_workflow_contracts.py",
    "scripts/parity/verify.py",
    "scripts/parity/test_compat_fixture_contract.py",
}
SHA = re.compile(r"[0-9a-f]{40}\Z")


def git(*args):
    return subprocess.run(
        ["git", *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    ).stdout


def is_process_path(path):
    return (
        path in PROCESS_FILES
        or path in HNSW_FILES
        or path.startswith("scripts/performance/issue681_")
        or path.startswith("scripts/performance/tests/test_issue681_")
        or any(path.startswith(p) for p in PROCESS_PREFIXES)
    )


def changed_paths(base, head):
    if not SHA.fullmatch(base) or not SHA.fullmatch(head) or base == head:
        raise ValueError("invalid comparison")
    git("cat-file", "-e", f"{base}^{{commit}}")
    git("cat-file", "-e", f"{head}^{{commit}}")
    git("merge-base", "--is-ancestor", base, head)
    fields = git("diff", "--name-status", "-z", "--find-renames", base, head).split(b"\0")
    if fields[-1] != b"":
        raise ValueError("truncated diff")
    fields.pop()
    if not fields:
        raise ValueError("empty diff")
    index = 0
    paths = []
    while index < len(fields):
        status = fields[index].decode("ascii")
        index += 1
        if status not in {"A", "M", "D"} and not re.fullmatch(r"R\d{3}", status):
            raise ValueError("unexpected file status")
        count = 2 if status.startswith("R") else 1
        if index + count > len(fields):
            raise ValueError("truncated rename")
        for raw_path in fields[index : index + count]:
            path = raw_path.decode("utf-8")
            if not path:
                raise ValueError("empty path")
            paths.append(path)
        index += count
    return paths


def classify_scopes(base, head):
    paths = changed_paths(base, head)
    production = any(not is_process_path(path) for path in paths)
    security = production or any(
        path.startswith((".github/workflows/", ".github/actions/", "scripts/ci/"))
        for path in paths
    )
    hnsw = any(
        path.startswith((".github/workflows/issue681-", "scripts/performance/issue681_", "scripts/performance/tests/test_issue681_"))
        or path in HNSW_FILES
        for path in paths
    )
    return production, security, hnsw


def classify(base, head):
    try:
        return not classify_scopes(base, head)[0]
    except (OSError, ValueError, UnicodeError, subprocess.CalledProcessError):
        return False


if __name__ == "__main__":
    try:
        scopes = classify_scopes(*sys.argv[1:]) if len(sys.argv) == 3 else (True, True, True)
    except (OSError, ValueError, UnicodeError, subprocess.CalledProcessError):
        scopes = (True, True, True)
    for name, value in zip(("production", "security", "hnsw_contract"), scopes):
        print(f"{name}={str(value).lower()}")
