"""Run the native functional cases. Only fixed public results reach CI."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
CASES = ("sequential-reopen", "tombstone-reopen", "wal-prefix-boundaries", "partial-wal-reopen", "two-key-snapshot", "same-key-conflict", "mixed-point", "rollback-retry", "uncommitted-visibility")

FAULT_CASES = ("transient-wal-retry",)

SQL_CASES = ('sql-insert-after-drop', 'sql-truncate-snapshot', 'sql-alter-between-inserts', 'sql-cross-model-reopen', 'sql-cross-model-commit', 'sql-cross-model-rollback', 'sql-recreate-table', 'sql-missing-table', 'sql-type-mismatch', 'sql-duplicate-key', 'sql-not-null', 'sql-foreign-key', 'sql-syntax-recovery', 'sql-mixed-error-crud')


def execute(command, timeout):
    try:
        return subprocess.run(command, cwd=ROOT, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, timeout=timeout).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sql", action="store_true")
    sql = parser.parse_args().sql
    features = ["--features", "sql" if sql else "io-fault"]
    if not execute(["cargo", "build", "--locked", "-p", "alopex-functional",
                    *features, "--bin", "alopex-functional-public", "--target-dir",
                    str(target_directory())], 600):
        print(json.dumps({"status": "failed", "stage": "build"}))
        return 1
    binary = target_directory() / "debug" / (
        "alopex-functional-public.exe" if os.name == "nt" else "alopex-functional-public")
    expected = CASES + SQL_CASES if sql else FAULT_CASES + CASES
    if not execute([str(binary), "--check-cases", *expected], 30):
        print(json.dumps({"status": "failed", "stage": "inventory"}))
        return 1
    passed = True
    for case in SQL_CASES if sql else FAULT_CASES + CASES:
        success = execute([str(binary), case], 30)
        print(json.dumps({"case": case, "status": "passed" if success else "failed"}))
        passed &= success
    return 0 if passed else 1


def target_directory():
    return (ROOT / os.environ.get("CARGO_TARGET_DIR", "target")).resolve()


if __name__ == "__main__":
    sys.exit(main())
