"""Run a private single-trial WAL diagnostic with the installed Alopex package."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import traceback

from issue682_hosted_wal_cost import SHAPES, digest_file, run_child


def inspect_writer(database, row):
    row["overflow_stats"] = database.wal_overflow_stats()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--surface", choices=("kv", "sql"), required=True)
    parser.add_argument("--size", type=int, choices=sorted({size for _, size in SHAPES}), required=True)
    parser.add_argument("--native-sha", required=True)
    parser.add_argument("--child", choices=("write", "verify"))
    args = parser.parse_args()
    if args.child:
        from alopex import _alopex
        actual = digest_file(Path(_alopex.__file__))
        if actual != args.native_sha:
            raise ValueError(f"native SHA-256 mismatch: expected {args.native_sha}, loaded {actual}")
        run_child(args.child, args.directory, args.surface, args.size, args.native_sha,
                  inspect_writer=inspect_writer)
        return 0

    os.umask(0o077)
    args.directory.mkdir(mode=0o700)
    fixture = args.directory / "fixture"
    fixture.mkdir()
    with (args.directory / "trials.jsonl").open("x") as trials:
        for phase in ("write", "verify", "verify"):
            try:
                result = subprocess.run(
                    [sys.executable, "-B", __file__, "--child", phase, "--directory", str(fixture),
                     "--surface", args.surface, "--size", str(args.size), "--native-sha", args.native_sha],
                    capture_output=True, text=True, timeout=120,
                )
            except (OSError, subprocess.TimeoutExpired):
                trials.write(json.dumps({"phase": phase, "error": traceback.format_exc()}) + "\n")
                return 1
            trials.write(json.dumps({"phase": phase, "returncode": result.returncode,
                                     "stdout": result.stdout, "stderr": result.stderr}) + "\n")
            trials.flush()
            if result.returncode:
                return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
