"""Validate the entire WAL publication directory immediately before upload."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys

from issue682_hosted_wal_cost import MAX_PUBLIC_BYTES, audit_public_report, resolve_pins


def audit_directory(
    directory: Path,
    *,
    expected_pins: dict[str, dict[str, str]] | None = None,
) -> None:
    report = directory / "issue682-wal-cost-public.json"
    if directory.is_symlink() or set(directory.iterdir()) != {report}:
        raise ValueError("EXPORT")
    if report.is_symlink() or not report.is_file() or report.stat().st_size > MAX_PUBLIC_BYTES:
        raise ValueError("EXPORT")
    audit_public_report(report.read_bytes(), expected_pins=expected_pins)


class _AuditArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "WAL_PUBLIC_EXPORT_REJECTED\n")


def main(argv: list[str] | None = None) -> int:
    parser = _AuditArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--candidate-head", action="store_true")
    parser.add_argument("--pins-file", type=Path)
    parser.add_argument("--before-commit")
    parser.add_argument("--before-tree")
    parser.add_argument("--before-lock")
    parser.add_argument("--candidate-commit")
    parser.add_argument("--candidate-tree")
    parser.add_argument("--candidate-lock")
    args = parser.parse_args(argv)
    try:
        has_custom = (
            args.candidate_head
            or args.pins_file is not None
            or any(
                v is not None
                for v in (
                    args.before_commit,
                    args.before_tree,
                    args.before_lock,
                    args.candidate_commit,
                    args.candidate_tree,
                    args.candidate_lock,
                )
            )
        )
        expected_pins = None
        if has_custom:
            workspace = None
            expected_commit = None
            expected_tree = None
            if args.candidate_head:
                workspace_env = os.environ.get("GITHUB_WORKSPACE")
                workspace = (
                    Path(workspace_env).resolve(strict=True)
                    if workspace_env
                    else Path(__file__).resolve().parents[2].resolve(strict=True)
                )
                expected_commit = os.environ.get("EXPECTED_CONTROLLER_SHA")
                expected_tree = os.environ.get("EXPECTED_WAL_COST_SOURCE_TREE")
                if os.environ.get("GITHUB_ACTIONS") == "true" and (
                    expected_commit is None or expected_tree is None
                ):
                    raise ValueError("PREFLIGHT_PINS")
            expected_pins = resolve_pins(
                pins_file=args.pins_file,
                candidate_head=args.candidate_head,
                before_commit=args.before_commit,
                before_tree=args.before_tree,
                before_lock=args.before_lock,
                candidate_commit=args.candidate_commit,
                candidate_tree=args.candidate_tree,
                candidate_lock=args.candidate_lock,
                workspace=workspace,
                expected_commit=expected_commit,
                expected_tree=expected_tree,
            )
        audit_directory(args.directory, expected_pins=expected_pins)
    except (IndexError, OSError, ValueError):
        print("WAL_PUBLIC_EXPORT_REJECTED", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
