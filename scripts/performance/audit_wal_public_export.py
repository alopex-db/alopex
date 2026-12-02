"""Validate the entire WAL publication directory immediately before upload."""
from pathlib import Path
import sys

from issue682_hosted_wal_cost import MAX_PUBLIC_BYTES, audit_public_report


def audit_directory(directory: Path) -> None:
    report = directory / "issue682-wal-cost-public.json"
    if directory.is_symlink() or set(directory.iterdir()) != {report}:
        raise ValueError("EXPORT")
    if report.is_symlink() or not report.is_file() or report.stat().st_size > MAX_PUBLIC_BYTES:
        raise ValueError("EXPORT")
    audit_public_report(report.read_bytes())


if __name__ == "__main__":
    try:
        audit_directory(Path(sys.argv[1]))
    except (IndexError, OSError, ValueError):
        sys.exit("WAL_PUBLIC_EXPORT_REJECTED")
