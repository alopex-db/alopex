#!/usr/bin/env python3
"""Check formatting and local links in the process documentation allowlist."""

import re
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.ci.classify_change_scope import PROCESS_FILES


DOCS = sorted(path for path in PROCESS_FILES if path.endswith(".md"))
LINK = re.compile(r"(?<!!)\[[^]]+\]\(([^)]+)\)")


def check_document(path):
    errors = []
    data = path.read_text(encoding="utf-8")
    if not data.endswith("\n"):
        errors.append(f"{path}: missing final newline")
    for line_number, line in enumerate(data.splitlines(), 1):
        if line.rstrip() != line:
            errors.append(f"{path}:{line_number}: trailing whitespace")
        for target in LINK.findall(line):
            target = unquote(target.split("#", 1)[0])
            if not target or re.match(r"^[a-z][a-z0-9+.-]*:", target):
                continue
            linked = ROOT / target.lstrip("/") if target.startswith("/") else path.parent / target
            if not linked.exists():
                errors.append(f"{path}:{line_number}: missing link {target}")
    return errors


if __name__ == "__main__":
    errors = [error for document in DOCS for error in check_document(ROOT / document)]
    print("\n".join(errors), file=sys.stderr)
    sys.exit(bool(errors))
