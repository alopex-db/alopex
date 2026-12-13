"""Produce allowlisted rejection evidence without exposing raw input."""
import hashlib
import json
from pathlib import Path
from advisory_public_evidence import measurement, record, load
from alopex_py_metrics import render_comparison_markdown


def diagnose(root, output):
    root, output = Path(root), Path(output)
    evidence = {"schema_version": 1, "reason": "evidence_schema_invalid"}
    try:
        current = load(root / "current.json")
        record(current)
    except (ValueError, KeyError, TypeError, OSError):
        pass
    else:
        evidence["public_record"] = current
        evidence["current_sha256"] = hashlib.sha256((root / "current.json").read_bytes()).hexdigest()
    try:
        measurement(root)
    except (ValueError, KeyError, TypeError, OSError):
        try:
            comparison = load(root / "comparison.json")
            if (root / "report.md").read_text() != render_comparison_markdown(comparison):
                evidence["reason"] = "report_markdown_mismatch"
        except (ValueError, KeyError, TypeError, OSError):
            pass
    else:
        evidence["reason"] = "ok"
    output.write_text(json.dumps(evidence, sort_keys=True, indent=2) + "\n")
    return evidence


if __name__ == "__main__":
    import sys
    diagnose(sys.argv[1], sys.argv[2])
