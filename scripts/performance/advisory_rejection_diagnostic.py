"""Separate durable public records from short-lived sanitized diagnostics."""
import json
from pathlib import Path
from advisory_public_evidence import measurement, record, load, keys, pattern, number
from alopex_py_metrics import METRIC_DEFINITIONS, render_comparison_markdown

PUBLIC_FIELDS = "schema_version commit ref measured_at lock_hash workload_signature metrics".split()


def validate_public(value):
    keys(value, " ".join(PUBLIC_FIELDS))
    if value["schema_version"] != 1:
        raise ValueError("public schema")
    pattern(value["commit"], r"[0-9a-f]{40}")
    pattern(value["ref"], r"refs/(heads|tags)/[A-Za-z0-9._/-]+")
    pattern(value["measured_at"], r"[0-9T:.+Z-]+")
    for name in ("lock_hash", "workload_signature"):
        pattern(value[name], r"[0-9a-f]{64}")
    keys(value["metrics"], " ".join(METRIC_DEFINITIONS))
    for name, metric in value["metrics"].items():
        keys(metric, "value unit direction")
        number(metric["value"])
        if {k: metric[k] for k in ("unit", "direction")} != METRIC_DEFINITIONS[name]:
            raise ValueError("metric contract")


def audit_public_tree(root):
    import re
    root = Path(root)
    for path in root.rglob('*'):
        relative = path.relative_to(root)
        if relative.parts[0] == '.git':
            continue
        if path.is_symlink():
            raise ValueError("public history symlink")
        if path.is_file():
            match = re.fullmatch(r"records/([0-9a-f]{40})/[1-9][0-9]*-[1-9][0-9]*\.json", relative.as_posix())
            if not match:
                raise ValueError("unexpected public-history path")
            value = load(path)
            validate_public(value)
            if value['commit'] != match.group(1):
                raise ValueError("public-history commit mismatch")


def diagnose(root, public_output, debug_output):
    root, public_output, debug_output = map(Path, (root, public_output, debug_output))
    if public_output.resolve() == debug_output.resolve():
        raise ValueError("output paths must differ")
    public_output.unlink(missing_ok=True)
    debug = {"schema_version": 1, "reason": "evidence_schema_invalid", "public_record_emitted": False}
    try:
        current = load(root / "current.json")
        record(current)
        public = {name: current[name] for name in PUBLIC_FIELDS}
        validate_public(public)
    except (ValueError, KeyError, TypeError, OSError):
        pass
    else:
        public_output.parent.mkdir(parents=True, exist_ok=True)
        public_output.write_text(json.dumps(public, sort_keys=True, indent=2) + "\n")
        debug["public_record_emitted"] = True
    try:
        measurement(root)
    except (ValueError, KeyError, TypeError, OSError):
        try:
            comparison = load(root / "comparison.json")
            if (root / "report.md").read_text() != render_comparison_markdown(comparison):
                debug["reason"] = "report_markdown_mismatch"
        except (ValueError, KeyError, TypeError, OSError):
            pass
    else:
        debug["reason"] = "ok"
    debug_output.parent.mkdir(parents=True, exist_ok=True)
    debug_output.write_text(json.dumps(debug, sort_keys=True, indent=2) + "\n")
    return debug


if __name__ == "__main__":
    import sys
    if sys.argv[1] == "audit-public-tree":
        audit_public_tree(sys.argv[2])
    elif sys.argv[1] == "validate-public":
        value = load(Path(sys.argv[2]))
        validate_public(value)
        if value["commit"] != sys.argv[3]:
            raise ValueError("source commit mismatch")
    else:
        diagnose(*sys.argv[1:4])
