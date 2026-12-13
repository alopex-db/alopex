"""Export a minimal public measurement record; debug output is optional."""
import json
from pathlib import Path

from advisory_public_evidence import keys, load, number, pattern
from alopex_py_metrics import METRIC_DEFINITIONS, render_comparison_markdown


def validate_public(value):
    keys(value, "schema_version commit measured_at metrics")
    if value["schema_version"] != 1:
        raise ValueError("public schema")
    pattern(value["commit"], r"[0-9a-f]{40}")
    pattern(value["measured_at"], r"[0-9T:.+Z-]+")
    keys(value["metrics"], " ".join(METRIC_DEFINITIONS))
    for metric in value["metrics"].values():
        number(metric)


def diagnose(root, public_output, debug_output=None):
    """Project public values without copying private metadata or diagnostics."""
    root, public_output = Path(root), Path(public_output)
    debug_output = Path(debug_output) if debug_output is not None else None
    if debug_output is not None and public_output.resolve() == debug_output.resolve():
        raise ValueError("output paths must differ")
    public_output.unlink(missing_ok=True)
    debug = {"schema_version": 1, "reason": "public_record_invalid", "public_record_emitted": False}
    try:
        current = load(root / "current.json")
        metrics = {}
        for name, definition in METRIC_DEFINITIONS.items():
            source = current["metrics"][name]
            if source["unit"] != definition["unit"]:
                raise ValueError("metric unit mismatch")
            metrics[name] = source["value"]
        public = {"schema_version": 1, "commit": current["commit"],
                  "measured_at": current["measured_at"], "metrics": metrics}
        validate_public(public)
    except (ValueError, KeyError, TypeError, OSError):
        pass
    else:
        public_output.parent.mkdir(parents=True, exist_ok=True)
        public_output.write_text(json.dumps(public, sort_keys=True, indent=2) + "\n")
        debug.update(reason="ok", public_record_emitted=True)
    if debug_output is not None:
        # This inspection informs debugging only, never public acceptance.
        try:
            comparison = load(root / "comparison.json")
            if (root / "report.md").read_text() != render_comparison_markdown(comparison):
                debug["reason"] = "report_markdown_mismatch"
        except (ValueError, KeyError, TypeError, OSError):
            pass
        try:
            debug_output.parent.mkdir(parents=True, exist_ok=True)
            debug_output.write_text(json.dumps(debug, sort_keys=True, indent=2) + "\n")
        except OSError:
            pass
    return debug


if __name__ == "__main__":
    import sys
    if sys.argv[1] == "validate-public":
        value = load(Path(sys.argv[2]))
        validate_public(value)
        if value["commit"] != sys.argv[3]:
            raise ValueError("source commit mismatch")
    else:
        diagnose(*sys.argv[1:4])
