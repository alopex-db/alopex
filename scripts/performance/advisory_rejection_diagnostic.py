"""Separate durable public records from optional runtime diagnostics."""
import hashlib
import json
from pathlib import Path
from advisory_public_evidence import measurement, record, load, keys, pattern, number, validate_comparison
from alopex_py_metrics import METRIC_DEFINITIONS, render_comparison_markdown

PUBLIC_FIELDS = "schema_version commit ref measured_at lock_hash workload_signature metrics".split()


def validate_record(value):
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


STAGES = "setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare".split()


def validate_public(value):
    keys(value, "schema_version record comparison report_sha256 measurement_stages")
    if value['schema_version'] != 1:
        raise ValueError("evidence schema")
    validate_record(value['record'])
    comparison = value['comparison']
    keys(comparison, "schema_version status has_regressions notification_ready notification_metrics advisory_only current_commit workload_signature metrics")
    # Environment identity is deliberately absent from the public contract.
    validate_comparison(dict(comparison, environment_fingerprint=None),
                        dict(value['record'], environment={'fingerprint': None}))
    pattern(value['report_sha256'], r"[0-9a-f]{64}")
    keys(value['measurement_stages'], " ".join(STAGES))
    if not set(value['measurement_stages'].values()) <= {'success', 'failure', 'cancelled', 'skipped'}:
        raise ValueError("stage contract")


def audit_evidence(value):
    validate_public(value)
    for name, metric in value['record']['metrics'].items():
        if value['comparison']['metrics'][name]['current'] != metric['value']:
            raise ValueError('comparison current-value mismatch')
    expected = hashlib.sha256(render_comparison_markdown(value['comparison']).encode()).hexdigest()
    if value['report_sha256'] != expected:
        raise ValueError("report digest mismatch")
    if any(result != 'success' for result in value['measurement_stages'].values()):
        raise ValueError("measurement incomplete")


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
            if value['record']['commit'] != match.group(1):
                raise ValueError("public-history commit mismatch")


def diagnose(root, public_output, debug_output=None):
    root, public_output = map(Path, (root, public_output))
    debug_output = Path(debug_output) if debug_output is not None else None
    if debug_output is not None and public_output.resolve() == debug_output.resolve():
        raise ValueError("output paths must differ")
    public_output.unlink(missing_ok=True)
    debug = {"schema_version": 1, "reason": "evidence_schema_invalid", "public_record_emitted": False}
    try:
        current = load(root / "current.json")
        record(current)
        comparison = load(root / 'comparison.json')
        validate_comparison(comparison, current)
        status = load(root / 'measurement-status.json')
        public = {
            'schema_version': 1,
            'record': {name: current[name] for name in PUBLIC_FIELDS},
            'comparison': {name: value for name, value in comparison.items() if name != 'environment_fingerprint'},
            'report_sha256': hashlib.sha256((root / 'report.md').read_bytes()).hexdigest(),
            'measurement_stages': status['stages'],
        }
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
    if debug_output is not None:
        try:
            debug_output.parent.mkdir(parents=True, exist_ok=True)
            debug_output.write_text(json.dumps(debug, sort_keys=True, indent=2) + "\n")
        except OSError:
            pass  # Debug storage is never an acceptance requirement.
    return debug


if __name__ == "__main__":
    import sys
    if sys.argv[1] == "audit-public-tree":
        audit_public_tree(sys.argv[2])
    elif sys.argv[1] == "audit-evidence":
        audit_evidence(load(Path(sys.argv[2])))
    elif sys.argv[1] == "validate-public":
        value = load(Path(sys.argv[2]))
        validate_public(value)
        if value["record"]["commit"] != sys.argv[3]:
            raise ValueError("source commit mismatch")
    else:
        diagnose(*sys.argv[1:4])
