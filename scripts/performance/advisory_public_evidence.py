#!/usr/bin/env python3
"""Fail closed before exposing Python advisory evidence."""
import json
import math
import re
import sys
from pathlib import Path

from alopex_py_metrics import (METRIC_DEFINITIONS, render_comparison_markdown,
    render_release_markdown, render_missing_release_markdown, render_history_markdown, validate_release_tag)


def require(condition):
    if not condition:
        raise ValueError("public advisory evidence contract rejected")


def keys(value, expected):
    require(isinstance(value, dict) and set(value) == set(expected.split()))


def pattern(value, regex):
    require(isinstance(value, str) and re.fullmatch(regex, value) is not None)


def number(value):
    require(type(value) in (int, float) and math.isfinite(value))


def record(value):
    keys(value, "schema_version commit ref measured_at profile environment dependencies lock_hash workload_signature metrics")
    require(value["schema_version"] == 1)
    pattern(value["commit"], r"[0-9a-f]{40}")
    pattern(value["ref"], r"refs/(heads|tags)/[A-Za-z0-9._/-]+")
    pattern(value["measured_at"], r"[0-9T:.+Z-]+")
    require(value["profile"] == "gha-ubuntu-24.04-x64-single-core-v1")
    keys(value["environment"], "fingerprint")
    pattern(value["environment"]["fingerprint"], r"[0-9a-f]{16}")
    for name in ("lock_hash", "workload_signature"):
        pattern(value[name], r"[0-9a-f]{64}")
    require(isinstance(value["dependencies"], dict))
    require(set(value["dependencies"]) <= {"python", "alopex", "maturin", "numpy", "polars", "pytest", "pytest-benchmark", "pip"})
    for version in value["dependencies"].values():
        pattern(version, r"[0-9][0-9A-Za-z.+-]{0,63}")
    keys(value["metrics"], " ".join(METRIC_DEFINITIONS))
    for name, metric in value["metrics"].items():
        keys(metric, "value unit direction")
        number(metric["value"])
        require({k: metric[k] for k in ("unit", "direction")} == METRIC_DEFINITIONS[name])


def load(path):
    require(path.is_file() and not path.is_symlink())
    return json.loads(path.read_text())


def history(path):
    value = load(path)
    keys(value, "schema_version records")
    require(value["schema_version"] == 1 and isinstance(value["records"], list))
    for item in value["records"]:
        record(item)


def validate_comparison(comparison, current):
    keys(comparison, "schema_version status has_regressions notification_ready notification_metrics advisory_only current_commit environment_fingerprint workload_signature metrics")
    require(comparison["schema_version"] == 1 and comparison["advisory_only"] is True)
    require(comparison["status"] in {"regression", "stable", "insufficient_history"})
    require(type(comparison["has_regressions"]) is bool and type(comparison["notification_ready"]) is bool)
    require(isinstance(comparison["notification_metrics"], list) and set(comparison["notification_metrics"]) <= set(METRIC_DEFINITIONS))
    require(comparison["current_commit"] == current["commit"] and comparison["environment_fingerprint"] == current["environment"]["fingerprint"] and comparison["workload_signature"] == current["workload_signature"])
    keys(comparison["metrics"], " ".join(METRIC_DEFINITIONS))
    base = "current unit direction sample_count minimum_samples robust_z_threshold status"
    extra = " baseline_median baseline_mad baseline_min baseline_max robust_z method"
    for name, metric in comparison["metrics"].items():
        keys(metric, base if metric.get("status") == "insufficient_history" else base + extra)
        require(metric["status"] in {"insufficient_history", "stable", "regression"})
        require(metric["unit"] == METRIC_DEFINITIONS[name]["unit"] and metric["direction"] == "lower_is_better")
        for key, value in metric.items():
            if key not in {"unit", "direction", "status", "method"} and value is not None:
                number(value)
        if "method" in metric:
            require(metric["method"] in {"median_mad", "median_zero_mad"})


def project_record(original):
    fields = "schema_version commit ref measured_at profile lock_hash workload_signature metrics".split()
    allowed_dependencies = {"python", "alopex", "maturin", "numpy", "polars", "pytest", "pytest-benchmark", "pip"}
    item = {name: original[name] for name in fields}
    item["environment"] = {"fingerprint": original["environment"]["fingerprint"]}
    item["dependencies"] = {name: version for name, version in original["dependencies"].items() if name in allowed_dependencies}
    record(item)
    return item


def project_tree(root):
    require(root.is_dir() and not root.is_symlink())
    require({p.name for p in root.iterdir()} <= {".git", "history.json", "index.md", "releases"})
    require(all(not p.is_symlink() for p in root.iterdir()))
    if (root / "releases").exists():
        require(all(p.is_file() and not p.is_symlink() and p.suffix in {".md", ".json"} for p in (root / "releases").iterdir()))
        require({p.stem for p in (root / "releases").glob("*.md")} <= {p.stem for p in (root / "releases").glob("*.json")})
    path = root / "history.json"
    # Write a new branch-tip projection without rewriting any Git history.
    if not path.exists():
        path.write_text(json.dumps({"schema_version": 1, "records": []}) + "\n")
    if path.exists():
        project_history(path, path)
        (root / "index.md").write_text(render_history_markdown(load(path)))
    releases = root / "releases"
    if not releases.exists():
        return
    for path in releases.glob("*.json"):
        tag = validate_release_tag(path.stem)
        payload = load(path)
        if "record" in payload:
            keys(payload, "record comparison")
            payload["record"] = project_record(payload["record"])
            validate_comparison(payload["comparison"], payload["record"])
            markdown = render_release_markdown(payload["record"], payload["comparison"], tag)
        else:
            keys(payload, "schema_version tag commit status reason advisory_only")
            require(payload["schema_version"] == 1 and payload["advisory_only"] is True)
            require(payload["tag"] == tag and payload["status"] == "not_measured")
            pattern(payload["commit"], r"[0-9a-f]{40}")
            # Older arbitrary failure text is represented by a fixed public code.
            public_reasons = {"artifact_unavailable", "measurement_status_invalid", "comparison_invalid", "record_failed", "historical_measurement_unavailable"}
            stages = "setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare".split()
            public_reasons.update(f"{stage}_{outcome}" for stage in stages for outcome in ("failure", "skipped", "cancelled"))
            if payload["reason"] not in public_reasons:
                payload["reason"] = "historical_measurement_unavailable"
            markdown = render_missing_release_markdown(tag=tag, commit=payload["commit"], reason=payload["reason"])
        path.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n")
        path.with_suffix(".md").write_text(markdown)


def project_history(source, target):
    value = load(source)
    keys(value, "schema_version records")
    require(value["schema_version"] == 1 and isinstance(value["records"], list))
    projected = [project_record(original) for original in value["records"]]
    target.write_text(json.dumps({"schema_version": 1, "records": projected}, sort_keys=True, indent=2) + "\n")


def measurement(root):
    require(root.is_dir() and not root.is_symlink())
    allowed = {"current.json", "comparison.json", "report.md", "measurement-status.json"}
    require({p.name for p in root.iterdir()} <= allowed)
    require(all(p.is_file() and not p.is_symlink() for p in root.iterdir()))
    require((root / "report.md").exists() == (root / "comparison.json").exists())
    status = load(root / "measurement-status.json")
    keys(status, "status reason stages")
    stages = "setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare".split()
    keys(status["stages"], " ".join(stages))
    outcomes = {"success", "failure", "cancelled", "skipped"}
    require(set(status["stages"].values()) <= outcomes)
    failed = next((k for k in stages if status["stages"][k] != "success"), None)
    require(status["status"] == ("not_measured" if failed else "measured"))
    require(status["reason"] == (f"{failed}_{status['stages'][failed]}" if failed else "ok"))
    if (root / "current.json").exists():
        record(load(root / "current.json"))
    if (root / "comparison.json").exists():
        comparison = load(root / "comparison.json")
        validate_comparison(comparison, load(root / "current.json"))
        require((root / "report.md").read_text() == render_comparison_markdown(comparison))
    if status["status"] == "measured":
        require({p.name for p in root.iterdir()} == allowed)


if __name__ == "__main__":
    try:
        if sys.argv[1] == "project-tree":
            project_tree(Path(sys.argv[2]))
        elif sys.argv[1] == "project-history":
            project_history(Path(sys.argv[2]), Path(sys.argv[3]))
        else:
            {"history": history, "measurement": measurement}[sys.argv[1]](Path(sys.argv[2]))
    except (ValueError, KeyError, TypeError, OSError, IndexError):
        print("public advisory evidence rejected", file=sys.stderr)
        sys.exit(1)
