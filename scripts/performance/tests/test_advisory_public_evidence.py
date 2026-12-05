import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from advisory_public_evidence import history, measurement, project_history, record
from alopex_py_metrics import build_record, evaluate, render_comparison_markdown
from test_alopex_py_metrics import benchmark_payload


def public_record():
    return build_record(
        benchmark_payload(cpu="PRIVATE_CPU"), commit="a" * 40,
        ref="refs/heads/main", profile="gha-ubuntu-24.04-x64-single-core-v1",
        measured_at="2026-12-04T00:00:00Z", dependency_versions={"python": "3.11.11"},
        lock_hash="b" * 64, workload_signature="c" * 64, public_record=True,
    )


def test_public_record_omits_machine_details_at_construction():
    current = public_record()
    record(current)
    assert "PRIVATE_CPU" not in json.dumps(current)
    assert set(current["environment"]) == {"fingerprint"}


@pytest.mark.parametrize("unexpected", ["cpu", "kernel", "host"])
def test_public_record_rejects_diagnostic_fields(unexpected):
    current = public_record()
    current["environment"][unexpected] = "PRIVATE"
    with pytest.raises(ValueError):
        record(current)


def test_historical_projection_retains_series_and_is_idempotent(tmp_path):
    original = public_record()
    original["environment"]["cpu"] = "PRIVATE"
    source, target, repeated = (tmp_path / name for name in ("old", "public", "repeated"))
    source.write_text(json.dumps({"schema_version": 1, "records": [original]}))
    project_history(source, target)
    history(target)
    project_history(target, repeated)
    assert target.read_bytes() == repeated.read_bytes()
    assert json.loads(target.read_text())["records"] == [public_record()]


def test_public_upload_rejects_unexpected_files_and_changed_report(tmp_path):
    current = public_record()
    comparison = evaluate(current, {"schema_version": 1, "records": []})
    status = {"status": "measured", "reason": "ok", "stages": {
        name: "success" for name in "setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare".split()
    }}
    for name, payload in (("current.json", current), ("comparison.json", comparison), ("measurement-status.json", status)):
        (tmp_path / name).write_text(json.dumps(payload))
    report = tmp_path / "report.md"
    report.write_text(render_comparison_markdown(comparison))
    measurement(tmp_path)
    diagnostic = tmp_path / "diagnostic.json"
    diagnostic.write_text("PRIVATE")
    with pytest.raises(ValueError):
        measurement(tmp_path)
    diagnostic.unlink()
    report.write_text("PRIVATE")
    with pytest.raises(ValueError):
        measurement(tmp_path)


def test_public_fingerprint_and_comparison_match_private_record():
    arguments = dict(commit="a" * 40, ref="refs/heads/main",
        profile="gha-ubuntu-24.04-x64-single-core-v1", measured_at="2026-12-04T00:00:00Z",
        dependency_versions={"python": "3.11.11"}, lock_hash="b" * 64, workload_signature="c" * 64)
    internal = build_record(benchmark_payload(cpu="PRIVATE_CPU"), **arguments)
    public = build_record(benchmark_payload(cpu="PRIVATE_CPU"), public_record=True, **arguments)
    assert internal["environment"]["fingerprint"] == public["environment"]["fingerprint"]
    empty = {"schema_version": 1, "records": []}
    assert evaluate(internal, empty) == evaluate(public, empty)


def test_failed_measurement_rejects_orphan_report(tmp_path):
    stages = {name: "skipped" for name in "setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare".split()}
    status = {"status": "not_measured", "reason": "setup_python_skipped", "stages": stages}
    (tmp_path / "measurement-status.json").write_text(json.dumps(status))
    measurement(tmp_path)
    (tmp_path / "report.md").write_text("PRIVATE")
    with pytest.raises(ValueError):
        measurement(tmp_path)


def test_empty_history_initialization_and_cli_replay(tmp_path):
    import subprocess
    from advisory_public_evidence import project_tree
    from test_alopex_py_metrics import write_junit

    branch = tmp_path / "history-branch"
    branch.mkdir()
    project_tree(branch)
    assert json.loads((branch / "history.json").read_text())["records"] == []
    assert (branch / "index.md").is_file()
    benchmark = tmp_path / "benchmark.json"
    benchmark.write_text(json.dumps(benchmark_payload(cpu="PRIVATE_CPU")))
    junit = tmp_path / "junit.xml"
    write_junit(junit)
    lock = tmp_path / "Cargo.lock"
    lock.write_text("version = 4\n")
    script = Path(__file__).resolve().parents[1] / "alopex_py_metrics.py"
    current = tmp_path / "current.json"
    subprocess.run([
        sys.executable, "-B", str(script), "collect", "--public-record",
        "--benchmark-json", str(benchmark), "--junit-xml", str(junit),
        "--commit", "a" * 40, "--ref", "refs/heads/main",
        "--profile", "gha-ubuntu-24.04-x64-single-core-v1",
        "--lock-file", str(lock), "--workload-file", str(script), "--output", str(current),
    ], check=True)
    record(json.loads(current.read_text()))
    assert "PRIVATE_CPU" not in current.read_text()
    comparison = tmp_path / "comparison.json"
    subprocess.run([
        sys.executable, "-B", str(script), "evaluate", "--current", str(current),
        "--history", str(branch / "history.json"), "--output-json", str(comparison),
        "--output-markdown", str(tmp_path / "report.md"),
    ], check=True)
    command = [sys.executable, "-B", str(script), "record", "--current", str(current),
               "--history", str(branch / "history.json"), "--index", str(branch / "index.md"),
               "--comparison", str(comparison)]
    subprocess.run(command, check=True)
    first = (branch / "history.json").read_bytes()
    subprocess.run(command, check=True)
    assert first == (branch / "history.json").read_bytes()
    history(branch / "history.json")
