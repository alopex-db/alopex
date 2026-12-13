import json
import sys
from pathlib import Path

import pytest

MODULE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(MODULE_DIR))
from alopex_py_metrics import main, render_comparison_markdown
from advisory_public_evidence import measurement
from advisory_rejection_diagnostic import diagnose
from test_alopex_py_metrics import benchmark_payload, write_junit


def produce(root):
    private = root / 'input'
    public = root / 'public'
    private.mkdir()
    public.mkdir()
    (private / 'benchmark.json').write_text(json.dumps(benchmark_payload()))
    write_junit(private / 'junit.xml')
    (private / 'history.json').write_text('{"schema_version":1,"records":[]}')
    main(['collect', '--public-record', '--benchmark-json', str(private / 'benchmark.json'),
          '--junit-xml', str(private / 'junit.xml'), '--output', str(public / 'current.json'),
          '--commit', 'a' * 40, '--ref', 'refs/heads/main',
          '--profile', 'gha-ubuntu-24.04-x64-single-core-v1',
          '--lock-file', str(private / 'history.json'), '--workload-file', str(private / 'benchmark.json')])
    main(['evaluate', '--current', str(public / 'current.json'), '--history', str(private / 'history.json'),
          '--output-json', str(public / 'comparison.json'), '--output-markdown', str(public / 'report.md')])
    status = {'status':'measured','reason':'ok','stages':dict.fromkeys(
        'setup_python setup_rust prepare_python install_dependencies build_nim build_extension history benchmark normalize compare'.split(), 'success')}
    (public / 'measurement-status.json').write_text(json.dumps(status))
    return public


def test_real_cli_serialization_roundtrip(tmp_path):
    public = produce(tmp_path)
    measurement(public)
    comparison = json.loads((public / 'comparison.json').read_text())
    comparison['metrics'] = dict(reversed(list(comparison['metrics'].items())))
    assert render_comparison_markdown(comparison) == (public / 'report.md').read_text()


def test_rejection_preserves_validated_record_and_fixed_reason(tmp_path):
    public = produce(tmp_path)
    (public / 'report.md').write_text('injected corruption')
    with pytest.raises(ValueError):
        measurement(public)
    result = diagnose(public, tmp_path / 'diagnostic.json')
    assert result['reason'] == 'report_markdown_mismatch'
    assert result['public_record'] == json.loads((public / 'current.json').read_text())


def test_unsafe_record_never_enters_rejection_artifact(tmp_path):
    public = produce(tmp_path)
    current = json.loads((public / 'current.json').read_text())
    current['environment']['host'] = 'PRIVATE_SENTINEL'
    (public / 'current.json').write_text(json.dumps(current))
    output = tmp_path / 'diagnostic.json'
    result = diagnose(public, output)
    assert 'public_record' not in result
    assert 'PRIVATE_SENTINEL' not in output.read_text()


def test_failure_evidence_wiring_rejects_raw_upload_and_missing_failure_condition():
    source = (MODULE_DIR.parents[1] / '.github/workflows/alopex-py-advisory.yml').read_text()

    def verify(text):
        start = text.index('      - name: Preserve allowlisted advisory rejection evidence')
        end = text.index('          retention-days: 7', start)
        block = text[start:end]
        assert block.count("if: always() && steps.public_audit.outcome == 'failure'") == 2
        assert 'advisory_rejection_diagnostic.py performance-artifacts' in block
        assert 'path: ${{ runner.temp }}/advisory-rejection.json' in block
        assert 'path: performance-artifacts' not in block

    verify(source)
    with pytest.raises(AssertionError):
        verify(source.replace('path: ${{ runner.temp }}/advisory-rejection.json', 'path: performance-artifacts'))
    with pytest.raises(AssertionError):
        verify(source.replace("if: always() && steps.public_audit.outcome == 'failure'", "if: success()", 1))
