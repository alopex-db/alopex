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
    result = diagnose(public, tmp_path / 'export/public-record.json', tmp_path / 'debug/diagnostic.json')
    assert result['reason'] == 'report_markdown_mismatch'
    exported = json.loads((tmp_path / 'export/public-record.json').read_text())
    assert 'reason' not in exported and 'environment' not in exported['record']
    assert 'profile' not in exported['record'] and 'dependencies' not in exported['record']
    assert exported['record']['metrics'] == json.loads((public / 'current.json').read_text())['metrics']
    assert 'metrics' not in json.loads((tmp_path / 'debug/diagnostic.json').read_text())


def test_unsafe_record_never_enters_rejection_artifact(tmp_path):
    public = produce(tmp_path)
    current = json.loads((public / 'current.json').read_text())
    current['environment']['host'] = 'PRIVATE_SENTINEL'
    (public / 'current.json').write_text(json.dumps(current))
    output = tmp_path / 'diagnostic.json'
    result = diagnose(public, tmp_path / 'export/public-record.json', output)
    assert not (tmp_path / 'export/public-record.json').exists()
    assert 'PRIVATE_SENTINEL' not in output.read_text()



def test_public_export_rejects_debug_and_environment_fields(tmp_path):
    from advisory_rejection_diagnostic import validate_public
    public = produce(tmp_path)
    exported = tmp_path / 'export/public-record.json'
    debug = tmp_path / 'debug/diagnostic.json'
    diagnose(public, exported, debug)
    value = json.loads(exported.read_text())
    for field in ('reason', 'environment', 'host', 'profile', 'dependencies'):
        mutated = dict(value, **{field: 'PRIVATE_SENTINEL'})
        with pytest.raises(ValueError):
            validate_public(mutated)
    with pytest.raises(ValueError):
        diagnose(public, exported, exported)


def test_public_git_history_excludes_diagnostics_and_private_sentinel(tmp_path):
    import subprocess
    public = produce(tmp_path)
    export = tmp_path / 'public-export.json'
    debug = tmp_path / 'debug/diagnostic.json'
    diagnose(public, export, debug)
    repository = tmp_path / 'history'
    repository.mkdir()
    def git(*args):
        return subprocess.check_output(['git', '-C', str(repository), *args], text=True)
    git('init', '-q')
    git('config', 'user.name', 'test')
    git('config', 'user.email', 'test@example.invalid')
    destination = repository / 'records' / ('a' * 40) / '1-1.json'
    destination.parent.mkdir(parents=True)
    destination.write_bytes(export.read_bytes())
    git('add', '--', str(destination.relative_to(repository)))
    git('commit', '-qm', 'record')
    paths = git('ls-tree', '-r', '--name-only', 'HEAD').splitlines()
    assert paths == [str(destination.relative_to(repository))]
    stored = git('show', 'HEAD:' + paths[0])
    assert 'PRIVATE_SENTINEL' not in stored
    assert 'reason' not in stored and 'environment' not in stored
    assert debug.exists() and debug not in destination.parents
    from advisory_rejection_diagnostic import audit_evidence
    export.unlink()
    debug.unlink()
    audit_evidence(json.loads(stored))  # Only committed Git bytes remain.
    from advisory_rejection_diagnostic import audit_public_tree
    audit_public_tree(repository)
    (repository / 'diagnostic.json').write_text('PRIVATE_SENTINEL')
    with pytest.raises(ValueError):
        audit_public_tree(repository)


def test_receiver_rejects_debug_file_and_wrong_commit(tmp_path):
    import subprocess
    public = produce(tmp_path)
    exported = tmp_path / 'public-record.json'
    debug = tmp_path / 'diagnostic.json'
    diagnose(public, exported, debug)
    command = [sys.executable, str(MODULE_DIR / 'advisory_rejection_diagnostic.py'), 'validate-public']
    assert subprocess.run(command + [str(exported), 'a' * 40], capture_output=True).returncode == 0
    assert subprocess.run(command + [str(debug), 'a' * 40], capture_output=True).returncode != 0
    assert subprocess.run(command + [str(exported), 'b' * 40], capture_output=True).returncode != 0


def test_workflow_separates_transfer_debug_and_public_writer():
    source = (MODULE_DIR.parents[1] / '.github/workflows/alopex-py-advisory.yml').read_text()

    def verify(text):
        public = text.split('      - name: Transfer public record for durable Git storage', 1)[1].split('      - name:', 1)[0]
        writer = text.split('  persist-public-record:', 1)[1]
        assert 'path: ${{ runner.temp }}/advisory-public/public-record.json' in public
        assert 'retention-days: 7' not in text
        assert 'name: advisory-debug-' not in text
        assert 'advisory-debug' not in writer and 'diagnostic.json' not in writer
        assert 'validate-public public-transfer/public-record.json "$GITHUB_SHA"' in writer
        assert 'audit-public-tree "$RECORD_DIR"' in writer
        assert 'git -C "$RECORD_DIR" add -- "$destination"' in writer

    verify(source)
    with pytest.raises(AssertionError):
        verify(source.replace('path: ${{ runner.temp }}/advisory-public/public-record.json',
                              'path: ${{ runner.temp }}/advisory-debug/diagnostic.json'))
    with pytest.raises(AssertionError):
        verify(source.replace('audit-public-tree "$RECORD_DIR"', 'removed-public-audit'))


def test_git_evidence_audit_ignores_debug_and_rejects_public_corruption(tmp_path):
    from advisory_rejection_diagnostic import audit_evidence
    public = produce(tmp_path)
    exported = tmp_path / 'export.json'
    diagnose(public, exported)
    value = json.loads(exported.read_text())
    audit_evidence(value)
    (tmp_path / 'diagnostic.json').write_text('PRIVATE_SENTINEL')
    audit_evidence(value)
    (tmp_path / 'diagnostic.json').unlink()
    audit_evidence(value)
    mutated = dict(value, report_sha256='0' * 64)
    with pytest.raises(ValueError):
        audit_evidence(mutated)
    mutated = dict(value, measurement_stages=dict(value['measurement_stages'], benchmark='failure'))
    with pytest.raises(ValueError):
        audit_evidence(mutated)


def test_debug_write_failure_cannot_block_public_evidence(tmp_path):
    from advisory_rejection_diagnostic import audit_evidence
    public = produce(tmp_path)
    exported = tmp_path / 'export.json'
    blocked = tmp_path / 'not-a-directory'
    blocked.write_text('file')
    diagnose(public, exported, blocked / 'debug.json')
    audit_evidence(json.loads(exported.read_text()))


def test_public_comparison_must_match_record_values(tmp_path):
    from advisory_rejection_diagnostic import audit_evidence
    public = produce(tmp_path)
    exported = tmp_path / 'export.json'
    diagnose(public, exported)
    value = json.loads(exported.read_text())
    value['comparison']['metrics']['scan_overhead_ms']['current'] += 1
    import hashlib
    value['report_sha256'] = hashlib.sha256(render_comparison_markdown(value['comparison']).encode()).hexdigest()
    with pytest.raises(ValueError):
        audit_evidence(value)
