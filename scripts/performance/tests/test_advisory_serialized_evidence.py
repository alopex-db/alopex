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


def test_only_minimal_public_values_are_exported(tmp_path):
    from advisory_rejection_diagnostic import validate_public
    source = produce(tmp_path)
    original = json.loads((source / 'current.json').read_text())
    original['environment']['host'] = 'PRIVATE_SENTINEL'
    original['diagnostic'] = 'PRIVATE_SENTINEL'
    (source / 'current.json').write_text(json.dumps(original))
    # None of these inputs belong to the public-record acceptance decision.
    for name in ('comparison.json', 'report.md', 'measurement-status.json'):
        (source / name).unlink()
    exported, debug = tmp_path / 'public.json', tmp_path / 'debug.json'
    diagnose(source, exported, debug)
    value = json.loads(exported.read_text())
    validate_public(value)
    assert set(value) == {'schema_version', 'commit', 'measured_at', 'metrics'}
    assert value['metrics'] == {name: metric['value'] for name, metric in original['metrics'].items()}
    assert 'PRIVATE_SENTINEL' not in exported.read_text()
    assert 'PRIVATE_SENTINEL' not in debug.read_text()
    assert 'metrics' not in json.loads(debug.read_text())


@pytest.mark.parametrize('field', ['environment', 'reason', 'comparison', 'report_sha256', 'measurement_stages'])
def test_public_contract_rejects_extra_fields(tmp_path, field):
    from advisory_rejection_diagnostic import validate_public
    source = produce(tmp_path)
    exported = tmp_path / 'public.json'
    diagnose(source, exported)
    value = json.loads(exported.read_text())
    value[field] = 'PRIVATE_SENTINEL'
    with pytest.raises(ValueError):
        validate_public(value)


@pytest.mark.parametrize('mutation', ['sentinel', 'nonfinite', 'wrong_unit'])
def test_invalid_public_metric_is_never_written(tmp_path, mutation):
    source = produce(tmp_path)
    current = json.loads((source / 'current.json').read_text())
    metric = current['metrics']['scan_overhead_ms']
    if mutation == 'sentinel':
        metric['value'] = 'PRIVATE_SENTINEL'
    elif mutation == 'nonfinite':
        metric['value'] = float('nan')
    else:
        metric['unit'] = 'seconds'
    (source / 'current.json').write_text(json.dumps(current))
    exported = tmp_path / 'public.json'
    exported.write_text('stale')
    diagnose(source, exported, tmp_path / 'debug.json')
    assert not exported.exists()


def test_debug_presence_contents_and_storage_cannot_change_acceptance(tmp_path):
    from advisory_rejection_diagnostic import validate_public
    source = produce(tmp_path)
    exported = tmp_path / 'public.json'
    debug = tmp_path / 'debug.json'
    diagnose(source, exported)
    expected = exported.read_bytes()
    diagnose(source, exported, debug)
    assert exported.read_bytes() == expected
    debug.write_text('PRIVATE_SENTINEL')
    validate_public(json.loads(exported.read_text()))
    debug.unlink()
    validate_public(json.loads(exported.read_text()))
    blocked = tmp_path / 'not-a-directory'
    blocked.write_text('file')
    diagnose(source, exported, blocked / 'debug.json')
    assert exported.read_bytes() == expected
    with pytest.raises(ValueError):
        diagnose(source, exported, exported)


def test_receiver_rejects_debug_and_unexpected_source(tmp_path):
    import subprocess
    source = produce(tmp_path)
    exported, debug = tmp_path / 'public.json', tmp_path / 'debug.json'
    diagnose(source, exported, debug)
    command = [sys.executable, str(MODULE_DIR / 'advisory_rejection_diagnostic.py'), 'validate-public']
    assert subprocess.run(command + [str(exported), 'a' * 40], capture_output=True).returncode == 0
    assert subprocess.run(command + [str(debug), 'a' * 40], capture_output=True).returncode != 0
    assert subprocess.run(command + [str(exported), 'b' * 40], capture_output=True).returncode != 0


def test_committed_record_is_sufficient_and_transfer_corruption_is_detected(tmp_path):
    import shutil
    import subprocess
    from advisory_rejection_diagnostic import validate_public
    source = produce(tmp_path)
    exported, debug = tmp_path / 'public.json', tmp_path / 'debug.json'
    diagnose(source, exported, debug)
    repository = tmp_path / 'history'
    repository.mkdir()
    def git(*args):
        return subprocess.check_output(['git', '-C', str(repository), *args])
    git('init', '-q')
    git('config', 'user.name', 'test')
    git('config', 'user.email', 'test@example.invalid')
    relative = 'records/' + 'a' * 40 + '/1-1.json'
    destination = repository / relative
    destination.parent.mkdir(parents=True)
    destination.write_bytes(exported.read_bytes())
    git('add', '--', relative)
    git('commit', '-qm', 'record')
    assert git('ls-tree', '-r', '--name-only', 'HEAD').decode().splitlines() == [relative]
    committed = git('show', 'HEAD:' + relative)
    assert committed == exported.read_bytes()
    exported.write_bytes(committed.replace(b'0.1', b'9.1'))
    assert committed != exported.read_bytes()
    shutil.rmtree(source)
    exported.unlink()
    debug.unlink()
    validate_public(json.loads(committed))
    assert 'PRIVATE_SENTINEL' not in committed.decode()


def test_writer_uses_only_the_target_git_record(tmp_path):
    source = (MODULE_DIR.parents[1] / '.github/workflows/alopex-py-advisory.yml').read_text()
    writer = source.split('  persist-public-record:', 1)[1]
    assert 'advisory-debug' not in writer and 'diagnostic.json' not in writer
    assert 'git show "refs/remotes/origin/advisory-public-records:$destination"' in writer
    assert 'validate-public "$RUNNER_TEMP/public-evidence-from-git.json" "$GITHUB_SHA"' in writer
    assert 'cmp public-transfer/public-record.json "$RUNNER_TEMP/public-evidence-from-git.json"' in writer
    assert 'git -C "$RECORD_DIR" add -- "$destination"' in writer
    assert 'audit-public-tree' not in writer
    assert 'retention-days: 7' not in source and 'name: advisory-debug-' not in source
