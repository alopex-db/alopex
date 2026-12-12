"""Explicit supplied-wheel preparation; candidate-v1 cannot authorize execution.

Preparation contract: release_input is the keyword contract of
release_artifact_input.verify_release_input, including pinned parser_input.
runner owns a fresh runtime and implements run(argv), python and env.
No build command or source-package overlay is used by this path.
"""
import base64
import csv
import io
import json
import hashlib
from pathlib import Path
import zipfile

from release_artifact_input import verify_release_input, UnsupportedProvenance


def verify_installed_distribution(wheel, site):
    """Account for pip metadata while preserving every payload byte."""
    site = Path(site).resolve(strict=True)
    def safe(name):
        parts = name.split('/')
        if name.startswith('/') or any(not p or p in ('.', '..') or ':' in p or '\\' in p for p in parts):
            raise ValueError('unsafe distribution path')
        target = site.joinpath(*parts)
        if any(x.is_symlink() for x in [target, *target.parents]):
            raise ValueError('symlink in distribution')
        return target
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise ValueError('duplicate wheel member')
        payload = {n: archive.read(n) for n in names if not n.endswith('/')}
        for n in names:
            safe(n.rstrip('/'))
        records = [n for n in payload if n.endswith('.dist-info/RECORD')]
        if len(records) != 1:
            raise ValueError('one wheel RECORD required')
        record = records[0]
        info = record.rsplit('/', 1)[0]
        generated = {info + '/' + n for n in ('INSTALLER', 'REQUESTED', 'direct_url.json')}
        for name, data in payload.items():
            if name != record and safe(name).read_bytes() != data:
                raise ValueError('installed distribution differs from wheel')
        rows = {}
        for row in csv.reader(io.StringIO(safe(record).read_text())):
            if len(row) != 3 or row[0] in rows:
                raise ValueError('invalid or duplicate installed RECORD')
            name, digest, size = row
            data = safe(name).read_bytes()
            if name not in payload and name not in generated:
                raise ValueError('untracked installed file')
            if name == record:
                if digest or size:
                    raise ValueError('RECORD must omit own hash')
            elif digest != 'sha256=' + base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip('=') or size != str(len(data)):
                raise ValueError('installed RECORD hash mismatch')
            rows[name] = row
        if not set(payload).issubset(rows):
            raise ValueError('missing installed RECORD entry')
        for name in generated & rows.keys():
            data = safe(name).read_bytes()
            if name.endswith('/INSTALLER') and data != b'pip\n':
                raise ValueError('invalid installer')
            if name.endswith('/REQUESTED') and data:
                raise ValueError('invalid requested marker')
            if name.endswith('/direct_url.json'):
                expected = hashlib.sha256(Path(wheel).read_bytes()).hexdigest()
                url = json.loads(data)
                if url.get('url') != Path(wheel).resolve().as_uri() or url.get('archive_info', {}).get('hashes') != {'sha256': expected}:
                    raise ValueError('invalid direct URL provenance')
        roots = {n.split('/')[0] for n in payload}
        for root in roots:
            for path in safe(root).rglob('*'):
                name = path.relative_to(site).as_posix()
                safe(name)
                if path.is_file() and name not in rows:
                    raise ValueError('untracked distribution file')


def prepare(runner, release_input):
    """Install verified bytes for inspection only; never run ordinary cases."""
    verified = verify_release_input(**release_input)
    parser = release_input['parser_input']
    wheel = Path(parser['wheel_path']).resolve(strict=True)
    expected = parser['wheel_sha256']
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != expected:
        raise ValueError('wheel changed before installation')
    runner.run([runner.python, '-m', 'pip', 'install', '--no-index', '--no-deps',
                '--no-cache-dir', '--no-compile', str(wheel)])
    site = runner.run([runner.python, '-c',
        'import sysconfig;print(sysconfig.get_path("platlib"))'], capture=True).strip()
    verify_installed_distribution(wheel, site)
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != expected:
        raise ValueError('wheel changed during installation')
    return dict(verified, status='NOT_QUALIFIED')


def ordinary(runner, release_input, *, retain_runtime=False):
    """Execute admitted supplied bytes; ordinary success alone never qualifies release.

    producer_request is supplied by the controlled producer invocation (or trusted
    workflow adapter), not extracted from the untrusted receipt. It pins its run,
    platform, source-bound receipt and wheel. This comparison is not issuer auth.
    runtime_wheels is an explicit offline dependency inventory.
    """
    import shutil
    import sys
    import subprocess
    import windows_public_cases as cases
    verified, request, wheels = admit(release_input)
    runtime = runner.work / 'runtime'
    if runtime.exists():
        raise ValueError('fresh runtime required')
    completed = False
    try:
        runner.run([sys.executable, '-m', 'venv', runtime])
        runner.run([runner.python, '-m', 'pip', 'install', '--no-index', '--no-deps',
                    '--no-cache-dir', '--no-compile', *wheels])
        prepare(runner, request)
        env = dict(runner.env)
        env.pop('PYTHONPATH', None)
        env['PYTHONNOUSERSITE'] = '1'
        runner.run([runner.python, '-c',
            'from alopex import _alopex, WalOverflowOptions; '
            'assert not hasattr(_alopex,"_arm_wal_test_fault") and WalOverflowOptions.writes_supported()'], env=env)
        cases.ordinary(runner, env)
        completed = True
        return dict(verified, input_admitted=True, ordinary_completed=True,
                    release_qualified=False, status='NOT_QUALIFIED')
    finally:
        if runtime.exists() and (not retain_runtime or not completed):
            shutil.rmtree(runtime)


def admit(release_input):
    """Verify supplied identities without native commands."""
    import subprocess
    request = dict(release_input)
    controlled = request.pop('producer_request', None)
    dependencies = request.pop('runtime_wheels', None)
    producer = request.get('producer_input')
    if not isinstance(controlled, dict) or not producer or not dependencies:
        raise UnsupportedProvenance('NOT_QUALIFIED: controlled producer request required')
    verified = verify_release_input(**request)
    if subprocess.check_output(['git', '-C', str(request['source_repo']), 'rev-parse', 'HEAD'], text=True).strip() != request['source_sha']:
        raise ValueError('execution source mismatch')
    receipt = json.loads(Path(producer['receipt_path']).read_bytes())
    parser = request['parser_input']
    wheel_name = Path(parser['wheel_path']).name
    if not any(a['name'] == wheel_name and a['sha256'] == parser['wheel_sha256']
               for a in verified['inventory']['artifacts']):
        raise ValueError('candidate wheel binding mismatch')
    expected = dict(owner=receipt['owner'], kind='windows',
                    receipt_sha256=producer['receipt_sha256'],
                    source_sha=request['source_sha'], wheel_sha256=parser['wheel_sha256'])
    if controlled != expected or receipt['kind'] != 'windows':
        raise UnsupportedProvenance('NOT_QUALIFIED: producer request mismatch')
    if not isinstance(dependencies, list) or not 1 <= len(dependencies) <= 256:
        raise ValueError('bounded dependency inventory required')
    wheels = []
    for item in dependencies:
        if not isinstance(item, dict) or set(item) != {'path', 'sha256'}:
            raise ValueError('dependency fields mismatch')
        supplied = Path(item['path'])
        if supplied.is_symlink():
            raise ValueError('symlink dependency')
        path = supplied.resolve(strict=True)
        if path.suffix != '.whl' or path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != item['sha256']:
            raise ValueError('offline dependency digest mismatch')
        if str(path) in wheels:
            raise ValueError('duplicate dependency')
        wheels.append(str(path))
    return verified, request, wheels
