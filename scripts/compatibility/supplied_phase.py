"""Source-bound opt-in full-phase adapter; never emits v3 qualification."""
import hashlib
import json
from pathlib import Path
import re
import zipfile

import release_runtime
from supplied_wheel_driver import load


LEGACY_CASES = (
    "container:legacy-write", "container:upgrade", "container:legacy-reject",
    "container:reopen", "wal:0:legacy-write", "wal:1:current-read",
    "wal:2:upgrade", "wal:3:legacy-reject", "wal:4:reopen", "wal:5:reopen",
)


def audit(result, expected_identity):
    """Validate published bytes against independently admitted identities."""
    if not isinstance(result, dict):
        raise ValueError('supplied compatibility result must be an object')
    expected = __import__('windows_public_evidence').EXPECTED_COUNTS[
        __import__('windows_public_evidence').FULL]
    asset = result.get('ordinary_asset')
    receipt = result.get('compatibility_receipt')
    counts = result.get('counts')
    if (result.get('schema') != 'alopex.windows-overflow-supplied/v1'
            or result.get('release_qualified') is not False
            or result.get('status') != 'NOT_QUALIFIED'
            or not isinstance(asset, dict)
            or result.get('source_sha') != expected_identity.get('source_sha')
            or asset.get('source_sha') != expected_identity.get('source_sha')
            or not re.fullmatch(r'[0-9a-f]{40}', str(asset.get('source_sha')))
            or not re.fullmatch(r'[0-9a-f]{64}', str(asset.get('wheel_sha256')))
            or not isinstance(receipt, dict)
            or set(receipt) != {'schema', 'source_sha', 'legacy_wheel_sha256',
                                'current_wheel_sha256', 'runtime_identities', 'cases'}
            or receipt.get('schema') != 'alopex.supplied-legacy-cases/v1'
            or receipt.get('source_sha') != expected_identity.get('source_sha')
            or receipt.get('legacy_wheel_sha256') != expected_identity.get('legacy_wheel_sha256')
            or receipt.get('current_wheel_sha256') != expected_identity.get('current_wheel_sha256')
            or asset.get('wheel_sha256') != expected_identity.get('current_wheel_sha256')
            or not isinstance(counts, dict)
            or counts.get('legacy_container') != expected['legacy_container']
            or counts.get('legacy_live_wal') != expected['legacy_live_wal']
            or counts.get('legacy_wheel') != 1):
        raise ValueError('supplied compatibility receipt identity mismatch')
    cases = receipt.get('cases')
    runtime_identities = receipt.get('runtime_identities')
    if not isinstance(cases, list) or len(cases) != len(LEGACY_CASES):
        raise ValueError('supplied compatibility case set incomplete')
    if (not isinstance(runtime_identities, dict)
            or set(runtime_identities) != {'container', 'wal'}):
        raise ValueError('supplied runtime identities incomplete')
    if runtime_identities != expected_identity.get('runtime_identities'):
        raise ValueError('supplied runtime sidecar identity mismatch')
    for pair in runtime_identities.values():
        if (not isinstance(pair, dict) or set(pair) != {'legacy_sha256', 'current_sha256'}
                or not all(re.fullmatch(r'[0-9a-f]{64}', str(value)) for value in pair.values())):
            raise ValueError('supplied runtime identity invalid')
    fields = {'case', 'source_sha', 'legacy_wheel_sha256', 'current_wheel_sha256',
              'legacy_runtime_sha256', 'current_runtime_sha256', 'result'}
    if [case.get('case') for case in cases if isinstance(case, dict)] != list(LEGACY_CASES):
        raise ValueError('supplied compatibility cases missing, replaced, or reordered')
    for case in cases:
        group = 'container' if case['case'].startswith('container:') else 'wal'
        pair = runtime_identities[group]
        if (set(case) != fields or case['source_sha'] != receipt['source_sha']
                or case['legacy_wheel_sha256'] != receipt['legacy_wheel_sha256']
                or case['current_wheel_sha256'] != receipt['current_wheel_sha256']
                or case['legacy_runtime_sha256'] != pair['legacy_sha256']
                or case['current_runtime_sha256'] != pair['current_sha256']
                or case['result'] != 'pass'
                or not re.fullmatch(r'[0-9a-f]{64}', str(case['legacy_runtime_sha256']))
                or not re.fullmatch(r'[0-9a-f]{64}', str(case['current_runtime_sha256']))):
            raise ValueError('supplied compatibility case identity mismatch')
    return result


def audit_files(result_path, input_path, producer_path, sidecar_path):
    """The local acceptance consumer; request and runtime sidecar are separate inputs."""
    request = load(input_path)
    request['producer_request'] = load(producer_path)
    verified, admitted, _ = release_runtime.admit(request)
    sidecar = load(sidecar_path)
    expected = dict(source_sha=admitted['source_sha'],
        legacy_wheel_sha256=__import__('windows_overflow_common').OLD_WHEEL_SHA256,
        current_wheel_sha256=admitted['parser_input']['wheel_sha256'],
        runtime_identities=sidecar.get('runtime_identities'))
    if sidecar.get('schema') != 'alopex.supplied-runtime-identities/v1':
        raise ValueError('supplied runtime identity sidecar schema mismatch')
    return audit(load(result_path), expected)


def admit(r, input_path, producer_path):
    request = load(input_path)
    if 'producer_request' in request:
        raise ValueError('independent producer request required')
    request['producer_request'] = load(producer_path)
    verified, _, _ = release_runtime.admit(request)
    binding = dict(request=request, run=[r.env['GITHUB_RUN_ID'], r.env['GITHUB_RUN_ATTEMPT']])
    previous = r.state.get('supplied_binding')
    if previous is not None and previous != binding:
        raise ValueError('supplied phase binding changed')
    if previous is None and r.phase != 'prepare':
        raise ValueError('missing supplied phase binding')
    if 'parser' in r.state.get('completed', []) and r.phase not in ('cleanup', 'publish'):
        with zipfile.ZipFile(request['parser_input']['wheel_path']) as wheel:
            for name in ('alopex_sql_parser.dll', 'CONTRACT_VERSION', 'SHA256SUMS'):
                if (r.parser / name).read_bytes() != wheel.read('alopex/native/' + name):
                    raise ValueError('staged parser changed')
    r.state['supplied_binding'] = binding
    r.state['ordinary_asset'] = dict(source_sha=request['source_sha'],
        wheel_sha256=request['parser_input']['wheel_sha256'],
        parser=verified['parser'])
    return request


def stage_parser(r, request):
    import parser_asset_manifest as parser
    p = request['parser_input']
    manifest = load(p['manifest_path'])
    asset = next(a for a in manifest['assets'] if a['target'] == 'x86_64-pc-windows-msvc')
    archive = Path(p['artifact_dir']) / asset['archive']['filename']
    raw = archive.read_bytes()
    parser.verify_record_archive_bytes(parser.record_from_manifest(manifest, asset), raw)
    members = parser.read_normalized_archive(raw)
    r.parser.mkdir(parents=True, exist_ok=True)
    (r.parser / 'alopex_sql_parser.dll').write_bytes(members[asset['library']['path']])
    (r.parser / Path(asset['static_library']['path']).name).write_bytes(members[asset['static_library']['path']])
    # Admission verifies these wheel sidecars against the archive library.
    with zipfile.ZipFile(p['wheel_path']) as wheel:
        for name in ('CONTRACT_VERSION', 'SHA256SUMS'):
            (r.parser / name).write_bytes(wheel.read('alopex/native/' + name))


def current_env(r, request):
    release_runtime.verify_installed_distribution(request['parser_input']['wheel_path'],
        r.run([r.python, '-c', 'import sysconfig;print(sysconfig.get_path("platlib"))'], capture=True).strip())
    env = dict(r.env)
    env.pop('PYTHONPATH', None)
    env['PYTHONNOUSERSITE'] = '1'
    return env


def publish(r):
    expected = __import__('windows_public_evidence').EXPECTED_COUNTS[r.suite]
    cases = r.state.get('legacy_compatibility_cases', [])
    result = dict(schema='alopex.windows-overflow-supplied/v1',
        source_sha=r.state.get('ordinary_asset', {}).get('source_sha'),
        ordinary_asset=r.state.get('ordinary_asset'), diagnostic_asset=r.state.get('diagnostic_asset'),
        counts=r.state['counts'], not_run={k: v-r.state['counts'][k] for k,v in expected.items()},
        completed_phases=r.state['completed'], error=r.state['error'],
        compatibility_receipt=dict(schema='alopex.supplied-legacy-cases/v1',
            source_sha=r.state.get('ordinary_asset', {}).get('source_sha'),
            legacy_wheel_sha256=r.state.get('legacy_wheel_sha256'),
            current_wheel_sha256=r.state.get('ordinary_asset', {}).get('wheel_sha256'),
            runtime_identities=r.state.get('legacy_runtime_identities', {}),
            cases=cases),
        release_qualified=False, status='NOT_QUALIFIED')
    r.output.mkdir(parents=True, exist_ok=True)
    sidecar = dict(schema='alopex.supplied-runtime-identities/v1',
        runtime_identities=r.state.get('legacy_runtime_identities', {}))
    (r.output / 'supplied-runtime-identities.json').write_text(json.dumps(sidecar, sort_keys=True, separators=(',', ':'))+'\n')
    (r.output / 'supplied-result.json').write_text(json.dumps(result, sort_keys=True, separators=(',', ':'))+'\n')
