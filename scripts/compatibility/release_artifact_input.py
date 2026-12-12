"""Candidate inventory preparation. This is never release qualification."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'release'))
import candidate_manifest

class UnsupportedProvenance(ValueError):
    """Existing producer cannot establish release provenance."""

def _pairs(items):
    result = {}
    for k, v in items:
        if k in result:
            raise ValueError('duplicate JSON key')
        result[k] = v
    return result

def verify_release_input(*, manifest_path, manifest_sha256, artifact_dir,
                         source_repo, source_sha, source_tree, cargo_lock_sha256,
                         evidence=None, required_conditions=None, parser_input=None, producer_input=None):
    """Verify pinned candidate-v1 inputs; always reject unsupported provenance.

    Caller labels never establish build provenance. Six condition references
    identify inventory files only; their semantic evidence remains unqualified.
    """
    manifest_path, artifact_dir = Path(manifest_path), Path(artifact_dir)
    if manifest_path.is_symlink() or artifact_dir.is_symlink():
        raise ValueError('symlink input')
    raw = manifest_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != manifest_sha256:
        raise ValueError('manifest digest mismatch')
    m = json.loads(raw, object_pairs_hook=_pairs)
    if not isinstance(m, dict):
        raise ValueError('manifest must be object')
    for identity in (source_sha, source_tree):
        if not isinstance(identity, str) or not candidate_manifest.COMMIT.fullmatch(identity):
            raise ValueError('full source identity required')
    def git(*args):
        return subprocess.check_output(['git', '-C', str(source_repo), *args])
    if git('rev-parse', source_sha+'^{tree}').decode().strip() != source_tree:
        raise ValueError('source tree mismatch')
    if hashlib.sha256(git('show', source_sha+':Cargo.lock')).hexdigest() != cargo_lock_sha256:
        raise ValueError('committed lock mismatch')
    names = []
    for artifact in m.get('artifacts', []):
        name = artifact.get('name')
        if not isinstance(name, str) or not name or name in ('.', '..') or any(c in name for c in '/\\:'):
            raise ValueError('unsafe artifact name')
        names.append(name)
    if len(names) != len(set(names)):
        raise ValueError('duplicate artifact')
    candidate_manifest.verify_manifest(manifest_path=manifest_path, artifact_dir=artifact_dir,
        stable_tag='v'+str(m.get('version')), stable_sha=source_sha)
    if (required_conditions is not None or evidence is not None) and (len(required_conditions or ()) != 6 or len(set(required_conditions)) != 6
        or not isinstance(evidence, dict) or set(evidence) != set(required_conditions)
        or any(not isinstance(v, str) or v not in names for v in evidence.values())):
        raise ValueError('six-condition mapping required')
    if parser_input is not None:
        component = verify_parser_component(**dict(parser_input, source_sha=source_sha,
            tag='v' + str(m['version'])))
        if producer_input is not None:
            verify_wheel_producer(**dict(producer_input, source={'sha': source_sha,
                'tree': source_tree, 'lock_sha256': cargo_lock_sha256}, parser_input=parser_input, source_repo=source_repo))
        return {'inventory': m, 'parser': component, 'release_qualified': False,
                'unsupported': component['unsupported']}
    raise UnsupportedProvenance('not-qualified: candidate-v1 lacks ordinary extension release build '
        'provenance and parser CONTRACT_VERSION/SHA256SUMS binding; caller labels cannot qualify')


def verify_parser_component(*, manifest_path, manifest_sha256, envelope_path,
                            envelope_sha256, artifact_dir, source_sha, tag,
                            wheel_path, wheel_sha256):
    """Verify the producer's Windows parser component, without qualifying release."""
    import parser_asset_manifest as parser
    import verify_wheel_contents as wheels
    def pinned(path, digest, label):
        path = Path(path)
        raw = parser.read_regular_file(path, label,
                                      max_bytes=parser.MAX_CANONICAL_JSON_BYTES)
        if parser.sha256_bytes(raw) != digest:
            raise ValueError(label + ' digest mismatch')
        return parser.load_canonical_json(path, label)
    manifest = pinned(manifest_path, manifest_sha256, 'parser manifest')
    parser.validate_manifest_shape(manifest)
    envelope = pinned(envelope_path, envelope_sha256, 'parser envelope')
    parser.require_exact_keys(envelope, {'schema', 'alopex_version', 'contract_version',
        'source', 'manifest', 'assets'}, 'parser envelope')
    if (envelope['schema'] != parser.RELEASE_ENVELOPE_SCHEMA
        or envelope['source'] != {'tag': tag, 'tag_sha': source_sha}
        or not parser.HEX_40.fullmatch(source_sha)
        or tag != 'v' + manifest['alopex_version']
        or envelope['alopex_version'] != manifest['alopex_version']
        or envelope['contract_version'] != manifest['contract_version']
        or envelope['manifest'] != {'filename': Path(manifest_path).name,
            'sha256': manifest_sha256, 'size': Path(manifest_path).stat().st_size}):
        raise ValueError('parser envelope identity mismatch')
    expected = [dict(filename=a['archive']['filename'], sha256=a['archive']['sha256'],
                     size=a['archive']['size'], target=a['target']) for a in manifest['assets']]
    if envelope['assets'] != expected:
        raise ValueError('parser envelope assets mismatch')
    target = 'x86_64-pc-windows-msvc'
    asset = next(a for a in manifest['assets'] if a['target'] == target)
    record = parser.record_from_manifest(manifest, asset)
    parser.verify_record_archive(record, Path(artifact_dir) / asset['archive']['filename'])
    wheels.verify(Path(wheel_path), require_dll=True,
        expected_archive_sha256=wheel_sha256,
        expected_library_sha256=asset['library']['sha256'],
        expected_library_path='alopex/native/alopex_sql_parser.dll',
        expected_contract_version=manifest['contract_version'], expected_target=target)
    return {'status': 'verified', 'target': target, 'source_sha': source_sha,
            'manifest_sha256': manifest_sha256, 'library': asset['library'],
            'release_qualified': False,
            'unsupported': ['ordinary-extension build provenance', 'six-condition semantics']}


def verify_wheel_producer(*, receipt_path, receipt_sha256, source, parser_input, source_repo=None):
    """Check lean bounded-maturin receipt metadata; this cannot authenticate its issuer."""
    import bounded_maturin as producer
    import parser_asset_manifest as parser
    raw = parser.read_regular_file(Path(receipt_path), 'producer receipt',
                                   max_bytes=parser.MAX_CANONICAL_JSON_BYTES)
    if hashlib.sha256(raw).hexdigest() != receipt_sha256:
        raise ValueError('producer receipt digest mismatch')
    record = json.loads(raw, object_pairs_hook=_pairs)
    if (record.get('build_exit') != 0 or type(record.get('build_exit')) is not int
        or record.get('cleanup') != 'success'
        or record.get('action_sha') != producer.ACTION_SHA
        or record.get('maturin_version') != producer.MATURIN_VERSION
        or record.get('kind') not in ('linux', 'macos', 'windows')):
        raise ValueError('incomplete producer receipt')
    owner = record.get('owner', '')
    if not isinstance(owner, str) or not producer.re.fullmatch(r'[1-9][0-9]*-[1-9][0-9]*', owner):
        raise ValueError('invalid producer owner')
    expected_sha = source.get('sha') if isinstance(source, dict) else None
    if not expected_sha or record.get('source_sha') != expected_sha:
        raise ValueError('producer source sha mismatch')
    wheel = Path(parser_input['wheel_path'])
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != parser_input['wheel_sha256']:
        raise ValueError('producer wheel mismatch')
    return {'status': 'NOT_QUALIFIED', 'reason': 'receipt issuer and six-condition semantics unqualified'}
