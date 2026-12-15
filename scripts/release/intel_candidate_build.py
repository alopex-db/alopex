#!/usr/bin/env python3
"""Stage locally built Intel parser inputs; seal candidate assets without publishing."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import subprocess
import tomllib

import parser_asset_manifest as assets
import retarget_python_parser_source as retarget

TARGET = 'x86_64-apple-darwin'


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def source_identity(source):
    if not re.fullmatch('[0-9a-f]{40}', source):
        raise ValueError('source_sha_required')
    if subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip() != source:
        raise ValueError('source_checkout_mismatch')
    version = tomllib.loads(Path('Cargo.toml').read_text())['workspace']['package']['version']
    return {'source': source, 'source_tree': subprocess.check_output(
        ['git', 'rev-parse', 'HEAD^{tree}'], text=True).strip(), 'version': version,
        'cargo_lock_sha256': digest(Path('Cargo.lock'))}


def merged_manifest(primary, record):
    assets.validate_manifest_shape(primary)
    assets.validate_record_shape(record)
    if record['target'] != TARGET:
        raise ValueError('intel_record_required')
    if assets.record_common_identity(record) != {k: primary[k] for k in assets.record_common_identity(record)}:
        raise ValueError('parser_source_identity_mismatch')
    if any(row['target'] == TARGET for row in primary['assets']):
        raise ValueError('intel_record_already_present')
    result = dict(primary, assets=sorted(primary['assets'] + [assets.manifest_asset(record)], key=lambda x: x['target']))
    assets.validate_manifest_shape(result)
    return result


def candidate_primary(identity, parser_root):
    path = Path('scripts/release/parser-primary') / f"parser-vendor-manifest-v{identity['version']}.json"
    if not path.is_file() or path.is_symlink():
        raise ValueError('candidate_primary_missing')
    committed = subprocess.run(['git', 'show', f"{identity['source']}:{path.as_posix()}"],
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    content = assets.read_regular_file(path, 'candidate primary', max_bytes=assets.MAX_CANONICAL_JSON_BYTES)
    if committed.returncode or committed.stdout != content:
        raise ValueError('candidate_primary_changed')
    primary = assets.parse_json_bytes(content, 'candidate primary parser manifest')
    if not isinstance(primary, dict) or assets.canonical_json_bytes(primary) != content:
        raise ValueError('candidate_primary_changed')
    assets.validate_manifest_shape(primary)
    if {row['target'] for row in primary['assets']} != assets.REQUIRED_TARGETS:
        raise ValueError('candidate_primary_targets_differ')
    if primary['parser_source'] != assets.tree_identity(parser_root, 'candidate parser source', assets.source_path_ignored):
        raise ValueError('candidate_primary_source_differs')
    return primary, assets.sha256_bytes(content)


def stage(args):
    identity = source_identity(args.source)
    vendor = Path('crates/alopex-sql/nim-sql-parser/vendor')
    manifest = retarget.select_vendor_manifest(vendor)
    primary, primary_digest = candidate_primary(identity, vendor.parent)
    records = list(args.parser_directory.glob('*' + TARGET + '.json'))
    if len(records) != 1:
        raise ValueError('one_intel_record_required')
    record = assets.load_canonical_json(records[0], 'candidate Intel record')
    merged = merged_manifest(primary, record)
    archive = args.parser_directory / record['archive']['filename']
    assets.verify_record_archive(record, archive)
    members = assets.read_normalized_archive(archive.read_bytes())
    args.bundle.mkdir(exist_ok=False)
    derived = args.bundle / 'candidate-parser-manifest.json'
    derived.write_bytes(assets.canonical_json_bytes(merged))
    args.native.mkdir(exist_ok=False)
    for field in ('library', 'static_library', 'build_identity'):
        name = record[field]['path']
        (args.native / Path(name).name).write_bytes(members[name])
    (args.native / 'CONTRACT_VERSION').write_text(record['contract_version'] + '\n')
    (args.native / 'SHA256SUMS').write_text(''.join(
        f"{record[f]['sha256']}  {Path(record[f]['path']).name}\n" for f in ('library', 'static_library')))
    identity.update(primary_manifest_sha256=primary_digest, original_vendor_manifest_sha256=digest(manifest), derived_manifest_sha256=digest(derived),
                    parser_record_sha256=digest(records[0]), parser_archive_sha256=digest(archive))
    identity['build_support_before_sha256'] = digest(Path('crates/alopex-sql/build_support.rs'))
    retarget.retarget(derived, manifest, Path('crates/alopex-sql/build_support.rs'))
    identity['build_support_staged_sha256'] = digest(Path('crates/alopex-sql/build_support.rs'))
    identity['vendor_manifest_path'] = manifest.as_posix()
    package_native = Path('crates/alopex-py/python/alopex/native')
    package_native.mkdir(parents=True, exist_ok=True)
    for item in package_native.iterdir():
        if item.is_file():
            item.unlink()
    for name in ('libalopex_sql_parser.dylib', 'CONTRACT_VERSION'):
        shutil.copyfile(args.native / name, package_native / name)
    (package_native / 'SHA256SUMS').write_text(record['library']['sha256'] + '  libalopex_sql_parser.dylib\n')
    shutil.copyfile(args.native / 'libalopex_sql_parser.dylib', args.bundle / 'libalopex_sql_parser.dylib')
    shutil.copyfile(records[0], args.bundle / records[0].name)
    shutil.copyfile(archive, args.bundle / archive.name)
    shutil.copyfile(args.native / 'libalopex_sql_parser.a', args.bundle / 'libalopex_sql_parser.a')
    (args.bundle / 'build-inputs.json').write_text(json.dumps(identity, sort_keys=True) + '\n')
    with open(os.environ['GITHUB_ENV'], 'a') as stream:
        stream.write('NIM_SQL_PARSER_LIB_DIR=' + str(args.native.resolve()) + '\n')
        stream.write('CANDIDATE_VERSION=' + identity['version'] + '\n')


def seal(args):
    identity = json.loads((args.bundle / 'build-inputs.json').read_text())
    if identity['source'] != args.source or source_identity(args.source)['cargo_lock_sha256'] != identity['cargo_lock_sha256']:
        raise ValueError('build_source_changed')
    changed = set(subprocess.check_output(['git', 'diff', '--name-only', 'HEAD'], text=True).splitlines())
    allowed_changes = {identity['vendor_manifest_path'], 'crates/alopex-sql/build_support.rs',
                       'crates/alopex-py/python/alopex/native/CONTRACT_VERSION',
                       'crates/alopex-py/python/alopex/native/SHA256SUMS',
                       'crates/alopex-py/python/alopex/native/libalopex_sql_parser.dylib'}
    if changed - allowed_changes:
        raise ValueError('unexpected_product_source_change')
    if (digest(Path(identity['vendor_manifest_path'])) != identity['derived_manifest_sha256']
            or digest(Path('crates/alopex-sql/build_support.rs')) != identity['build_support_staged_sha256']):
        raise ValueError('staged_parser_inputs_changed')
    qualification = json.loads((args.bundle / 'qualification.json').read_text())
    expected = {'cli': args.bundle / 'alopex', 'parser': args.bundle / 'libalopex_sql_parser.dylib'}
    wheels = list(args.bundle.glob('*.whl'))
    if len(wheels) != 1:
        raise ValueError('one_wheel_required')
    expected['wheel'] = wheels[0]
    if (qualification['source'] != args.source or qualification['version'] != identity['version']
            or qualification['outcome'] != 'passed'
            or qualification['artifacts'] != {k: digest(v) for k, v in expected.items()}):
        raise ValueError('qualification_identity_mismatch')
    public_inventory(args.bundle, wheels[0])
    target_record = assets.load_canonical_json(next(args.bundle.glob('*' + TARGET + '.json')), 'Intel record')
    assets.verify_record_archive(target_record, args.bundle / target_record['archive']['filename'])
    if digest(args.bundle / 'libalopex_sql_parser.a') != target_record['static_library']['sha256']:
        raise ValueError('parser_static_bytes_mismatch')
    record = {'schema': 'alopex.intel-candidate-assets/v1', **identity,
              'target': TARGET, 'qualification': 'native-functional-only',
              'files': {p.name: {'sha256': digest(p), 'bytes': p.stat().st_size}
                        for p in sorted(args.bundle.iterdir()) if p.is_file()}}
    with (args.bundle / 'assets.json').open('x') as stream:
        json.dump(record, stream, sort_keys=True)
        stream.write('\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('stage', 'seal'))
    parser.add_argument('--source', required=True)
    parser.add_argument('--bundle', required=True, type=Path)
    parser.add_argument('--parser-directory', type=Path)
    parser.add_argument('--native', type=Path)
    args = parser.parse_args()
    try:
        (stage if args.command == 'stage' else seal)(args)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        known = {'candidate_primary_missing', 'candidate_primary_changed', 'candidate_primary_targets_differ',
                 'candidate_primary_source_differs', 'source_sha_required', 'source_checkout_mismatch', 'intel_record_required',
                 'parser_source_identity_mismatch', 'intel_record_already_present',
                 'one_intel_record_required', 'build_source_changed', 'unexpected_product_source_change',
                 'staged_parser_inputs_changed', 'one_wheel_required', 'qualification_identity_mismatch',
                 'public_bundle_allowlist_mismatch', 'one_parser_archive_required', 'parser_static_bytes_mismatch'}
        reason = str(error) if str(error) in known else (
            'parser_asset_contract_failed' if isinstance(error, assets.ParserAssetError) else
            'input_io_failed' if isinstance(error, OSError) else 'candidate_stage_failed')
        print('INTEL_CANDIDATE_' + args.command.upper() + ':' + reason, file=sys.stderr)
        raise SystemExit(1)



def validate_candidate_workflow(text):
    """Check the supported workflow layout; reject unrecognized boundary edits."""
    jobs_text = text.split('\njobs:\n', 1)[1]
    matches = list(re.finditer(r'^  ([a-z][a-z0-9-]*):\n', jobs_text, re.M))
    jobs = {m.group(1): jobs_text[m.end():matches[i + 1].start() if i + 1 < len(matches) else len(jobs_text)]
            for i, m in enumerate(matches)}
    job = jobs['intel-candidate']
    if ("    if: ${{ inputs.mode == 'intel-candidate' }}\n" not in job
            or "    permissions:\n      contents: read\n" not in job
            or re.search(r'^    needs:', job, re.M)
            or '    runs-on: macos-15-intel\n' not in job
            or re.search(r'^      (?:actions|packages|id-token|contents): write', job, re.M)):
        raise ValueError('candidate_boundary_changed')
    if '${{ runner.' in job.split('    steps:', 1)[0]:
        raise ValueError('unsupported_job_env_context')
    for name, other in jobs.items():
        if name == 'intel-candidate':
            continue
        condition = re.search(r'^    if: (.+)$', other, re.M)
        if not condition or not re.search(r"inputs.mode == '(qualification|promotion|intel)'", condition[1]):
            raise ValueError('unbounded_other_job')
        if re.search(r'^    needs:.*intel-candidate', other, re.M) or "'intel-candidate'" in condition[1]:
            raise ValueError('candidate_publication_edge')
    for forbidden in ('gh release', 'git push', 'repository_dispatch', 'intel_release.py', 'pypi', '${{ secrets.'):
        if forbidden in job:
            raise ValueError('candidate_publication_command')
    if (job.count('uses: actions/upload-artifact@') != 2
            or '          path: intel-candidate-assets/*\n' not in job
            or '          path: .issue686-status/status.jsonl\n' not in job):
        raise ValueError('candidate_upload_boundary')


def public_inventory(bundle, wheel):
    allowed = {'alopex', 'libalopex_sql_parser.dylib', 'candidate-parser-manifest.json',
               'build-inputs.json', 'qualification.json', wheel.name}
    records = list(bundle.glob('*' + TARGET + '.json'))
    if len(records) != 1:
        raise ValueError('one_intel_record_required')
    allowed.add(records[0].name)
    archives = list(bundle.glob('*.tar.gz'))
    if len(archives) != 1:
        raise ValueError('one_parser_archive_required')
    allowed.update({archives[0].name, 'libalopex_sql_parser.a'})
    if set(p.name for p in bundle.iterdir()) != allowed or any(
            p.is_symlink() or not p.is_file() for p in bundle.iterdir()):
        raise ValueError('public_bundle_allowlist_mismatch')


if __name__ == '__main__':
    main()
