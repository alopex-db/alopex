import json
import subprocess
import hashlib
from pathlib import Path
import base64, csv, io
import release_artifact_input as verifier

def fixture(case):
    import tempfile
    tmp = tempfile.TemporaryDirectory()
    case.addCleanup(tmp.cleanup)
    repo = Path(tmp.name)
    def git(*args):
        return subprocess.check_output(['git', '-C', str(repo), *args])
    git('init', '-q')
    (repo/'Cargo.lock').write_bytes(b'# fixture lock\n')
    git('add', 'Cargo.lock')
    git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'fixture')
    sha = git('rev-parse', 'HEAD').decode().strip()
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    import zipfile
    from scripts.release.tests import test_parser_asset_manifest as fixtures
    f = fixtures.ParserAssetManifestTests(methodName='runTest')
    f.setUp()
    from unittest.mock import patch
    module_patch = patch.dict(sys.modules, {'parser_asset_manifest': fixtures.MANIFEST})
    module_patch.start()
    case.addCleanup(module_patch.stop)
    case.addCleanup(f.tearDown)
    primary, envelope = f.root/'primary.json', f.root/'envelope.json'
    args = ['assemble-manifest']
    for target in sorted(fixtures.PRIMARY_TARGETS):
        args.extend(['--record', str(f.pack(target=target)[0])])
    f.run_cli(*args, '--asset-dir', str(f.output), '--output', str(primary))
    tag = 'v'+fixtures.MANIFEST.REQUIRED_ALOPEX_VERSION
    f.run_cli('release-envelope', '--manifest', str(primary), '--asset-dir', str(f.output),
              '--tag', tag, '--tag-sha', sha, '--output', str(envelope))
    m = json.loads(primary.read_bytes())
    a = next(a for a in m['assets'] if a['target']=='x86_64-pc-windows-msvc')
    contents = fixtures.MANIFEST.read_normalized_archive((f.output/a['archive']['filename']).read_bytes())
    library = contents[a['library']['path']]
    wheel = f.root/'alopex-x86_64-pc-windows-msvc.whl'
    def digest(p): return hashlib.sha256(p.read_bytes()).hexdigest()
    files = {'alopex/native/alopex_sql_parser.dll':library,
             'alopex/native/CONTRACT_VERSION':(m['contract_version']+'\n').encode(),
             'alopex/native/SHA256SUMS':(a['library']['sha256']+'  alopex_sql_parser.dll\n').encode()}
    kw = dict(manifest_path=primary, manifest_sha256=digest(primary), envelope_path=envelope,
              envelope_sha256=digest(envelope), artifact_dir=f.output, source_sha=sha,
              tag=tag, wheel_path=wheel)
    def run(payload):
        with zipfile.ZipFile(wheel,'w') as z:
            for name, value in payload.items(): z.writestr(name,value)
        return verifier.verify_parser_component(**kw, wheel_sha256=digest(wheel))
    files.update({'alopex/__init__.py': b'# fixture', 'alopex/_alopex.pyd': b'fixture extension', 'alopex-1.dist-info/METADATA': b'Name: alopex\nVersion: 1\n'})
    out = io.StringIO()
    writer = csv.writer(out)
    for name, data in files.items():
        writer.writerow([name, 'sha256='+base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip('='), str(len(data))])
    writer.writerow(['alopex-1.dist-info/RECORD', '', ''])
    files['alopex-1.dist-info/RECORD'] = out.getvalue().encode()
    run(files)
    import bounded_maturin as producer
    source = dict(sha=sha, tree=git('rev-parse', 'HEAD^{tree}').decode().strip(), lock_sha256=hashlib.sha256(git('show', 'HEAD:Cargo.lock')).hexdigest())
    receipt = f.root/'receipt.json'
    record = dict(build_exit=0, cleanup='success', kind='windows', owner='123-1', action_sha=producer.ACTION_SHA, maturin_version=producer.MATURIN_VERSION,
        producer=dict(schema='bounded-maturin-v1', source=source, parser={k:kw[k] for k in ('manifest_sha256','envelope_sha256')}, build_flags={k:None for k in producer.BUILD_FLAGS}, action_inputs={k:v for k,v in producer.action_environment('windows','123-1').items() if k.startswith('INPUT_')}, argv=['python','release_storage.py','a','b','c','node','index.js'], wheels=[dict(name=wheel.name, sha256=digest(wheel), files=producer.wheel_inventory(wheel))]))
    receipt.write_text(json.dumps(record))
    inventory_dir=f.root/'inventory'; inventory_dir.mkdir()
    (inventory_dir/wheel.name).write_bytes(wheel.read_bytes())
    inventory=f.root/'candidate.json'
    inventory.write_text(json.dumps(dict(schema='alopex-release-candidate-v1', version=m['alopex_version'], rc_tag='v'+m['alopex_version']+'-rc.1', commit_sha=sha, verification=[dict(name='fixture',run_id=1,conclusion='success')], artifacts=[dict(name=wheel.name,size=wheel.stat().st_size,sha256=digest(wheel))])))
    parser={k:v for k,v in kw.items() if k not in ('source_sha','tag')}; parser['wheel_sha256']=digest(wheel)
    request=dict(manifest_path=inventory,manifest_sha256=digest(inventory),artifact_dir=inventory_dir,source_repo=repo,source_sha=sha,source_tree=source['tree'],cargo_lock_sha256=source['lock_sha256'],parser_input=parser,producer_input=dict(receipt_path=receipt,receipt_sha256=digest(receipt)),producer_request=dict(owner='123-1',kind='windows',receipt_sha256=digest(receipt),source_sha=sha,wheel_sha256=digest(wheel)),runtime_wheels=[dict(path=wheel,sha256=digest(wheel))],required_conditions=tuple('abcdef'),evidence={k:wheel.name for k in 'abcdef'})
    return f.root, request, record
