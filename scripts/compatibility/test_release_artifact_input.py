import json
import unittest
import release_artifact_input as verifier

class InputTests(unittest.TestCase):
    def test_duplicate_keys_rejected(self):
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            json.loads('{"artifacts":[],"artifacts":[]}', object_pairs_hook=verifier._pairs)

    def test_producer_rejects_forged_labels_and_incomplete_receipts(self):
        import hashlib
        import tempfile
        from pathlib import Path
        import bounded_maturin as producer
        base = {'build_exit': 0, 'cleanup': 'success', 'kind': 'windows',
                'action_sha': producer.ACTION_SHA, 'maturin_version': producer.MATURIN_VERSION}
        for record in ({'release_qualified': True}, base,
                       dict(base, producer={'schema': 'bounded-maturin-v1', 'source': {'sha': 'wrong'}}),
                       dict(base, build_exit=17), dict(base, cleanup='failure')):
            with self.subTest(record=record), tempfile.TemporaryDirectory() as root:
                path = Path(root) / 'receipt.json'
                raw = json.dumps(record).encode()
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    verifier.verify_wheel_producer(receipt_path=path,
                        receipt_sha256=hashlib.sha256(raw).hexdigest(), source={},
                        parser_input={'manifest_sha256': 'a'*64, 'envelope_sha256': 'b'*64})

    def test_literal_byte_digest(self):
        import hashlib
        self.assertEqual(hashlib.sha256(b'abc').hexdigest(),
            'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')

    def test_inventory_mutations_and_unsupported(self):
        import hashlib
        import subprocess
        import tempfile
        from pathlib import Path
        repo = Path(__file__).resolve().parents[2]
        def git(*args):
            return subprocess.check_output(['git', '-C', str(repo), *args])
        sha = git('rev-parse', 'HEAD').decode().strip()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            assets = root/'assets'
            assets.mkdir()
            binary = assets/'extension.dll'
            binary.write_bytes(b'abc')
            m = dict(schema='alopex-release-candidate-v1', version='1.2.3',
                rc_tag='v1.2.3-rc.1', commit_sha=sha,
                verification=[dict(name='fixture', run_id=1, conclusion='success')],
                artifacts=[dict(name='extension.dll', size=3,
                    sha256='ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')])
            path = root/'manifest.json'
            def args():
                path.write_text(json.dumps(m))
                return dict(manifest_path=path, manifest_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                    artifact_dir=assets, source_repo=repo, source_sha=sha,
                    source_tree=git('rev-parse', 'HEAD^{tree}').decode().strip(),
                    cargo_lock_sha256=hashlib.sha256(git('show', 'HEAD:Cargo.lock')).hexdigest(),
                    required_conditions=tuple('abcdef'), evidence={k:'extension.dll' for k in 'abcdef'})
            with self.assertRaises(verifier.UnsupportedProvenance):
                verifier.verify_release_input(**args())
            for name in ('../extension.dll', '/extension.dll', 'x\\extension.dll'):
                m['artifacts'][0]['name']=name
                with self.assertRaisesRegex(ValueError, 'unsafe'):
                    verifier.verify_release_input(**args())
            m['artifacts'][0]['name']='extension.dll'
            for mutation in ('missing', 'extra', 'digest', 'symlink', 'mapping'):
                binary.unlink(missing_ok=True)
                binary.write_bytes(b'abc')
                kw = args()
                if mutation=='missing': binary.unlink()
                if mutation=='extra': (assets/'extra').write_bytes(b'x')
                if mutation=='digest': binary.write_bytes(b'xyz')
                if mutation=='symlink':
                    binary.unlink()
                    binary.symlink_to(path)
                if mutation=='mapping': kw['evidence']={}
                with self.assertRaises(ValueError) as error:
                    verifier.verify_release_input(**kw)
                self.assertNotIsInstance(error.exception, verifier.UnsupportedProvenance)
                (assets/'extra').unlink(missing_ok=True)

class ParserComponentTests(unittest.TestCase):
    def test_component_and_mutations(self):
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        import hashlib
        import zipfile
        from scripts.release.tests import test_parser_asset_manifest as fixtures
        f = fixtures.ParserAssetManifestTests(methodName='runTest')
        f.setUp()
        from unittest.mock import patch
        module_patch = patch.dict(sys.modules, {'parser_asset_manifest': fixtures.MANIFEST})
        module_patch.start()
        self.addCleanup(module_patch.stop)
        self.addCleanup(f.tearDown)
        primary, envelope = f.root/'primary.json', f.root/'envelope.json'
        args = ['assemble-manifest']
        for target in sorted(fixtures.PRIMARY_TARGETS):
            args.extend(['--record', str(f.pack(target=target)[0])])
        f.run_cli(*args, '--asset-dir', str(f.output), '--output', str(primary))
        tag = 'v'+fixtures.MANIFEST.REQUIRED_ALOPEX_VERSION
        f.run_cli('release-envelope', '--manifest', str(primary), '--asset-dir', str(f.output),
                  '--tag', tag, '--tag-sha', 'a'*40, '--output', str(envelope))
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
                  envelope_sha256=digest(envelope), artifact_dir=f.output, source_sha='a'*40,
                  tag=tag, wheel_path=wheel)
        def run(payload):
            with zipfile.ZipFile(wheel,'w') as z:
                for name, value in payload.items(): z.writestr(name,value)
            return verifier.verify_parser_component(**kw, wheel_sha256=digest(wheel))
        self.assertEqual(run(files)['status'], 'verified')
        for name in files:
            bad = dict(files); bad[name] = b'wrong'
            with self.assertRaises((ValueError, AssertionError)): run(bad)
            bad = dict(files); del bad[name]
            with self.assertRaises((ValueError, AssertionError)): run(bad)
        kw['source_sha']='b'*40
        with self.assertRaisesRegex(ValueError, 'identity'): run(files)
        kw['source_sha']='a'*40
        kw['envelope_sha256']='0'*64
        with self.assertRaisesRegex(ValueError, 'digest'): run(files)
        # Re-pin changed bytes so these cases exercise semantic validation,
        # rather than merely rechecking the outer digest.
        original_manifest = primary.read_bytes()
        original_envelope = envelope.read_bytes()
        def write_canonical(path, payload):
            path.write_bytes(fixtures.MANIFEST.canonical_json_bytes(payload))
        for mutation in ('target', 'library', 'duplicate'):
            with self.subTest(mutation=mutation):
                primary.write_bytes(original_manifest)
                envelope.write_bytes(original_envelope)
                if mutation == 'target':
                    payload = json.loads(original_envelope)
                    payload['assets'][0]['target'] = 'unsupported-target'
                    write_canonical(envelope, payload)
                elif mutation == 'library':
                    payload = json.loads(original_manifest)
                    next(item for item in payload['assets'] if item['target'] ==
                         'x86_64-pc-windows-msvc')['library']['sha256'] = '0'*64
                    write_canonical(primary, payload)
                    payload = json.loads(original_envelope)
                    payload['manifest']['sha256'] = digest(primary)
                    payload['manifest']['size'] = primary.stat().st_size
                    write_canonical(envelope, payload)
                else:
                    envelope.write_bytes(original_envelope.replace(
                        b'{', b'{"schema":"duplicate",', 1))
                kw['manifest_sha256'] = digest(primary)
                kw['envelope_sha256'] = digest(envelope)
                with self.assertRaises((ValueError, AssertionError)):
                    run(files)

        primary.write_bytes(original_manifest)
        envelope.write_bytes(original_envelope)
        import subprocess
        repo = Path(__file__).resolve().parents[2]
        def git(*args):
            return subprocess.check_output(['git', '-C', str(repo), *args])
        sha = git('rev-parse', 'HEAD').decode().strip()
        payload = json.loads(original_envelope)
        payload['source']['tag_sha'] = sha
        write_canonical(envelope, payload)
        kw.update(source_sha=sha, manifest_sha256=digest(primary),
                  envelope_sha256=digest(envelope))
        self.assertEqual(run(files)['status'], 'verified')
        inventory_dir = f.root/'inventory'
        inventory_dir.mkdir()
        (inventory_dir/wheel.name).write_bytes(wheel.read_bytes())
        version = m['alopex_version']
        inventory = dict(schema='alopex-release-candidate-v1', version=version,
            rc_tag='v'+version+'-rc.1', commit_sha=sha,
            verification=[dict(name='fixture', run_id=1, conclusion='success')],
            artifacts=[dict(name=wheel.name, size=wheel.stat().st_size,
                            sha256=digest(wheel))])
        inventory_path = f.root/'candidate.json'
        inventory_path.write_text(json.dumps(inventory))
        parser_input = {key: value for key, value in kw.items()
                        if key not in ('source_sha', 'tag')}
        parser_input['wheel_sha256'] = digest(wheel)
        result = verifier.verify_release_input(
            manifest_path=inventory_path, manifest_sha256=digest(inventory_path),
            artifact_dir=inventory_dir, source_repo=repo, source_sha=sha,
            source_tree=git('rev-parse', 'HEAD^{tree}').decode().strip(),
            cargo_lock_sha256=hashlib.sha256(git('show', 'HEAD:Cargo.lock')).hexdigest(),
            required_conditions=tuple('abcdef'),
            evidence={key: wheel.name for key in 'abcdef'}, parser_input=parser_input)
        self.assertEqual(result['parser']['status'], 'verified')
        self.assertFalse(result['release_qualified'])
        self.assertIn('ordinary-extension build provenance', result['unsupported'])
