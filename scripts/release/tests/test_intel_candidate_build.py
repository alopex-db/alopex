import argparse
import copy
import hashlib
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from scripts.release.tests import test_parser_asset_manifest as fixtures
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import intel_candidate_build as build


class IntelCandidateBuildTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = fixtures.ParserAssetManifestTests(methodName='runTest')
        cls.fixture.setUp()
        cls.real_assets = build.assets
        build.assets = fixtures.MANIFEST
        root = cls.fixture.root
        primary = root / 'primary.json'
        args = ['assemble-manifest']
        for target in sorted(fixtures.PRIMARY_TARGETS):
            args += ['--record', str(cls.fixture.pack(target=target)[0])]
        cls.fixture.run_cli(*args, '--asset-dir', str(cls.fixture.output), '--output', str(primary))
        cls.primary = json.loads(primary.read_text())
        record, cls.archive = cls.fixture.pack(target='x86_64-apple-darwin')
        cls.record = json.loads(record.read_text())
        cls.workflow = Path('.github/workflows/alopex-py-release.yml').read_text()

    @classmethod
    def tearDownClass(cls):
        build.assets = cls.real_assets
        cls.fixture.tearDown()

    def test_actual_record_and_archive_contract(self):
        build.assets.verify_record_archive(self.record, self.archive)
        result = build.merged_manifest(self.primary, self.record)
        self.assertEqual([x['target'] for x in result['assets']],
                         ['aarch64-apple-darwin', 'x86_64-apple-darwin',
                          'x86_64-pc-windows-msvc', 'x86_64-unknown-linux-gnu'])
        self.assertEqual(self.primary['assets'], [x for x in result['assets'] if x['target'] != build.TARGET])

    def test_wrong_parser_source_rejected(self):
        record = copy.deepcopy(self.record)
        record['parser_source']['sha'] = 'b' * 40
        with self.assertRaises(ValueError):
            build.merged_manifest(self.primary, record)

    def test_archive_tamper_detected_by_real_verifier(self):
        with tempfile.TemporaryDirectory() as directory:
            tampered = Path(directory) / self.archive.name
            tampered.write_bytes(self.archive.read_bytes() + b'PRIVATE_SENTINEL')
            with self.assertRaises(ValueError):
                build.assets.verify_record_archive(self.record, tampered)

    def test_source_binding_uses_actual_git_checkout(self):
        sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
        self.assertEqual(build.source_identity(sha)['source'], sha)
        with self.assertRaisesRegex(ValueError, 'source_checkout_mismatch'):
            build.source_identity('0' * 40)

    def test_real_workflow_mode_is_nonpublishing(self):
        build.validate_candidate_workflow(self.workflow)

    def test_write_permission_injection_detected(self):
        workflow = self.workflow.rsplit('      contents: read', 1)
        workflow = '      contents: write'.join(workflow)
        with self.assertRaisesRegex(ValueError, 'candidate_boundary_changed'):
            build.validate_candidate_workflow(workflow)

    def test_publication_edge_injection_detected(self):
        workflow = self.workflow.replace('needs: [intel-qualify]', 'needs: [intel-qualify, intel-candidate]')
        with self.assertRaisesRegex(ValueError, 'candidate_publication_edge'):
            build.validate_candidate_workflow(workflow)

    def test_debug_upload_injection_detected(self):
        workflow = self.workflow.replace('path: intel-candidate-assets/*', 'path: **/*')
        with self.assertRaisesRegex(ValueError, 'candidate_upload_boundary'):
            build.validate_candidate_workflow(workflow)

    def test_public_bundle_rejects_debug_sentinel(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
            identity = build.source_identity(sha)
            (bundle / 'build-inputs.json').write_text(json.dumps(identity))
            for name in ('alopex', 'libalopex_sql_parser.dylib', 'alopex-0.8.17-cp311-cp311-macosx_10_12_x86_64.whl'):
                (bundle / name).write_bytes(b'abc')
            (bundle / 'candidate-parser-manifest.json').write_text('{}')
            (bundle / 'record-x86_64-apple-darwin.json').write_text('{}')
            digest = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
            (bundle / 'qualification.json').write_text(json.dumps({'source': sha, 'version': '0.8.17',
                'outcome': 'passed', 'artifacts': {'cli': digest, 'parser': digest, 'wheel': digest}}))
            (bundle / 'fixture.tar.gz').write_bytes(b'archive')
            (bundle / 'libalopex_sql_parser.a').write_bytes(b'abc')
            (bundle / 'debug.log').write_text('PRIVATE_SENTINEL')
            with self.assertRaisesRegex(ValueError, 'public_bundle_allowlist_mismatch'):
                build.public_inventory(bundle, bundle / 'alopex-0.8.17-cp311-cp311-macosx_10_12_x86_64.whl')
            self.assertFalse((bundle / 'assets.json').exists())

    def test_stage_and_seal_against_real_git_and_archive(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            vendor = root / 'crates/alopex-sql/nim-sql-parser/vendor'
            vendor.mkdir(parents=True)
            # The resolver destination on the development candidate is still a historical v1 file.
            tracked_vendor = Path('crates/alopex-sql/nim-sql-parser/vendor/parser-vendor-manifest.json')
            (vendor / 'parser-vendor-manifest.json').write_bytes(tracked_vendor.read_bytes())
            shutil.copytree(self.fixture.source, vendor.parent, dirs_exist_ok=True)
            primary = root / 'scripts/release/parser-primary/parser-vendor-manifest-v0.8.17.json'
            primary.parent.mkdir(parents=True)
            primary.write_bytes(build.assets.canonical_json_bytes(self.primary))
            (root / 'Cargo.toml').write_text('[workspace.package]\nversion = "0.8.17"\n')
            (root / 'Cargo.lock').write_text('version = 3\n')
            (root / 'crates/alopex-sql/build_support.rs').write_text(
                'const REQUIRED_ALOPEX_VERSION: &str = "0.8.17";\n'
                'const VENDOR_MANIFEST_SHA256: &str = "' + 'a' * 64 + '";\n')
            for command in (['git', 'init', '-q'], ['git', 'add', '.'],
                            ['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'literal source fixture']):
                subprocess.run(command, cwd=root, check=True, capture_output=True)
            sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
            previous = Path.cwd()
            env_before = os.environ.get('GITHUB_ENV')
            try:
                os.chdir(root)
                os.environ['GITHUB_ENV'] = str(root / 'job.env')
                args = argparse.Namespace(source=sha, bundle=root / 'public',
                    parser_directory=self.archive.parent, native=root / 'native')
                # Only the Intel record is selected from the real fixture archive directory.
                primary_bytes = primary.read_bytes()
                primary.unlink()
                with self.assertRaisesRegex(ValueError, 'candidate_primary_missing'):
                    build.stage(args)
                primary.write_bytes(primary_bytes + b' ')
                with self.assertRaisesRegex(ValueError, 'candidate_primary_changed'):
                    build.stage(args)
                primary.write_bytes(primary_bytes)
                drift = vendor.parent / 'src' / 'new_parser_input.nim'
                drift.write_text('discard')
                with self.assertRaisesRegex(ValueError, 'candidate_primary_source_differs'):
                    build.stage(args)
                drift.unlink()
                self.assertFalse(args.bundle.exists())
                build.stage(args)
                (args.bundle / 'alopex').write_bytes(b'abc')
                wheel = args.bundle / 'alopex-0.8.17-cp311-cp311-macosx_10_12_x86_64.whl'
                wheel.write_bytes(b'abc')
                hashes = {'cli': 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad',
                          'parser': self.record['library']['sha256'],
                          'wheel': 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'}
                (args.bundle / 'qualification.json').write_text(json.dumps(
                    {'source': sha, 'version': '0.8.17', 'outcome': 'passed', 'artifacts': hashes}))
                build.seal(args)
                receipt = json.loads((args.bundle / 'assets.json').read_text())
                self.assertEqual(receipt['source'], sha)
                self.assertEqual(receipt['qualification'], 'native-functional-only')
                self.assertEqual(receipt['files']['libalopex_sql_parser.dylib']['sha256'], self.record['library']['sha256'])
                self.assertNotIn(str(root), (args.bundle / 'assets.json').read_text())
                (args.bundle / 'assets.json').unlink()
                static = args.bundle / 'libalopex_sql_parser.a'
                original_static = static.read_bytes()
                static.write_bytes(b'PRIVATE_SENTINEL')
                with self.assertRaisesRegex(ValueError, 'parser_static_bytes_mismatch'):
                    build.seal(args)
                static.write_bytes(original_static)
                (root / 'Cargo.lock').write_text('tampered')
                with self.assertRaisesRegex(ValueError, 'build_source_changed'):
                    build.seal(args)
            finally:
                os.chdir(previous)
                if env_before is None:
                    os.environ.pop('GITHUB_ENV', None)
                else:
                    os.environ['GITHUB_ENV'] = env_before

    def test_unsupported_job_env_context_detected(self):
        workflow = self.workflow.replace('CARGO_TARGET_DIR: ${{ github.workspace }}/.issue686/target',
                                         'CARGO_TARGET_DIR: ${{ runner.temp }}/issue686-target')
        with self.assertRaisesRegex(ValueError, 'unsupported_job_env_context'):
            build.validate_candidate_workflow(workflow)

    def test_stage_owner_is_separate_from_parser_build(self):
        self.assertIn('name: Build source-bound Intel parser archive', self.workflow)
        self.assertIn('name: Stage verified Intel parser inputs', self.workflow)
        stage = self.workflow.split('name: Stage verified Intel parser inputs', 1)[1].split('      - name:', 1)[0]
        self.assertIn('--stage parser-stage', stage)
        self.assertIn('--public .issue686-status/status.jsonl', stage)

    def test_stage_failure_emits_only_fixed_reason(self):
        result = subprocess.run([sys.executable, 'scripts/release/intel_candidate_build.py',
            'stage', '--source', 'PRIVATE_SENTINEL', '--bundle', '/not-used'],
            text=True, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.strip(), 'INTEL_CANDIDATE_STAGE:source_sha_required')
        self.assertNotIn('PRIVATE_SENTINEL', result.stdout + result.stderr)
