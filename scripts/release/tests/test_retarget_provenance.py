"""Real Git transformation checks; these do not simulate native wheel builds."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location('bounded', ROOT / 'scripts/release/bounded_maturin.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        def git(*args):
            return subprocess.check_output(['git', '-C', str(self.root), *args], stderr=subprocess.DEVNULL)
        self.git = git
        git('init')
        for name, raw in {m.HELPER: (ROOT / m.HELPER).read_bytes(), m.SUPPORT: ('const REQUIRED_ALOPEX_VERSION: &str = "0.8.0";\nconst VENDOR_MANIFEST_SHA256: &str = "' + '0'*64 + '";\n').encode(), m.VENDOR + '/parser-vendor-manifest.json': b'{}', 'Cargo.lock': b'lock', 'other': b'original'}.items():
            p = self.root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(raw)
        git('add', '.')
        git('-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', 'commit', '-m', 'fixture')
        self.manifest = self.root / 'input.json'
        self.manifest.write_text(json.dumps({'schema': 'alopex-parser-vendor-manifest-v2', 'contract_version': '0.28.0', 'alopex_version': '0.8.17', 'assets': [{'target': t, 'library': {'sha256': '1'*64, 'size': 1}} for t in ('aarch64-apple-darwin', 'x86_64-pc-windows-msvc', 'x86_64-unknown-linux-gnu')]}))
        self.env = patch.dict(os.environ, PARSER_MANIFEST=str(self.manifest))
        self.env.start()
        self.addCleanup(self.env.stop)
    def transform(self):
        subprocess.run(['python3', str(self.root / m.HELPER), '--manifest', str(self.manifest), '--vendor-dir', str(self.root / m.VENDOR), '--build-support', str(self.root / m.SUPPORT)], check=True)
    def test_clean_and_legitimate_replay_then_postbuild_mutation(self):
        clean = m.source_identity(self.root)
        self.transform()
        transformed = m.source_identity(self.root)
        self.assertEqual({k: transformed[k] for k in clean}, clean)
        self.assertIn('transformation', transformed)
        (self.root / m.SUPPORT).write_bytes(b'changed after build')
        with self.assertRaises(RuntimeError): m.source_identity(self.root)
    def test_reject_mutations(self):
        for name in ('other', m.HELPER, 'Cargo.lock', m.SUPPORT):
            with self.subTest(name=name):
                self.git('reset', '--hard', 'HEAD')
                self.transform()
                with (self.root / name).open('ab') as f: f.write(b'mutation')
                with self.assertRaises(RuntimeError): m.source_identity(self.root)
    def test_wrong_manifest_digest_and_consumer_replay(self):
        self.transform()
        identity = m.source_identity(self.root)
        _, independently_replayed = m.replay_transformation(self.root, identity['sha'], self.manifest)
        self.assertEqual(identity['transformation'], independently_replayed)
        data = json.loads(self.manifest.read_text())
        data['assets'][0]['library']['sha256'] = '2' * 64
        self.manifest.write_text(json.dumps(data))
        with self.assertRaises(RuntimeError): m.source_identity(self.root)

    def test_extra_vendor_and_symlink(self):
        self.transform()
        extra = self.root / m.VENDOR / 'parser-vendor-manifest-v0.8.18.json'
        extra.write_bytes(b'{}')
        with self.assertRaises(RuntimeError): m.source_identity(self.root)
        extra.unlink()
        p = self.root / m.SUPPORT
        p.unlink()
        p.symlink_to(self.manifest)
        with self.assertRaises(RuntimeError): m.source_identity(self.root)

if __name__ == '__main__': unittest.main()
