import hashlib
import sys
import tempfile
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from qualify_intel_candidate import preflight, translated_state
import errno

class IntelCandidate(unittest.TestCase):
    def test_native_refusal_precedes_execution(self):
        with self.assertRaisesRegex(ValueError, 'native_intel_required'):
            preflight('a'*40, {}, system='Darwin', machine='arm64')
    def test_literal_payload_and_changed_bytes(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'artifact';p.write_bytes(b'abc')
            digest='ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
            preflight('a'*40, {'cli':(p,digest)}, system='Darwin', machine='x86_64')
            p.write_bytes(b'PRIVATE_SENTINEL')
            with self.assertRaisesRegex(ValueError,'artifact_digest_mismatch'):
                preflight('a'*40, {'cli':(p,digest)},system='Darwin',machine='x86_64')
    def test_invalid_source(self):
        with self.assertRaisesRegex(ValueError,'invalid_source'):preflight('branch',{})
    def test_symlink_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'source';p.write_bytes(b'abc');link=Path(d)/'link';link.symlink_to(p)
            with self.assertRaisesRegex(ValueError,'regular_artifact_required'):
                preflight('a'*40,{'cli':(link,'0'*64)},system='Darwin',machine='x86_64')

    def test_apple_translation_contract(self):
        self.assertEqual(translated_state(0), 0)
        self.assertEqual(translated_state(1), 1)
        self.assertEqual(translated_state(0, errno.ENOENT), 0)
        with self.assertRaisesRegex(ValueError, 'translation_probe_failed'):
            translated_state(0, errno.EPERM)
        with self.assertRaisesRegex(ValueError, 'translation_probe_failed'):
            translated_state(7)
