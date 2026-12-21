import contextlib
import io
import json
import os
import subprocess
import textwrap
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from scripts.release import candidate_diagnostics as diagnostics


class CandidateDiagnosticsTests(unittest.TestCase):
    def test_real_failure_status_survives_cleanup_without_sentinel(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            debug = root / 'debug' / 'parser.log'
            public = root / 'public' / 'status.jsonl'
            console = io.StringIO()
            with contextlib.redirect_stdout(console):
                code = diagnostics.execute('a' * 40, 'parser-build', debug, public,
                    [sys.executable, '-c', 'print("PRIVATE_SENTINEL"); raise SystemExit(3)'])
            self.assertEqual(code, 3)
            self.assertIn('PRIVATE_SENTINEL', debug.read_text())
            shutil.rmtree(debug.parent)
            self.assertFalse(debug.exists())
            expected = {'schema': 'alopex.candidate-stage-status/v1', 'source': 'a' * 40,
                'stage': 'parser-build', 'outcome': 'failed', 'reason': 'command_failed', 'exit_code': 3}
            self.assertEqual(json.loads(public.read_text()), expected)
            self.assertEqual(json.loads(console.getvalue()), expected)
            self.assertNotIn('PRIVATE_SENTINEL', public.read_text() + console.getvalue())
            self.assertNotIn(str(root), public.read_text() + console.getvalue())

    def test_known_reason_survives_unknown_reason_injection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with contextlib.redirect_stdout(io.StringIO()):
                diagnostics.execute('b' * 40, 'parser-stage', root / 'debug' / 'stage.log',
                    root / 'public' / 'status.jsonl', [sys.executable, '-c',
                    'print("INTEL_CANDIDATE_STAGE:parser_source_identity_mismatch"); '
                    'print("INTEL_CANDIDATE_STAGE:PRIVATE_SENTINEL"); raise SystemExit(1)'])
            record = json.loads((root / 'public/status.jsonl').read_text())
            self.assertEqual(record['reason'], 'parser_source_identity_mismatch')
            self.assertNotIn('PRIVATE_SENTINEL', json.dumps(record))

    def test_public_file_inside_cleanup_root_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, 'separate_public_status_required'):
                diagnostics.execute('a' * 40, 'seal', root / 'raw.log', root / 'status.jsonl', ['true'])

    def test_actual_workflow_cleanup_preserves_status_and_deletion_mutation_is_detected(self):
        workflow = Path('.github/workflows/alopex-py-release.yml').read_text()
        section = workflow.split('name: Recover owned regenerable outputs', 1)[1]
        cleanup = textwrap.dedent(section.split('        run: |\n', 1)[1].split('\n      - ', 1)[0])
        for mutate in (False, True):
            with self.subTest(delete_public_status=mutate), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                public = root / 'status/status.jsonl'
                debug = root / 'debug/parser.log'
                with contextlib.redirect_stdout(io.StringIO()):
                    diagnostics.execute('c' * 40, 'parser-build', debug, public,
                        [sys.executable, '-c', 'print("PRIVATE_SENTINEL"); raise SystemExit(9)'])
                command = cleanup.replace('"$DEBUG_DIR"', '"$DEBUG_DIR" "$PUBLIC_STATUS_DIR"') if mutate else cleanup
                subprocess.run(['bash', '-euo', 'pipefail', '-c', command], check=True,
                    env=dict(os.environ, CARGO_TARGET_DIR=str(root / 'target'), RUNNER_TEMP=str(root / 'temp'),
                             DEBUG_DIR=str(debug.parent), PUBLIC_STATUS_DIR=str(public.parent)))
                self.assertFalse(debug.exists())
                self.assertEqual(public.exists(), not mutate)
                if public.exists():
                    record = json.loads(public.read_text())
                    self.assertEqual((record['stage'], record['reason'], record['exit_code']),
                                     ('parser-build', 'command_failed', 9))

    def test_status_upload_is_always_after_cleanup(self):
        workflow = Path('.github/workflows/alopex-py-release.yml').read_text()
        self.assertLess(workflow.index('name: Recover owned regenerable outputs'),
                        workflow.index('name: Preserve allowlisted stage status after cleanup'))
        upload = workflow.split('name: Preserve allowlisted stage status after cleanup', 1)[1]
        self.assertIn('if: ${{ always() }}', upload)
        self.assertIn('path: .issue686-status/status.jsonl', upload)
        self.assertNotIn('DEBUG_DIR', upload)
