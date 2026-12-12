import contextlib
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch
import supplied_wheel_driver as driver
from integrated_runtime_fixture import fixture


class DriverTests(unittest.TestCase):
    def test_legacy_check_only_reports_prerequisites_without_candidate_pins(self):
        root, request, _ = fixture(self)
        controlled = request.pop('producer_request')
        def write(name, data):
            path = root / name
            path.write_text(json.dumps(data, default=str, sort_keys=True, separators=(',', ':'))+'\n')
            return str(path)
        args = ['--input', write('input.json', request),
                '--producer-request', write('controlled.json', controlled),
                '--check-only']
        output = io.StringIO()
        with patch('windows_overflow_public.PublicAcceptance', side_effect=AssertionError('native boundary')), \
                contextlib.redirect_stdout(output):
            self.assertEqual(driver.main(args), 0)
        result = json.loads(output.getvalue())
        self.assertTrue(result['input_admitted'])
        self.assertEqual(result['unknown_native_prerequisites'], [
            'hosted Windows workflow identity and runner admission',
            'queue deadline and complete execution time budget',
            'physical volumes and available storage',
            'native offline dependency inventory and digests',
            'six controlled conditions and paired public-API cost inputs',
        ])
        self.assertFalse(result['ordinary_completed'])
        self.assertFalse(result['release_qualified'])

    def test_real_admission_cli(self):
        root, request, _ = fixture(self)
        controlled = request.pop('producer_request')
        def write(name, data):
            path = root / name
            path.write_text(json.dumps(data, default=str, sort_keys=True, separators=(',', ':'))+'\n')
            return str(path)
        args = ['--input', write('input.json', request), '--producer-request', write('controlled.json', controlled),
                '--check-only', '--candidate-commit', request['source_sha'],
                '--candidate-tree', request['source_tree'],
                '--candidate-lock-sha256', request['cargo_lock_sha256']]
        output = io.StringIO()
        with patch('windows_overflow_public.PublicAcceptance', side_effect=AssertionError('native boundary')), contextlib.redirect_stdout(output):
            self.assertEqual(driver.main(args), 0)
        result = json.loads(output.getvalue())
        self.assertTrue(result['input_admitted'])
        self.assertEqual(result['candidate_source_proof']['identity'], {
            'commit': request['source_sha'], 'tree': request['source_tree'],
            'cargo_lock_sha256': request['cargo_lock_sha256']})
        self.assertTrue(result['candidate_source_proof']['request_matches'])
        self.assertFalse(result['candidate_source_proof']['qualification_ready'])
        self.assertFalse(result['ordinary_completed'])
        self.assertFalse(result['release_qualified'])
        # Native execution remains mocked; verify that dispatch selects a
        # phase accepted by the real shared watchdog, unlike "ordinary".
        from types import SimpleNamespace
        from windows_overflow_common import projected_full_time
        runner = SimpleNamespace(work=root/'owned-runtime', state={'owned': True})
        def prepare():
            runner.work.mkdir()
            (runner.work/'sentinel').write_text('owned')
        runner.prepare = prepare
        output = io.StringIO()
        with patch('windows_overflow_public.PublicAcceptance', return_value=runner) as constructor, \
             patch.object(driver.release_runtime, 'ordinary') as ordinary, \
             contextlib.redirect_stdout(output):
            self.assertEqual(driver.main(args[:4]), 0)
        constructor.assert_called_once_with('normal')
        ordinary.assert_called_once()
        self.assertGreater(projected_full_time(0, 1, constructor.call_args.args[0], 0), 0)
        self.assertFalse(runner.work.exists())
        self.assertTrue(json.loads(output.getvalue())['ordinary_completed'])
        self.assertFalse(json.loads(output.getvalue())['release_qualified'])
        Path(request['runtime_wheels'][0]['path']).unlink()
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(driver.main(args), 1)

    def test_check_only_rejects_a_different_candidate_pin(self):
        root, request, _ = fixture(self)
        controlled = request.pop('producer_request')
        def write(name, data):
            path = root / name
            path.write_text(json.dumps(data, default=str, sort_keys=True, separators=(',', ':'))+'\n')
            return str(path)
        args = ['--input', write('input.json', request),
                '--producer-request', write('controlled.json', controlled),
                '--check-only', '--candidate-commit', '0' * 40,
                '--candidate-tree', request['source_tree'],
                '--candidate-lock-sha256', request['cargo_lock_sha256']]
        output = io.StringIO()
        with patch('windows_overflow_public.PublicAcceptance', side_effect=AssertionError('native boundary')), \
             contextlib.redirect_stdout(output):
            self.assertEqual(driver.main(args), 1)
        result = json.loads(output.getvalue())
        self.assertEqual(result['error'], 'candidate source identity mismatch')
        self.assertFalse(result['release_qualified'])

    def test_duplicate_input_rejected(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/'input.json'
            p.write_text('{"x":1,"x":2}\n')
            with self.assertRaises(ValueError):
                driver.load(p)
