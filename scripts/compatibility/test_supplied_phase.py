"""Real source/producer admission; no native Windows qualification."""
import json
import copy
import contextlib
import io
from pathlib import Path
from types import SimpleNamespace
import unittest
from integrated_runtime_fixture import fixture
import supplied_phase


class SuppliedPhaseTests(unittest.TestCase):
    def runner(self):
        root, request, _ = fixture(self)
        producer = request.pop('producer_request')
        def save(name, value):
            path = root / name
            path.write_text(json.dumps(value, sort_keys=True, separators=(',', ':'), default=str)+'\n')
            return path
        a, b = save('input.json', request), save('controlled.json', producer)
        r = SimpleNamespace(state={}, phase='prepare', env={'GITHUB_RUN_ID':'1', 'GITHUB_RUN_ATTEMPT':'1'}, parser=root/'staged')
        return r, request, a, b

    def test_real_admission_stage_and_rebind(self):
        r, request, a, b = self.runner()
        admitted = supplied_phase.admit(r, a, b)
        supplied_phase.stage_parser(r, admitted)
        self.assertTrue((r.parser/'alopex_sql_parser.dll').is_file())
        self.assertTrue((r.parser/'CONTRACT_VERSION').is_file())
        r.phase = 'normal'
        supplied_phase.admit(r, a, b)
        r.env['GITHUB_RUN_ATTEMPT'] = '2'
        with self.assertRaisesRegex(ValueError, 'binding changed'):
            supplied_phase.admit(r, a, b)

    def test_changed_wheel_pin_rejected(self):
        r, request, a, b = self.runner()
        supplied_phase.admit(r, a, b)
        Path(request['parser_input']['wheel_path']).write_bytes(b'changed')
        r.phase = 'legacy'
        with self.assertRaises((ValueError, AssertionError)):
            supplied_phase.admit(r, a, b)

    def test_native_only_stub_retains_exact_wheel_for_current_reader(self):
        import release_runtime
        import zipfile
        r, _, a, b = self.runner()
        request = supplied_phase.admit(r, a, b)
        r.work = a.parent / 'work'
        r.work.mkdir()
        site = a.parent / 'site'
        site.mkdir()
        r.python = 'native-python'
        calls = []
        def run(argv, **kwargs):
            calls.append((argv, kwargs))
            if 'venv' in argv:
                (r.work/'runtime').mkdir()
            if 'install' in argv:
                with zipfile.ZipFile(request['parser_input']['wheel_path']) as wheel:
                    wheel.extractall(site)
            if 'sysconfig;print' in str(argv):
                return str(site)
            if 'pytest' in argv:
                return '15 passed in 1.0s\n'
        r.run = run
        r.record_count = lambda key, count: r.state.update({key:count})
        result = release_runtime.ordinary(r, request, retain_runtime=True)
        self.assertFalse(result['release_qualified'])
        self.assertTrue((r.work/'runtime').exists())
        self.assertEqual(r.state['ordinary_python'],15)
        self.assertNotIn('PYTHONPATH', supplied_phase.current_env(r, request))
        self.assertTrue(any(str(Path(request['parser_input']['wheel_path']).resolve()) in list(map(str, argv)) for argv, _ in calls))
        self.assertFalse(any('cargo' in argv for argv, _ in calls))

    def test_full_parser_entry_and_changed_pin_cleanup(self):
        from windows_overflow_public import PublicAcceptance
        import windows_public_evidence as evidence
        from unittest.mock import Mock
        r, request, a, b = self.runner()
        supplied_phase.admit(r, a, b)
        runner = PublicAcceptance.__new__(PublicAcceptance)
        runner.__dict__.update(r.__dict__)
        runner.repo = Path(request['source_repo'])
        runner.supplied_input, runner.producer_request = a, b
        runner.suite = evidence.FULL
        runner.phases = evidence.PHASES[evidence.FULL]
        runner.phase = 'parser'
        runner.phase_started = __import__('time').time()
        runner.work = a.parent/'work'; runner.work.mkdir()
        runner.state_path = a.parent/'state.json'
        runner.state.update(completed=['prepare','toolchain'], error=None, owned=True, durations={})
        runner.time_guard = Mock()
        runner.parser_build = Mock(side_effect=AssertionError('unexpected parser build'))
        runner.execute()
        runner.parser_build.assert_not_called()
        self.assertEqual(runner.state['completed'][-1], 'parser')
        Path(request['parser_input']['wheel_path']).write_bytes(b'changed')
        runner.phase = 'normal'
        with self.assertRaises((ValueError, AssertionError)):
            runner.execute()
        self.assertFalse(runner.work.exists())
        self.assertEqual(runner.state['error'], 'SOURCE')

    def test_publish_receipt_binds_completed_legacy_cases_to_both_artifacts(self):
        from windows_public_evidence import EXPECTED_COUNTS, FULL
        from windows_overflow_common import OLD_WHEEL_SHA256
        r, _, a, b = self.runner()
        supplied_phase.admit(r, a, b)
        r.suite = FULL
        r.output = a.parent / 'output'
        r.state.update(
            counts=dict(EXPECTED_COUNTS[FULL]),
            completed=['prepare', 'toolchain', 'parser', 'normal', 'instrumented', 'legacy'],
            error=None,
            legacy_wheel_sha256=OLD_WHEEL_SHA256,
        )
        import windows_public_cases
        legacy_runtime = a.parent / 'legacy-runtime.bin'
        current_runtime = a.parent / 'current-runtime.bin'
        legacy_runtime.write_bytes(b'fixture legacy native runtime\x00')
        current_runtime.write_bytes(b'fixture current native runtime\x01')
        runtime_pair = windows_public_cases.runtime_pair(legacy_runtime, current_runtime)
        self.assertNotEqual(runtime_pair['legacy_sha256'], runtime_pair['current_sha256'])
        self.assertEqual(runtime_pair['legacy_sha256'], windows_public_cases.digest(legacy_runtime))
        self.assertEqual(runtime_pair['current_sha256'], windows_public_cases.digest(current_runtime))
        stale_pair = runtime_pair
        current_runtime.write_bytes(b'candidate runtime replaced before record\x02')
        recorded_pair = windows_public_cases.runtime_pair(legacy_runtime, current_runtime)
        self.assertNotEqual(stale_pair['current_sha256'], recorded_pair['current_sha256'])
        from windows_overflow_public import PublicAcceptance
        for case in supplied_phase.LEGACY_CASES:
            PublicAcceptance.record_legacy_compatibility_case(
                r, case, legacy_runtime, current_runtime)
        self.assertEqual(r.state['legacy_runtime_identities']['container'], recorded_pair)
        self.assertEqual(r.state['legacy_runtime_identities']['wal'], recorded_pair)
        supplied_phase.publish(r)
        path = r.output / 'supplied-result.json'
        actual = json.loads(path.read_text())
        sidecar_path = r.output / 'supplied-runtime-identities.json'
        sidecar = json.loads(sidecar_path.read_text())
        self.assertEqual(actual['schema'], 'alopex.windows-overflow-supplied/v1')
        self.assertEqual(actual['counts'], EXPECTED_COUNTS[FULL])
        self.assertFalse(actual['release_qualified'])
        import supplied_wheel_driver
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(supplied_wheel_driver.main([
                '--input', str(a), '--producer-request', str(b),
                '--audit-result', str(path), '--runtime-sidecar', str(sidecar_path)]), 0)
        self.assertTrue(json.loads(output.getvalue())['published_result_accepted'])

        mutations = {}
        missing = copy.deepcopy(actual)
        missing['compatibility_receipt']['cases'].pop()
        mutations['missing individual case'] = missing
        replaced = copy.deepcopy(actual)
        replaced['compatibility_receipt']['cases'][0]['case'] = 'container:substituted'
        mutations['replaced individual case'] = replaced
        swapped = copy.deepcopy(actual)
        receipt = swapped['compatibility_receipt']
        receipt['legacy_wheel_sha256'], receipt['current_wheel_sha256'] = (
            receipt['current_wheel_sha256'], receipt['legacy_wheel_sha256'])
        for case in receipt['cases']:
            case['legacy_wheel_sha256'], case['current_wheel_sha256'] = (
                case['current_wheel_sha256'], case['legacy_wheel_sha256'])
        mutations['old/current wheel identity swap'] = swapped
        runtime_swap = copy.deepcopy(actual)
        runtime_swap['compatibility_receipt']['cases'][0]['legacy_runtime_sha256'] = 'b' * 64
        mutations['old/current runtime identity swap'] = runtime_swap
        runtime_all_swap = copy.deepcopy(actual)
        ids = runtime_all_swap['compatibility_receipt']['runtime_identities']
        for pair in ids.values():
            pair['legacy_sha256'], pair['current_sha256'] = pair['current_sha256'], pair['legacy_sha256']
        for case in runtime_all_swap['compatibility_receipt']['cases']:
            case['legacy_runtime_sha256'], case['current_runtime_sha256'] = (
                case['current_runtime_sha256'], case['legacy_runtime_sha256'])
        mutations['all runtime rows and aggregate exchanged'] = runtime_all_swap
        other_source = copy.deepcopy(actual)
        other_source['compatibility_receipt']['source_sha'] = '0' * 40
        mutations['different source'] = other_source
        source_all_swap = copy.deepcopy(actual)
        source_all_swap['source_sha'] = '0' * 40
        source_all_swap['ordinary_asset']['source_sha'] = '0' * 40
        source_all_swap['compatibility_receipt']['source_sha'] = '0' * 40
        for case in source_all_swap['compatibility_receipt']['cases']:
            case['source_sha'] = '0' * 40
        mutations['all source identities exchanged'] = source_all_swap
        for label, mutation in mutations.items():
            with self.subTest(label=label):
                self.assertEqual(mutation['counts'], actual['counts'])
                path.write_text(json.dumps(mutation, sort_keys=True)+'\n')
                try:
                    import supplied_wheel_driver
                    with contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(supplied_wheel_driver.main([
                            '--input', str(a), '--producer-request', str(b),
                            '--audit-result', str(path), '--runtime-sidecar', str(sidecar_path)]), 1)
                finally:
                    path.write_text(json.dumps(actual, sort_keys=True)+'\n')
