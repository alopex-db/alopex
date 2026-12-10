import base64
import csv
import hashlib
import io
import tempfile
import unittest
from pathlib import Path
import zipfile
import release_runtime as runtime


class RuntimeTests(unittest.TestCase):
    def test_supplied_distribution_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site = root / 'site'
            site.mkdir()
            wheel = root / 'input.whl'
            files = {'alopex/__init__.py': b'package',
                     'alopex/_alopex.pyd': b'extension',
                     'alopex/native/alopex_sql_parser.dll': b'parser',
                     'alopex/native/CONTRACT_VERSION': b'1',
                     'alopex/native/SHA256SUMS': b'pinned',
                     'alopex-1.dist-info/METADATA': b'Name: alopex'}
            record = 'alopex-1.dist-info/RECORD'
            out = io.StringIO()
            writer = csv.writer(out)
            for name, data in files.items():
                writer.writerow([name, 'sha256=' + base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip('='), str(len(data))])
            writer.writerow([record, '', ''])
            files[record] = out.getvalue().encode()
            with zipfile.ZipFile(wheel, 'w') as archive:
                for name, data in files.items():
                    archive.writestr(name, data)
                    target = site / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(data)
            runtime.verify_installed_distribution(wheel, site)
            for name in ('alopex/_alopex.pyd', 'alopex/native/alopex_sql_parser.dll', 'alopex/native/SHA256SUMS', record):
                with self.subTest(name=name):
                    (site / name).write_bytes(b'altered')
                    with self.assertRaises(ValueError):
                        runtime.verify_installed_distribution(wheel, site)
                    (site / name).write_bytes(files[name])
            (site / 'alopex/injected.so').write_bytes(b'injected')
            with self.assertRaises(ValueError):
                runtime.verify_installed_distribution(wheel, site)

    def test_missing_provenance_never_executes(self):
        import windows_public_cases as cases
        with self.assertRaisesRegex(runtime.UnsupportedProvenance, 'NOT_QUALIFIED'):
            cases.normal(object(), release_input={'profile': 'release'})


class OrchestrationTests(unittest.TestCase):
    def test_admitted_boundary_and_install_failure_cleanup(self):
        # This isolates orchestration, not producer authenticity or Windows execution.
        from unittest.mock import Mock, patch
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dependency = root / 'pytest.whl'
            dependency.write_bytes(b'offline fixture')
            receipt = root / 'receipt.json'
            receipt.write_text(json.dumps(dict(owner='123-1', kind='windows')))
            request = dict(producer_input=dict(receipt_path=receipt, receipt_sha256='r'),
                           parser_input=dict(wheel_sha256='w', wheel_path='candidate.whl'), source_sha='s', source_repo=root,
                           producer_request=dict(owner='123-1', kind='windows', receipt_sha256='r',
                                                 source_sha='s', wheel_sha256='w'),
                           runtime_wheels=[dict(path=dependency, sha256=hashlib.sha256(dependency.read_bytes()).hexdigest())])
            r = Mock(work=root, python='python', env={})
            def run(argv, **kw):
                (root / 'runtime').mkdir(exist_ok=True)
            r.run.side_effect = run
            with patch('subprocess.check_output', return_value='s'), patch.object(runtime, 'verify_release_input', return_value={'inventory': {'artifacts': [{'name': 'candidate.whl', 'sha256': 'w'}]}}), patch.object(runtime, 'prepare') as install, patch('windows_public_cases.ordinary') as ordinary:
                result = runtime.ordinary(r, request)
                install.assert_called_once()
                ordinary.assert_called_once()
                self.assertFalse(result['release_qualified'])
                self.assertFalse((root / 'runtime').exists())
                install.reset_mock(); ordinary.reset_mock()
                install.side_effect = RuntimeError('installation failed')
                with self.assertRaises(RuntimeError):
                    runtime.ordinary(r, request)
                ordinary.assert_not_called()
                self.assertFalse((root / 'runtime').exists())
                install.reset_mock(); install.side_effect = None
                for bad in ({}, dict(request, producer_request=dict(request['producer_request'], owner='456-1'))):
                    with self.assertRaises(runtime.UnsupportedProvenance):
                        runtime.ordinary(r, bad)
                    install.assert_not_called()
                    ordinary.assert_not_called()

class IntegratedOrchestrationTests(unittest.TestCase):
    def test_real_admission_and_failures(self):
        from integrated_runtime_fixture import fixture
        from unittest.mock import Mock, patch
        import windows_public_cases as cases
        import copy, json
        root, request, receipt = fixture(self)
        site = root/'site'; site.mkdir()
        calls=[]
        fail_install=False
        def run(argv, **kwargs):
            calls.append(argv)
            if 'venv' in argv:
                (root/'runtime').mkdir()
            if 'install' in argv:
                if fail_install: raise RuntimeError('installation failed')
                with zipfile.ZipFile(request['parser_input']['wheel_path']) as z:
                    z.extractall(site)
            if kwargs.get('capture'): return str(site)
        runner=Mock(work=root, python='fixture-python', env={})
        runner.run.side_effect=run
        with patch.object(cases, 'ordinary') as boundary:
            result=cases.normal(runner, release_input=request)
            boundary.assert_called_once()
            self.assertFalse(result['release_qualified'])
            self.assertEqual(sum('venv' in c for c in calls),1)
            self.assertFalse((root/'runtime').exists())
            for mutation in ('source','parser','wheel','flags','controlled'):
                bad=copy.deepcopy(request); calls.clear(); boundary.reset_mock()
                original=request['producer_input']['receipt_path'].read_bytes()
                if mutation=='source': bad['source_tree']='0'*40
                if mutation=='parser': bad['parser_input']['manifest_sha256']='0'*64
                if mutation=='wheel': bad['parser_input']['wheel_sha256']='0'*64
                if mutation=='controlled': bad['producer_request']['owner']='456-1'
                if mutation=='flags':
                    altered=copy.deepcopy(receipt)
                    altered['producer']['build_flags'][next(iter(altered['producer']['build_flags']))]='debug'
                    path=bad['producer_input']['receipt_path']; path.write_text(json.dumps(altered))
                    bad['producer_input']['receipt_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
                    bad['producer_request']['receipt_sha256']=bad['producer_input']['receipt_sha256']
                try:
                    with self.assertRaises((ValueError, AssertionError)): cases.normal(runner, release_input=bad)
                    self.assertEqual(calls,[]); boundary.assert_not_called()
                finally: request['producer_input']['receipt_path'].write_bytes(original)
            # Untrusted result labels in inventory are never semantic proof.
            inventory=request['manifest_path']
            original_inventory=inventory.read_bytes()
            for label in ('partial', 'failed', 'mismatched-source', 'missing', 'not-run', 'unsupported'):
                with self.subTest(result_label=label):
                    payload=json.loads(inventory.read_bytes())
                    payload['condition_results']={key:label for key in 'abcdef'}
                    inventory.write_text(json.dumps(payload))
                    request['manifest_sha256']=hashlib.sha256(inventory.read_bytes()).hexdigest()
                    calls.clear()
                    with self.assertRaisesRegex(ValueError, 'unexpected fields'):
                        cases.normal(runner,release_input=request)
                    self.assertEqual(calls,[])
            inventory.write_bytes(original_inventory)
            request['manifest_sha256']=hashlib.sha256(original_inventory).hexdigest()
            fail_install=True
            with self.assertRaises(RuntimeError): cases.normal(runner,release_input=request)
            self.assertFalse((root/'runtime').exists())
            fail_install=False
            (root/'runtime').mkdir(); marker=root/'runtime'/'keep'; marker.write_text('keep')
            with self.assertRaisesRegex(ValueError,'fresh runtime'): cases.normal(runner,release_input=request)
            self.assertEqual(marker.read_text(),'keep')
