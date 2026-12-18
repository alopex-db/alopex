"""Stage decisions and real local entrypoint regressions."""
import copy
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from scripts.ci.check_verification_stage import expected_results, validate, HEAVY
from scripts.ci.check_reused_job_set import OWNERS, validate as validate_reused_jobs
from scripts.ci.check_qualification import qualified

ROOT = Path(__file__).resolve().parents[2]
# Literal provider-facing evidence, independent from the implementation's set.
NAMES = ('CI Success', 'Rustfmt', 'SQL transaction model', 'Clippy', 'Clippy (beta)',
         'Code Coverage', 'Security Audit', 'Test Suite (macos-latest, stable)',
         'Test Suite (ubuntu-latest, beta)', 'Build (ubuntu-latest)',
         'Build (macos-latest)', 'Build (windows-latest)',
         'v0.8 Implementation Surface Contract (ubuntu-latest)')
SHA = 'a' * 40


class StageTests(unittest.TestCase):
    def needs(self, event, product='true', security='true', hnsw='false'):
        production = 'false' if event == 'pull_request' else product
        owner = 'true' if event in {'pull_request', 'push'} and product == 'true' else 'false'
        process = 'true' if event == 'pull_request' or event == 'push' and product == 'false' else 'false'
        result = {name: {'result': value} for name, value in expected_results(
            event, production, security, hnsw, owner=owner, process=process).items()}
        result['release-reuse']['outputs'] = {'reuse': 'false'} if result['release-reuse']['result'] == 'success' else {}
        domains = (['ci', 'security'] if security == 'true' else ['docs']) if event == 'pull_request' else (['product:alopex-core', 'crate:alopex-core'] if product == 'true' else ['docs']) if event == 'push' else []
        packages = []
        if event == 'pull_request' and product == 'true':
            domains.extend(['crate:alopex-core', 'product:alopex-core'])
            packages.append('alopex-core')
        if event == 'push' and product == 'true':
            packages.append('alopex-core')
        result['scope']['outputs'] = {'production': production, 'raw_production': production,
                                      'event_name': event,
                                      'security': security, 'hnsw_contract': hnsw,
                                      'owner': owner, 'process': process,
                                      'domains': json.dumps(domains), 'packages': json.dumps(packages)}
        result['scope']['outputs']['source_sha'] = SHA
        return result

    def test_literal_stage_owners(self):
        pr = expected_results('pull_request', 'false', 'true', 'false', owner='true')
        self.assertEqual({name for name, value in pr.items() if value == 'skipped'},
                         {'hnsw-contract', 'fmt', 'formal', 'clippy', 'clippy-beta', 'test',
                          'coverage', 'build', 'v08-release-gate'})
        full = expected_results('push', 'true', 'true', 'true')
        self.assertEqual({name for name, value in full.items() if value == 'skipped'}, {'process-checks', 'pr-owner'})
        with self.assertRaises(ValueError):
            expected_results('workflow_dispatch', 'false', 'true', 'false')
        with self.assertRaises(ValueError):
            expected_results('pull_request', 'true', 'true', 'false')
        self.assertEqual(expected_results('push', 'true', 'true', 'false', 'refs/heads/integration/v0.8.18-candidate')['release-reuse'], 'success')

    def test_test_only_main_pushes_keep_their_language_owner_without_full_rust_matrix(self):
        python_case = expected_results('push', 'false', 'false', 'false',
                                       owner='true', process='false')
        self.assertEqual(python_case['pr-owner'], 'success')
        self.assertEqual(python_case['test'], 'skipped')
        self.assertEqual(python_case['build'], 'skipped')
        nim_case = expected_results('push', 'false', 'false', 'false',
                                    owner='false', process='false')
        self.assertEqual(nim_case['pr-owner'], 'skipped')
        self.assertEqual(nim_case['build'], 'skipped')
        mixed = expected_results('push', 'true', 'true', 'false',
                                 owner='true', process='true')
        self.assertEqual(mixed['process-checks'], 'success')
        self.assertEqual(mixed['test'], 'success')

    def test_every_dependency_failure_skip_and_omission_is_rejected(self):
        for event, product in (('push', 'true'), ('push', 'false'), ('workflow_dispatch', 'true'), ('pull_request', 'true'), ('pull_request', 'false')):
            for security in ('true', 'false'):
                for hnsw in ('true', 'false'):
                    needs = self.needs(event, product, security, hnsw)
                    self.assertTrue(validate(needs, event))
                    for name in needs:
                        for state in ('failure', 'cancelled', 'skipped', 'success'):
                            if state == needs[name]['result']:
                                continue
                            changed = copy.deepcopy(needs)
                            changed[name]['result'] = state
                            self.assertFalse(validate(changed, event), (event, name, state))
                        changed = copy.deepcopy(needs)
                        del changed[name]
                        self.assertFalse(validate(changed, event))

    def test_full_evidence_rejects_pr_wrong_sha_missing_or_failed_jobs(self):
        run = {'event': 'push', 'headSha': SHA, 'status': 'completed', 'conclusion': 'success',
               'jobs': [{'name': name, 'conclusion': 'success'} for name in NAMES]}
        self.assertTrue(qualified(run, SHA))
        self.assertTrue(qualified(dict(run, event='workflow_dispatch'), SHA))
        for key, value in (('event', 'pull_request'), ('headSha', 'b' * 40), ('status', 'in_progress'), ('conclusion', 'failure')):
            self.assertFalse(qualified(dict(run, **{key: value}), SHA))
        for i in range(len(NAMES)):
            partial = copy.deepcopy(run)
            partial['jobs'].pop(i)
            self.assertFalse(qualified(partial, SHA))
            for state in ('skipped', 'failure', 'cancelled', None):
                partial = copy.deepcopy(run)
                partial['jobs'][i]['conclusion'] = state
                self.assertFalse(qualified(partial, SHA))

    def test_release_route_requires_complete_source_bound_receipt(self):
        release = self.needs('push', product='false', security='true')
        release['scope']['outputs']['raw_production'] = 'true'
        release['scope']['outputs']['domains'] = '[]'
        release['release-reuse']['outputs'] = {
            'reuse': 'true', 'source_sha': SHA, 'release_tag': 'v0.8.18',
            'release_sha': 'b' * 40, 'qualification_run': '123',
            'report': 'run-456-1.json',
        }
        self.assertTrue(validate(release, 'push', SHA))
        for field, value in (
            ('source_sha', 'c' * 40), ('release_tag', 'release-like'),
            ('release_sha', 'invalid'), ('qualification_run', ''), ('report', 'fake.json'),
        ):
            with self.subTest(field=field):
                changed = copy.deepcopy(release)
                changed['release-reuse']['outputs'][field] = value
                self.assertFalse(validate(changed, 'push', SHA))
        self.assertFalse(validate(release, 'pull_request', SHA))
        release['release-reuse']['outputs']['reuse'] = 'false'
        self.assertFalse(validate(release, 'push', SHA))
        dispatch = self.needs('workflow_dispatch', product='true', security='true')
        dispatch['scope']['outputs']['raw_production'] = 'false'
        self.assertTrue(validate(dispatch, 'workflow_dispatch', SHA))

    def test_pr_owner_receipt_rejects_hidden_product_or_audit_domain(self):
        focused = self.needs('pull_request', product='true', security='false')
        self.assertTrue(validate(focused, 'pull_request', SHA, 'refs/pull/3/merge'))
        for field, value in (
            ('owner', 'false'), ('packages', '[]'),
            ('security', 'true'), ('domains', '["docs", "crate:alopex-core", "security"]'),
        ):
            changed = copy.deepcopy(focused)
            changed['scope']['outputs'][field] = value
            self.assertFalse(validate(changed, 'pull_request', SHA, 'refs/pull/3/merge'), field)
        focused['pr-owner']['result'] = 'skipped'
        self.assertFalse(validate(focused, 'pull_request', SHA, 'refs/pull/3/merge'))

    def test_other_workflow_aggregates_require_exact_job_sets(self):
        receipt = {
            'reuse': 'true', 'source_sha': SHA, 'release_tag': 'v0.8.18',
            'release_sha': 'b' * 40, 'qualification_run': '123',
            'report': 'run-456-1.json',
        }
        for owner, names in OWNERS.items():
            with self.subTest(owner=owner):
                ordinary = {'release-reuse': {'result': 'success', 'outputs': {'reuse': 'false'}}}
                ordinary.update({name: {'result': 'success'} for name in names})
                key = 'product' if owner == 'compatibility' else 'native'
                ordinary['domain-scope'] = {'result': 'success', 'outputs': {key: 'true', 'source_sha': SHA}}
                self.assertTrue(validate_reused_jobs(ordinary, owner, SHA))
                if owner != 'compatibility':
                    pr = copy.deepcopy(ordinary)
                    self.assertTrue(validate_reused_jobs(pr, owner, SHA, 'pull_request', 'refs/pull/1/merge'))
                self.assertTrue(validate_reused_jobs(ordinary, owner, SHA))
                released = {'release-reuse': {'result': 'success', 'outputs': receipt}}
                released.update({name: {'result': 'skipped'} for name in names})
                released['domain-scope'] = {'result': 'success', 'outputs': {key: 'false', 'source_sha': SHA}}
                self.assertTrue(validate_reused_jobs(released, owner, SHA))
                process = copy.deepcopy(released)
                process['release-reuse']['outputs'] = {'reuse': 'false'}
                self.assertTrue(validate_reused_jobs(process, owner, SHA))
                for name in names:
                    changed = copy.deepcopy(released)
                    changed[name]['result'] = 'success'
                    self.assertFalse(validate_reused_jobs(changed, owner, SHA))
                    changed = copy.deepcopy(ordinary)
                    changed[name]['result'] = 'skipped'
                    self.assertFalse(validate_reused_jobs(changed, owner, SHA))
                changed = copy.deepcopy(released)
                changed['release-reuse']['outputs']['source_sha'] = 'c' * 40
                self.assertFalse(validate_reused_jobs(changed, owner, SHA))

    def test_native_build_upload_matches_cargo_binary(self):
        manifest = (ROOT / "crates/alopex-cli/Cargo.toml").read_text()
        self.assertRegex(manifest, r'(?m)^\[\[bin\]\]\s+name = "alopex"$')
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        build = workflow.split("\n  build:\n", 1)[1].split("\n  v08-release-gate:", 1)[0]
        upload = build.split("      - name: Upload artifacts\n", 1)[1].split("      - ", 1)[0]
        self.assertIn("path: target/release/alopex${{ runner.os == 'Windows' && '.exe' || '' }}", upload)
        self.assertIn("if-no-files-found: error", upload)

    def test_workflow_and_shared_command_contract(self):
        source = (ROOT / '.github/workflows/ci.yml').read_text()
        jobs = dict(re.findall(r'\n  ([a-z][a-z0-9-]*):\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)', source, re.S))
        for name in HEAVY:
            self.assertIn("if: needs.scope.outputs.production == 'true' && github.event_name != 'pull_request'", jobs[name])
        self.assertIn("raw_production=true\\nproduction=true\\nsecurity=true", jobs['scope'])
        self.assertIn("types: [opened, synchronize, reopened, labeled, unlabeled]", source)
        self.assertIn("contains(github.event.pull_request.labels.*.name, 'development-process')", jobs['scope'])
        self.assertIn('scripts/ci/check_process_intent.py "${EVENT_NAME}" "${PROCESS_LABEL}"', jobs['scope'])
        self.assertIn("EVENT_NAME}\" == 'workflow_dispatch'", jobs['scope'])
        self.assertIn('CI_NEEDS: ${{ toJSON(needs) }}', jobs['ci-success'])
        self.assertIn('uses: ./.github/workflows/published-main-reuse.yml', jobs['release-reuse'])
        self.assertIn('CI_SOURCE_SHA: ${{ github.sha }}', jobs['ci-success'])
        self.assertIn('scripts/ci/check_verification_stage.py', jobs['ci-success'])
        self.assertIn("needs.scope.outputs.owner == 'true'", jobs['pr-owner'])
        self.assertIn("needs.scope.outputs.production == 'true' && github.event_name != 'pull_request'", jobs['build'])
        self.assertIn('scripts/ci/select_verification_domains.py', jobs['scope'])
        self.assertNotIn('scripts/ci/classify-change-scope.sh "${base_sha}"', jobs['scope'])
        shared = (ROOT / 'scripts/ci/run-verification.sh').read_text()
        for literal in ('cargo test --workspace --features lane_ci --timings',
                        'cargo llvm-cov --workspace --features lane_ci --lcov --output-path lcov.info -- --skip e2e_',
                        'cargo clippy --all-targets --all-features -- -D warnings',
                        'cargo nextest run -p alopex-py --features lane_ci --no-fail-fast'):
            self.assertIn(literal, shared)
        for name, profile in (('test', 'workspace'), ('coverage', 'coverage'), ('v08-release-gate', 'surface')):
            self.assertIn('run-verification.sh ' + profile, jobs[name])
        for relative in ('.github/workflows/release.yml', 'scripts/release/prepare-python-release.sh'):
            consumer = (ROOT / relative).read_text()
            self.assertIn('.event == \"push\" or .event == \"workflow_dispatch\"', consumer)
            self.assertIn('check_qualification.py', consumer)
            self.assertIn('--json event,headSha,status,conclusion,jobs', consumer)

    def test_real_aggregate_entrypoint(self):
        command = [sys.executable, str(ROOT / 'scripts/ci/check_verification_stage.py')]
        for value, code in ((self.needs('push'), 0), ({}, 1), (self.needs('pull_request'), 1)):
            result = subprocess.run(command, env={**os.environ, 'CI_NEEDS': json.dumps(value), 'CI_EVENT': 'push', 'CI_REF': 'refs/heads/main', 'CI_SOURCE_SHA': SHA}, capture_output=True)
            self.assertEqual(result.returncode, code)
        process = self.needs('push', product='false', security='true')
        self.assertTrue(validate(process, 'push', SHA))
        self.assertFalse(validate(process, 'push', 'b' * 40))
        process['process-checks']['result'] = 'skipped'
        self.assertFalse(validate(process, 'push', SHA))


class DriverTests(unittest.TestCase):
    def test_real_git_execution_receipt_failure_source_change_and_busy_lock(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'repo'
            (root / 'scripts/ci').mkdir(parents=True)
            (root / 'scripts/verify-development.py').write_bytes((ROOT / 'scripts/verify-development.py').read_bytes())
            (root / 'scripts/ci/local_tool_identity.py').write_bytes(
                (ROOT / 'scripts/ci/local_tool_identity.py').read_bytes())
            shared = root / 'scripts/ci/run-verification.sh'
            shared.write_text('#!/bin/sh\nexit 0\n')
            subprocess.run(['git', 'init', '-q', str(root)], check=True)
            subprocess.run(['git', '-C', str(root), 'add', '.'], check=True)
            subprocess.run(['git', '-C', str(root), '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'fixture'], check=True)
            receipt = Path(temp) / 'receipt.json'
            target = Path(temp) / 'shared-target'
            cmd = [sys.executable, str(root / 'scripts/verify-development.py'), 'contracts', '--receipt', str(receipt), '--target-dir', str(target)]
            result = subprocess.run(cmd, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            record = json.loads(receipt.read_text())
            self.assertEqual(record['command'], ['bash', 'scripts/ci/run-verification.sh', 'contracts'])
            first = record['source']['source_digest']
            shared.write_text('#!/bin/sh\n# changed input\nexit 0\n')
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 0)
            self.assertNotEqual(json.loads(receipt.read_text())['source']['source_digest'], first)
            for body in ('#!/bin/sh\nexit 7\n', '#!/bin/sh\nprintf changed > new-source\n'):
                shared.write_text(body)
                self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
                self.assertFalse(receipt.exists())
            shared.write_text('#!/bin/sh\nexit 0\n')
            (target / '.alopex-verification-lock').mkdir()
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertFalse(receipt.exists())
            self.assertTrue((target / '.alopex-verification-lock').exists())

    def test_native_receipts_use_prepared_runtime_and_rebuild_parser(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("verify_development", ROOT / "scripts/verify-development.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(module.command("workspace", []),
                         ["bash", "scripts/run-lane-ci.sh", "--python-command", "python3",
                          "scripts/ci/run-local-verification.py", "workspace"])
        runner = (ROOT / "scripts/run-lane-ci.sh").read_text()
        self.assertIn('parser_needs_build="${ALOPEX_VERIFY_REBUILD_PARSER:-0}"', runner)
        driver = (ROOT / "scripts/verify-development.py").read_text()
        self.assertIn("env['ALOPEX_VERIFY_REBUILD_PARSER'] = '1'", driver)
        self.assertIn("env.setdefault('RUSTFLAGS', '-D warnings')", driver)
        surface = (ROOT / "scripts/ci/prepare-local-surface.sh").read_text()
        self.assertLess(surface.index('bash scripts/test-nim-parser.sh --backend'),
                        surface.index('if bash scripts/test-nim-parser.sh'))
        self.assertIn('--controlled-failure', surface)

    def test_unknown_shared_profile(self):
        result = subprocess.run(['bash', str(ROOT / 'scripts/ci/run-verification.sh'), 'unknown'], capture_output=True)
        self.assertEqual(result.returncode, 2)


if __name__ == '__main__':
    unittest.main()
