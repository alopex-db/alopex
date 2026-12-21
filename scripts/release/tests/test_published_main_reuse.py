"""Exact-tree and hosted-evidence contract for published main integration."""

from contextlib import contextmanager
import io
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_published_main_reuse as reuse

ROOT = Path(__file__).resolve().parents[3]


@contextmanager
def chdir(path):
    previous = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


class PublishedMainReuseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "tag.gpgsign", "false")
        self.write("Cargo.toml", "base\n")
        self.write("Cargo.lock", "base\n")
        self.write("crates/alopex-core/src/lib.rs", "base\n")
        self.write("docs/process.md", "base\n")
        self.commit("base")
        self.git("switch", "-q", "-c", "candidate")
        self.write("crates/alopex-core/src/lib.rs", "released\n")
        self.tag_sha = self.commit("released source")
        self.git("tag", "-a", "v0.2.0", "-m", "stable")
        self.git("switch", "-q", "main")
        self.write("docs/process.md", "main process\n")
        self.before = self.commit("main process")
        self.git("merge", "-q", "--no-ff", "--no-edit", "candidate")
        self.after = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], text=True).strip()

    def write(self, path, content):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")

    def test_exact_published_merge_with_process_overlay(self):
        with chdir(self.repo):
            self.assertEqual(reuse.incoming_release(self.before, self.after), ("v0.2.0", self.tag_sha))
            self.assertTrue(reuse.matching_inputs(self.tag_sha, self.after))

    def test_changed_build_inputs_reject_reuse(self):
        with chdir(self.repo):
            for path in (
                "Cargo.toml", "Cargo.lock", "crates/alopex-core/src/lib.rs",
                "crates/alopex-core/tests/contract.rs", "crates/alopex-core/README.md",
                "scripts/build-nim-parser.sh", ".github/actions/setup-nim-parser-toolchain/action.yml",
                "plugins/alopex-py/build.py", "vendor/dependency/src/lib.rs", ".gitattributes",
                "scripts/release/parser_asset_manifest.py",
            ):
                with self.subTest(path=path):
                    self.write(path, "not released\n")
                    changed = self.commit(path)
                    self.assertFalse(reuse.matching_inputs(self.tag_sha, changed))
                    self.git("reset", "-q", "--hard", self.after)

    def test_unowned_non_package_overlay_does_not_impersonate_product(self):
        with chdir(self.repo):
            self.write("unknown/driver.sh", "new input\n")
            changed = self.commit("unknown")
            self.assertTrue(reuse.matching_inputs(self.tag_sha, changed))
            with self.assertRaisesRegex(ValueError, "single release merge"):
                reuse.incoming_release(self.before, changed)

    def test_missing_old_or_lightweight_tag_rejects_reuse(self):
        with chdir(self.repo):
            with self.assertRaisesRegex(ValueError, "invalid push SHAs"):
                reuse.incoming_release("invalid", self.after)
            with self.assertRaisesRegex(ValueError, "single release merge"):
                reuse.incoming_release(self.tag_sha, self.after)
            self.git("tag", "-d", "v0.2.0")
            self.git("tag", "v0.2.0", self.tag_sha)
            with self.assertRaisesRegex(ValueError, "stable tag"):
                reuse.incoming_release(self.before, self.after)

    def test_official_release_report_and_full_ci_are_all_required(self):
        from scripts.ci.check_qualification import REQUIRED
        run = {
            "event": "push", "headSha": self.tag_sha, "status": "completed",
            "conclusion": "success",
            "jobs": [{"name": name, "conclusion": "success"} for name in sorted(REQUIRED)],
        }
        release = {"tag_name": "v0.2.0", "draft": False, "prerelease": False, "published_at": "2026-12-16"}
        listing = [{"name": "run-123-1.json", "type": "file"}]
        report = {"version": "0.2.0", "identity": {"tag": "alopex-py-v0.2.0", "commit": self.tag_sha}, "suite": "scenarios", "outcome": "success"}
        runs = [{"databaseId": 456, "status": "completed", "conclusion": "success", "event": "push"}]
        with chdir(self.repo), patch.object(reuse, "gh_json", side_effect=[release, listing, report, runs, run]):
            self.assertEqual(reuse.proof(self.before, self.after)["qualification_run"], "456")
        for bad in (dict(release, draft=True), dict(release, tag_name="v0.1.0")):
            with self.subTest(release=bad), chdir(self.repo), patch.object(reuse, "gh_json", return_value=bad):
                with self.assertRaisesRegex(ValueError, "Release"):
                    reuse.proof(self.before, self.after)
        with chdir(self.repo), patch.object(reuse, "gh_json", side_effect=[listing, dict(report, outcome="failure")]):
            with self.assertRaisesRegex(ValueError, "report"):
                reuse.published_report("v0.2.0", self.tag_sha)
        with chdir(self.repo), patch.object(reuse, "gh_json", side_effect=[runs, dict(run, headSha="b" * 40)]):
            with self.assertRaisesRegex(ValueError, "product CI"):
                reuse.qualified_run(self.tag_sha)

    def test_remote_failure_falls_back_to_full_ci(self):
        with patch.object(reuse, 'proof', side_effect=subprocess.CalledProcessError(1, ['gh'])), patch.object(sys, 'argv', ['reuse', self.before, self.after]), patch('sys.stdout', new_callable=io.StringIO) as output:
            self.assertEqual(reuse.main(), 0)
            self.assertEqual(output.getvalue(), 'reuse=false\n')


class WorkflowRoutingTests(unittest.TestCase):
    def workflow(self, name):
        return (ROOT / '.github/workflows' / name).read_text()

    def job(self, workflow, name):
        jobs = dict(re.findall(r'\n  ([a-z][a-z0-9-]*):\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)', workflow, re.S))
        return jobs[name]

    def test_every_product_owner_uses_the_same_source_bound_proof(self):
        proof = self.workflow('published-main-reuse.yml')
        self.assertIn('workflow_call:', proof)
        self.assertIn('fetch-depth: 0', proof)
        self.assertIn('check_published_main_reuse.py', proof)
        self.assertIn('actions: read', proof)
        for name in ('ci.yml', 'alopex-cli.yml', 'alopex-py.yml', 'compatibility.yml', 'release-process.yml', 'alopex-py-advisory.yml'):
            with self.subTest(workflow=name):
                source = self.workflow(name)
                owner = self.job(source, 'release-reuse')
                self.assertIn('uses: ./.github/workflows/published-main-reuse.yml', owner)
                self.assertNotIn('    if:', owner)
                self.assertIn("enabled: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}", owner)
                self.assertIn("github.ref == 'refs/heads/main'", owner)
                self.assertIn('before: ${{ github.event.before }}', owner)
                self.assertIn('after: ${{ github.sha }}', owner)

    def test_product_jobs_skip_only_on_verified_release_route(self):
        for workflow_name, jobs in (
            ('alopex-cli.yml', ('cli-check',)),
            ('alopex-py.yml', ('rust-check', 'test', 'polars-test', 'server-e2e', 'typecheck')),
            ('compatibility.yml', ('native', 'wasm')),
            ('release-process.yml', ('parser-host', 'parser-manifest')),
        ):
            workflow = self.workflow(workflow_name)
            for name in jobs:
                with self.subTest(workflow=workflow_name, job=name):
                    block = self.job(workflow, name)
                    self.assertIn('release-reuse', block)
                    self.assertIn("needs.release-reuse.outputs.reuse != 'true'", block)
                    self.assertIn('!cancelled()', block)
        for name in ('alopex-cli.yml', 'alopex-py.yml', 'compatibility.yml'):
            workflow = self.workflow(name)
            self.assertIn('scripts/ci/check_reused_job_set.py', workflow)
            self.assertIn('CI_NEEDS: ${{ toJSON(needs) }}', workflow)
        advisory = self.job(self.workflow('alopex-py-advisory.yml'), 'scope')
        self.assertIn('RELEASE_SOURCE_SHA', advisory)
        self.assertIn("echo 'production=false'", advisory)
        ci = self.job(self.workflow('ci.yml'), 'scope')
        self.assertIn('RELEASE_SOURCE_SHA', ci)
        self.assertIn("raw_production=true\\nproduction=false\\nsecurity=true\\nhnsw_contract=false", ci)

    def test_contract_only_workflows_remain_active(self):
        for name in ('parity-harness.yml', 'test-env.yml'):
            source = self.workflow(name)
            self.assertNotIn('check_published_main_reuse.py', source)
            self.assertNotIn('cargo ', source)
        release = self.workflow('release-process.yml')
        self.assertNotIn('release-reuse', self.job(release, 'contract'))


if __name__ == "__main__":
    unittest.main()
