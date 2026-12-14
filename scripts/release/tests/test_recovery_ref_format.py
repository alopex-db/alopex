import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

TOOLS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TOOLS))
import publication_record as contract


class RecoveryRefFormat(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "--bare", "origin.git")
        self.git("init", "work")
        self.work = self.root / "work"
        self.git("remote", "add", "origin", str(self.root / "origin.git"))
        self.git("-c", "user.name=test", "-c", "user.email=test@example.invalid",
                 "commit", "--allow-empty", "-m", "fixture")
        self.git("push", "origin", "HEAD:refs/heads/fixture")
        self.sha = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=getattr(self, "work", self.root),
            stderr=subprocess.PIPE, text=True).strip()

    def prepare(self, run):
        record = dict(schema=contract.SCHEMA, repository="alopex-db/alopex",
                      version="0.8.17", run_id=run, publication_attempt=1,
                      publisher_commit=self.sha, outcome="failure", stage="docs_ingestion",
                      source_artifact=f"release-verification-{run}-1", verification=None)
        self.bundle = self.root / "bundle"
        stem = self.bundle / contract.stem(record)
        stem.parent.mkdir(parents=True)
        stem.with_suffix(".json").write_text(json.dumps(record) + "\n")
        stem.with_suffix(".md").write_bytes(contract.render(record))
        return f"report/verify-release-failure-v0.8.17-{run}-1"

    def step(self, mode, command, check=True):
        return subprocess.run(
            ["bash", str(TOOLS / "recovery_publication_step.sh"), command,
             "--root", str(self.bundle)], cwd=self.work,
            env=dict(os.environ, RECOVERY_FORMAT=mode), capture_output=True,
            text=True, check=check)

    def test_standard_run_uses_existing_ref_and_cleans_after_retry(self):
        branch = self.prepare("987654")
        self.assertEqual(self.step("standard", "retain").stdout.strip(), branch)
        self.assertEqual(self.step("standard", "retain").stdout.strip(), branch)
        self.step("standard", "cleanup")
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/report/*"), "")
        self.assertIn(self.sha, self.git("ls-remote", "origin", "fixture"))

    def test_legacy_mismatched_owner_preserves_projection_and_source(self):
        branch = self.prepare("48946449191")
        self.git("push", "origin", f"HEAD:refs/heads/{branch}")
        projection = self.step("legacy-v0817", "retain").stdout.strip()
        self.assertTrue(projection.startswith(branch + "-public-"))
        before = self.git("ls-remote", "origin", "refs/heads/report/*")
        self.assertEqual(len(before.splitlines()), 2)
        result = self.step("legacy-v0817", "cleanup", check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source ref ownership mismatch", result.stderr)
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/report/*"), before)

    def test_workflow_derives_format_from_selected_artifact_producer(self):
        flow = (TOOLS.parents[1] / ".github/workflows/public-release-verification.yml").read_text()
        legacy, rest = flow.split("      - name: Project exact legacy input", 1)[1].split(
            "      - name: Rebuild the failure bundle", 1)
        standard, rest = rest.split("      - name: Retain the exact source report bundle", 1)
        for run in ("48946449191", "48951009361"):
            self.assertIn(f"publication_recovery_run_id == '{run}'", legacy)
            self.assertIn(f"publication_recovery_run_id != '{run}'", standard)
        self.assertIn("RECOVERY_FORMAT=legacy-v0817", legacy)
        self.assertIn("RECOVERY_FORMAT=standard", standard)
        self.assertNotIn("legacy-v0817-48946449191.json", standard)
        for op in ("retain", "confirm", "cleanup"):
            self.assertIn(f'recovery_publication_step.sh" {op} ', rest)
