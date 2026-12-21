import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

GUARD = Path(__file__).with_name("check_candidate_version.py").resolve()


class CandidateVersionTest(unittest.TestCase):
    def run_guard(self, event, ref, base="", version="0.8.18"):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "Cargo.toml").write_text(f'[workspace.package]\nversion = "{version}"\n')
            return subprocess.run(
                [sys.executable, GUARD], cwd=directory, capture_output=True, text=True,
                env={**os.environ, "GITHUB_EVENT_NAME": event, "GITHUB_REF_NAME": ref,
                     "GITHUB_BASE_REF": base},
            )

    def test_push_requires_exact_version(self):
        branch = "integration/v0.8.18-candidate"
        self.assertEqual(self.run_guard("push", branch).returncode, 0)
        result = self.run_guard("push", branch, version="0.8.17")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires workspace version 0.8.18", result.stderr)

    def test_pr_uses_destination(self):
        self.assertEqual(self.run_guard("pull_request", "42/merge", "integration/v0.8.18-candidate").returncode, 0)
        self.assertNotEqual(self.run_guard("pull_request", "42/merge", "integration/v1.2.3-candidate").returncode, 0)

    def test_unrelated_destinations(self):
        for branch in ("main", "release/v1.2.3", "integration/v1.2.3-candidate/topic"):
            with self.subTest(branch=branch):
                self.assertEqual(self.run_guard("push", branch).returncode, 0)
