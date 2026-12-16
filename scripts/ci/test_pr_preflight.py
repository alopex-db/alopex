"""The pre-push contract gate must fail closed and share CI's command."""

import importlib.util
from pathlib import Path
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("pr_preflight", ROOT / "scripts/ci/pr-preflight.py")
preflight = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preflight)


class PreflightTests(unittest.TestCase):
    def test_pr_workflow_and_local_gate_use_one_committed_command(self):
        workflow = (ROOT / ".github/workflows/release-process.yml").read_text()
        shared = (ROOT / "scripts/ci/run-verification.sh").read_text()
        hook = (ROOT / ".githooks/pre-push").read_text()
        self.assertEqual(workflow.count(f"run: {preflight.COMMAND}"), 1)
        self.assertIn("python3 -B -m unittest discover -s scripts/release/tests", shared)
        self.assertIn("python3 scripts/ci/pr-preflight.py --sha", hook)
        self.assertIn("if [[ ! -f scripts/ci/pr-preflight.py ]]", hook)
        self.assertIn("$local_sha", hook)

    def test_unavailable_explicit_host_blocks(self):
        with mock.patch.object(preflight, "probe", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "no local or configured SSH host"):
                preflight.choose_runner("unreachable")

    def test_auto_discovery_uses_first_capable_alias(self):
        with mock.patch.object(preflight, "probe", side_effect=[None, None, "/python3.11"]), \
             mock.patch.object(preflight, "ssh_hosts", return_value=["missing", "capable"]), \
             mock.patch.object(preflight.subprocess, "run") as config:
            config.return_value.stdout = ""
            runner, python = preflight.choose_runner(None)
        self.assertEqual(runner[-1], "capable")
        self.assertEqual(python, "/python3.11")


if __name__ == "__main__":
    unittest.main()
