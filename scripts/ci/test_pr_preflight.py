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
    def test_required_tools_follow_component_ownership(self):
        process = {"domains": ["docs"], "rust_owner": False,
                   "python_owner": False, "nim_owner": False}
        self.assertEqual(preflight.required_tools(process), ())
        release = dict(process, domains=["release", "test:release"])
        self.assertEqual(preflight.required_tools(release), ("ruby",))
        nim = dict(process, domains=["crate:alopex-sql", "test:nim-parser"], nim_owner=True)
        self.assertEqual(preflight.required_tools(nim), ("nim", "nimble"))
        python = dict(process, domains=["crate:alopex-py", "test:alopex-py"], python_owner=True)
        self.assertEqual(preflight.required_tools(python), ("cargo", "nim", "nimble"))

    def test_pr_workflow_and_local_gate_use_one_committed_command(self):
        workflow = (ROOT / ".github/workflows/release-process.yml").read_text()
        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        shared = (ROOT / "scripts/ci/run-verification.sh").read_text()
        hook = (ROOT / ".githooks/pre-push").read_text()
        self.assertEqual(workflow.count(f"run: {preflight.COMMAND}"), 1)
        self.assertGreaterEqual(ci.count("run: bash scripts/ci/run-verification.sh fmt"), 1)
        self.assertIn("python3 -B -m unittest discover -s scripts/release/tests", shared)
        self.assertIn("python3 scripts/ci/pr-preflight.py --sha", hook)
        self.assertIn('--before "$remote_sha" --target-ref "$remote_ref"', hook)
        self.assertIn('[[ "$remote_ref" == refs/heads/* ]]', hook)
        self.assertIn("if [[ ! -f scripts/ci/pr-preflight.py ]]", hook)
        self.assertIn("$local_sha", hook)
        self.assertIn("scripts/ci/check_process_docs.py", preflight.RUN)
        self.assertIn("scripts.parity.runner.test_report", preflight.RUN)
        self.assertLess(preflight.RUN.index("unset GIT_DIR"), preflight.RUN.index("git init -q"))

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

    def test_main_release_reuses_only_complete_source_bound_proof(self):
        before, after = "a" * 40, "b" * 40
        evidence = mock.Mock(returncode=0, stdout=(
            f"reuse=true\nsource_sha={after}\nrelease_tag=v0.8.17\n"
            f"release_sha={'c' * 40}\nqualification_run=123\nreport=run-456-1.json\n"))
        with mock.patch.object(preflight.subprocess, "run", return_value=evidence) as called:
            self.assertEqual(preflight.route("refs/heads/main", before, after), "published-reuse")
        self.assertIn("check_published_main_reuse.py", called.call_args.args[0][1])
        evidence.stdout = f"reuse=true\nsource_sha={'c' * 40}\n"
        with mock.patch.object(preflight.subprocess, "run", return_value=evidence):
            self.assertEqual(preflight.route("refs/heads/main", before, after), "product")
        self.assertFalse(preflight.valid_receipt({"reuse": "true", "source_sha": after}, after))

    def test_topic_branch_never_uses_release_tag_as_reuse_proof(self):
        before, after = "a" * 40, "b" * 40
        with mock.patch.object(preflight.subprocess, "run") as called:
            self.assertEqual(preflight.route("refs/heads/topic", before, after), "product")
        called.assert_not_called()

    def test_unproved_main_push_keeps_product_preflight(self):
        before, after = "a" * 40, "b" * 40
        with mock.patch.object(preflight.subprocess, "run", return_value=mock.Mock(
                returncode=0, stdout="reuse=false\n")):
            self.assertEqual(preflight.route("refs/heads/main", before, after), "product")


if __name__ == "__main__":
    unittest.main()
