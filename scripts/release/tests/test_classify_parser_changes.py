"""Nim test and native asset execution have separate source-bound owners."""

from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.release.classify_parser_changes import selected

ROOT = Path(__file__).resolve().parents[3]


class NimOwnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="alopex-nim-owner-")
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        self.git("init", "-q")
        self.put("crates/alopex-sql/Cargo.toml", '[package]\nname = "alopex-sql"\nversion = "0.1.0"\n')
        self.put("docs/guide.md", "baseline\n")
        self.base = self.commit("baseline", "")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.repo), *args], text=True).strip()

    def put(self, path, body="changed\n"):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body, encoding="utf-8")

    def commit(self, message, domains):
        self.git("add", "-A")
        body = message + (f"\n\nVerification-Domains: {domains}" if domains else "")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                 "commit", "-qm", body)
        return self.git("rev-parse", "HEAD")

    def route(self, head, event="push", ref="refs/heads/main"):
        return selected(self.base, head, event, ref, self.repo)

    def test_release_routing_change_has_no_native_or_nim_test_owner(self):
        self.put(".github/workflows/release-process.yml")
        head = self.commit("release route", "release")
        expected = {"native_assets": False, "nim_tests": False, "contracts": True}
        self.assertEqual(self.route(head), expected)
        self.assertEqual(self.route(head, "pull_request", "refs/pull/1/merge"), expected)

    def test_nim_source_runs_linux_tests_and_native_assets_only_after_merge(self):
        self.put("crates/alopex-sql/nim-sql-parser/src/parser.nim")
        head = self.commit("native source", "crate:alopex-sql,product:nim-parser")
        self.assertEqual(self.route(head), {"native_assets": True, "nim_tests": True, "contracts": False})
        self.assertEqual(self.route(head, "pull_request", "refs/pull/2/merge"),
                         {"native_assets": False, "nim_tests": True, "contracts": False})

    def test_nim_case_and_harness_run_tests_without_native_matrix(self):
        self.put("crates/alopex-sql/nim-sql-parser/tests/test_parser.nim")
        self.put("scripts/test-nim-parser.sh")
        head = self.commit("native tests", "crate:alopex-sql,harness:nim-parser,test:nim-parser")
        self.assertEqual(self.route(head), {"native_assets": False, "nim_tests": True, "contracts": False})

    def test_candidate_always_qualifies_native_assets(self):
        self.put("docs/guide.md")
        head = self.commit("candidate docs", "docs")
        self.assertEqual(self.route(head, ref="refs/heads/integration/v0.8.18-candidate"),
                         {"native_assets": True, "nim_tests": True, "contracts": True})

    def test_missing_or_forged_role_blocks_selection(self):
        self.put("crates/alopex-sql/nim-sql-parser/src/parser.nim")
        head = self.commit("forged", "release")
        with self.assertRaisesRegex(ValueError, "domain tag mismatch"):
            self.route(head)

    def test_workflow_has_distinct_contract_linux_test_and_native_jobs(self):
        workflow = (ROOT / ".github/workflows/release-process.yml").read_text(encoding="utf-8")
        contract = workflow.split("\n  contract:\n", 1)[1].split("\n  nim-tests:\n", 1)[0]
        nim_tests = workflow.split("\n  nim-tests:\n", 1)[1].split("\n  parser-host:\n", 1)[0]
        native = workflow.split("\n  parser-host:\n", 1)[1].split("\n  parser-manifest:\n", 1)[0]
        self.assertIn("native_assets: ${{ steps.parser-scope.outputs.native_assets }}", contract)
        self.assertIn("nim_tests: ${{ steps.parser-scope.outputs.nim_tests }}", contract)
        self.assertIn("echo 'contracts=true' >> \"${GITHUB_OUTPUT}\"", contract)
        self.assertIn("run: bash scripts/ci/run-verification.sh contracts", contract)
        self.assertIn("bash scripts/test-nim-parser.sh --backend host", nim_tests)
        self.assertIn("needs.contract.outputs.nim_tests == 'true'", nim_tests)
        self.assertIn("needs.contract.outputs.native_assets == 'true'", native)
        self.assertIn("bash scripts/build-nim-parser.sh --backend host", native)
        self.assertIn("ctypes.CDLL", native)
        self.assertNotIn("test_python_rc_storage", native)
        self.assertNotIn("test_parser_asset_manifest", native)


if __name__ == "__main__":
    unittest.main()
