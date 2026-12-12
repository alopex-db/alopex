"""Exercise the real public verifier workflow's delegated native install."""
import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import workflow_process_contracts as contracts

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = ".github/workflows/public-release-verification.yml"
RULE = "PINNED_PIP_REQUIRES_SETUP_PYTHON"


class DelegatedNativeContractTests(unittest.TestCase):
    def findings(self, text):
        return [
            finding for finding in contracts.audit_workflow_text(WORKFLOW, text)
            if finding.rule_id == RULE
        ]

    def test_current_public_verifier_is_admitted(self):
        self.assertEqual(self.findings((ROOT / WORKFLOW).read_text()), [])

    def test_removing_setup_from_actual_workflow_is_rejected(self):
        text = (ROOT / WORKFLOW).read_text()
        mutated, count = re.subn(
            r"      - uses: actions/setup-python@v5\n        with:\n          python-version: '3.11'\n",
            "", text,
        )
        self.assertEqual(count, 1, "mutation must hit the actual setup step")
        self.assertEqual(len(self.findings(mutated)), 1)

    def test_setup_in_other_job_does_not_authorize_delegated_install(self):
        text = """name: delegated
jobs:
  setup:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
  verify:
    runs-on: ubuntu-latest
    steps:
      - run: bash scripts/release/verify-release/run.sh 0.8.17 --native
"""
        self.assertEqual(len(self.findings(text)), 1)

    def test_verify_join_only_needs_no_native_install(self):
        text = "jobs:\n  join:\n    runs-on: ubuntu-latest\n    steps:\n      - run: bash scripts/release/verify-release/run.sh --verify-join join.json\n"
        self.assertEqual(self.findings(text), [])

    def test_wrapped_native_invocation_requires_setup(self):
        text = "jobs:\n  verify:\n    runs-on: ubuntu-latest\n    steps:\n      - run: |\n          timeout 300s \\\n            -- bash scripts/release/verify-release/run.sh 0.8.17 --native\n"
        self.assertEqual(len(self.findings(text)), 1)
