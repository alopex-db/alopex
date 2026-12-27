"""Rustfmt evidence may replace exactly one successful PR check."""

import json
import unittest
from unittest.mock import patch

from scripts.ci import local_rustfmt_attestation as policy


class ReceiptTests(unittest.TestCase):
    head = "1" * 40
    base = "2" * 40

    def setUp(self):
        self.receipt = {
            "head": self.head, "base": self.base,
            "command": ["cargo", "fmt", "--all", "--", "--check"],
            "exit_code": 0,
            "environment": {"os": "Linux", "arch": "x86_64", "formatter": policy.FORMATTER},
            "log_sha256": "a" * 64,
        }

    def test_schema_rejects_other_revisions_results_commands_and_public_fields(self):
        self.assertTrue(policy.valid(self.receipt, self.head, self.base))
        for invalid in [
            {"head": self.base}, {"base": self.head}, {"exit_code": False}, {"exit_code": 1},
            {"command": ["true"]}, {"log_sha256": "short"}, {"hostname": "extra"},
            {"environment": {**self.receipt["environment"], "formatter": "other"}},
        ]:
            with self.subTest(fields=list(invalid)):
                self.assertFalse(policy.valid(self.receipt | invalid, self.head, self.base))

    def test_submission_and_audit_routes(self):
        body = policy.MARKER + "\n" + json.dumps(self.receipt)
        comment = {"user": {"login": "contributor"}, "body": body}

        def decide(pr, comments, permission):
            with patch.object(policy.subprocess, "run") as git, patch.object(
                policy.subprocess, "check_output",
                side_effect=[json.dumps(comments), json.dumps({"permission": permission})],
            ):
                git.return_value.returncode = 0
                return policy.select("example/repo", pr, self.head, self.base)

        # Fixed PR/base pairs exercise each side of the stable audit bucket.
        eligible, audit = "1", "13"
        self.assertEqual(decide(eligible, [comment], "write"), "attested")
        self.assertEqual(decide(eligible, [comment], "read"), "no-eligible-receipt")
        self.assertEqual(decide(eligible, [comment | {"body": policy.MARKER + "\n{"}], "write"), "no-eligible-receipt")
        self.assertEqual(decide(audit, [comment], "write"), "sample-audit")
