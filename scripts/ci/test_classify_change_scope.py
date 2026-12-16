import unittest
from unittest.mock import patch

from scripts.ci.classify_change_scope import classify
from scripts.ci.check_process_intent import admissible


BASE = "a" * 40
HEAD = "b" * 40


class ChangeScopeParsingTest(unittest.TestCase):
    def test_unexpected_status_fails_closed(self):
        with patch("scripts.ci.classify_change_scope.git", side_effect=[b"", b"", b"", b"X\0.github/workflows/ci.yml\0"]):
            self.assertFalse(classify(BASE, HEAD))

    def test_truncated_rename_fails_closed(self):
        with patch("scripts.ci.classify_change_scope.git", side_effect=[b"", b"", b"", b"R100\0.github/workflows/ci.yml\0"]):
            self.assertFalse(classify(BASE, HEAD))


class ProcessIntentTest(unittest.TestCase):
    def test_process_pr_rejects_product_or_unknown_diff(self):
        self.assertTrue(admissible("pull_request", "true", "false"))
        self.assertFalse(admissible("pull_request", "true", "true"))
        self.assertFalse(admissible("pull_request", "true", ""))

    def test_label_does_not_change_other_verification_routes(self):
        self.assertTrue(admissible("pull_request", "false", "true"))
        self.assertTrue(admissible("push", "false", "true"))
        self.assertTrue(admissible("workflow_dispatch", "false", "true"))
        self.assertFalse(admissible("pull_request", "unknown", "false"))


if __name__ == "__main__":
    unittest.main()
