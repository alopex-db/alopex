import unittest
from unittest.mock import patch

from scripts.ci.classify_change_scope import classify


BASE = "a" * 40
HEAD = "b" * 40


class ChangeScopeParsingTest(unittest.TestCase):
    def test_unexpected_status_fails_closed(self):
        with patch("scripts.ci.classify_change_scope.git", side_effect=[b"", b"", b"", b"X\0.github/workflows/ci.yml\0"]):
            self.assertFalse(classify(BASE, HEAD))

    def test_truncated_rename_fails_closed(self):
        with patch("scripts.ci.classify_change_scope.git", side_effect=[b"", b"", b"", b"R100\0.github/workflows/ci.yml\0"]):
            self.assertFalse(classify(BASE, HEAD))


if __name__ == "__main__":
    unittest.main()
