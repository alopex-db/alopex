import unittest
from work_evidence import extract


class EvidenceTest(unittest.TestCase):
    def test_missing_is_not_inferred(self):
        self.assertIsNone(extract("ordinary PR", 1, "sha"))

    def test_invalid_rejected(self):
        with self.assertRaises(ValueError):
            extract('```flow-work-evidence\n{}\n```', 1, "sha")
