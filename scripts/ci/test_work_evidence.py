import unittest
from work_evidence import extract


class EvidenceTest(unittest.TestCase):
    def test_missing_is_not_inferred(self):
        self.assertIsNone(extract("ordinary PR", 1, "sha"))

    def test_invalid_rejected(self):
        with self.assertRaises(ValueError):
            extract('```flow-work-evidence\n{}\n```', 1, "sha")


class OptionalMeasurementsTest(unittest.TestCase):
    def test_template_required_fields_are_sufficient(self):
        import json
        row = dict(work_id="work-1", attempt_id="attempt-1", agent_id="explicit-agent",
                   kind="fix", difficulty="medium", risk="low",
                   started_at="2026-12-23T00:00:00Z",
                   acceptance_conditions=["tests pass"], acceptance_result="pending")
        fence = chr(96) * 3
        body = fence + "flow-work-evidence" + chr(10) + json.dumps(row) + chr(10) + fence
        result = extract(body, 1, "sha")
        self.assertNotIn("tokens", result)
        self.assertEqual(result["acceptance_result"], "pending")
