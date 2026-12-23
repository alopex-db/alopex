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

    def test_interventions_require_known_kind_and_weight(self):
        import json
        row = dict(work_id="w", attempt_id="a", agent_id="agent", kind="fix",
                   difficulty="medium", risk="low", started_at="2026-12-23T00:00:00Z",
                   acceptance_conditions=["tests"], acceptance_result="pending")
        def body():
            fence = chr(96) * 3
            return fence + "flow-work-evidence\n" + json.dumps(row) + "\n" + fence
        row["interventions"] = [{"kind": "correction", "weight": "major"}]
        self.assertEqual(extract(body(), 1, "sha")["interventions"][0]["weight"], "major")
        row["interventions"][0]["weight"] = "invented"
        with self.assertRaises(ValueError):
            extract(body(), 1, "sha")
