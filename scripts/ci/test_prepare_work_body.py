import unittest
from prepare_work_body import prepare
from work_evidence import extract


class PrepareBodyTest(unittest.TestCase):
    def test_explicit_record_round_trip(self):
        record = dict(work_id="w", attempt_id="a", agent_id="agent", kind="fix",
                      difficulty="medium", risk="low", started_at="2026-12-23T00:00:00Z",
                      ended_at="2026-12-23T00:01:00Z", acceptance_conditions=["tests"],
                      acceptance_result="pending")
        body = prepare("Changes", record)
        self.assertEqual(extract(body, 1, "sha")["work_id"], "w")
        with self.assertRaises(ValueError):
            prepare(body, record)

    def test_incomplete_record_rejected(self):
        with self.assertRaises(ValueError):
            prepare("Changes", {})
