import json
import tempfile
import unittest
from pathlib import Path
from measure_work import attach_events, attach_usage, read_scoped_telemetry


class TelemetryTests(unittest.TestCase):
    def test_measured_interventions_survive_publication(self):
        from prepare_work_body import prepare
        from work_evidence import extract
        record = dict(work_id="w", attempt_id="a", agent_id="explicit", kind="fix",
                      difficulty="medium", risk="low", started_at="2026-12-23T00:00:00Z",
                      acceptance_conditions=["tests"], acceptance_result="pending")
        attach_events(record, {"interventions": [{"kind": "review", "weight": "major"}]})
        published = extract(prepare("PR", record), 1, "sha")
        self.assertEqual(published["interventions"], [{"kind": "review", "weight": "major"}])

    def test_only_valid_scoped_measurements_are_published(self):
        record = {}
        attach_usage(record, {"tokens": 0, "cost": 2, "currency": "USD", "secret": "omitted"})
        attach_events(record, {"interventions": [{"kind": "review", "weight": "major", "body": "omitted"}]})
        self.assertEqual(record, {"tokens": 0, "cost": 2, "currency": "USD",
                                  "interventions": [{"kind": "review", "weight": "major"}]})
        with self.assertRaises(ValueError):
            attach_usage({}, {"cost": 2})

    def test_identity_must_match(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "usage.json"
            path.write_text(json.dumps({"work_id": "w", "attempt_id": "a", "agent_id": "x", "tokens": 0}),
                            encoding="utf-8")
            identity = {"work_id": "w", "attempt_id": "a", "agent_id": "x"}
            self.assertEqual(read_scoped_telemetry(path, identity)["tokens"], 0)
            with self.assertRaises(ValueError):
                read_scoped_telemetry(path, dict(identity, agent_id="other"))
