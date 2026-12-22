import json
import tempfile
import unittest
from pathlib import Path
from measure_work import attach_events, attach_usage, read_scoped_telemetry


class TelemetryTests(unittest.TestCase):
    def test_only_valid_scoped_measurements_are_published(self):
        record = {}
        attach_usage(record, {"tokens": 0, "cost": 2, "currency": "USD", "secret": "omitted"})
        attach_events(record, {"interventions": [{"kind": "review", "severity": "high", "body": "omitted"}]})
        self.assertEqual(record, {"tokens": 0, "cost": 2, "currency": "USD",
                                  "interventions": [{"kind": "review", "severity": "high"}]})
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
