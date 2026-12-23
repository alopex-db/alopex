import json
import tempfile
import unittest
from pathlib import Path
from measure_work import attach_events, attach_usage, read_scoped_telemetry


class TelemetryTests(unittest.TestCase):
    def test_elapsed_from_explicit_work_boundaries(self):
        from prepare_work_body import prepare
        from work_evidence import extract
        record = dict(work_id="w", attempt_id="a", agent_id="explicit", kind="fix",
                      difficulty="medium", risk="low", started_at="2026-12-23T00:00:00Z",
                      ended_at="2026-12-23T00:01:30Z", acceptance_conditions=["tests"],
                      acceptance_result="pending")
        self.assertEqual(extract(prepare("PR", record), 1, "sha")["elapsed_seconds"], 90)

    def test_measurement_cannot_cross_attempts(self):
        from prepare_work_body import merge_measurement
        record = dict(work_id="w", attempt_id="a", agent_id="explicit")
        measurement = dict(record, tokens=42, elapsed_seconds=5, secret="omitted")
        merged = merge_measurement(record, measurement)
        self.assertEqual(merged["tokens"], 42)
        self.assertNotIn("secret", merged)
        with self.assertRaises(ValueError):
            merge_measurement(record, dict(measurement, attempt_id="other"))

    def test_command_start_failure_preserves_attempt(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "measurement.json"
            result = subprocess.run([
                sys.executable, str(Path(__file__).with_name("measure_work.py")),
                "--output", str(output), "--work-id", "w", "--attempt-id", "a",
                "--agent-id", "explicit", "--", str(Path(directory) / "missing-command")
            ], capture_output=True)
            self.assertEqual(result.returncode, 127)
            row = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(row["exit_code"], 127)
            self.assertEqual(row["work_id"], "w")
            self.assertGreaterEqual(row["elapsed_seconds"], 0)
            self.assertNotIn("tokens", row)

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
