"""Check the durable reference independently of Actions retention."""
import json
from pathlib import Path
import tempfile
import unittest
import stress_legacy_baseline as baseline


class ReferenceTests(unittest.TestCase):
    def test_expiration_boundary(self):
        from datetime import date
        baseline.check_expiration(date(2026, 12, 20), "2026-12-21")
        with self.assertRaisesRegex(SystemExit, "REFERENCE_EXPIRED"):
            baseline.check_expiration(date(2026, 12, 21), "2026-12-21")

    def test_tracked_reference_and_no_overwrite(self):
        path = baseline.WORKSPACE / "scripts/ci/stress-perf-reference.json"
        files = baseline.read_reference(path, baseline.BASELINE["reference_sha256"])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            baseline.write_baselines(root, files)
            for name, expected in baseline.PERF_METRICS.items():
                record = json.loads((root / "target/stress-baselines" / name).read_bytes())
                self.assertEqual(set(record["metrics"]), expected)
            with self.assertRaises(ValueError):
                baseline.write_baselines(root, files)
            with self.assertRaises(ValueError):
                baseline.read_reference(path, "0" * 64)
