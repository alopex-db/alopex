"""Source pins, acquisition boundaries and matrix order for the Linux begin lane."""

from pathlib import Path
import tempfile
import time
import unittest
import zipfile

import linux_begin_pair as pair


class LinuxBeginPairTests(unittest.TestCase):
    def test_plan_preserves_trial_arm_and_fixture_coverage(self):
        cells = pair.plan()
        self.assertEqual(len({cell["id"] for cell in cells}), 54)
        self.assertEqual(len(cells), 54)
        for start in range(0, len(cells), 6):
            section = cells[start : start + 6]
            self.assertEqual(
                len({(cell["rows"], cell["indexes"]) for cell in section}), 1
            )
            self.assertEqual(
                [(cell["trial"], cell["subject"]) for cell in section],
                [
                    (0, "before"),
                    (0, "candidate"),
                    (1, "candidate"),
                    (1, "before"),
                    (2, "before"),
                    (2, "candidate"),
                ],
            )

    def test_wheel_metadata_must_match_source_package_version(self):
        with tempfile.TemporaryDirectory() as directory:
            wheel = Path(directory) / "distribution.whl"
            with zipfile.ZipFile(wheel, "w") as archive:
                archive.writestr("alopex.dist-info/METADATA", "Name: alopex\nVersion: 0.8.17\n")
            pair.check_wheel_version(wheel, "0.8.17")
            with self.assertRaisesRegex(ValueError, "distribution identity"):
                pair.check_wheel_version(wheel, "0.8.18")

    def test_reject_rebuilt_baseline(self):
        with self.assertRaisesRegex(ValueError, "baseline build differs"):
            pair.prepare({}, "a" * 40, {"before": "0" * 64})

    def test_incomplete_matrix_stops_before_runtime(self):
        with self.assertRaisesRegex(ValueError, "incomplete prepared matrix"):
            pair.execute_admitted_matrix(
                {"cells": []},
                {},
                None,
                candidate=None,
                candidate_manifest_sha256=None,
                budget=None,
                deadline=0,
            )

    def test_invalid_last_pair_stops_before_any_cell_runs(self):
        for failure in ("cell order differs", "invalid staged manifest digest"):
            cells = [dict(cell, assets_digest="a" * 64) for cell in pair.plan()]
            if failure == "cell order differs":
                cells[-2], cells[-1] = cells[-1], cells[-2]
            else:
                cells[-1]["assets_digest"] = "bad"
            with self.subTest(failure=failure), self.assertRaisesRegex(ValueError, failure):
                pair.execute_admitted_matrix(
                    {"cells": cells}, {}, None, candidate=None,
                    candidate_manifest_sha256=None, budget=None, deadline=0,
                )

    def test_cell_cannot_change_the_qualified_environment(self):
        original = {
            "run_id": "qualified",
            "assets": "qualified-assets",
            "docker_context": "selected",
            "limits": {"run_seconds": 20},
            "security": {"profile": "selected-policy"},
            "storage": {"roots": ["owned"]},
            "cpu": {"client": [1], "server": [2]},
        }
        cell = pair.plan()[0]
        profile = pair.cell_profile(
            original, cell, Path("new-assets"), time.monotonic() + 60
        )
        self.assertEqual(
            profile, {**original, "run_id": cell["id"], "assets": "new-assets"}
        )
        profile["storage"]["roots"].append("outside")
        self.assertEqual(original["storage"]["roots"], ["owned"])

    def test_cell_deadline_includes_full_run(self):
        for deadline in (time.monotonic() + 5, float("inf"), float("nan")):
            with (
                self.subTest(deadline=deadline),
                self.assertRaisesRegex(ValueError, "insufficient matrix time"),
            ):
                pair.cell_profile(
                    {"limits": {"run_seconds": 20}},
                    pair.plan()[0],
                    Path("unused"),
                    deadline,
                )

    def test_operator_hashes_match_frozen_linux_timers(self):
        self.assertEqual(len(pair.operators()), 2)

    def test_wrong_manifest_rejected_before_product_load(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "assets.json"
            manifest.write_text("intentionally malformed")
            with self.assertRaisesRegex(ValueError, "manifest digest mismatch"):
                pair.identity(manifest, pair.BASELINE, "0" * 64)

    def test_reject_wrong_source_and_cell_before_accessing_runtime(self):
        with self.assertRaisesRegex(ValueError, "candidate equals"):
            pair.prepare({}, pair.BASELINE, {})
        with self.assertRaisesRegex(ValueError, "invalid cell ordinal"):
            pair.execute_admitted_cell({}, -1, None, None, None, None)
        with self.assertRaisesRegex(ValueError, "cell order differs"):
            pair.execute_admitted_cell(
                {"cells": [dict(pair.plan()[0], subject="candidate")]},
                0,
                None,
                None,
                None,
                None,
            )
        cell = pair.plan()[0]
        with self.assertRaisesRegex(ValueError, "profile does not own"):
            pair.execute_admitted_cell(
                {"cells": [cell]}, 0, None, Path("input"), {"run_id": "foreign"}, None
            )
