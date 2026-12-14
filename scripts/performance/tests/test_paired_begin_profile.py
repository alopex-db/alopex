"""Verify paired report boundaries independently of native wheel availability."""

import hashlib
import sys
import tempfile
from zipfile import ZipFile
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from run_paired_begin import QUERY, comparisons, subject, trial


class PairContract(unittest.TestCase):
    def test_wheel_digest_binds_exact_native_member(self):
        with tempfile.TemporaryDirectory() as temporary:
            wheel = Path(temporary) / "test.whl"
            with ZipFile(wheel, "w") as archive:
                archive.writestr("alopex/_alopex.abi3.so", b"extension")
            digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
            self.assertEqual(
                subject(wheel, "a" * 40, digest)["extension_sha256"],
                hashlib.sha256(b"extension").hexdigest(),
            )
            with self.assertRaisesRegex(ValueError, "wheel digest mismatch"):
                subject(wheel, "a" * 40, "f" * 64)

    def events(self):
        return [
            dict(
                event="ready",
                extension_sha256="a",
                rows=100,
                indexes=1,
                mode="rw",
                operation="noop",
                query=QUERY,
                initial_cache={"entries": 0},
            ),
            *(
                dict(
                    event="sample",
                    iteration=i,
                    first_after_open=(i == 0),
                    before={"rss_bytes": 3000},
                    after_begin={"rss_bytes": 3100},
                    begin_ns=40 if i == 0 else i,
                    rollback_ns=3,
                )
                for i in range(6)
            ),
            dict(event="complete", all_rows_unchanged=True),
        ]

    def test_fresh_and_warm_measurements_stay_separate(self):
        values = trial(self.events(), "a", 100, 1, "rw", "noop")
        self.assertEqual(values["first"]["begin_ns"], 40)
        self.assertEqual(values["warm"]["begin_ns"], 3)
        self.assertEqual(values["first"]["begin_retained_rss_bytes"], 100)

    def test_reject_mismatched_or_truncated_records(self):
        for index, field, value in (
            (0, "extension_sha256", "b"),
            (0, "mode", "ro"),
            (0, "query", ""),
            (1, "iteration", 1),
            (3, "first_after_open", True),
            (-1, "all_rows_unchanged", False),
        ):
            events = self.events()
            events[index][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                trial(events, "a", 100, 1, "rw", "noop")
        with self.assertRaises(ValueError):
            trial(self.events()[:-1], "a", 100, 1, "rw", "noop")

    def test_noise_threshold_and_empty_database(self):
        def compare(before, after, rows):
            pairs = [
                dict(
                    values={
                        "before": {"warm": {"begin_ns": b}},
                        "after": {"warm": {"begin_ns": a}},
                    }
                )
                for b, a in zip(before, after)
            ]
            return comparisons(pairs, rows)["warm"]["begin_ns"]

        steady = [100] * 4
        self.assertEqual(compare(steady, [106] * 4, 100)["status"], "regression")
        self.assertTrue(compare(steady, [90] * 4, 100)["improvement_proven"])
        self.assertFalse(compare(steady, [90] * 4, 0)["improvement_proven"])
        noisy = compare([80, 90, 110, 120], [70] * 4, 100)
        self.assertEqual(noisy["status"], "pending_noise")
        self.assertFalse(noisy["improvement_proven"])
