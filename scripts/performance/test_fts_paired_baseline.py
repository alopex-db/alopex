import unittest
from fts_paired_baseline import ratio_direction, summary, validate_rows
from qualify_fts_pair import BASELINE_SOURCE, PUBLISHED, candidate_identity
import hashlib
import json
from pathlib import Path
import tempfile


class Contract(unittest.TestCase):
    def test_count(self):
        self.assertTrue(validate_rows([{"hits": 11}], "count", 10))
        self.assertFalse(validate_rows([{"hits": 10}], "count", 10))

    def test_rank(self):
        rows = [{"id": 11}, {"id": 1}]
        self.assertTrue(validate_rows(rows, "rank", 10))
        self.assertFalse(validate_rows(rows[::-1], "rank", 10))
        self.assertFalse(validate_rows(rows[:1], "rank", 10))

    def test_limit_10_checks_every_rank_and_bounded_result_length(self):
        rows = [{"id": i} for i in [101, *range(1, 10)]]
        self.assertTrue(validate_rows(rows, "rank", 100, 10))
        rows[-2], rows[-1] = rows[-1], rows[-2]
        self.assertFalse(validate_rows(rows, "rank", 100, 10))
        self.assertTrue(validate_rows([{"id": 3}, {"id": 1}, {"id": 2}], "rank", 2, 10))

    def test_interval_touching_equal_time_stays_inconclusive(self):
        for interval in ([0.9, 1.1], [0.9, 1], [1, 1.1]):
            self.assertEqual(ratio_direction(interval), "inconclusive")
        self.assertEqual(ratio_direction([0.8, 0.9]), "shorter")
        self.assertEqual(ratio_direction([1.1, 1.2]), "longer")
        self.assertEqual(ratio_direction([1.1, 1.2], 4), "insufficient_pairs")

    def test_pins_and_candidate_correctness_receipt(self):
        target = "aarch64-apple-darwin"
        stages = [
            dict(stage=s, outcome="pass", corpus_cases=16, rank_rows=100001)
            for s in ("create", "reopen", "rebuild", "reopen")
        ]
        value = dict(
            issue=892,
            outcome="pass",
            source_sha="1" * 40,
            platform_target=target,
            stages=stages,
        )
        self.assertEqual(len(PUBLISHED), 3)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "receipt"
            path.write_text(json.dumps(value))
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            self.assertEqual(candidate_identity(path, digest, target, "1" * 40), value)
            for bad_digest, bad_target, bad_source in (
                ("0" * 64, target, "1" * 40),
                (digest, "x86_64-unknown-linux-gnu", "1" * 40),
                (digest, target, BASELINE_SOURCE),
                (digest, target, "2" * 40),
            ):
                with self.assertRaises(ValueError):
                    candidate_identity(path, bad_digest, bad_target, bad_source)
            value["stages"].pop()
            path.write_text(json.dumps(value))
            with self.assertRaises(ValueError):
                candidate_identity(
                    path,
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    target,
                    "1" * 40,
                )

    def test_summary(self):
        self.assertEqual(summary([1, 2, 3]), {"median": 2, "mad": 1})
        for values in ([], [0], [float("nan")], [float("inf")]):
            with self.assertRaises(ValueError):
                summary(values)


if __name__ == "__main__":
    unittest.main()
