import unittest
from fts_paired_baseline import summary, validate_rows


class Contract(unittest.TestCase):
    def test_count(self):
        self.assertTrue(validate_rows([{"hits": 11}], "count", 10))
        self.assertFalse(validate_rows([{"hits": 10}], "count", 10))

    def test_rank(self):
        rows = [{"id": 11}, {"id": 1}]
        self.assertTrue(validate_rows(rows, "rank", 10))
        self.assertFalse(validate_rows(rows[::-1], "rank", 10))
        self.assertFalse(validate_rows(rows[:1], "rank", 10))

    def test_summary(self):
        self.assertEqual(summary([1, 2, 3]), {"median": 2, "mad": 1})
        for values in ([], [0], [float("nan")], [float("inf")]):
            with self.assertRaises(ValueError):
                summary(values)


if __name__ == "__main__":
    unittest.main()
