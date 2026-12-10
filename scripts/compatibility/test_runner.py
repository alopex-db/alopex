"""Regression tests for the matrix's failure propagation (stdlib only)."""

import json
from pathlib import Path
import tempfile
import unittest

from scripts.compatibility.run import assert_complete, cleanup_api_workdirs
from scripts.compatibility.storage import allocated_bytes


class MatrixAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.results = {
            "api-result.json": {
                "no_new_regressions": True,
                "rust_api": {"identical": True, "cases": 10},
                "surface_errors": [],
                "behavior": {"baseline_passed": 258, "regressions": []},
            },
            "native/result.json": {
                "direct_same_database_open": True,
                "second_target_reopen_pass": True,
                "sql_vectors_bits_equal": True,
                "raw_get_vector_bits_equal": True,
                "old_existing_hnsw_indexes_recreated_by_harness": False,
            },
            "arrow/report.json": {
                "cases": [
                    {
                        "representation": name,
                        "pass": True,
                        "dimensions": [
                            {
                                "dimension": d,
                                "hnsw_query_pass": True,
                                "new_db_reopen_pass": True,
                            }
                            for d in [3, 384]
                        ],
                    }
                    for name in [
                        "list_f32",
                        "list_f64",
                        "fixed_f32",
                        "fixed_f64",
                        "json_utf8",
                    ]
                ]
            },
            "python-from-python-result.json": {
                "logical_roundtrip_pass": True,
                "new_write_update_pass": True,
            },
            "python15-python-direct-result.json": {
                "direct_open_pass": True,
                "index_recreated": False,
                "second_reopen_pass": True,
            },
        }

    def write(self):
        for name, result in self.results.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(result))

    def test_all_required_cases_pass(self):
        self.write()
        self.assertEqual(len(assert_complete(self.root, rust=False)), 5)

    def test_one_successful_arrow_format_cannot_hide_failed_formats(self):
        self.results["arrow/report.json"]["cases"][1]["pass"] = False
        self.write()
        with self.assertRaises(AssertionError):
            assert_complete(self.root, rust=False)

    def test_missing_or_duplicate_dimension_fails(self):
        self.results["arrow/report.json"]["cases"][0]["dimensions"][1]["dimension"] = 3
        self.write()
        with self.assertRaises(AssertionError):
            assert_complete(self.root, rust=False)

    def test_missing_format_fails(self):
        self.results["arrow/report.json"]["cases"].pop()
        self.write()
        with self.assertRaises(AssertionError):
            assert_complete(self.root, rust=False)

    def test_index_recreation_cannot_count_as_direct_compatibility(self):
        self.results["native/result.json"][
            "old_existing_hnsw_indexes_recreated_by_harness"
        ] = True
        self.write()
        with self.assertRaises(AssertionError):
            assert_complete(self.root, rust=False)

    def test_missing_rust_evidence_does_not_count_as_full_matrix(self):
        self.write()
        with self.assertRaises(FileNotFoundError):
            assert_complete(self.root)

    def test_raw_vector_mismatch_fails(self):
        self.results["native/result.json"]["raw_get_vector_bits_equal"] = False
        self.write()
        with self.assertRaises(AssertionError):
            assert_complete(self.root, rust=False)

    def test_inventory_counts_hardlinks_and_nested_roots_once(self):
        import os

        payload = self.root / "data"
        payload.write_bytes(b"payload" * 1000)
        os.link(payload, self.root / "hardlink")
        total = allocated_bytes([self.root])
        self.assertEqual(total, allocated_bytes([self.root, payload]))
        self.assertEqual(
            total, self.root.stat().st_blocks * 512 + payload.stat().st_blocks * 512
        )

    def test_api_replay_cleanup_is_scoped_and_keeps_compact_reports(self):
        output = self.root / "results"
        for name in [
            "old-api-temp/database",
            "old-api-cache",
            "candidate-api-temp/database",
        ]:
            (output / name).mkdir(parents=True)
            (output / name / "payload").write_text("scratch")
        report = output / "old-api.json"
        report.write_text('{"exit_code": 0}')

        cleanup_api_workdirs(output, "old")

        self.assertFalse((output / "old-api-temp").exists())
        self.assertFalse((output / "old-api-cache").exists())
        self.assertTrue((output / "candidate-api-temp/database/payload").exists())
        self.assertTrue(report.exists())
        cleanup_api_workdirs(output, "old")  # interrupted cleanup is safely retryable
        self.assertTrue(report.exists())

    def test_api_replay_cleanup_rejects_unowned_path_names(self):
        with self.assertRaisesRegex(ValueError, "invalid API replay owner"):
            cleanup_api_workdirs(self.root, "unrelated")

    def test_api_replay_cleanup_rejects_non_directory_work_path(self):
        output = self.root / "results"
        output.mkdir()
        (output / "old-api-temp").write_text("preserve unexpected file")
        with self.assertRaisesRegex(ValueError, "non-directory API work path"):
            cleanup_api_workdirs(output, "old")
        self.assertEqual(
            (output / "old-api-temp").read_text(), "preserve unexpected file"
        )


if __name__ == "__main__":
    unittest.main()


class SplitCaseAcceptanceTests(unittest.TestCase):
    def test_missing_native_case_cannot_pass(self):
        from scripts.compatibility.run import aggregate_native

        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(FileNotFoundError):
                aggregate_native(Path(directory))

    def test_wrong_native_values_or_case_identity_fail(self):
        from scripts.compatibility.run import aggregate_native, NATIVE_CASES

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for case in NATIVE_CASES:
                path = root / "native" / case / "result.json"
                path.parent.mkdir(parents=True)
                path.write_text(
                    json.dumps(
                        dict(
                            case=case,
                            direct_same_database_open=True,
                            second_target_reopen_pass=True,
                            values_match_seed=True,
                            index_recreated=False,
                            rows=4
                            if case == "columnar"
                            else 1
                            if case == "raw-3"
                            else 5,
                        )
                    )
                )
            self.assertEqual(len(aggregate_native(root)["cases"]), 4)
            path = root / "native/columnar/result.json"
            result = json.loads(path.read_text())
            result["values_match_seed"] = False
            path.write_text(json.dumps(result))
            with self.assertRaises(AssertionError):
                aggregate_native(root)
            result["values_match_seed"] = True
            result["case"] = "raw-3"
            path.write_text(json.dumps(result))
            with self.assertRaises(AssertionError):
                aggregate_native(root)

    def test_missing_arrow_dimension_cannot_pass(self):
        from scripts.compatibility.run import aggregate_arrow

        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(FileNotFoundError):
                aggregate_arrow(Path(directory))

    def test_api_allowlist_excludes_volume_and_replaced_cases(self):
        from scripts.compatibility.api import CONFIG

        selected = CONFIG["selected_cases"]
        self.assertEqual(len(selected), len(set(selected)))
        self.assertTrue(all("::" in node for node in selected))
        self.assertFalse(set(selected) & set(CONFIG["excluded_cases"]))
        self.assertFalse(set(selected) & set(CONFIG["test_replacements"]))
        self.assertFalse(any("34250" in node for node in selected))
        for spec in CONFIG["test_replacements"].values():
            self.assertEqual(
                sum(node.endswith(spec["replacement"]) for node in selected), 1
            )
