"""Offline contracts for the one-sample performance pilot gate."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
import zipfile

OPS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(OPS))
import performance_pilot as pilot


def timing(**overrides):
    row = {key: 100 for key in pilot.CLIENT_FIELDS}
    row["total_ns"] = sum(row.values())
    row.update(overrides)
    if "total_ns" not in overrides:
        row["total_ns"] = sum(row[key] for key in pilot.CLIENT_FIELDS)
    return row


class GateTests(unittest.TestCase):
    def test_two_times_boundary_uses_unrounded_integers(self):
        # PostgreSQL 0.20 ms allows 0.40 ms and stops at 0.41 ms.
        self.assertEqual(pilot.judge_ns(400_000, 200_000)["decision"], "start")
        self.assertEqual(pilot.judge_ns(400_000, 200_000)["ratio_numerator"], 400_000)
        self.assertEqual(pilot.judge_ns(410_000, 200_000)["decision"], "stop")
        self.assertEqual(pilot.judge_ns(1, 1)["decision"], "start")

    def test_missing_or_non_integer_values_hold(self):
        self.assertEqual(pilot.judge_ns(None, 10)["decision"], "hold")
        self.assertEqual(pilot.judge_ns(10, 0)["decision"], "hold")
        self.assertEqual(pilot.judge_ns(1.5, 1)["decision"], "hold")
        self.assertEqual(pilot.rollup([]), "hold")
        self.assertEqual(pilot.rollup(["start", "hold"]), "hold")
        self.assertEqual(pilot.rollup(["start", "stop"]), "stop")
        self.assertEqual(pilot.rollup(["start", "start"]), "start")
        self.assertEqual(pilot.rollup(item for item in ("start", "stop", "stop")), "stop")
        self.assertEqual(pilot.rollup(item for item in ("start", "start")), "start")

    def test_nested_stages_are_not_added_to_the_outer_sample(self):
        outer = 1_000
        stages = {"begin_ns": 400, "insert_ns": 300, "rollback_ns": 200}
        self.assertTrue(pilot.components_fit(outer, list(stages.values())))
        self.assertFalse(pilot.components_fit(outer, [400, 300, 301]))
        judged = pilot.judge_ns(outer, 600)
        self.assertEqual(judged["candidate_ns"], outer)
        self.assertNotEqual(judged["candidate_ns"], outer + sum(stages.values()))

    def test_client_stage_total_must_match_its_parts(self):
        self.assertEqual(pilot.client_stages(timing()), {key: 100 for key in pilot.CLIENT_FIELDS})
        broken = timing()
        broken["total_ns"] = broken["total_ns"] + 1
        with self.assertRaises(pilot.PilotFailure):
            pilot.client_stages(broken)

    def test_pinned_postgres_install_allows_the_runner_downgrade(self):
        command = pilot.postgres_install_command()
        self.assertEqual(pilot.PG_VERSION, "16.14-1.pgdg24.04+1")
        self.assertIn("--allow-downgrades", command)
        for name in ("postgresql-16", "postgresql-client-16", "libpq5"):
            self.assertIn(f"{name}={pilot.PG_VERSION}", command)
        self.assertNotIn("--allow-remove-essential", command)


class SqlOracleTests(unittest.TestCase):
    def test_four_case_results_match_the_formal_fixture(self):
        self.assertEqual(pilot.expected_rows("aggregate"), [{"count": 17125}])
        self.assertEqual(len(pilot.expected_rows("ordered")), 16)
        self.assertEqual(len(pilot.expected_rows("select-all")), 17125)
        self.assertEqual(pilot.expected_rows("insert-rollback"), [{"id": 3}])
        self.assertTrue(pilot.rows_match("ordered", [{"id": i, "value": i} for i in range(16)]))
        self.assertFalse(pilot.rows_match("aggregate", [{"count": 17124}]))

    def test_scored_sql_keeps_the_outer_sample_and_requires_stages(self):
        candidate = []
        reference = []
        for case in pilot.SQL_CASES:
            stages = ({"begin_ns": 10, "insert_ns": 20, "rollback_ns": 30}
                      if case == "insert-rollback" else timing())
            candidate.append({"case": case, "outer_ns": 400_000, "stages": stages, "result_ok": True})
            reference.append({"case": case, "outer_ns": 200_000, "stages": {}, "result_ok": True})
        cases, decision = pilot.score_sql(candidate, reference)
        self.assertEqual(decision, "start")
        self.assertEqual(cases[0]["candidate_ns"], 400_000)
        candidate[0]["stages"] = {}
        _, held = pilot.score_sql(candidate, reference)
        self.assertEqual(held, "hold")


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows
        self.description = [object()] if rows is not None else None

    def fetchall(self):
        return self._rows


class FakeConnection:
    def __init__(self, log, driver):
        self.log = log
        self.driver = driver
        self.autocommit = True
        self.statements = []

    def execute_sql(self, sql):
        self.statements.append(sql)
        if "COUNT" in sql:
            self.log.append(timing())
            return [{"count": 17125}]
        if "ORDER BY id LIMIT 16" in sql:
            self.log.append(timing())
            return [{"id": i, "value": float(i)} for i in range(16)]
        if "enabled = true" in sql and "COUNT" not in sql and "LIMIT" not in sql:
            self.log.append(timing())
            return [{"id": i, "value": float(i)} for i in range(0, 34250, 2)]
        if sql.startswith("INSERT INTO perf_items VALUES (3"):
            self.log.append(timing())
            return [{"id": 3}]
        if sql.startswith("SELECT id, value FROM perf_items"):
            return [{"id": 1, "value": "old"}]
        return []

    def execute(self, sql):
        self.statements.append(sql)
        if sql.startswith("SELECT id, value FROM perf_items"):
            return FakeCursor([{"id": 1, "value": "old"}])
        if "COUNT" in sql:
            return FakeCursor([{"count": 17125}])
        if "LIMIT 16" in sql:
            return FakeCursor([{"id": i, "value": float(i)} for i in range(16)])
        if "enabled = true" in sql:
            return FakeCursor([{"id": i, "value": float(i)} for i in range(0, 34250, 2)])
        if sql.startswith("INSERT INTO perf_items VALUES (3"):
            return FakeCursor([{"id": 3}])
        return FakeCursor(None)

    def begin(self, _mode):
        return self

    def rollback(self):
        self.statements.append("ROLLBACK")

    def commit(self):
        raise AssertionError("autocommit connection must not commit")


class FakeClock:
    def __init__(self):
        self.value = 0

    def __call__(self):
        self.value += 1_000
        return self.value


class MeasurementTests(unittest.TestCase):
    def test_alopex_insert_stages_stay_inside_the_outer_sample(self):
        log = []
        observed = pilot.measure_sql_case(FakeConnection(log, "alopex"), "alopex",
                                           "insert-rollback", FakeClock(), log)
        self.assertEqual(observed["result_ok"], True)
        self.assertLess(sum(observed["stages"][key] for key in ("begin_ns", "insert_ns", "rollback_ns")),
                        observed["outer_ns"])
        self.assertIn("insert_client", observed["stages"])
        self.assertNotIn("outer_ns", observed["stages"])

    def test_postgres_read_has_an_outer_sample_without_a_client_sink(self):
        log = []
        observed = pilot.measure_sql_case(FakeConnection(log, "postgresql"), "postgresql",
                                           "aggregate", FakeClock(), log)
        self.assertEqual(observed["stages"], {})
        self.assertGreater(observed["outer_ns"], 0)


class BeginGridTests(unittest.TestCase):
    def test_grid_covers_every_formal_cell_once_per_operation(self):
        cells = pilot.begin_grid()
        self.assertEqual(len(cells), 54)
        self.assertEqual(len({(cell["rows"], cell["indexes"], cell["subject"]) for cell in cells}), 18)
        self.assertTrue(all(cell["trial"] in (0, 1, 2) for cell in cells))
        samples = {spec["samples"] for cell in cells for spec in cell["operations"]}
        self.assertEqual(samples, {1, 2})
        self.assertTrue(any(spec["samples"] == 2 for cell in cells for spec in cell["operations"]))


class AssetTests(unittest.TestCase):
    def test_verifier_accepts_matching_bytes_and_rejects_a_substituted_commit(self):
        root = Path(self.id().replace(".", "_"))
        # Relative scratch under the system temp is created by unittest's default? Use TemporaryDirectory via pathlib in /tmp.
        import tempfile
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            assets = root / "assets"
            payload = b"asset-bytes"
            files = {}
            for role, name in (("server", "bin/server"), ("wheel", "wheels/demo.whl"),
                               ("library", "lib/parser.so"), ("receipt", "receipts/build.json"),
                               ("harness", "harness.tar")):
                path = assets / name
                path.parent.mkdir(parents=True, exist_ok=True)
                if role == "wheel":
                    with zipfile.ZipFile(path, "w") as archive:
                        archive.writestr("demo.dist-info/METADATA", "Name: alopex\nVersion: 9\n")
                    payload = path.read_bytes()
                elif role != "receipt":
                    path.write_bytes(payload)
                files[role] = path
            receipt = {"schema": "alopex.performance-build/v1", "version": "9",
                       "source": {"commit": "a" * 40, "tree": "b" * 40, "profile": "release"}}
            files["receipt"].write_text(json.dumps(receipt))
            manifest_files = []
            for role, path in files.items():
                manifest_files.append({"role": role, "path": str(path.relative_to(assets)),
                                       "sha256": pilot.sha256(path), "size": path.stat().st_size})
            manifest = {"schema": "alopex.test-env-assets/v1", "platform": "linux/amd64",
                        "source_commit": "a" * 40, "files": manifest_files}
            (assets / "assets.json").write_text(json.dumps(manifest))
            digest = pilot.sha256(assets / "assets.json")
            (root / "result.json").write_text(json.dumps(
                {"source": {"commit": "a" * 40}, "assets_digest": digest}))
            verified = pilot.verify_tree(root, source_commit="a" * 40, assets_digest=digest,
                                         version="9", tree="b" * 40)
            self.assertEqual(verified["source_commit"], "a" * 40)
            with self.assertRaises(pilot.PilotFailure):
                pilot.verify_tree(root, source_commit="c" * 40, assets_digest=digest, version="9")


if __name__ == "__main__":
    unittest.main()
