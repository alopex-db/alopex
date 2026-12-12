"""Unit, contract, negative, and child-protocol tests for #682 hosted WAL cost."""

from __future__ import annotations

import copy
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
from types import SimpleNamespace
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

PERF_DIR = Path(__file__).resolve().parents[1]
if str(PERF_DIR) not in sys.path:
    sys.path.insert(0, str(PERF_DIR))

from audit_wal_public_export import audit_directory
import audit_wal_public_export as audit_mod
import issue682_hosted_wal_cost as mod


def _sample_rows(*, after_commit_ns: int = 100, before_commit_ns: int = 100):
    rows = []
    for engine in mod.ARMS:
        for surface, size in mod.SHAPES:
            for round_id in range(mod.ROUNDS):
                commit_ns = (
                    9_999
                    if round_id == 0
                    else (after_commit_ns if engine == "candidate" else before_commit_ns)
                )
                row = {m: 100 for m in mod.METRICS}
                row.update(
                    engine=engine,
                    surface=surface,
                    value_bytes=size,
                    round=round_id,
                    commit_ns=commit_ns,
                    status="passed",
                    reopen_cycles=2,
                    reopen_ns=[20, 30],
                )
                rows.append(row)
    return rows


def _sample_report(*, after_commit_ns: int = 100, before_commit_ns: int = 100):
    summary = mod.summarize(
        _sample_rows(after_commit_ns=after_commit_ns, before_commit_ns=before_commit_ns)
    )
    pins = {
        arm: {
            "source_commit": mod.PINS[arm]["commit"],
            "source_tree": mod.PINS[arm]["tree"],
            "cargo_lock_sha256": mod.PINS[arm]["lock"],
            "parser_sha256": "1" * 64,
            "parser_record_sha256": "2" * 64,
            "native_sha256": ("a" if arm == "before" else "b") * 64,
            "python_tree_sha256": ("c" if arm == "before" else "d") * 64,
            "profile": "release",
            "ordinary_extension": True,
        }
        for arm in mod.ARMS
    }
    return {
        "schema": mod.SCHEMA,
        "status": "measured",
        "boundary": mod.BOUNDARY_TAG,
        "profile": "release",
        "platform": mod.TARGET,
        "rust_version": mod.RUST_VERSION,
        "parser_contract": mod.PARSER_CONTRACT_VERSION,
        "options": mod.OPTIONS,
        "pins": pins,
        **summary,
    }


class Issue682HostedWalCostTests(unittest.TestCase):
    def test_receipt_identity_matches_existing_full_export(self):
        with tempfile.TemporaryDirectory() as temp:
            stdout = io.StringIO()
            packages = {arm: Path(temp) / arm for arm in mod.ARMS}
            for package in packages.values():
                package.mkdir()
            quick = [
                row for row in _sample_rows()
                if (row["surface"], row["value_bytes"]) == mod.SHAPES[0]
                and row["round"] < 4
            ]
            full = _sample_rows()
            entries = {
                arm: {
                    "source_commit": mod.PINS[arm]["commit"],
                    "source_tree": mod.PINS[arm]["tree"],
                    "cargo_lock_sha256": mod.PINS[arm]["lock"],
                    "parser_sha256": "1" * 64,
                    "parser_record_sha256": "2" * 64,
                    "native_sha256": ("a" if arm == "before" else "b") * 64,
                    "python_tree_sha256": ("c" if arm == "before" else "d") * 64,
                    "profile": "release",
                    "ordinary_extension": True,
                }
                for arm in mod.ARMS
            }
            matrix = iter((quick, full))
            env = {
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "GITHUB_REPOSITORY": "alopex-db/alopex",
                "ISSUE_NUMBER": "682",
                "RUNNER_ENVIRONMENT": "github-hosted",
                "EXPECTED_CONTROLLER_SHA": "f" * 40,
                "GITHUB_SHA": "f" * 40,
                "EXPECTED_WAL_COST_SOURCE_TREE": "e" * 40,
                "GITHUB_WORKSPACE": temp,
                "RUNNER_TEMP": temp,
                "ALOPEX_COST_INVOCATION_ID": "a" * 32,
                "ALOPEX_COST_REQUEST_SHA256": "b" * 64,
            }
            with patch.dict(os.environ, env, clear=False), \
                 patch.object(mod.scoped_storage, "make_manifest", return_value={}), \
                 patch.object(mod.capacity, "HostStorageGuard", return_value=lambda **kwargs: None), \
                 patch.object(mod.rust_preflight, "install_pinned_minimal"), \
                 patch.object(mod, "_acquire_pair_sources", return_value=({arm: Path(temp) for arm in mod.ARMS}, {})), \
                 patch.object(mod.nim_archive, "fetch_archive"), \
                 patch.object(mod.nim_archive, "extract_archive", return_value=Path(temp)), \
                 patch.object(mod.parser_tools, "verify_tools", return_value={"nim": Path(temp) / "nim", "nimble": Path(temp) / "nimble"}), \
                 patch.object(mod.parser_seed, "acquire_seed", return_value=Path(temp)), \
                 patch.object(mod, "_build_parser_for_candidate", return_value=Path(temp)), \
                 patch.object(mod, "_stage_cargo_vendor"), \
                 patch.object(mod, "_build_and_stage_arm", side_effect=[(packages[arm], entries[arm]) for arm in mod.ARMS]), \
                 patch.object(mod, "_run_measurement_matrix", side_effect=lambda *args, **kwargs: next(matrix)), \
                 patch.object(mod, "check_checkpoint_budget"), \
                 patch.object(mod, "_write_private", side_effect=lambda path, data: path.write_bytes(data)), \
                 redirect_stdout(stdout):
                self.assertEqual(mod.run_hosted_job(mod.SHAPES[0], 2.0, True, pins=mod.PINS), 0)

            emitted = [json.loads(line) for line in stdout.getvalue().splitlines()]
            quick_event = next(event for event in emitted if event.get("stage") == "quick")
            full_event = next(event for event in emitted if event.get("stage") == "compare_full")
            final_event = next(event for event in emitted if "public_sha256" in event)
            report_path = Path(temp) / "issue682-public-export" / "issue682-wal-cost-public.json"
            raw = report_path.read_bytes()
            self.assertEqual(quick_event["invocation_id"], "a" * 32)
            self.assertEqual(full_event["invocation_id"], "a" * 32)
            self.assertEqual(final_event["invocation_id"], "a" * 32)
            self.assertEqual(quick_event["request_sha256"], "b" * 64)
            self.assertEqual(full_event["request_sha256"], "b" * 64)
            self.assertEqual(final_event["request_sha256"], "b" * 64)
            self.assertEqual(full_event["status"], "passed")
            self.assertGreaterEqual(quick_event["measure_seconds"], 0)
            self.assertGreaterEqual(full_event["measure_seconds"], 0)
            self.assertEqual(final_event["public_sha256"], hashlib.sha256(raw).hexdigest())

    def test_public_export_rejects_extra_files_and_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "issue682-wal-cost-public.json"
            report = _sample_report()
            path.write_bytes(mod._canonical(report))
            audit_directory(root)
            for name in ("private-evidence.cms", ".hidden"):
                extra = root / name
                extra.touch()
                with self.assertRaises(ValueError):
                    audit_directory(root)
                extra.unlink()
            report["medians"]["before-kv-16"]["debug"] = "detail"
            path.write_bytes(mod._canonical(report))
            with self.assertRaises(ValueError):
                audit_directory(root)

    def test_literal_pins_and_options_match_contract(self):
        self.assertEqual(
            mod.PINS["before"]["commit"], "d995c550152e734ce821eb3de93180b533aad2f7"
        )
        self.assertEqual(
            mod.PINS["before"]["tree"], "09a42bade3400f91836a59ba3104a3dd907704b3"
        )
        self.assertEqual(
            mod.PINS["before"]["lock"],
            "1679161e7f92fc40f8813cbbf1e9330dfa8796beefeb2317f815f31bf761b501",
        )
        self.assertEqual(
            mod.PINS["candidate"]["commit"], "09e95da3a2629693931eb3df70beccbb18d58368"
        )
        self.assertEqual(
            mod.PINS["candidate"]["tree"], "92de089b0330a034a404ed9af49e0c49bd76e240"
        )
        self.assertEqual(
            mod.PINS["candidate"]["lock"],
            "c1a1abdd274a633f7ff1f8e47eed70fdc05a032c745ba1645bf000df711b6103",
        )
        self.assertEqual(mod.OPTIONS["payload_bytes"], 65536)
        self.assertEqual(mod.OPTIONS["wal_segment_bytes"], 4124)
        self.assertEqual(mod.OPTIONS["inline_bytes"], 1024)
        self.assertEqual(mod.SHAPES, (("kv", 16), ("kv", 2048), ("sql", 16), ("sql", 2048)))
        self.assertEqual(mod.ROUNDS, 6)

    def test_summarize_excludes_warmup_and_flags_investigate_over_120(self):
        summary = mod.summarize(_sample_rows(after_commit_ns=150, before_commit_ns=100))
        self.assertEqual(summary["writer_processes"], 48)
        self.assertEqual(summary["reader_processes"], 96)
        self.assertTrue(summary["warmup_excluded_from_medians"])
        self.assertEqual(
            set(summary["commit_after_before_ratios"].values()), {1.5}
        )
        self.assertEqual(
            summary["investigate"], ["kv-16", "kv-2048", "sql-16", "sql-2048"]
        )
        for key, entry in summary["medians"].items():
            self.assertEqual(entry["commit_mad_ns"], 0)
            self.assertEqual(entry["reopen_ns"], 25.0)
            if key.startswith("candidate-"):
                self.assertEqual(entry["commit_ns"], 150)
            else:
                self.assertEqual(entry["commit_ns"], 100)

    def test_summarize_rejects_incomplete_duplicate_failed_and_unverified_rows(self):
        rows = _sample_rows()
        for damaged in (rows[:-1], rows[:-1] + [rows[0]]):
            with self.assertRaisesRegex(ValueError, "MEASURE_SUMMARY"):
                mod.summarize(damaged)
        for field, bad_value in (("status", "failed"), ("reopen_cycles", 1), ("reopen_ns", [20])):
            damaged = copy.deepcopy(rows)
            damaged[0][field] = bad_value
            with self.assertRaisesRegex(ValueError, "MEASURE_SUMMARY"):
                mod.summarize(damaged)

    def test_audit_accepts_canonical_report_and_rejects_tampering_or_leaks(self):
        report = _sample_report(after_commit_ns=125, before_commit_ns=100)
        raw = mod._canonical(report)
        parsed, sha = mod.audit_public_report(raw)
        self.assertEqual(sha, hashlib.sha256(raw).hexdigest())
        self.assertEqual(parsed["investigate"], ["kv-16", "kv-2048", "sql-16", "sql-2048"])

        # Non-canonical formatting rejected
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(json.dumps(report, indent=2).encode("utf-8"))

        # Tampered ratio rejected
        bad_ratio = copy.deepcopy(report)
        bad_ratio["commit_after_before_ratios"]["kv-16"] = 1.0
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(mod._canonical(bad_ratio))

        # Tampered investigate list rejected
        bad_inv = copy.deepcopy(report)
        bad_inv["investigate"] = []
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(mod._canonical(bad_inv))

        # Extra host/path key rejected
        extra = copy.deepcopy(report)
        extra["host_path"] = "/home/runner/work"
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(mod._canonical(extra))

        # Forbidden token in scope rejected
        leaked = copy.deepcopy(report)
        leaked["scope"] = "contains /tmp/secret path"
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(mod._canonical(leaked))

        # Mismatched parser digest between arms rejected
        diff_parser = copy.deepcopy(report)
        diff_parser["pins"]["candidate"]["parser_sha256"] = "9" * 64
        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(mod._canonical(diff_parser))

    def test_checkpoint_budget_early_stop(self):
        mod.check_checkpoint_budget(100.0, 200.0, soft_budget_s=600.0, cleanup_margin_s=60.0)
        with self.assertRaisesRegex(ValueError, "TIME_BUDGET"):
            mod.check_checkpoint_budget(500.0, 100.0, soft_budget_s=600.0, cleanup_margin_s=60.0)

    def test_sizes_and_elf_checks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "overflow").mkdir()
            (root / "lsm.wal").write_bytes(b"wal")
            (root / "overflow" / "spool").write_bytes(b"spool")
            (root / "db.alopex").write_bytes(b"file")
            result = mod.sizes(root)
            self.assertEqual(
                (result["wal_bytes"], result["spool_bytes"], result["fixture_bytes"]),
                (3, 5, 12),
            )
            (root / "link").symlink_to(root / "lsm.wal")
            with self.assertRaisesRegex(ValueError, "MEASURE_VERIFY"):
                mod.sizes(root)

            elf = root / "valid.so"
            header = b"\x7fELF\x02\x01" + b"\x00" * 12 + b"\x3e\x00" + b"\x00" * 64
            elf.write_bytes(header)
            mod._check_elf_amd64(elf)

            bad_elf = root / "bad.so"
            bad_elf.write_bytes(b"not-elf" * 20)
            with self.assertRaisesRegex(ValueError, "BUILD_ELF"):
                mod._check_elf_amd64(bad_elf)

    def test_child_cli_write_verify_and_fault_hook_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pkg = root / "pkg" / "alopex"
            pkg.mkdir(parents=True)
            ext = pkg / "_alopex.py"
            ext.write_text("# stub ordinary extension\n", encoding="utf-8")
            native_sha = hashlib.sha256(ext.read_bytes()).hexdigest()
            (pkg / "__init__.py").write_text(
                textwrap.dedent(
                    """\
                    import json
                    from pathlib import Path
                    from . import _alopex

                    class TxnMode:
                        READ_ONLY = "ro"
                        READ_WRITE = "rw"

                    class WalOverflowOptions:
                        def __init__(self, **kwargs):
                            self.kwargs = kwargs

                    class _Tx:
                        def __init__(self, db):
                            self.db = db
                            self.pending = {}
                        def put(self, k, v):
                            self.pending[k.decode()] = v.decode()
                        def get(self, k):
                            return self.db.data["kv"][k.decode()].encode()
                        def commit(self):
                            self.db.data["kv"].update(self.pending)
                            self.db.save()
                        def rollback(self):
                            pass

                    class Database:
                        def __init__(self, path):
                            self.path = Path(path)
                            self.dir = self.path.parent
                            if self.path.exists():
                                self.data = json.loads(self.path.read_text())
                            else:
                                self.data = {"kv": {}}
                        @classmethod
                        def open(cls, path, wal_overflow=None):
                            return cls(path)
                        def save(self):
                            self.path.write_text(json.dumps(self.data))
                            (self.dir / "lsm.wal").write_bytes(b"w" * 64)
                        def begin(self, mode):
                            return _Tx(self)
                        def wal_overflow_stats(self):
                            return {"gc_failures": 0}
                        def close(self):
                            pass
                    """
                ),
                encoding="utf-8",
            )
            fixture = root / "fixture"
            fixture.mkdir()
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "PYTHONPATH": str(root / "pkg"),
                "PYTHONDONTWRITEBYTECODE": "1",
            }
            script = str(PERF_DIR / "issue682_hosted_wal_cost.py")
            w = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    script,
                    "--child",
                    "write",
                    "--fixture",
                    str(fixture),
                    "--surface",
                    "kv",
                    "--size",
                    "16",
                    "--native-sha",
                    native_sha,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            self.assertEqual(w.returncode, 0, w.stderr)
            wdata = json.loads(w.stdout)
            self.assertEqual(wdata["status"], "passed")
            self.assertNotIn("overflow_stats", wdata)
            self.assertEqual(wdata["wal_bytes"], 64)

            v = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    script,
                    "--child",
                    "verify",
                    "--fixture",
                    str(fixture),
                    "--surface",
                    "kv",
                    "--size",
                    "16",
                    "--native-sha",
                    native_sha,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            self.assertEqual(v.returncode, 0, v.stderr)
            self.assertTrue(json.loads(v.stdout)["verified"])

            # Fault-hooked extension must be rejected.
            ext.write_text("_arm_wal_test_fault = lambda *a: None\n", encoding="utf-8")
            fault_sha = hashlib.sha256(ext.read_bytes()).hexdigest()
            bad = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    script,
                    "--child",
                    "verify",
                    "--fixture",
                    str(fixture),
                    "--surface",
                    "kv",
                    "--size",
                    "16",
                    "--native-sha",
                    fault_sha,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            self.assertNotEqual(bad.returncode, 0)

    def test_all_imported_helper_attributes_exist(self):
        """Prevent missing-attribute bugs on reused #681 hosted helper modules."""
        import ast

        source_path = PERF_DIR / "issue682_hosted_wal_cost.py"
        tree = ast.parse(source_path.read_text(encoding="utf-8"))
        imported = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.asname or alias.name
                    if name != "os":
                        imported[name] = getattr(mod, name)
        missing = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                alias = node.value.id
                if alias in imported and not hasattr(imported[alias], node.attr):
                    missing.append(f"{alias}.{node.attr}")
        self.assertEqual(missing, [])

    def test_parser_build_argv_matches_real_build_nim_parser_cli(self):
        """Verify parser build flags against the real build-nim-parser.sh script."""
        repo_root = PERF_DIR.parents[1]
        script = repo_root / "scripts/build-nim-parser.sh"
        help_run = subprocess.run(
            ["bash", str(script), "--help"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        argv = mod._parser_build_argv(
            repo_root, Path("/tmp/archive"), Path("/tmp/lib/libalopex_sql_parser.so")
        )
        self.assertIn("--backend", argv)
        backend_val = argv[argv.index("--backend") + 1]
        self.assertEqual(backend_val, "host")
        self.assertIn("--backend auto|host|docker", help_run.stdout)
        for flag in ("--target", "--archive-dir", "--output"):
            self.assertIn(flag, argv)
            self.assertIn(flag, help_run.stdout)





class QuickOutcomeTests(unittest.TestCase):
    def test_measurement_producer_emits_quick_rows_in_paired_round_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def fake_run(argv, **kwargs):
                phase = argv[argv.index("--child") + 1]
                surface = argv[argv.index("--surface") + 1]
                size = int(argv[argv.index("--size") + 1])
                digest = argv[argv.index("--native-sha") + 1]
                data = {"phase": phase, "surface": surface, "value_bytes": size,
                        "native_sha256": digest, "status": "passed", "verified": True,
                        "open_ns": 10, "commit_ns": 10}
                return SimpleNamespace(returncode=0, stdout=json.dumps(data))

            with patch.object(mod.subprocess, "run", side_effect=fake_run), \
                 patch.object(mod, "check_checkpoint_budget"):
                rows = mod._run_measurement_matrix(
                    {"before": root, "candidate": root},
                    {"before": "a" * 64, "candidate": "b" * 64},
                    root, lambda: None, 0.0, shapes=(mod.SHAPES[0],), rounds=4,
                )
            expected = [
                (arm, rnd) for rnd in range(4)
                for arm in (("before", "candidate") if rnd % 2 == 0 else ("candidate", "before"))
            ]
            self.assertEqual([(r["engine"], r["round"]) for r in rows], expected)

    def test_quick_capture_requires_exact_measured_pairs_and_external_identity(self):
        shape = mod.SHAPES[0]
        rows = [row for row in _sample_rows()
                if (row["surface"], row["value_bytes"]) == shape and row["round"] < 4]
        producer_order = [
            (arm, rnd) for rnd in range(4)
            for arm in (("before", "candidate") if rnd % 2 == 0 else ("candidate", "before"))
        ]
        order = {pair: index for index, pair in enumerate(producer_order)}
        rows.sort(key=lambda row: order[(row["engine"], row["round"])])
        pins = _sample_report()["pins"]
        invocation = "0123456789abcdef0123456789abcdef"
        doc = mod._quick_capture_document(rows, pins, shape, invocation)
        self.assertEqual([(r["engine"], r["round"]) for r in doc["rows"]], [
            (arm, rnd) for rnd in (1, 2, 3)
            for arm in (("before", "candidate") if rnd % 2 == 0 else ("candidate", "before"))
        ])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "capture.json"
            mod._write_private(path, mod._canonical(doc))
            accepted = mod.read_quick_capture(
                path, expected_pins=pins, expected_shape=shape,
                expected_invocation_id=invocation,
            )
            self.assertEqual(len(accepted["rows"]), 6)
            with self.assertRaises(ValueError):
                mod.read_quick_capture(
                    path, expected_pins=pins, expected_shape=shape,
                    expected_invocation_id="f" * 32,
                )
            for extra in (
                {"engine": "before", "surface": shape[0], "value_bytes": shape[1], "round": 0, "commit_ns": 1},
                {"engine": "before", "surface": shape[0], "value_bytes": shape[1], "round": 4, "commit_ns": 1},
            ):
                bad = copy.deepcopy(doc)
                bad["rows"].append(extra)
                path.write_bytes(mod._canonical(bad))
                with self.assertRaises(ValueError):
                    mod.read_quick_capture(
                        path, expected_pins=pins, expected_shape=shape,
                        expected_invocation_id=invocation,
                    )
        with self.assertRaises(ValueError):
            mod._quick_capture_document(rows + [dict(rows[0])], pins, shape, invocation)
        with self.assertRaises(ValueError):
            mod._quick_capture_document(rows[:-1], pins, shape, invocation)
        reordered = list(rows)
        reordered[0], reordered[1] = reordered[1], reordered[0]
        with self.assertRaises(ValueError):
            mod._quick_capture_document(reordered, pins, shape, invocation)

    def test_prior_export_invalidation_removes_only_known_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            export_dir = root / "issue682-public-export"
            export_dir.mkdir()
            report = export_dir / "issue682-wal-cost-public.json"
            report.write_bytes(b"stale")
            mod._invalidate_prior_export(root)
            self.assertFalse(export_dir.exists())

            # A same-directory keep file makes the state ambiguous. Fail
            # closed and retain it byte-for-byte.
            export_dir.mkdir()
            keep = export_dir / "keep.txt"
            keep.write_bytes(b"preserve me")
            with self.assertRaises(OSError):
                mod._invalidate_prior_export(root)
            self.assertEqual(keep.read_bytes(), b"preserve me")

    def test_prior_export_symlink_is_rejected_without_touching_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            export_dir = root / "issue682-public-export"
            export_dir.mkdir()
            target = root / "keep-target.json"
            target.write_bytes(b"preserve target")
            (export_dir / "issue682-wal-cost-public.json").symlink_to(target)
            with self.assertRaises(OSError):
                mod._invalidate_prior_export(root)
            self.assertTrue(target.exists())
            self.assertEqual(target.read_bytes(), b"preserve target")

    def test_threshold_and_mixed_pairs(self):
        rows = [
            row for row in _sample_rows(after_commit_ns=125)
            if (row["surface"], row["value_bytes"]) == mod.SHAPES[0]
            and row["round"] < 4
        ]
        self.assertEqual(mod._quick_outcome(rows, 1.25), "regression")
        self.assertEqual(mod._quick_outcome(rows, 1.26), "passed")
        next(row for row in rows if row["engine"] == "candidate"
             and row["round"] == 1)["commit_ns"] = 100
        self.assertEqual(mod._quick_outcome(rows, 1.25), "inconclusive")

    def test_compare_full_audits_exports_full_report_and_failure_invalidates_old_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runner_temp = root / "runner-temp"
            runner_temp.mkdir()
            workspace = root / "workspace"
            workspace.mkdir()
            export_dir = runner_temp / "issue682-public-export"
            export_dir.mkdir()
            stale = _sample_report()
            (export_dir / "issue682-wal-cost-public.json").write_bytes(mod._canonical(stale))

            env_values = {
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "GITHUB_REPOSITORY": "alopex-db/alopex",
                "ISSUE_NUMBER": "682",
                "RUNNER_ENVIRONMENT": "github-hosted",
                "EXPECTED_CONTROLLER_SHA": "f" * 40,
                "GITHUB_SHA": "f" * 40,
                "EXPECTED_WAL_COST_SOURCE_TREE": "e" * 40,
                "GITHUB_WORKSPACE": str(workspace),
                "RUNNER_TEMP": str(runner_temp),
                "ALOPEX_COST_INVOCATION_ID": "a" * 32,
                "ALOPEX_COST_REQUEST_SHA256": "b" * 64,
            }
            pin_entries = {
                arm: {
                    "source_commit": mod.PINS[arm]["commit"],
                    "source_tree": mod.PINS[arm]["tree"],
                    "cargo_lock_sha256": mod.PINS[arm]["lock"],
                    "parser_sha256": "1" * 64,
                    "parser_record_sha256": "2" * 64,
                    "native_sha256": ("a" if arm == "before" else "b") * 64,
                    "python_tree_sha256": ("c" if arm == "before" else "d") * 64,
                    "profile": "release",
                    "ordinary_extension": True,
                }
                for arm in mod.ARMS
            }
            packages = {arm: root / arm for arm in mod.ARMS}
            for package in packages.values():
                package.mkdir()
            quick_rows = [
                row for row in _sample_rows()
                if (row["surface"], row["value_bytes"]) == mod.SHAPES[0]
                and row["round"] < 4
            ]
            quick_order = [
                (arm, rnd) for rnd in range(4)
                for arm in (("before", "candidate") if rnd % 2 == 0 else ("candidate", "before"))
            ]
            quick_rank = {pair: index for index, pair in enumerate(quick_order)}
            quick_rows.sort(key=lambda row: quick_rank[(row["engine"], row["round"])])
            for row in quick_rows:
                if row["engine"] == "candidate" and row["round"] > 0:
                    row["commit_ns"] = 300
            full_rows = _sample_rows()
            matrix = iter((quick_rows, full_rows))

            with patch.dict(os.environ, env_values, clear=False), \
                 patch.object(mod.scoped_storage, "make_manifest", return_value={}), \
                 patch.object(mod.capacity, "HostStorageGuard", return_value=lambda **kwargs: None), \
                 patch.object(mod.rust_preflight, "install_pinned_minimal"), \
                 patch.object(mod, "_acquire_pair_sources", return_value=({arm: root for arm in mod.ARMS}, {})), \
                 patch.object(mod.nim_archive, "fetch_archive"), \
                 patch.object(mod.nim_archive, "extract_archive", return_value=root), \
                 patch.object(mod.parser_tools, "verify_tools", return_value={"nim": root / "nim", "nimble": root / "nimble"}), \
                 patch.object(mod.parser_seed, "acquire_seed", return_value=root), \
                 patch.object(mod, "_build_parser_for_candidate", return_value=root), \
                 patch.object(mod, "_stage_cargo_vendor"), \
                 patch.object(mod, "_build_and_stage_arm", side_effect=[(packages[a], pin_entries[a]) for a in mod.ARMS]), \
                 patch.object(mod, "_run_measurement_matrix", side_effect=lambda *a, **k: next(matrix)), \
                 patch.object(mod, "check_checkpoint_budget"):
                quick_capture = root / "quick.private.json"
                exit_code = mod.run_hosted_job(
                    mod.SHAPES[0], 2.0, True, pins=mod.PINS,
                    quick_capture_path=quick_capture,
                )

            self.assertEqual(exit_code, 1)  # full report is emitted, quick gate remains a regression
            output = export_dir / "issue682-wal-cost-public.json"
            try:
                audit_directory(export_dir)
            except (OSError, ValueError) as error:
                self.fail(f"public export rejected: {error}; entries={list(export_dir.iterdir())}")
            report = json.loads(output.read_bytes())
            captured = mod.read_quick_capture(
                quick_capture, expected_pins=pin_entries,
                expected_shape=mod.SHAPES[0], expected_invocation_id="a" * 32,
            )
            self.assertEqual(len(captured["rows"]), 6)
            self.assertEqual(report["rounds"], mod.ROUNDS)
            self.assertEqual(report["writer_processes"], 48)
            self.assertEqual(report["reader_processes"], 96)

            # A failed full comparison must remove a previous accepted export.
            output.write_bytes(mod._canonical(stale))
            export_dir = runner_temp / "issue682-public-export"
            with patch.dict(os.environ, env_values, clear=False), \
                 patch.object(mod.scoped_storage, "make_manifest", return_value={}), \
                 patch.object(mod.capacity, "HostStorageGuard", return_value=lambda **kwargs: None), \
                 patch.object(mod.rust_preflight, "install_pinned_minimal"), \
                 patch.object(mod, "_acquire_pair_sources", return_value=({arm: root for arm in mod.ARMS}, {})), \
                 patch.object(mod.nim_archive, "fetch_archive"), \
                 patch.object(mod.nim_archive, "extract_archive", return_value=root), \
                 patch.object(mod.parser_tools, "verify_tools", return_value={"nim": root / "nim", "nimble": root / "nimble"}), \
                 patch.object(mod.parser_seed, "acquire_seed", return_value=root), \
                 patch.object(mod, "_build_parser_for_candidate", return_value=root), \
                 patch.object(mod, "_stage_cargo_vendor"), \
                 patch.object(mod, "_build_and_stage_arm", side_effect=[(packages[a], pin_entries[a]) for a in mod.ARMS]), \
                 patch.object(mod, "_run_measurement_matrix", side_effect=[quick_rows, RuntimeError("full comparison failed")]), \
                 patch.object(mod, "check_checkpoint_budget"):
                failed_code = mod.run_hosted_job(
                    mod.SHAPES[0], 2.0, True, pins=mod.PINS
                )
            self.assertEqual(failed_code, 1)
            self.assertFalse(output.exists())
            with self.assertRaises((OSError, ValueError)):
                audit_directory(export_dir)


class PinAndDeterminismTests(unittest.TestCase):
    def test_hash_python_tree_determinism_and_exclusions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            hashes = []
            for idx in (1, 2):
                pkg = root / f"tree{idx}" / "alopex"
                (pkg / "native").mkdir(parents=True)
                (pkg / "__pycache__").mkdir()
                (pkg / "__init__.py").write_text("VALUE = 1\n", encoding="utf-8")
                (pkg / "asyncio.py").write_text("ASYNC = True\n", encoding="utf-8")
                (pkg / "py.typed").write_text("", encoding="utf-8")
                # Non-deterministic native parser/extension and bytecode outputs must not affect the digest.
                (pkg / "_alopex.abi3.so").write_bytes(f"ext-{idx}".encode("utf-8"))
                (pkg / "native" / "libalopex_sql_parser.so").write_bytes(f"parser-{idx}".encode("utf-8"))
                (pkg / "native" / "SHA256SUMS").write_text(f"{idx:064x}  libalopex_sql_parser.so\n", encoding="utf-8")
                (pkg / "native" / "CONTRACT_VERSION").write_text(f"0.28.{idx}\n", encoding="utf-8")
                (pkg / "__pycache__" / "__init__.cpython-311.pyc").write_bytes(f"pyc-{idx}".encode("utf-8"))
                (pkg / "extra.pyc").write_bytes(f"pyc2-{idx}".encode("utf-8"))
                hashes.append(mod._hash_python_tree(pkg))
            self.assertEqual(hashes[0], hashes[1])

            (root / "tree2" / "alopex" / "__init__.py").write_text("VALUE = 2\n", encoding="utf-8")
            self.assertNotEqual(hashes[0], mod._hash_python_tree(root / "tree2" / "alopex"))

            (root / "tree1" / "alopex" / "badlink").symlink_to(root / "tree1" / "alopex" / "__init__.py")
            with self.assertRaisesRegex(ValueError, "BUILD_STAGE"):
                mod._hash_python_tree(root / "tree1" / "alopex")

    def test_resolve_pins_and_audit_with_custom_candidate_and_pins_file(self):
        self.assertEqual(mod.resolve_pins(), mod.PINS)
        custom_candidate = {
            "commit": "f8047f52dee83dca3618c9ea76e20a00e5f99359",
            "tree": "09c3136074da09a21bb38f918decb478beb7d692",
            "lock": "8f4f2ad1cfd7671bb6808eec5e76112de0cca41efa6ab1b4890cd0424b54a462",
        }
        custom_pins = mod.resolve_pins(
            candidate_commit=custom_candidate["commit"],
            candidate_tree=custom_candidate["tree"],
            candidate_lock=custom_candidate["lock"],
        )
        self.assertEqual(custom_pins["before"], mod.PINS["before"])
        self.assertEqual(custom_pins["candidate"], custom_candidate)

        report = _sample_report()
        report["pins"]["candidate"]["source_commit"] = custom_candidate["commit"]
        report["pins"]["candidate"]["source_tree"] = custom_candidate["tree"]
        report["pins"]["candidate"]["cargo_lock_sha256"] = custom_candidate["lock"]
        raw = mod._canonical(report)

        with self.assertRaisesRegex(ValueError, "AUDIT_PUBLIC"):
            mod.audit_public_report(raw)
        mod.audit_public_report(raw, expected_pins=custom_pins)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            export_dir = root / "export"
            export_dir.mkdir()
            (export_dir / "issue682-wal-cost-public.json").write_bytes(raw)
            pins_path = root / "pins.json"
            pins_path.write_text(json.dumps(custom_pins), encoding="utf-8")

            self.assertEqual(mod.load_pins_file(pins_path), custom_pins)
            self.assertEqual(audit_mod.main(["--pins-file", str(pins_path), str(export_dir)]), 0)
            self.assertEqual(
                audit_mod.main([
                    "--candidate-commit", custom_candidate["commit"],
                    "--candidate-tree", custom_candidate["tree"],
                    "--candidate-lock", custom_candidate["lock"],
                    str(export_dir),
                ]),
                0,
            )
            self.assertNotEqual(audit_mod.main([str(export_dir)]), 0)

            with self.assertRaisesRegex(ValueError, "PREFLIGHT_PINS"):
                mod.resolve_pins(pins_file=pins_path, candidate_head=True)
            with self.assertRaisesRegex(ValueError, "PREFLIGHT_PINS"):
                mod.resolve_pins(before_commit=mod.PINS["before"]["commit"])
            with self.assertRaisesRegex(ValueError, "PREFLIGHT_PINS"):
                mod.resolve_pins(
                    candidate_head=True,
                    candidate_commit=custom_candidate["commit"],
                    candidate_tree=custom_candidate["tree"],
                    candidate_lock=custom_candidate["lock"],
                    workspace=root,
                )
            with self.assertRaises(SystemExit) as caught:
                mod.main(["--candidate-head", "--candidate-commit", custom_candidate["commit"],
                          "--candidate-tree", custom_candidate["tree"],
                          "--candidate-lock", custom_candidate["lock"]])
            self.assertEqual(caught.exception.code, 2)

    def test_candidate_pin_from_checkout_real_git_repo_and_cli_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            repo.mkdir()
            git_env = {
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_AUTHOR_NAME": "Test",
                "GIT_AUTHOR_EMAIL": "test@example.com",
                "GIT_COMMITTER_NAME": "Test",
                "GIT_COMMITTER_EMAIL": "test@example.com",
            }
            subprocess.run(["git", "-C", str(repo), "init", "-q"], env=git_env, check=True)
            lock_path = repo / "Cargo.lock"
            lock_path.write_text("# lock v1\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "Cargo.lock"], env=git_env, check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], env=git_env, check=True)

            head = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
            tree = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD^{tree}"], text=True).strip()
            lock_sha = hashlib.sha256(lock_path.read_bytes()).hexdigest()

            pin = mod.candidate_pin_from_checkout(repo, expected_commit=head, expected_tree=tree)
            self.assertEqual(pin, {"commit": head, "tree": tree, "lock": lock_sha})

            export_dir = root / "export"
            export_dir.mkdir()
            report = _sample_report()
            report["pins"]["candidate"]["source_commit"] = head
            report["pins"]["candidate"]["source_tree"] = tree
            report["pins"]["candidate"]["cargo_lock_sha256"] = lock_sha
            (export_dir / "issue682-wal-cost-public.json").write_bytes(mod._canonical(report))

            saved_env = {k: os.environ.get(k) for k in ("GITHUB_WORKSPACE", "EXPECTED_CONTROLLER_SHA", "EXPECTED_WAL_COST_SOURCE_TREE", "GITHUB_ACTIONS")}
            try:
                os.environ["GITHUB_WORKSPACE"] = str(repo)
                os.environ["EXPECTED_CONTROLLER_SHA"] = head
                os.environ["EXPECTED_WAL_COST_SOURCE_TREE"] = tree
                os.environ["GITHUB_ACTIONS"] = "true"
                self.assertEqual(audit_mod.main(["--candidate-head", str(export_dir)]), 0)
                os.environ["EXPECTED_WAL_COST_SOURCE_TREE"] = "0" * 40
                self.assertEqual(audit_mod.main(["--candidate-head", str(export_dir)]), 1)
            finally:
                for k, v in saved_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v

            with self.assertRaisesRegex(ValueError, "PREFLIGHT_PINS"):
                mod.candidate_pin_from_checkout(repo, expected_commit="0" * 40)

            (repo / "untracked.txt").write_text("dirty\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "PREFLIGHT_PINS"):
                mod.candidate_pin_from_checkout(repo)

    def test_in_tree_historical_wal_cost_report_passes_audit_and_recomputes_ratios(self):
        repo_root = PERF_DIR.parents[1]
        report_path = repo_root / "docs/release/wal-cost-46106358352/issue682-wal-cost-public.json"
        raw = report_path.read_bytes()
        self.assertEqual(
            hashlib.sha256(raw).hexdigest(),
            "25265c81ce1d6bc1386ec8bdb97f8638eec09066771de248bec7b3f9e23a948e",
        )
        parsed, sha = mod.audit_public_report(raw)
        self.assertEqual(sha, "25265c81ce1d6bc1386ec8bdb97f8638eec09066771de248bec7b3f9e23a948e")
        ratios = parsed["commit_after_before_ratios"]
        self.assertEqual(round(ratios["kv-16"], 4), 0.1554)
        self.assertEqual(round(ratios["kv-2048"], 4), 0.9651)
        self.assertEqual(round(ratios["sql-16"], 4), 0.1863)
        self.assertEqual(round(ratios["sql-2048"], 4), 1.0461)


if __name__ == "__main__":
    unittest.main()
