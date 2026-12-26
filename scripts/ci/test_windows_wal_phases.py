"""Exercise phase routing and failure propagation without building native code."""
import ast
from contextlib import redirect_stdout, redirect_stderr
import io
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("windows-wal-contract.py")
WORKFLOW = SCRIPT.parents[2] / ".github/workflows/ci.yml"
COSINE_RESULTS = "".join(
    f"test vector::hnsw::cosine::tests::{name} ... ok\n" for name in (
        "batched_f64_query_and_fused_add_match_scalar_bits",
        "finite_vectors_match_scalar_bits",
        "known_scores_preserve_reduction_order_tails_and_clamping",
        "tails_unaligned_slices_and_zero_norm_preserve_bits",
    )
) + "HNSW_COSINE_KERNEL=avx\ntest result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 690 filtered out\n"
PUBLIC_OVERFLOW_NAMES = (
    "memory_mode_rejects_disk_overflow_options",
    "invalid_or_unsupported_overflow_open_does_not_create_storage",
    "invalid_overflow_budget_preserves_existing_file",
    "failure_acceptance::dropped_transaction_preserves_prior_commit_without_creating_spool",
    "public_overflow_creates_nested_ancestors_and_reopens",
    "failure_acceptance::commit_missing_spool_directory_returns_io_and_preserves_prior_commit",
    "failure_acceptance::commit_foreign_spool_path_returns_format_error_without_deleting_it",
    "public_sql_rows_and_unique_index_survive_overflow_commit_and_reopen",
    "failure_acceptance::explicit_rollback_preserves_prior_commit_without_creating_spool",
    "failure_acceptance::independent_commit_observes_retained_directory_usage_after_gc",
)
PUBLIC_OVERFLOW_RESULTS = "".join(
    f"test {name} ... ok\n" for name in PUBLIC_OVERFLOW_NAMES
) + "test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"


class WindowsPhaseTests(unittest.TestCase):
    def execute(self, phase, *, exit_code=0, output=None, hosted=True, output_overrides=None):
        calls = []
        # Fake native results exercise the runner's selection and validation;
        # these are deliberately not evidence of Windows native execution.
        if output is None:
            output = "\n".join(
                f"test result: ok. {n} passed; 0 failed; 0 ignored"
                for n in range(1, 40)
            )
        outputs = {
            "lowlevel-writer": (
                "test lsm::wal::overflow::tests::append_spool_rejects_retired_identity_without_mutation ... ok\n"
                "test result: ok. 40 passed; 0 failed; 0 ignored; 0 measured; 630 filtered out\n"
            ),
            "hnsw-cosine-kernel": COSINE_RESULTS,
            "hnsw-scoring-dispatch": (
                "test vector::hnsw::graph::scoring_dispatch_tests::layer_scoring_matches_dynamic_distance_bits_order_and_statistics ... ok\n"
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 681 filtered out\n"
            ),
            "public-overflow": PUBLIC_OVERFLOW_RESULTS,
            **(output_overrides or {}),
        }
        with tempfile.TemporaryDirectory(prefix="alopex-phase-") as directory:
            root = Path(directory).resolve()
            script = root / "scripts/ci" / SCRIPT.name
            script.parent.mkdir(parents=True)
            shutil.copyfile(SCRIPT, script)
            shutil.copyfile(SCRIPT.with_name("windows_wal_console.py"),
                            script.with_name("windows_wal_console.py"))

            def run(command, *, cwd, stdout, stderr):
                self.assertEqual(Path(cwd), root)
                self.assertEqual(os.environ["CARGO_TARGET_DIR"], str(root / "target"))
                self.assertEqual(command[1], str(root / "scripts/compatibility/storage.py"))
                self.assertIn("20000000000", command)
                self.assertEqual(stderr, subprocess.STDOUT)
                calls.append((Path(stdout.name).stem, command[command.index("--") + 1:]))
                stdout.write(outputs.get(Path(stdout.name).stem, output))
                return SimpleNamespace(returncode=exit_code)

            error = None
            with patch.object(sys, "argv", [str(script), "--phase", phase]), \
                 patch.object(sys, "platform", "win32"), \
                 patch.dict(os.environ, {"RUNNER_ENVIRONMENT": "github-hosted" if hosted else "self-hosted"}), \
                 patch.object(subprocess, "check_output", return_value="source-identity\n"), \
                 patch.object(subprocess, "run", side_effect=run), \
                 patch.object(sys, "path", [str(script.parent), *sys.path]), \
                 io.TextIOWrapper(io.BytesIO(), encoding="utf-8") as console, \
                 redirect_stdout(console), redirect_stderr(io.StringIO()):
                try:
                    runpy.run_path(str(script), run_name="__main__")
                except SystemExit as exc:
                    error = exc.code
            if calls:
                self.assertTrue((root / "artifacts/windows-wal/source.json").is_file())
                for name, _ in calls:
                    self.assertEqual((root / f"artifacts/windows-wal/{name}.log").read_text(encoding="utf-8"),
                                     outputs.get(name, output))
        return calls, error

    def test_phases_cover_every_command_once_with_shared_storage_guard(self):
        assignment = next(node for node in ast.parse(SCRIPT.read_text(encoding="utf-8")).body
                          if isinstance(node, ast.Assign)
                          and any(isinstance(t, ast.Name) and t.id == "commands" for t in node.targets))
        original = ast.literal_eval(assignment.value)
        routed = []
        for phase in ("build", "wal-contracts", "hnsw-contracts"):
            calls, error = self.execute(phase)
            self.assertIsNone(error)
            self.assertTrue(calls)
            if phase == "build":
                self.assertEqual([name for name, _ in calls], ["release-build"])
            elif phase == "hnsw-contracts":
                self.assertTrue(all(name.startswith("hnsw-") for name, _ in calls))
            else:
                self.assertTrue(all(not name.startswith("hnsw-") and name != "release-build"
                                    for name, _ in calls))
            routed.extend(calls)
        self.assertEqual(sorted(routed), sorted(original))
        self.assertEqual(len({name for name, _ in routed}), len(original))

    def test_native_failure_stops_each_contract_phase(self):
        for phase in ("wal-contracts", "hnsw-contracts"):
            with self.subTest(phase=phase):
                calls, error = self.execute(phase, exit_code=17)
                self.assertEqual(error, 17)
                self.assertEqual(len(calls), 1)

    def test_missing_test_results_fail_each_contract_phase(self):
        for phase in ("wal-contracts", "hnsw-contracts"):
            with self.subTest(phase=phase):
                calls, error = self.execute(phase, output="test result: ok. 0 passed; 0 failed; 0 ignored")
                self.assertIn("expected native tests did not run", error)
                self.assertEqual(len(calls), 1)

    def test_spool_codec_cases_must_execute_on_windows(self):
        output = "\n".join(f"test result: ok. {n} passed; 0 failed; 0 ignored"
                           for n in range(1, 40) if n != 29)
        calls, error = self.execute("wal-contracts", output=output)
        self.assertEqual(calls[-1][0], "spool-codec")
        self.assertIn("lsm::wal::spool::tests::", calls[-1][1])
        self.assertIn("spool-codec: expected native tests did not run", error)

    def test_unknown_phase_and_uninventoried_host_launch_no_commands(self):
        self.assertEqual(self.execute("unknown"), ([], 2))
        calls, error = self.execute("wal-contracts", hosted=False)
        self.assertEqual(calls, [])
        self.assertIn("isolated GitHub-hosted Windows runner", error)

    def test_hnsw_cow_requires_all_eleven_cases_before_dirty_writes(self):
        name = "hnsw-copy-on-write"
        calls, error = self.execute("hnsw-contracts", output_overrides={
            name: "test result: ok. 11 passed; 0 failed; 0 ignored; 0 measured; 630 filtered out"
        })
        self.assertIsNone(error)
        self.assertEqual(calls[-1][0], "hnsw-dirty-writes")
        for result in ("10 passed; 0 failed; 0 ignored", "9 passed; 0 failed; 0 ignored",
                       "10 passed; 0 failed; 1 ignored", "10 passed; 1 failed; 0 ignored"):
            with self.subTest(result=result):
                calls, error = self.execute("hnsw-contracts", output_overrides={
                    name: f"test result: ok. {result}; 0 measured; 630 filtered out"
                })
                self.assertEqual(error, f"{name}: expected native tests did not run")
                self.assertEqual(calls[-1][0], name)

    def test_scoring_requires_named_property_without_skips(self):
        name = "hnsw-scoring-dispatch"
        calls, error = self.execute("hnsw-contracts")
        self.assertIsNone(error)
        command = dict(calls)[name]
        self.assertEqual(command[-2:], ["--", "--exact"])
        self.assertIn("layer_scoring_matches_dynamic_distance_bits_order_and_statistics", command[-3])
        expected = "test vector::hnsw::graph::scoring_dispatch_tests::layer_scoring_matches_dynamic_distance_bits_order_and_statistics ... ok\n"
        for log in (
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 681 filtered out\n",
            "test unrelated ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 681 filtered out\n",
            expected + "test result: ok. 11 passed; 0 failed; 0 ignored; 0 measured; 671 filtered out\n",
            expected + "test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 681 filtered out\n",
            expected + "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 681 filtered out\n",
        ):
            with self.subTest(log=log):
                calls, error = self.execute("hnsw-contracts", output_overrides={name: log})
                self.assertEqual(error, f"{name}: expected native tests did not run")
                self.assertEqual(calls[-1][0], name)

    def test_workflow_runs_both_contract_phases_serially_before_cleanup(self):
        build = WORKFLOW.read_text(encoding="utf-8").split("\n  build:", 1)[1].split("\n  v08-release-gate:", 1)[0]
        phases = re.findall(r"windows-wal-contract.py --phase ([a-z-]+)", build)
        self.assertEqual(phases, ["build", "wal-contracts", "hnsw-contracts"])
        for phase in phases:
            block = build[:build.index(f"windows-wal-contract.py --phase {phase}")].rsplit("- name:", 1)[1]
            self.assertIn("timeout-minutes: 45", block)
            self.assertIn("if: runner.os == 'Windows'", block)
            self.assertNotIn("continue-on-error", block)
        self.assertLess(build.index("--phase hnsw-contracts"), build.index("Clean Windows validation outputs"))
        cleanup = build.split("Clean Windows validation outputs", 1)[1].split("- name:", 1)[0]
        self.assertIn("if: always() && runner.os == 'Windows'", cleanup)
        self.assertIn("Remove-Item -Recurse -Force -ErrorAction Stop target", cleanup)
        self.assertIn('if (Test-Path target) { throw "Windows validation target remains after cleanup" }', cleanup)

    def test_lowlevel_writer_requires_current_count_and_retired_identity_case(self):
        valid = (
            "test lsm::wal::overflow::tests::append_spool_rejects_retired_identity_without_mutation ... ok\n"
            "test result: ok. 40 passed; 0 failed; 0 ignored; 0 measured; 630 filtered out\n"
        )
        calls, error = self.execute('wal-contracts')
        self.assertIsNone(error)
        self.assertGreater(len(calls), 3)  # downstream stages run after this gate
        for before, after in (
            ('40 passed', '39 passed'), ('40 passed', '140 passed'),
            ('40 passed; 0 failed; 0 ignored', '39 passed; 0 failed; 1 ignored'),
            ('append_spool_rejects_retired_identity_without_mutation', 'unrelated'),
            ('... ok', '... FAILED'),
        ):
            with self.subTest(before=before, after=after):
                calls, error = self.execute('wal-contracts', output_overrides={
                    'lowlevel-writer': valid.replace(before, after, 1)})
                self.assertEqual(error, 'lowlevel-writer: expected native tests did not run')
                self.assertEqual(calls[-1][0], 'lowlevel-writer')

    def test_public_overflow_requires_exact_ten_and_unique_retained_usage_regression(self):
        calls, error = self.execute("wal-contracts")
        self.assertIsNone(error)
        self.assertIn(("public-overflow", ["cargo", "test", "--release", "--locked", "-p",
                                           "alopex-embedded", "--test", "wal_overflow"]), calls)
        invalid = (
            PUBLIC_OVERFLOW_RESULTS.replace("10 passed", "9 passed", 1),
            PUBLIC_OVERFLOW_RESULTS.replace("0 ignored", "1 ignored", 1),
            PUBLIC_OVERFLOW_RESULTS.replace("0 measured", "1 measured", 1),
            PUBLIC_OVERFLOW_RESULTS.replace("0 filtered out", "1 filtered out", 1),
            PUBLIC_OVERFLOW_RESULTS.replace(
                "independent_commit_observes_retained_directory_usage_after_gc", "missing_case", 1),
            PUBLIC_OVERFLOW_RESULTS.replace(
                "memory_mode_rejects_disk_overflow_options",
                "invalid_or_unsupported_overflow_open_does_not_create_storage", 1),
            PUBLIC_OVERFLOW_RESULTS.replace(
                "test result:", f"test {PUBLIC_OVERFLOW_NAMES[-1]} ... ok\ntest result:", 1),
            PUBLIC_OVERFLOW_RESULTS.replace(
                "test result: ok.", "test result: FAILED.", 1),
        )
        for log in invalid:
            with self.subTest(log=log[-100:]):
                calls, error = self.execute("wal-contracts", output_overrides={
                    "public-overflow": log,
                })
                self.assertEqual(error, "public-overflow: expected exactly ten successful public tests")
                self.assertEqual(calls[-1][0], "public-overflow")

    def test_public_overflow_accepts_real_cargo_duration_footer(self):
        log = PUBLIC_OVERFLOW_RESULTS.replace(
            "0 filtered out\n", "0 filtered out; finished in 0.77s\n", 1)
        calls, error = self.execute("wal-contracts", output_overrides={"public-overflow": log})
        self.assertIsNone(error)
        self.assertGreater(len(calls), 1)

    def test_cosine_requires_all_named_cases_and_runtime_kernel(self):
        name = "hnsw-cosine-kernel"
        calls, error = self.execute("hnsw-contracts")
        self.assertIsNone(error)
        self.assertEqual(dict(calls)[name][-2:], ["--", "--show-output"])
        for original, replacement in (
            ("finite_vectors_match_scalar_bits", "unrelated"),
            ("4 passed", "14 passed"),
            ("4 passed; 0 failed; 0 ignored", "3 passed; 0 failed; 1 ignored"),
            ("... ok", "... FAILED"),
            ("HNSW_COSINE_KERNEL=avx\n", ""),
            ("HNSW_COSINE_KERNEL=avx", "HNSW_COSINE_KERNEL=unknown"),
        ):
            with self.subTest(original=original):
                calls, error = self.execute("hnsw-contracts", output_overrides={
                    name: COSINE_RESULTS.replace(original, replacement, 1),
                })
                self.assertIsNotNone(error)
                self.assertEqual(calls[-1][0], name)
        _, error = self.execute("hnsw-contracts", output_overrides={
            name: COSINE_RESULTS.replace("=avx", "=scalar"),
        })
        self.assertIsNone(error)


if __name__ == "__main__":
    unittest.main()
