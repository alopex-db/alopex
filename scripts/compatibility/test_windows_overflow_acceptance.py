"""Small receipt/selection negatives; never builds or loads Alopex."""
import copy
import os
import shutil
import stat
import tempfile
from pathlib import Path
import unittest
import json
from unittest import mock
import subprocess
import time
import windows_overflow_debug as acceptance

from windows_overflow_debug import (
    STAGES, EvidenceError,
    pilot_peak_allocated_bytes, pilot_projected_seconds, projected_full_time,
    require_runner, validate_python_report,
    validate_container_receipts, validate_pytest, validate_rust_log,
    native_git_bash, retry_readonly,
)


class AcceptanceGuardTests(unittest.TestCase):
    def test_archived_container_receipt_rejects_refusal_digest_change(self):
        archived = json.loads((acceptance.REPO / "docs/build-performance/v0.8.17/windows-overflow-public.json")
                              .read_text(encoding="utf-8"))["container"]
        genuine = copy.deepcopy(archived)
        validate_container_receipts(genuine)

        altered = copy.deepcopy(archived)
        files = altered["legacy-reject"]["files"]["legacy.alopex"]
        files["sha256"] = "0" * 64 if files["sha256"] != "0" * 64 else "1" * 64
        with self.assertRaisesRegex(RuntimeError, "changed upgraded database bytes"):
            validate_container_receipts(altered)

    def test_empty_matching_inventories_do_not_prove_preservation(self):
        archived = json.loads((acceptance.REPO / "docs/build-performance/v0.8.17/windows-overflow-public.json")
                              .read_text(encoding="utf-8"))["container"]
        for phase in ("upgrade", "legacy-reject"):
            archived[phase]["files"] = {}
        with self.assertRaisesRegex(RuntimeError, "missing upgraded database inventory"):
            validate_container_receipts(archived)

    def test_pilot_and_full_gate_physical_volumes_before_acquisition(self):
        workflow = (acceptance.REPO / ".github/workflows/compatibility.yml").read_text()
        pilot = workflow.split("  windows-overflow-pilot:\n", 1)[1].split(
            "  windows-overflow-public:\n", 1)[0]
        full = workflow.split("  windows-overflow-public:\n", 1)[1].split(
            "  historical-contract:\n", 1)[0]
        for job in (pilot, full):
            gate = job.index("- name: Admit physical volumes before checkout and tool setup")
            checkout = job.index("- uses: actions/checkout@v4")
            python_setup = job.index("- uses: actions/setup-python@v5")
            prepare = job.index("windows_overflow_public.py prepare")
            rust_setup = job.index("- uses: dtolnay/rust-toolchain@1.96.0")
            nim_setup = job.index("windows_overflow_public.py toolchain")
            self.assertLess(gate, checkout)
            self.assertLess(checkout, python_setup)
            self.assertLess(python_setup, prepare)
            self.assertLess(prepare, rust_setup)
            self.assertLess(rust_setup, nim_setup)
            self.assertIn("$free -lt 8000000000", job[gate:checkout])
            self.assertIn("timeout-minutes: 5", job[rust_setup:nim_setup])
            self.assertIn("id: checkout", job[checkout:python_setup])
            self.assertIn("id: python_setup", job[python_setup:prepare])
            guarded_tail = job[nim_setup:]
            guard = "if: always() && steps.checkout.outcome == 'success' && steps.python_setup.outcome == 'success'"
            self.assertEqual(guarded_tail.count(guard), 2)

    def test_physical_admission_records_private_volumes_and_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = object.__new__(acceptance.Acceptance)
            owner.output = Path(directory)
            volumes = [{"volume_id": 1, "roots": ["private-root"],
                        "total_bytes": 12, "free_bytes": 8}]
            with mock.patch.object(owner, "volume_roots", return_value=[Path(directory)]), \
                 mock.patch.object(acceptance.storage, "physical_volumes",
                                   return_value=volumes):
                owner.check_physical(8, "admission.private.json")
                self.assertEqual(json.loads((owner.output / "admission.private.json").read_text())
                                 ["volumes"], volumes)
                with self.assertRaises(EvidenceError) as caught:
                    owner.check_physical(9, "refusal.private.json")
                self.assertEqual(caught.exception.code, "PHYSICAL_SPACE")
            with mock.patch.object(owner, "volume_roots", return_value=[Path(directory)]), \
                 mock.patch.object(acceptance.storage, "physical_volumes",
                                   side_effect=PermissionError("private-root")):
                with self.assertRaises(EvidenceError) as caught:
                    owner.check_physical(8, "missing.private.json")
                self.assertEqual(caught.exception.code, "VOLUME_COVERAGE")

    def test_command_watchdog_maps_physical_refusal_to_fixed_code(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps({
                "initial_allocated_bytes": 0, "estimated_peak_additional_bytes": 500_000_000,
                "job_started_unix": 0}))
            owner = object.__new__(acceptance.Acceptance)
            owner.suite = "windows-overflow-pilot"
            owner.phase = "pilot"
            owner.phase_started = 0
            owner.output = root
            owner.work = root / "work"
            owner.target = root / "target"
            owner.env = {"RUSTFLAGS": "-D warnings"}
            process = mock.Mock()
            process.wait.return_value = 1

            marker = "PHYSICAL_SPACE"

            def refusal(command, **kwargs):
                self.assertIn("--physical-min-free-bytes", command)
                self.assertIn("--volume-root", command)
                kwargs["stdout"].write(marker + "\n")
                kwargs["stdout"].flush()
                return process

            for marker in ("PHYSICAL_SPACE", "STOP_FAILURE"):
                with mock.patch.object(acceptance.storage, "check",
                                       return_value={"allocated_bytes": 0}), \
                     mock.patch.object(acceptance.subprocess, "Popen", side_effect=refusal), \
                     mock.patch.object(owner, "check_physical"), \
                     mock.patch.object(owner, "check_time_budget"):
                    with self.assertRaises(EvidenceError) as caught:
                        owner.run("physical-stop", ["pilot-command"])
                self.assertEqual(caught.exception.code, marker)

    def test_stalled_pilot_command_stops_owned_tree_at_twenty_minutes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps({
                "initial_allocated_bytes": 0, "estimated_peak_additional_bytes": 500_000_000,
                "job_started_unix": 0}))
            owner = object.__new__(acceptance.Acceptance)
            owner.suite = "windows-overflow-pilot"
            owner.phase = "pilot"
            owner.phase_started = 0
            owner.output = root
            owner.work = root / "work"
            owner.target = root / "target"
            owner.env = {"RUSTFLAGS": "-D warnings"}
            process = mock.Mock()
            process.wait.side_effect = subprocess.TimeoutExpired("pilot", 0.1)
            with (mock.patch.object(acceptance.storage, "check",
                                    return_value={"allocated_bytes": 0}),
                  mock.patch.object(acceptance.subprocess, "Popen", return_value=process),
                  mock.patch.object(owner, "check_physical"),
                  mock.patch.object(acceptance.time, "time", side_effect=[0, 0, 1200, 1200, 1200]),
                  mock.patch.object(owner, "stop_process_tree") as stop):
                with self.assertRaises(EvidenceError) as caught:
                    owner.run("stall", ["pilot-command"])
            self.assertEqual(caught.exception.code, "TIME_BUDGET")
            stop.assert_called_once_with(process)

    def test_toolchain_log_cap_stops_process_before_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps({
                "initial_allocated_bytes": 0, "estimated_peak_additional_bytes": 2_000_000_000,
                "job_started_unix": time.time()}))
            owner = object.__new__(acceptance.Acceptance)
            owner.suite = "windows-overflow-pilot"
            owner.phase = "toolchain"
            owner.phase_started = time.time()
            owner.output = root
            owner.work = root / "work"
            owner.target = root / "target"
            owner.env = {"RUSTFLAGS": "-D warnings"}
            process = mock.Mock()
            def overflow(timeout=None):
                with (root / "nim-toolchain.log").open("r+b") as stream:
                    stream.truncate(acceptance.MAX_PRIVATE_BYTES + 1)
                raise subprocess.TimeoutExpired("toolchain", 0.1)
            process.wait.side_effect = overflow
            with (mock.patch.object(acceptance.storage, "check",
                                    return_value={"allocated_bytes": 0}),
                  mock.patch.object(acceptance.subprocess, "Popen", return_value=process),
                  mock.patch.object(owner, "check_physical"),
                  mock.patch.object(owner, "stop_process_tree") as stop):
                with self.assertRaises(EvidenceError) as caught:
                    owner.run("nim-toolchain", ["toolchain-command"],
                              additional=2_000_000_000, read_output=False)
            self.assertEqual(caught.exception.code, "EVIDENCE")
            stop.assert_called_once_with(process)

    def test_full_projection_stops_at_exact_margin_and_rejects_bad_clock(self):
        self.assertLess(projected_full_time(0, 0, "prepare", 0), 6_600)
        self.assertLess(projected_full_time(0, 1_319, "normal", 0), 6_600)
        self.assertEqual(projected_full_time(0, 1_320, "normal", 0), 6_600)
        with self.assertRaises(EvidenceError):
            projected_full_time(2, 1, "normal", 1)

    def test_pilot_global_stop_reserves_cleanup_and_publication(self):
        owner = object.__new__(acceptance.Acceptance)
        owner.suite = "windows-overflow-pilot"
        owner.phase = "pilot"
        owner.phase_started = 1_499
        with mock.patch.object(acceptance.time, "time", return_value=1_499):
            owner.check_time_budget({"job_started_unix": 0})
        with mock.patch.object(acceptance.time, "time", return_value=1_500):
            with self.assertRaises(EvidenceError) as caught:
                owner.check_time_budget({"job_started_unix": 0})
        self.assertEqual(caught.exception.code, "TIME_BUDGET")
        self.assertEqual(30 * 60 - acceptance.PILOT_JOB_EARLY_STOP_SECONDS, 300)

    def test_pilot_projection_requires_all_probes_and_preserves_legacy_reserve(self):
        units = ("toolchain", "parser", "runtime-venv", "pytest-install", "normal-build", "normal-package",
                 "ordinary-case", "rust-build", "rust-case", "instrumented-build",
                 "instrumented-package", "python-case",
                 "legacy-venv", "legacy-download", "legacy-install", "legacy-import")
        timings = {name: 1.0 for name in units}
        self.assertGreaterEqual(pilot_projected_seconds(timings), 35 * 60)
        with self.assertRaises(EvidenceError):
            pilot_projected_seconds(dict(timings, **{"rust-case": 0.0}))
        with self.assertRaises(EvidenceError):
            pilot_projected_seconds({k: v for k, v in timings.items() if k != "python-case"})
        timings["rust-case"] = 90.0
        self.assertGreater(pilot_projected_seconds(timings) + 600, 6_600)

    def test_manual_workflow_logs_only_audited_plaintext(self):
        workflow = (acceptance.REPO / ".github/workflows/compatibility.yml").read_text()
        pilot_job = workflow.split("  windows-overflow-pilot:", 1)[1].split(
            "  windows-overflow-public:", 1)[0]
        self.assertLess(pilot_job.index("Start bounded pilot clock"),
                        pilot_job.index("actions/checkout@v4"))
        self.assertLess(pilot_job.index("windows_overflow_public.py prepare"),
                        pilot_job.index("windows_overflow_public.py toolchain"))
        self.assertLess(pilot_job.index("windows_overflow_public.py toolchain"),
                        pilot_job.index("windows_overflow_public.py parser"))
        self.assertNotIn("uses: ./.github/actions/setup-nim-parser-toolchain", pilot_job)
        self.assertNotIn("-m unittest", pilot_job)
        self.assertNotIn("CARGO_TARGET_DIR:", pilot_job)
        self.assertLess(pilot_job.index("windows_overflow_public.py pilot"),
                        pilot_job.index("windows_overflow_public.py cleanup"))
        self.assertEqual(workflow.count("inputs.acceptance_suite == 'full'"), 2)
        job = workflow.split("  windows-overflow-public:", 1)[1].split(
            "  historical-contract:", 1)[0]
        self.assertLess(job.index("Start full-job clock before checkout"),
                        job.index("actions/checkout@v4"))
        self.assertLess(job.index("windows_public_evidence.py admit"),
                        job.index("windows_overflow_public.py prepare"))
        self.assertLess(job.index("windows_overflow_public.py prepare"),
                        job.index("windows_overflow_public.py toolchain"))
        self.assertLess(job.index("windows_overflow_public.py toolchain"),
                        job.index("windows_overflow_public.py parser"))
        self.assertNotIn("uses: ./.github/actions/setup-nim-parser-toolchain", job)
        self.assertNotIn("-m unittest", job)
        self.assertNotIn("CARGO_TARGET_DIR:", job)
        for entry in (pilot_job, job):
            self.assertNotIn("windows_overflow_debug", entry)
            self.assertNotIn(".cms", entry)
            self.assertIn("Get-Content artifacts/windows-overflow-public/public.json", entry)
            self.assertIn("if: always() && steps.public_audit.outcome == 'success'", entry)
            self.assertLess(entry.index("windows_public_evidence.py audit"),
                            entry.index("Get-Content artifacts/windows-overflow-public/public.json"))
        self.assertEqual(job.count("ALOPEX_PILOT_ADMISSION_PATH:"), 4)

    def test_debug_failure_retains_local_cause(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            owner = mock.Mock(output=root)
            owner.normal.side_effect = RuntimeError("private cause")
            with mock.patch.object(acceptance, "Acceptance", return_value=owner):
                self.assertFalse(acceptance.run_phase("normal", root))
            self.assertIn("private cause", (root / "phase-normal.private.log").read_text())
            self.assertFalse((root / "public.json").exists())

    def test_git_bash_is_selected_without_path_fallback_to_wsl(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Git/cmd").mkdir(parents=True)
            (root / "Git/bin").mkdir()
            git = root / "Git/cmd/git.exe"
            git.touch()
            bash = root / "Git/bin/bash.exe"
            bash.touch()
            self.assertEqual(native_git_bash(str(git)), bash.resolve())
            # A missing Git Bash must fail even if an unrelated bash is on PATH.
            bash.unlink()
            with self.assertRaisesRegex(RuntimeError, "not fall back to WSL"):
                native_git_bash(str(git))

    def test_readonly_pack_cleanup_and_unrelated_error_propagation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pack = root / "pack.idx"
            pack.write_bytes(b"tiny pack")
            pack.chmod(stat.S_IREAD)
            denied = PermissionError("readonly pack")
            retry_readonly(os.unlink, str(pack), (PermissionError, denied, None))
            self.assertFalse(pack.exists())
            pack.write_bytes(b"writable")
            with self.assertRaises(PermissionError):
                retry_readonly(os.unlink, str(pack), (PermissionError, denied, None))
            self.assertTrue(pack.exists())
            io_error = OSError("other I/O error")
            with self.assertRaisesRegex(OSError, "other I/O"):
                retry_readonly(os.unlink, str(pack), (OSError, io_error, None))

    def test_owned_tree_with_readonly_git_pack_is_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "owned"
            pack = root / ".git/objects/pack/small.idx"
            pack.parent.mkdir(parents=True)
            pack.write_bytes(b"pack")
            pack.chmod(stat.S_IREAD)
            shutil.rmtree(root, onerror=retry_readonly)
            self.assertFalse(root.exists())

    def test_debug_entry_runs_only_on_local_windows(self):
        require_runner("win32", {})
        for platform, env in (("linux", {}), ("win32", {"GITHUB_ACTIONS": "true"})):
            with self.assertRaises(RuntimeError):
                require_runner(platform, env)

    def test_python_receipt_cannot_hide_missing_failed_or_duplicate_cases(self):
        cases = [{"case": f"{surface}-{mode}-{stage}", "status": "passed",
                  "fixture_bytes": 512, "reopen_cycles": 2}
                 for surface in ("kv", "sql") for mode in ("error", "exit") for stage in STAGES]
        good = {"status": "passed", "native_sha256": "a" * 64, "cases": cases}
        validate_python_report(good, "a" * 64)
        bad_reports = []
        for field, value in (("status", "failed"), ("fixture_bytes", 1_048_577), ("reopen_cycles", 1)):
            bad = copy.deepcopy(good)
            bad["cases"][0][field] = value
            bad_reports.append(bad)
        bad_reports += [dict(good, cases=cases[:-1]), dict(good, cases=cases[:-1] + [cases[0]]),
                        dict(good, native_sha256="b" * 64), dict(good, status="failed")]
        for index, bad in enumerate(bad_reports):
            with self.subTest(index=index), self.assertRaises(RuntimeError):
                validate_python_report(bad, "a" * 64)

    def test_rust_summary_alone_cannot_claim_acceptance(self):
        lines = [f"test {surface}::{mode}_{stage} ... ok" for surface in ("kv", "sql")
                 for mode in ("error", "exit") for stage in STAGES]
        summary = "test result: ok. 24 passed; 0 failed; 0 ignored; 1 filtered out; finished in 1s\n"
        validate_rust_log("\n".join(lines) + "\n" + summary)
        for bad in (summary, "\n".join(lines[:-1]) + "\n" + summary,
                    "\n".join(lines[:-1] + [lines[0]]) + "\n" + summary,
                    "\n".join(lines) + "\n" + summary.replace("0 ignored", "1 ignored")):
            with self.subTest(log=bad[:40]), self.assertRaises(RuntimeError):
                validate_rust_log(bad)

    def test_pytest_skips_and_errors_are_not_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "result.xml"
            cases = [f'<testcase name="case{i}" />' for i in range(15)]
            path.write_text("<testsuite>" + "".join(cases) + "</testsuite>")
            validate_pytest(path)
            for child in ("skipped", "failure", "error"):
                path.write_text("<testsuite>" + "".join(cases[:-1]) +
                                f'<testcase name="case14"><{child}/></testcase></testsuite>')
                with self.subTest(child=child), self.assertRaises(RuntimeError):
                    validate_pytest(path)
            path.write_text("<testsuite>" + "".join(cases[:-1]) + "</testsuite>")
            with self.assertRaises(RuntimeError):
                validate_pytest(path)

    def test_build_parser_prefers_host_localappdata_temp_over_same_drive_work_tmp(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            local_app_data = root / "LocalAppData"
            host_temp = local_app_data / "Temp"
            host_temp.mkdir(parents=True)
            work = root / "work"
            (work / "tmp").mkdir(parents=True)
            owner = object.__new__(acceptance.Acceptance)
            owner.work = work
            with mock.patch.dict(os.environ, {"LOCALAPPDATA": str(local_app_data)}, clear=False):
                self.assertEqual(owner.parser_temp_dir(), host_temp.resolve())

    def test_windows_jobs_and_driver_keep_test_profile_at_opt_level_zero(self):
        workflow = (acceptance.REPO / ".github/workflows/compatibility.yml").read_text()
        pilot = workflow.split("  windows-overflow-pilot:\n", 1)[1].split(
            "  windows-overflow-public:\n", 1)[0]
        full = workflow.split("  windows-overflow-public:\n", 1)[1].split(
            "  historical-contract:\n", 1)[0]
        self.assertIn("CARGO_PROFILE_TEST_OPT_LEVEL: 0", pilot)
        self.assertIn("CARGO_PROFILE_TEST_OPT_LEVEL: 0", full)
        with tempfile.TemporaryDirectory() as directory:
            env = {
                "RUNNER_ENVIRONMENT": "github-hosted",
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "ALOPEX_ACCEPTANCE_SUITE": "windows-overflow-pilot",
                "RUNNER_TEMP": directory,
                "PATH": "",
            }
            with mock.patch.object(acceptance.sys, "platform", "win32"), \
                 mock.patch.dict(os.environ, env, clear=False):
                owner = acceptance.Acceptance("pilot", Path(directory))
            self.assertEqual(owner.env["CARGO_PROFILE_TEST_OPT_LEVEL"], "0")

    def test_stop_process_tree_accepts_taskkill_128_when_process_exited_and_fails_if_alive(self):
        process = mock.Mock()
        process.pid = 4321
        process.poll.return_value = None
        process.wait.return_value = 1
        with mock.patch.object(acceptance.subprocess, "run",
                               return_value=mock.Mock(returncode=128)):
            acceptance.Acceptance.stop_process_tree(process)
        process.wait.assert_called_once_with(timeout=20)

        stuck = mock.Mock()
        stuck.pid = 4322
        stuck.poll.return_value = None
        stuck.wait.side_effect = subprocess.TimeoutExpired("stuck", 20)
        with mock.patch.object(acceptance.subprocess, "run",
                               return_value=mock.Mock(returncode=128)):
            with self.assertRaises(EvidenceError) as caught:
                acceptance.Acceptance.stop_process_tree(stuck)
        self.assertEqual(caught.exception.code, "STOP_FAILURE")

    def test_run_passes_timing_output_flag_to_storage_wrapper(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps({
                "initial_allocated_bytes": 0, "estimated_peak_additional_bytes": 500_000_000,
                "job_started_unix": 0}))
            owner = object.__new__(acceptance.Acceptance)
            owner.suite = "windows-overflow-pilot"
            owner.phase = "pilot"
            owner.phase_started = 0
            owner.output = root
            owner.work = root / "work"
            owner.target = root / "target"
            owner.env = {"RUSTFLAGS": "-D warnings"}
            seen = []
            process = mock.Mock()
            process.wait.return_value = 0

            def capture(command, **kwargs):
                seen.append(command)
                return process

            timing = root / "pilot-ordinary-case-timing.private.json"
            with mock.patch.object(acceptance.storage, "check",
                                   return_value={"allocated_bytes": 0}), \
                 mock.patch.object(acceptance.subprocess, "Popen", side_effect=capture), \
                 mock.patch.object(owner, "check_physical"), \
                 mock.patch.object(owner, "check_time_budget"):
                owner.run("pilot-ordinary-case", ["pytest"], timing_output=timing)
            self.assertIn("--timing-output", seen[0])
            self.assertIn(str(timing), seen[0])

    def test_pilot_peak_allocated_bytes_accepts_physical_volumes_and_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "storage.jsonl"
            records = [
                {"allocated_bytes": 1_000_000, "roots": []},
                {"physical_volumes": [{"volume_id": 1, "free_bytes": 10_000_000_000}]},
                {"allocated_bytes": 3_276_000_000, "roots": []},
                {"physical_volumes": [{"volume_id": 2, "free_bytes": 9_000_000_000}]},
            ]
            log.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
            self.assertEqual(pilot_peak_allocated_bytes(log), 3_276_000_000)

            for bad_lines in (
                [],
                [json.dumps({"physical_volumes": []})],
                [json.dumps({"allocated_bytes": True})],
                [json.dumps({"allocated_bytes": -1})],
                [json.dumps({"allocated_bytes": acceptance.storage.STOP_BYTES})],
                [json.dumps({"allocated_bytes": 100}), json.dumps({"physical_error": "boom"})],
                [json.dumps({"allocated_bytes": 100}), json.dumps({"physical_volumes": "bad"})],
                [json.dumps({"allocated_bytes": 100}), json.dumps({"unexpected": 1})],
                [json.dumps({"allocated_bytes": 100}), "not-json"],
            ):
                log.write_text("\n".join(bad_lines) + ("\n" if bad_lines else ""), encoding="utf-8")
                with self.subTest(bad_lines=bad_lines), self.assertRaises(EvidenceError) as caught:
                    pilot_peak_allocated_bytes(log)
                self.assertEqual(caught.exception.code, "STORAGE")


if __name__ == "__main__":
    unittest.main()
