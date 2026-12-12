"""Exercise the public command boundary and phase receipt with real subprocess I/O."""
from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import windows_overflow_debug as debug
import windows_overflow_public as public
import windows_public_cases as cases
import windows_public_evidence as evidence
from windows_overflow_common import EvidenceError, OLD_WHEEL_SHA256, quiet_command


class PublicCommandTests(unittest.TestCase):
    def test_legacy_count_advances_only_after_receipt_is_recorded(self):
        class StubRunner:
            env = {}
            python = "python"
            work = Path(".")

            def __init__(self):
                self.counts = []
                self.fail_receipt = True

            def run(self, *_args, capture=False, **_kwargs):
                return "a" * 64 if capture else ""

            def record_legacy_compatibility_case(self, *_args):
                if self.fail_receipt:
                    raise EvidenceError("CASE")

            def record_count(self, key, value):
                self.counts.append((key, value))

        runner = StubRunner()
        with patch.object(cases, "load_legacy", return_value="legacy-python"), \
             patch.object(cases, "runtime_module", side_effect=[Path("legacy.pyd"), Path("current.pyd")]), \
             patch.object(cases, "runtime_pair", return_value={
                 "legacy_sha256": "a" * 64, "current_sha256": "b" * 64,
             }):
            with self.assertRaises(EvidenceError):
                cases.legacy(runner, current_env={})

        self.assertEqual(runner.counts, [])

        passing_runner = StubRunner()
        passing_runner.fail_receipt = False
        with patch.object(cases, "load_legacy", return_value="legacy-python"), \
             patch.object(cases, "runtime_module", side_effect=[Path("legacy.pyd"), Path("current.pyd")]), \
             patch.object(cases, "runtime_pair", return_value={
                 "legacy_sha256": "a" * 64, "current_sha256": "b" * 64,
             }), \
             patch.object(cases, "live_cases"):
            cases.legacy(passing_runner, current_env={})

        self.assertEqual(passing_runner.counts, [
            ("legacy_container", 1), ("legacy_container", 2),
            ("legacy_container", 3), ("legacy_container", 4),
        ])

    def test_success_failure_and_oversized_output_do_not_create_diagnostics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(tempfile, "tempdir", str(root)):
                command = [sys.executable, "-c", "import sys; print('report'); print('detail', file=sys.stderr)"]
                self.assertEqual(quiet_command(command, cwd=root), "")
                self.assertEqual(quiet_command(command, cwd=root, max_stdout=24).strip(), "report")
                with self.assertRaises(EvidenceError) as caught:
                    quiet_command([sys.executable, "-c",
                                   "import sys; sys.exit('sensitive command failure')"], cwd=root)
                self.assertEqual(caught.exception.code, "CASE")
                with self.assertRaises(EvidenceError):
                    quiet_command([sys.executable, "-c", "print('x'*100000)"], cwd=root, max_stdout=24)
            self.assertEqual(list(root.iterdir()), [])

    def test_expired_job_clock_generates_detail_only_in_debug_entry(self):
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=public.REPO, text=True).strip()
        with tempfile.TemporaryDirectory() as directory:
            env = {"GITHUB_WORKSPACE": str(public.REPO), "RUNNER_ENVIRONMENT": "github-hosted",
                   "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_SHA": sha, "GITHUB_RUN_ID": "1",
                   "GITHUB_RUN_ATTEMPT": "1", "RUNNER_TEMP": directory,
                   "ALOPEX_ACCEPTANCE_SUITE": "windows-overflow-pilot",
                   "ALOPEX_JOB_STARTED_UNIX": str(int(time.time()) - 700)}
            with patch.dict(os.environ, env), patch.object(sys, "platform", "win32"):
                runner = public.PublicAcceptance("prepare")
                with self.assertRaises(EvidenceError):
                    runner.execute()
                runner = public.PublicAcceptance("publish")
                runner.output = Path(directory) / "export"
                output = io.StringIO()
                with redirect_stderr(output), redirect_stdout(output):
                    runner.execute()
                self.assertEqual(output.getvalue(), "")
                self.assertFalse(runner.state_path.exists())
                self.assertEqual([p.name for p in runner.output.iterdir()], ["public.json"])
                result = json.loads((runner.output / "public.json").read_text())
                self.assertEqual((result["outcome"], result["error_code"]), ("failed", "TIME_BUDGET"))
                self.assertEqual(result["schema"], evidence.SCHEMAS[evidence.PILOT])
                self.assertEqual(result["build_profile"], "debug")
                self.assertEqual(result["parser_mode"], "local_host_build")
                self.assertEqual(result["completed_phases"], [])
                self.assertEqual(result["counts"], {k: 0 for k in evidence.EXPECTED_COUNTS[evidence.PILOT]})
                self.assertIsNone(result["legacy_wheel_sha256"])
                self.assertNotIn("pilot", result)
                blob = subprocess.check_output(
                    ["git", "-C", str(public.REPO), "cat-file", "blob", "HEAD:.github/workflows/compatibility.yml"]
                )
                self.assertEqual(result["workflow_sha256"], hashlib.sha256(blob).hexdigest())
                self.assertEqual({p.name for p in Path(directory).iterdir()}, {"export"})

                debug_dir = Path(directory) / "debug"
                debug_dir.mkdir()
                with patch.dict(os.environ, {"GITHUB_ACTIONS": ""}):
                    self.assertFalse(debug.run_phase("prepare", debug_dir))
                detail = (debug_dir / "diagnostics/phase-prepare.private.log").read_text()
                self.assertIn("TIME_BUDGET", detail)
                self.assertIn("Traceback", detail)

    def test_full_publish_and_audit_v3_linkage_and_count_failures(self):
        sha = subprocess.check_output(["git", "-C", str(public.REPO), "rev-parse", "HEAD"], text=True).strip()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            admission_path = root / "admission.json"
            pilot_link = {"run_id": "101", "run_attempt": "1", "artifact_sha256": "a" * 64}
            env = {
                "GITHUB_WORKSPACE": str(public.REPO),
                "RUNNER_ENVIRONMENT": "github-hosted",
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "GITHUB_SHA": sha,
                "GITHUB_RUN_ID": "202",
                "GITHUB_RUN_ATTEMPT": "1",
                "RUNNER_TEMP": directory,
                "ALOPEX_ACCEPTANCE_SUITE": evidence.FULL,
                "ALOPEX_JOB_STARTED_UNIX": str(int(time.time())),
                "ALOPEX_PILOT_ADMISSION_PATH": str(admission_path),
            }
            with patch.dict(os.environ, env), patch.object(sys, "platform", "win32"):
                identity = evidence.checkout_identity()
                admission_path.write_text(json.dumps({
                    "schema": evidence.ADMISSION,
                    **identity,
                    "pilot_run_id": pilot_link["run_id"],
                    "pilot_run_attempt": pilot_link["run_attempt"],
                    "artifact_sha256": pilot_link["artifact_sha256"],
                    "admitted": True,
                }), encoding="utf-8")
                runner = public.PublicAcceptance("verify")
                runner.state = {
                    "completed": ["prepare", "toolchain", "parser", "normal", "instrumented", "legacy"],
                    "error": None,
                    "durations": {},
                    "initial": 0,
                    "owned": False,
                    "counts": dict(evidence.EXPECTED_COUNTS[evidence.FULL]),
                    "legacy_wheel_sha256": OLD_WHEEL_SHA256,
                    "pilot": dict(pilot_link),
                }
                runner.execute()
                self.assertEqual(runner.state["completed"][-1], "verify")

                cleanup = public.PublicAcceptance("cleanup")
                cleanup.execute()
                publish = public.PublicAcceptance("publish")
                publish.output = root / "export-ok"
                publish.execute()
                evidence.audit(publish.output)
                report = json.loads((publish.output / "public.json").read_text(encoding="utf-8"))
                self.assertEqual(report["outcome"], "passed")
                self.assertEqual(report["counts"], evidence.EXPECTED_COUNTS[evidence.FULL])
                self.assertEqual(report["pilot"], pilot_link)
                self.assertEqual(report["legacy_wheel_sha256"], OLD_WHEEL_SHA256)

                # Incomplete counts must fail verify with CASE and publish a failed v3 receipt.
                bad_runner = public.PublicAcceptance("verify")
                bad_runner.state = {
                    "completed": ["prepare", "toolchain", "parser", "normal", "instrumented", "legacy"],
                    "error": None,
                    "durations": {},
                    "initial": 0,
                    "owned": False,
                    "counts": dict(evidence.EXPECTED_COUNTS[evidence.FULL], rust_boundary=23),
                    "legacy_wheel_sha256": OLD_WHEEL_SHA256,
                    "pilot": dict(pilot_link),
                }
                with self.assertRaises(EvidenceError) as caught:
                    bad_runner.execute()
                self.assertEqual(caught.exception.code, "CASE")
                cleanup2 = public.PublicAcceptance("cleanup")
                cleanup2.execute()
                publish2 = public.PublicAcceptance("publish")
                publish2.output = root / "export-bad-count"
                publish2.execute()
                evidence.audit(publish2.output)
                failed = json.loads((publish2.output / "public.json").read_text(encoding="utf-8"))
                self.assertEqual((failed["outcome"], failed["error_code"]), ("failed", "CASE"))
                self.assertEqual(failed["counts"]["rust_boundary"], 23)

                # Mismatched pilot admission must fail verify with PILOT.
                bad_pilot_runner = public.PublicAcceptance("verify")
                bad_pilot_runner.state = {
                    "completed": ["prepare", "toolchain", "parser", "normal", "instrumented", "legacy"],
                    "error": None,
                    "durations": {},
                    "initial": 0,
                    "owned": False,
                    "counts": dict(evidence.EXPECTED_COUNTS[evidence.FULL]),
                    "legacy_wheel_sha256": OLD_WHEEL_SHA256,
                    "pilot": dict(pilot_link, artifact_sha256="b" * 64),
                }
                with self.assertRaises(EvidenceError) as caught:
                    bad_pilot_runner.execute()
                self.assertEqual(caught.exception.code, "PILOT")

    def test_debug_canonical_text_digest_matches_lf_and_crlf(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            lf = root / "lf.txt"
            crlf = root / "crlf.txt"
            lf.write_bytes(b"a\nb\nc\n")
            crlf.write_bytes(b"a\r\nb\r\nc\r\n")
            self.assertEqual(debug.canonical_text_digest(lf), debug.canonical_text_digest(crlf))

    def test_ordinary_case_counter_accepts_clean_pass_and_rejects_skips(self):
        class StubRunner:
            def __init__(self, output):
                self.python = "python"
                self.work = Path(".")
                self.output = output
                self.recorded = []

            def run(self, *_args, **_kwargs):
                return self.output

            def record_count(self, key, value):
                self.recorded.append((key, value))

        ok_runner = StubRunner("15 passed, 1 warning in 1.23s\n")
        cases.ordinary(ok_runner, {})
        self.assertEqual(ok_runner.recorded, [("ordinary_python", 15)])

        skip_runner = StubRunner("15 passed, 1 skipped in 1.23s\n")
        with self.assertRaises(ValueError):
            cases.ordinary(skip_runner, {})
        self.assertEqual(skip_runner.recorded, [])

    def test_regular_hosted_legacy_case_uses_checkout_sha_not_event_sha(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            legacy = root / "legacy-runtime.pyd"
            current = root / "candidate-runtime.pyd"
            legacy.write_bytes(b"legacy runtime fixture")
            current.write_bytes(b"candidate runtime fixture")
            runner = public.PublicAcceptance.__new__(public.PublicAcceptance)
            runner.repo = public.REPO
            runner.state = {"legacy_wheel_sha256": OLD_WHEEL_SHA256}
            checkout_sha = subprocess.check_output(
                ["git", "-C", str(public.REPO), "rev-parse", "HEAD"], text=True).strip()
            event_sha = "0" * 40
            self.assertNotEqual(event_sha, checkout_sha)

            with patch.dict(os.environ, {"GITHUB_SHA": event_sha}):
                public.PublicAcceptance.record_legacy_compatibility_case(
                    runner, "container:legacy-write", legacy, current)

            case, = runner.state["legacy_compatibility_cases"]
            self.assertEqual(case["source_sha"], checkout_sha)

            matching_runner = public.PublicAcceptance.__new__(public.PublicAcceptance)
            matching_runner.repo = public.REPO
            matching_runner.state = {"legacy_wheel_sha256": OLD_WHEEL_SHA256}
            with patch.dict(os.environ, {"GITHUB_SHA": checkout_sha}):
                public.PublicAcceptance.record_legacy_compatibility_case(
                    matching_runner, "container:legacy-write", legacy, current)
            matching_case, = matching_runner.state["legacy_compatibility_cases"]
            self.assertEqual(matching_case["source_sha"], checkout_sha)

    def test_regular_hosted_legacy_case_does_not_require_supplied_asset(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            legacy = root / "legacy-runtime.pyd"
            current = root / "candidate-runtime.pyd"
            legacy.write_bytes(b"legacy runtime fixture")
            current.write_bytes(b"candidate runtime fixture")
            runner = public.PublicAcceptance.__new__(public.PublicAcceptance)
            runner.repo = public.REPO
            runner.state = {"legacy_wheel_sha256": OLD_WHEEL_SHA256}

            public.PublicAcceptance.record_legacy_compatibility_case(
                runner, "container:legacy-write", legacy, current)

            case, = runner.state["legacy_compatibility_cases"]
            self.assertEqual(case["source_sha"], subprocess.check_output(
                ["git", "-C", str(public.REPO), "rev-parse", "HEAD"], text=True).strip())
            self.assertIsNone(case["current_wheel_sha256"])
            self.assertEqual(case["result"], "pass")
            self.assertEqual(runner.state["legacy_runtime_identities"]["container"],
                             cases.runtime_pair(legacy, current))


if __name__ == "__main__":
    unittest.main()
