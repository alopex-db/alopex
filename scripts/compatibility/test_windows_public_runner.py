"""Exercise the public command boundary and phase receipt with real subprocess I/O."""
from contextlib import redirect_stderr, redirect_stdout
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
from windows_overflow_common import EvidenceError, quiet_command


class PublicCommandTests(unittest.TestCase):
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
                self.assertEqual({p.name for p in Path(directory).iterdir()}, {"export"})

                debug_dir = Path(directory) / "debug"
                debug_dir.mkdir()
                with patch.dict(os.environ, {"GITHUB_ACTIONS": ""}):
                    self.assertFalse(debug.run_phase("prepare", debug_dir))
                detail = (debug_dir / "diagnostics/phase-prepare.private.log").read_text()
                self.assertIn("TIME_BUDGET", detail)
                self.assertIn("Traceback", detail)


if __name__ == "__main__":
    unittest.main()
