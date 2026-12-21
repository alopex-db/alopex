"""Exercise the parser and watchdog processes with a disposable inventory."""
from contextlib import redirect_stderr
import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import stress_guarded_command as guard


class ParserDiagnosticTest(unittest.TestCase):
    def test_real_parser_failure_and_guard_rejection_stay_local(self):
        root = guard.WORKSPACE
        sha = subprocess.check_output(["git", "-C", root, "rev-parse", "HEAD"], text=True).strip()
        with tempfile.TemporaryDirectory() as directory:
            temp = Path(directory)
            repo = temp / "workspace" / "repo"
            watchdog = repo / "scripts/compatibility/storage.py"
            watchdog.parent.mkdir(parents=True)
            shutil.copyfile(root / "scripts/compatibility/storage.py", watchdog)
            subprocess.run(["git", "init", "-q", repo], check=True)
            for budget in (100000000, 0):
                with self.subTest(budget=budget):
                    runner = temp / str(budget)
                    runner.mkdir()
                    private = runner / "stress-private"
                    env = {"RUNNER_TEMP": str(runner), "GITHUB_WORKSPACE": str(root),
                           "RUNNER_ENVIRONMENT": "github-hosted", "GITHUB_SHA": sha,
                           "RUSTUP_TOOLCHAIN": "nightly", "CARGO_TARGET_DIR": str(root / "target")}

                    def local_command(*, command, **kwargs):
                        return ([sys.executable, str(watchdog), "--log", str(private / "inventory"),
                                 "--additional-bytes", str(budget), "--", *command], private / "log")

                    argv = ["guard", "--case", "lsan", "--phase", "parser", "--", "bash",
                            str(root / "scripts/build-nim-parser.sh"), "--backend", "docker",
                            "--output", str(temp / "invalid-basename")]
                    stderr = io.StringIO()
                    with redirect_stderr(stderr), patch.dict(os.environ, env), patch.object(sys, "argv", argv), patch.object(
                            guard, "guarded_command", local_command), self.assertRaisesRegex(ValueError, "COMMAND"):
                        guard.main()
                    self.assertEqual(stderr.getvalue().strip(),
                                     "LSAN_PARSER_BUILD_FAILED" if budget else "LSAN_PARSER_GUARD_FAILED")

                    def stages(name):
                        path = private / f"lsan-parser-{name}.private"
                        return path.read_text().splitlines() if path.exists() else []

                    self.assertEqual(stages("build"), ["setup", "validate_output"] if budget else [])
                    self.assertEqual(stages("guard"), ["guard_passed" if budget else "guard_failed"])
                    self.assertEqual(stages("result"), ["build_failed"] if budget else [])
                    self.assertFalse((runner / "stress-diagnostic-export").exists())
