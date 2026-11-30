"""Exercise the parser and watchdog processes with a disposable inventory."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import stress_guarded_command as guard
import stress_private_diagnostic as diagnostic


class ParserDiagnosticTest(unittest.TestCase):
    def test_real_parser_failure_and_guard_rejection_survive_sealing(self):
        root = guard.WORKSPACE
        sha = subprocess.check_output(["git", "-C", root, "rev-parse", "HEAD"], text=True).strip()
        with tempfile.TemporaryDirectory() as directory:
            temp = Path(directory)
            repo = temp / "workspace" / "repo"
            watchdog = repo / "scripts/compatibility/storage.py"
            watchdog.parent.mkdir(parents=True)
            shutil.copyfile(root / "scripts/compatibility/storage.py", watchdog)
            subprocess.run(["git", "init", "-q", repo], check=True)
            cert, key = temp / "cert", temp / "key"
            subprocess.run(["openssl", "req", "-new", "-x509", "-nodes", "-days", "3",
                            "-newkey", "rsa:2048", "-subj", "/CN=offline",
                            "-keyout", key, "-out", cert], check=True, capture_output=True)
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
                    with patch.dict(os.environ, env), patch.object(sys, "argv", argv), patch.object(
                            guard, "guarded_command", local_command), self.assertRaisesRegex(ValueError, "COMMAND"):
                        guard.main()
                    diagnostic.seal(private, ["lsan"], sha, "1", cert,
                                    hashlib.sha256(cert.read_bytes()).hexdigest())
                    result = subprocess.check_output(["openssl", "cms", "-decrypt", "-binary",
                        "-inform", "DER", "-in", runner / "stress-diagnostic-export/evidence.cms",
                        "-recip", cert, "-inkey", key])
                    self.assertEqual(json.loads(result)["stages"], {
                        "lsan": [], "parser_build": ["setup", "validate_output"] if budget else [],
                        "parser_guard": ["guard_passed" if budget else "guard_failed"],
                        "parser_result": ["build_failed"] if budget else []})
