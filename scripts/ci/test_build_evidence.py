"""Exercise capture and comparison through their real entry points."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/ci/build_evidence.py"


class EvidenceTests(unittest.TestCase):
    def test_capture_compare_and_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "alopex"
            binary.write_bytes(b"fixture CLI")
            record = root / "record"
            expected_file = root / "expected"
            head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
            env = dict(os.environ, GITHUB_SHA=head, GITHUB_JOB="build", GITHUB_RUN_ID="42",
                       GITHUB_REPOSITORY="example/repo", GITHUB_RUN_ATTEMPT="1",
                       GITHUB_WORKFLOW_REF="example/repo/.github/workflows/ci.yml@refs/pull/2/merge",
                       RUNNER_OS="Linux", RUNNER_ARCH="X64", ImageOS="ubuntu24",
                       ImageVersion="20261201", RUSTFLAGS="-D warnings", CARGO_INCREMENTAL="0")
            capture = [sys.executable, str(SCRIPT), "capture", str(binary), str(record)]
            compare = [sys.executable, str(SCRIPT), "compare", str(binary), str(record), str(expected_file)]
            subprocess.run(capture, env=env, cwd=ROOT, check=True)
            def output(*args):
                return subprocess.check_output(args, cwd=ROOT, text=True).strip()

            expected = {
                "version": 1, "source": output("git", "rev-parse", "HEAD^{tree}"),
                "producer": {name: env[name] for name in
                             ("GITHUB_SHA", "GITHUB_JOB", "GITHUB_RUN_ID", "GITHUB_REPOSITORY",
                              "GITHUB_RUN_ATTEMPT", "GITHUB_WORKFLOW_REF")},
                "environment": {
                    **{name: env[name] for name in ("RUNNER_OS", "RUNNER_ARCH", "ImageOS",
                                                    "ImageVersion", "RUSTFLAGS", "CARGO_INCREMENTAL")},
                    "rustc": output("rustc", "-vV"), "cargo": output("cargo", "--version"),
                    "python": output("python", "--version"),
                },
                "build": "cargo build --release --all-features",
                "binary_sha256": hashlib.sha256(b"fixture CLI").hexdigest(),
            }
            expected_file.write_text(json.dumps(expected))
            self.assertEqual(subprocess.run(compare).returncode, 0)
            for path in (("source",), ("producer", "GITHUB_RUN_ID"), ("producer", "GITHUB_SHA"),
                         ("environment", "rustc"), ("environment", "ImageVersion"), ("build",)):
                altered = copy.deepcopy(expected)
                field = altered if len(path) == 1 else altered[path[0]]
                field[path[-1]] = "changed"
                record.write_text(json.dumps(altered))
                self.assertEqual(subprocess.run(compare).returncode, 1, path)
            record.write_text(expected_file.read_text())
            binary.write_bytes(b"different CLI")
            self.assertEqual(subprocess.run(compare).returncode, 1)
            record.unlink()
            self.assertEqual(subprocess.run(compare).returncode, 1)
            env["GITHUB_SHA"] = "0" * 40
            self.assertEqual(subprocess.run(capture, env=env, cwd=ROOT).returncode, 1)
