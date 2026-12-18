"""Offline source-pinned staging checks; no container is started."""
import hashlib
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from . import container_pair_entrypoint, controller, stage_pair
from .test_qualification import fixture, JOB


class StagePairTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name) / "pair"
        self.output.mkdir(mode=0o700)
        for name in ("on", "off"):
            (self.output / name).mkdir(mode=0o700)
        _, self.proof, self.receipt = fixture()
        self.config = {
            "schema": "alopex.sql-four-case-pair/v1", "engine": "alopex-server",
            "case": "select-all", "trial": 0, "modes": ["on", "off"],
            "source": {"commit": self.receipt["source_commit"],
                       "tree": self.receipt["source_tree"], "profile": "release"},
            "assets_digest": self.receipt["assets_digest"],
            "same_job_id": JOB, "fixture_sha256": "a" * 64}

    def test_container_line_is_extracted_without_exception_details(self):
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            log = Path(root) / "container.log"
            log.write_bytes(b'x' * 9000 + b'\n  File "/input/four-case/four_case_diagnostic/container_pair_entrypoint.py", line 155, in main\nValueError: private detail')
            self.assertEqual(stage_pair._container_failure_site(log), "PAIR_ENTRY_LINE_155")
            log.write_text('  File "/other/path", line 155, in main')
            self.assertIsNone(stage_pair._container_failure_site(log))

    def test_worker_exception_receipt_excludes_private_details(self):
        with tempfile.TemporaryFile("w+b") as log:
            log.write(b'  File "/input/four-case/four_case_diagnostic/worker.py", line 233, in main\n'
                      b'ValueError: private detail\n')
            log.flush()
            code = container_pair_entrypoint.worker_failure(log, 1)
        self.assertEqual(code, "WORKER_EXIT_1_ValueError_233")
        log = self.output / "container.log"
        log.write_text("ValueError: " + code)
        self.assertEqual(stage_pair._container_failure_site(log), code)
        self.assertTrue(controller.is_container_site(code))
        for invalid in (code + "_private", "WORKER_EXIT_999_ValueError_233"):
            self.assertFalse(controller.is_container_site(invalid))

    def test_valid_binding_still_cannot_start_unowned_server(self):
        stage_pair.validate_stage_binding(
            self.config, self.output, self.proof, self.receipt)
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.stage_pair(self.config, self.output, self.proof, self.receipt)

    def test_rejects_source_and_job_drift(self):
        self.config["source"]["commit"] = "b" * 40
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.validate_stage_binding(
                self.config, self.output, self.proof, self.receipt)
        self.config["source"]["commit"] = self.receipt["source_commit"]
        self.receipt["job_id"] = "999"
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.validate_stage_binding(
                self.config, self.output, self.proof, self.receipt)

    def test_rejects_policy_and_output_drift(self):
        self.proof["profile"]["security"]["lsm_profile"] = "unconfined"
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.validate_stage_binding(
                self.config, self.output, self.proof, self.receipt)
        self.proof["profile"]["security"]["lsm_profile"] = "docker-default"
        self.proof["profile"]["storage"]["runtime_storage_roots"] = []
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.validate_stage_binding(
                self.config, self.output, self.proof, self.receipt)
        self.proof["profile"]["storage"]["runtime_storage_roots"] = ["/tmp/docker"]
        self.output.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "^PAIR_STAGE$"):
            stage_pair.validate_stage_binding(
                self.config, self.output, self.proof, self.receipt)

    def test_extra_bundle_requires_exact_named_sources(self):
        root = Path(self.temp.name).resolve()
        repo, runner_temp = root / "repo", root / "runner-temp"
        repo.mkdir()
        runner_temp.mkdir()
        package_root = repo / "scripts/ops"
        runner_temp.chmod(0o755)
        (runner_temp / "alopex-712-lock").mkdir(mode=0o700)
        docs_root, product_root = runner_temp / "alopex-712-lock/alopex-712-docs", repo
        docs_root.mkdir(mode=0o700)
        package = {}
        for name in ("__init__", "adapter", "log_parser", "operation", "oracle",
                     "runner", "worker", "supervisor", "public_attribution", "public_timing",
                     "container_pair_entrypoint"):
            path = package_root / "four_case_diagnostic" / f"{name}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"# {name}\n")
            package[f"four_case_diagnostic/{name}.py"] = hashlib.sha256(
                path.read_bytes()).hexdigest()
        for harness in (docs_root, product_root):
            path = harness / "scripts/performance/subject_identity.py"
            path.parent.mkdir(parents=True)
            path.write_text("# pinned harness\n")
        harness_digest = hashlib.sha256(
            (docs_root / "scripts/performance/subject_identity.py").read_bytes()).hexdigest()
        manifest = {"package_files": package,
                    "docs_files": {"subject_identity.py": harness_digest},
                    "product_files": {"subject_identity.py": harness_digest}}
        import shutil
        import subprocess
        import sys
        source = Path(__file__).resolve().parents[2] / "performance"
        for name in (controller.SQL_FIXTURE, "parity_v0811_gate.py", "parity_v0811_measure.py"):
            target = product_root / "scripts/performance" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / name, target)
            manifest["product_files"][name] = hashlib.sha256(target.read_bytes()).hexdigest()
        bundle = root / "bundle"
        files = stage_pair._extra_bundle(
            manifest, self.config, self.proof, {"platform": "linux/amd64"},
            bundle, Mock(), repo=repo, runner_temp=runner_temp)
        self.assertEqual(len(files), 16)
        subprocess.run([sys.executable, "-B", "-c", "import parity_v0811_measure"],
                       cwd=bundle / "product/scripts/performance", check=True)
        self.assertEqual(json.loads((bundle / "stage.json").read_text())["files"], files)
        (package_root / "four_case_diagnostic/worker.py").write_text("# changed\n")
        with self.assertRaisesRegex(ValueError, "MISSING_PIN"):
            stage_pair._extra_bundle(
                manifest, self.config, self.proof, {"platform": "linux/amd64"},
                root / "changed", Mock(), repo=repo, runner_temp=runner_temp)
        manifest["docs_files"] = {"../escape.py": harness_digest}
        with self.assertRaisesRegex(ValueError, "MISSING_PIN"):
            stage_pair._extra_bundle(
                manifest, self.config, self.proof, {"platform": "linux/amd64"},
                root / "escape", Mock(), repo=repo, runner_temp=runner_temp)
        manifest["docs_files"] = {"subject_identity.py": harness_digest}
        docs_root.rename(runner_temp / "docs-unqualified")
        with self.assertRaisesRegex(ValueError, "MISSING_PIN"):
            stage_pair._extra_bundle(
                manifest, self.config, self.proof, {"platform": "linux/amd64"},
                root / "missing-docs", Mock(), repo=repo, runner_temp=runner_temp)
        (runner_temp / "docs-unqualified").rename(docs_root)
        docs_root.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "MISSING_PIN"):
            stage_pair._extra_bundle(
                manifest, self.config, self.proof, {"platform": "linux/amd64"},
                root / "open-docs", Mock(), repo=repo, runner_temp=runner_temp)

    def test_successful_exit_survives_collector_recovery(self):
        import sys
        backend = Path(__file__).resolve().parents[2] / "test-env"
        with patch.object(sys, "path", [str(backend), *sys.path]):
            from lifecycle import Run
            from envctl import recover
        run = Run(str(self.output), "pair").create({})
        run.transition("running")
        state = {"Running": False, "ExitCode": 0, "OOMKilled": False}
        for invalid in ({"Running": True}, {"ExitCode": 1}, {"OOMKilled": True}):
            with self.assertRaisesRegex(ValueError, "PAIR_FAILED"):
                stage_pair.record_successful_stop(run, dict(state, **invalid))
            self.assertEqual(run.load().record["phase"], "running")
        stage_pair.record_successful_stop(run, state)
        recover(run.load(), None)
        self.assertEqual(run.record["phase"], "stopped")
        self.assertFalse((run.root / "failure.json").exists())

    def test_secondary_receipt_and_removal_errors_preserve_primary(self):
        primary = ValueError("MISSING_PIN")
        run = SimpleNamespace(root=Path(self.temp.name))
        (run.root / "extra").mkdir()
        (run.root / "extra-verified").mkdir()
        recorded = []
        common = SimpleNamespace(
            atomic_json=Mock(side_effect=OSError("write failed")),
            record_cleanup_error=lambda error, operation, secondary:
                recorded.append((error, operation, secondary)))
        stage_pair._record_failure(run, primary, common)
        with patch.object(stage_pair.shutil, "rmtree",
                          side_effect=OSError("remove failed")):
            returned = stage_pair._remove_staging(run, primary, common)
        self.assertIs(returned, primary)
        self.assertEqual([row[1] for row in recorded],
                         ["persist_pair_failure", "remove_extra",
                          "remove_extra-verified"])
        self.assertTrue(all(row[0] is primary for row in recorded))


if __name__ == "__main__":
    unittest.main()
