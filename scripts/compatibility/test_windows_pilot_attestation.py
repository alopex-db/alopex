"""Offline source and artifact admission negatives; no network or build."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest
from unittest import mock
import urllib.error
import warnings
import zipfile

from windows_overflow_common import OLD_WHEEL_SHA256
import windows_public_evidence as admission


SHA = "a" * 40
TREE = "b" * 40
WORKFLOW_HASH = "c" * 64
DRIVER_HASH = "d" * 64
REPO = "asopitech/alopex"
RUN_ID = 123
ATTEMPT = 2


class PilotAttestationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.archive = Path(self.temp.name) / "pilot.zip"
        self.public = {
            "schema": admission.SCHEMAS[admission.PILOT], "case": "WINDOWS_OVERFLOW_PILOT",
            "outcome": "passed", "error_code": None, "source_sha": SHA,
            "source_tree": TREE, "workflow_sha256": WORKFLOW_HASH,
            "driver_sha256": DRIVER_HASH, "run_id": str(RUN_ID),
            "run_attempt": str(ATTEMPT),
            "build_profile": admission.BUILD_PROFILE,
            "parser_mode": admission.PARSER_MODE,
            "scope": admission.SCOPE,
            "completed_phases": list(admission.PHASES[admission.PILOT]),
            "counts": dict(admission.EXPECTED_COUNTS[admission.PILOT]),
            "legacy_wheel_sha256": OLD_WHEEL_SHA256,
        }
        self.run = {
            "id": RUN_ID, "run_attempt": ATTEMPT, "event": "workflow_dispatch",
            "status": "completed", "conclusion": "success", "head_sha": SHA,
            "path": admission.WORKFLOW, "head_branch": "release/v0.8.17",
            "repository": {"full_name": REPO},
            "head_repository": {"full_name": REPO},
            "workflow_id": 42,
        }
        self.workflow = {"id": 42, "path": admission.WORKFLOW}
        self.identity = {"source_sha": SHA, "source_tree": TREE,
                         "workflow_sha256": WORKFLOW_HASH, "driver_sha256": DRIVER_HASH}
        self.env = {"GITHUB_TOKEN": "test-token", "GITHUB_REPOSITORY": REPO,
                    "ALOPEX_PILOT_RUN_ID": str(RUN_ID), "ALOPEX_PILOT_RUN_ATTEMPT": str(ATTEMPT)}
        self.make_archive()

    def make_archive(self, extra=None):
        with zipfile.ZipFile(self.archive, "w") as bundle:
            bundle.writestr("public.json", json.dumps(self.public))
            if extra:
                bundle.writestr(extra, b"unsafe")
        self.artifacts = {"total_count": 1, "artifacts": [{
            "name": f"windows-overflow-pilot-{SHA}-{RUN_ID}-{ATTEMPT}",
            "id": 99, "expired": False,
            "size_in_bytes": self.archive.stat().st_size,
            "archive_download_url": f"https://api.github.com/repos/{REPO}/actions/artifacts/99/zip",
            "workflow_run": {"id": RUN_ID, "head_sha": SHA},
            "digest": "sha256:" + admission.sha256_file(self.archive),
        }]}

    def check(self):
        from windows_pilot_attestation import validate_metadata
        artifact = validate_metadata(
            self.run, self.workflow, self.artifacts, repository=REPO, **self.identity,
            run_id=RUN_ID, run_attempt=ATTEMPT)
        admission.verify_zip(self.archive.read_bytes(), artifact, self.identity,
                             str(RUN_ID), str(ATTEMPT))

    def rejects(self, code):
        with self.assertRaises(admission.AdmissionError) as caught:
            self.check()
        self.assertEqual(caught.exception.code, code)

    def test_accepts_exact_source_plaintext_artifact(self):
        self.run["path"] = admission.WORKFLOW + "@refs/heads/release/v0.8.17"
        self.check()
        self.run["path"] = admission.WORKFLOW + "@release/v0.8.17"
        self.check()
    def test_rejects_wrong_run_metadata(self):
        for key, value in (("event", "push"), ("head_sha", "f" * 40),
                           ("run_attempt", 3), ("conclusion", "failure"),
                           ("path", ".github/workflows/other.yml")):
            with self.subTest(key=key):
                original = self.run[key]
                self.run[key] = value
                self.rejects("RUN")
                self.run[key] = original

    def test_rejects_wrong_workflow_and_repository(self):
        self.workflow["path"] = ".github/workflows/other.yml"
        self.rejects("WORKFLOW")
        self.workflow["path"] = admission.WORKFLOW
        self.run["head_repository"]["full_name"] = "other/alopex"
        self.rejects("RUN")

    def test_rejects_wrong_artifact_url_and_head_sha(self):
        artifact = self.artifacts["artifacts"][0]
        artifact["archive_download_url"] = "https://other.example/artifact.zip"
        self.rejects("ARTIFACT")
        artifact["archive_download_url"] = f"https://api.github.com/repos/{REPO}/actions/artifacts/99/zip"
        artifact["workflow_run"]["head_sha"] = "f" * 40
        self.rejects("ARTIFACT")

    def test_rejects_archive_digest_and_extras(self):
        self.artifacts["artifacts"][0]["digest"] = "sha256:" + "0" * 64
        self.rejects("ARTIFACT_DIGEST")
        for extra in ("private.log", "private-evidence.cms", "other.json"):
            self.make_archive(extra)
            self.rejects("ARCHIVE")

    def test_rejects_symlink_and_duplicate_zip_members(self):
        link = zipfile.ZipInfo("public.json")
        link.create_system = 3
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        for entries in ((link,), ("public.json", "public.json")):
            with warnings.catch_warnings(), zipfile.ZipFile(self.archive, "w") as bundle:
                warnings.simplefilter("ignore", UserWarning)
                for entry in entries:
                    bundle.writestr(entry, json.dumps(self.public))
            artifact = self.artifacts["artifacts"][0]
            artifact["size_in_bytes"] = self.archive.stat().st_size
            artifact["digest"] = "sha256:" + admission.sha256_file(self.archive)
            self.rejects("ARCHIVE")

    def test_rejects_public_identity_failure_and_raw_fields(self):
        for key, value in (("source_tree", "e" * 40),
                           ("workflow_sha256", "e" * 64),
                           ("driver_sha256", "e" * 64),
                           ("outcome", "failed"), ("run_attempt", "99"),
                           ("build_profile", "release"),
                           ("parser_mode", "wheel_bundle"),
                           ("scope", "tampered"),
                           ("completed_phases", ["prepare"]),
                           ("counts", {"ordinary_python": 0, "rust_boundary": 1, "python_boundary": 1, "legacy_wheel": 1}),
                           ("legacy_wheel_sha256", "f" * 64)):
            with self.subTest(key=key):
                original = self.public[key]
                self.public[key] = value
                self.make_archive()
                self.rejects("PUBLIC")
                self.public[key] = original
        self.public["pilot"] = {"run_id": "1", "run_attempt": "1", "artifact_sha256": "0" * 64}
        self.make_archive()
        self.rejects("PUBLIC")
        del self.public["pilot"]
        self.public["private_path"] = "C:\\secret\\diagnostics"
        self.make_archive()
        self.rejects("PUBLIC")

    def test_canonical_source_sha256_normalizes_crlf_and_rejects_dirty_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            env = {
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_AUTHOR_NAME": "Test",
                "GIT_AUTHOR_EMAIL": "test@example.com",
                "GIT_COMMITTER_NAME": "Test",
                "GIT_COMMITTER_EMAIL": "test@example.com",
            }
            subprocess.run(["git", "-C", str(repo), "init", "-q"], env=env, check=True)
            rel = "sample.py"
            lf_bytes = b"line1\nline2\n"
            target = repo / rel
            target.write_bytes(lf_bytes)
            subprocess.run(["git", "-C", str(repo), "add", rel], env=env, check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], env=env, check=True)

            expected = hashlib.sha256(lf_bytes).hexdigest()
            self.assertEqual(admission.canonical_source_sha256(rel, repo_root=repo), expected)

            # CRLF checkout on Windows must yield the identical canonical LF SHA-256.
            target.write_bytes(b"line1\r\nline2\r\n")
            self.assertEqual(admission.canonical_source_sha256(rel, repo_root=repo), expected)

            # Content modification must fail closed with SOURCE.
            target.write_bytes(b"line1\r\nmodified\r\n")
            with self.assertRaises(admission.AdmissionError) as caught:
                admission.canonical_source_sha256(rel, repo_root=repo)
            self.assertEqual(caught.exception.code, "SOURCE")

            # Symlink replacement must fail closed with SOURCE.
            other = repo / "other.py"
            other.write_bytes(lf_bytes)
            target.unlink()
            target.symlink_to(other)
            with self.assertRaises(admission.AdmissionError) as caught:
                admission.canonical_source_sha256(rel, repo_root=repo)
            self.assertEqual(caught.exception.code, "SOURCE")

    def test_full_v3_report_requires_pilot_linkage_and_complete_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            export = root / "export"
            export.mkdir()
            admission_file = root / "admission.json"
            pilot_link = {"run_id": str(RUN_ID), "run_attempt": str(ATTEMPT), "artifact_sha256": "e" * 64}
            admission_file.write_text(json.dumps({
                "schema": admission.ADMISSION,
                **self.identity,
                "pilot_run_id": pilot_link["run_id"],
                "pilot_run_attempt": pilot_link["run_attempt"],
                "artifact_sha256": pilot_link["artifact_sha256"],
                "admitted": True,
            }), encoding="utf-8")
            full_report = {
                "schema": admission.SCHEMAS[admission.FULL],
                "case": "WINDOWS_OVERFLOW_PUBLIC",
                "outcome": "passed",
                "error_code": None,
                **self.identity,
                "run_id": "456",
                "run_attempt": "1",
                "build_profile": admission.BUILD_PROFILE,
                "parser_mode": admission.PARSER_MODE,
                "scope": admission.SCOPE,
                "completed_phases": list(admission.PHASES[admission.FULL]),
                "counts": dict(admission.EXPECTED_COUNTS[admission.FULL]),
                "legacy_wheel_sha256": OLD_WHEEL_SHA256,
                "pilot": dict(pilot_link),
            }
            (export / "public.json").write_text(json.dumps(full_report, sort_keys=True) + "\n", encoding="utf-8")
            env = {
                "ALOPEX_ACCEPTANCE_SUITE": admission.FULL,
                "GITHUB_RUN_ID": "456",
                "GITHUB_RUN_ATTEMPT": "1",
                "ALOPEX_PILOT_ADMISSION_PATH": str(admission_file),
            }
            with mock.patch.dict("os.environ", env), \
                 mock.patch.object(admission, "checkout_identity", return_value=self.identity):
                admission.audit(export)

                # Missing admission file on passed full report fails with PILOT.
                with mock.patch.dict("os.environ", {"ALOPEX_PILOT_ADMISSION_PATH": str(root / "missing.json")}):
                    with self.assertRaises(admission.AdmissionError) as caught:
                        admission.audit(export)
                    self.assertEqual(caught.exception.code, "PILOT")

                # Mismatched pilot link fails with PILOT.
                tampered_pilot = dict(full_report, pilot=dict(pilot_link, artifact_sha256="0" * 64))
                (export / "public.json").write_text(json.dumps(tampered_pilot, sort_keys=True) + "\n", encoding="utf-8")
                with self.assertRaises(admission.AdmissionError) as caught:
                    admission.audit(export)
                self.assertEqual(caught.exception.code, "PILOT")

                # Partial counts on passed report fail with PUBLIC.
                bad_counts = dict(full_report, counts=dict(admission.EXPECTED_COUNTS[admission.FULL], rust_boundary=23))
                (export / "public.json").write_text(json.dumps(bad_counts, sort_keys=True) + "\n", encoding="utf-8")
                with self.assertRaises(admission.AdmissionError) as caught:
                    admission.audit(export)
                self.assertEqual(caught.exception.code, "PUBLIC")

                # Pre-prepare failure (e.g. failed pilot admission) allows pilot=None and no admission file.
                pre_fail = {
                    **full_report,
                    "outcome": "failed",
                    "error_code": "EVIDENCE",
                    "completed_phases": [],
                    "counts": {k: 0 for k in admission.EXPECTED_COUNTS[admission.FULL]},
                    "legacy_wheel_sha256": None,
                    "pilot": None,
                }
                (export / "public.json").write_text(json.dumps(pre_fail, sort_keys=True) + "\n", encoding="utf-8")
                with mock.patch.dict("os.environ", {"ALOPEX_PILOT_ADMISSION_PATH": str(root / "missing.json")}):
                    admission.audit(export)

    def test_main_mocks_http_and_prints_only_fixed_codes(self):
        output = Path(self.temp.name) / "admission.json"
        args = ["admit", str(output)]
        digest = "a" * 64
        jobs = {"total_count": 1, "jobs": [{"name": "Windows pilot SHA256 " + digest,
                                            "conclusion": "success"}]}
        with mock.patch.dict("os.environ", self.env), \
             mock.patch.object(admission, "checkout_identity", return_value=self.identity), \
             mock.patch.object(admission, "download_public_zip", return_value=self.archive.read_bytes()), \
             mock.patch.object(admission, "github_json",
                               side_effect=[self.run, self.workflow, jobs]) as api:
            self.assertEqual(admission.main(args), 0)
            receipt = admission.validate_admission(output)
        self.assertEqual(api.call_count, 3)
        self.assertEqual(receipt["artifact_sha256"], digest)
        output.unlink()
        with mock.patch.dict("os.environ", self.env), \
             mock.patch.object(admission, "checkout_identity", return_value=self.identity), \
             mock.patch.object(admission, "github_json", side_effect=RuntimeError("secret")), \
             contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(admission.main(args), 1)
        self.assertEqual(stderr.getvalue(), "WINDOWS_PUBLIC_EVIDENCE\n")
        self.assertFalse(output.exists())

    def test_main_rejects_metadata_before_download(self):
        output = Path(self.temp.name) / "admission.json"
        self.run["conclusion"] = "failure"
        with mock.patch.dict("os.environ", self.env), \
             mock.patch.object(admission, "checkout_identity", return_value=self.identity), \
             mock.patch.object(admission, "github_json",
                               side_effect=[self.run, self.workflow, self.artifacts]), \
             mock.patch.object(admission, "download_public_zip") as download, \
             contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(admission.main(["admit", str(output)]), 1)
        download.assert_not_called()
        self.assertEqual(stderr.getvalue(), "WINDOWS_PUBLIC_RUN\n")
        self.assertFalse(output.exists())

    def test_malformed_run_identifier_never_echoes_input(self):
        secret_like = "private/token=do-not-print"
        env = dict(self.env, ALOPEX_PILOT_RUN_ID=secret_like)
        with mock.patch.dict("os.environ", env), contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(admission.main(["admit", self.temp.name]), 1)
        self.assertEqual(stderr.getvalue(), "WINDOWS_PUBLIC_INPUT\n")

    def test_download_accepts_only_signed_documented_artifact_redirect(self):
        artifact = self.artifacts["artifacts"][0]
        signed = "https://pipelines.actions.githubusercontent.com/asset?sig=test"

        class Response(io.BytesIO):
            status = 200

        class Opener:
            def __init__(self):
                self.requests = []

            def open(self, request, timeout):
                self.requests.append(request)
                if len(self.requests) == 1:
                    raise urllib.error.HTTPError(request.full_url, 302, "Found",
                                                 {"Location": signed}, None)
                return Response(b"zip data")

        opener = Opener()
        with mock.patch.object(admission.urllib.request, "build_opener", return_value=opener):
            self.assertEqual(admission.download_public_zip(artifact, "private-token"), b"zip data")
        self.assertIn("Bearer private-token", opener.requests[0].headers.values())
        self.assertNotIn("Bearer private-token", opener.requests[1].headers.values())

        self.assertTrue(admission._signed_artifact_url(
            "https://productionresultssa1.blob.core.windows.net/container/blob"
            "?sv=2024-01-01&sp=r&se=2026-12-01&sig=example"))
        self.assertFalse(admission._signed_artifact_url(
            "https://productionresultssa1.blob.core.windows.net/container/blob?sig=example"))

        for signed in ("https://evil.example/asset?sig=test",
                       "http://pipelines.actions.githubusercontent.com/asset?sig=test",
                       "https://pipelines.actions.githubusercontent.com/asset"):
            with self.subTest(signed=signed):
                opener = Opener()
                with mock.patch.object(admission.urllib.request, "build_opener", return_value=opener):
                    with self.assertRaises(admission.AdmissionError) as caught:
                        admission.download_public_zip(artifact, "private-token")
                self.assertEqual(caught.exception.code, "DOWNLOAD_REDIRECT")

    def test_download_stops_at_byte_limit(self):
        artifact = self.artifacts["artifacts"][0]
        signed = "https://pipelines.actions.githubusercontent.com/asset?sig=test"

        class Response(io.BytesIO):
            status = 200

        class Opener:
            count = 0

            def open(self, request, timeout):
                self.count += 1
                if self.count == 1:
                    raise urllib.error.HTTPError(request.full_url, 302, "Found",
                                                 {"Location": signed}, None)
                return Response(b"123456")

        with mock.patch.object(admission.urllib.request, "build_opener", return_value=Opener()), \
             mock.patch.object(admission, "MAX_ARCHIVE", 5):
            with self.assertRaises(admission.AdmissionError) as caught:
                admission.download_public_zip(artifact, "private-token")
        self.assertEqual(caught.exception.code, "DOWNLOAD_SIZE")


if __name__ == "__main__":
    unittest.main()
