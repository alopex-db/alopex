"""Offline source and artifact admission negatives; no network or build."""
import contextlib
import io
import json
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock
import urllib.error
import warnings
import zipfile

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
        artifact = admission.validate_metadata(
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
                           ("outcome", "failed"), ("run_attempt", "99")):
            with self.subTest(key=key):
                original = self.public[key]
                self.public[key] = value
                self.make_archive()
                self.rejects("PUBLIC")
                self.public[key] = original
        self.public["private_path"] = "C:\\secret\\diagnostics"
        self.make_archive()
        self.rejects("PUBLIC")

    def test_main_mocks_http_and_prints_only_fixed_codes(self):
        output = Path(self.temp.name) / "admission.json"
        args = ["admit", str(output)]
        with mock.patch.dict("os.environ", self.env), \
             mock.patch.object(admission, "checkout_identity", return_value=self.identity), \
             mock.patch.object(admission, "download_public_zip", return_value=self.archive.read_bytes()), \
             mock.patch.object(admission, "github_json",
                               side_effect=[self.run, self.workflow, self.artifacts]) as api:
            self.assertEqual(admission.main(args), 0)
            receipt = admission.validate_admission(output)
        self.assertEqual(api.call_count, 3)
        self.assertEqual(receipt["artifact_sha256"], admission.sha256_file(self.archive))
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
