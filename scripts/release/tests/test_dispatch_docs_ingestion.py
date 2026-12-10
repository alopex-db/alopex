import importlib.util
import json
from pathlib import Path
import unittest
import urllib.error
from unittest.mock import patch

MODULE = Path(__file__).resolve().parents[1] / "dispatch_docs_ingestion.py"
SPEC = importlib.util.spec_from_file_location("dispatch_docs_ingestion", MODULE)
dispatch_docs = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(dispatch_docs)


class DispatchDocsIngestionTests(unittest.TestCase):
    def test_sends_exact_source_workflow_dispatch(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            response = urlopen.return_value.__enter__.return_value
            response.status = 200
            response.read.return_value = b'{"workflow_run_id": 42}'
            wait = self.enterContext(patch.object(dispatch_docs, "wait_for_receiver"))
            dispatch_docs.dispatch("unknown", "token", run_id="123", run_attempt="2",
                                   record_kind="verification")
            wait.assert_called_once_with("alopex-db/docs", json.loads(urlopen.call_args.args[0].data)["ref"], "token", 42)
            request = urlopen.call_args.args[0]
            self.assertEqual(request.full_url, dispatch_docs.dispatch_url("alopex-db/docs"))
            self.assertEqual(json.loads(request.data), {
                "return_run_details": True,
                "ref": "main",
                "inputs": {"version": "unknown", "run_id": "123",
                            "run_attempt": "2", "record_kind": "verification"},
            })
            self.assertEqual(request.get_header("Authorization"), "Bearer token")

    def test_branch_e2e_dispatches_to_existing_docs_candidate_workflow(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            response = urlopen.return_value.__enter__.return_value
            response.status = 200
            response.read.return_value = b'{"workflow_run_id": 42}'
            wait = self.enterContext(patch.object(dispatch_docs, "wait_for_receiver"))
            dispatch_docs.dispatch(
                "0.8.16", "token", "alopex-db/docs",
                "fix/431-report-failure-ingest", "47833218844", "1",
            )
            wait.assert_called_once_with("alopex-db/docs", json.loads(urlopen.call_args.args[0].data)["ref"], "token", 42)
            request = urlopen.call_args.args[0]
            self.assertEqual(
                request.full_url,
                "https://api.github.com/repos/alopex-db/docs/actions/workflows/"
                "publish-release-verification.yml/dispatches",
            )
            self.assertEqual(json.loads(request.data), {
                "return_run_details": True,
                "ref": "fix/431-report-failure-ingest",
                "inputs": {
                    "version": "0.8.16",
                    "failure_run_id": "47833218844",
                    "failure_attempt": "1",
                },
            })

    def test_receiver_failure_prevents_publication_cleanup(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as opened:
            response = opened.return_value.__enter__.return_value
            response.read.return_value = json.dumps({
                "id": 42, "head_branch": "main", "event": "workflow_dispatch",
                "status": "completed", "conclusion": "failure",
            }).encode()
            with self.assertRaisesRegex(RuntimeError, "ended with failure"):
                dispatch_docs.wait_for_receiver("alopex-db/docs", "main", "token", 42)

    def test_branch_e2e_requires_exact_branch_and_failure_identity(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaisesRegex(ValueError, "invalid docs branch"):
                dispatch_docs.dispatch("0.8.16", "token", "alopex-db/docs", "other")
            with self.assertRaisesRegex(ValueError, "valid failure run ID"):
                dispatch_docs.dispatch("0.8.16", "token", "alopex-db/docs",
                                       "fix/431-report-failure-ingest", "", "1")
            urlopen.assert_not_called()

    def test_repository_event_requires_exact_identity_and_supported_kind(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            for kwargs in (
                {},
                {"run_id": "123", "run_attempt": "0", "record_kind": "verification"},
                {"run_id": "123", "run_attempt": "1", "record_kind": "unknown"},
            ):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    dispatch_docs.dispatch("0.8.17", "token", **kwargs)
            urlopen.assert_not_called()

    def test_rejects_invalid_repository_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaisesRegex(ValueError, "invalid docs repository"):
                dispatch_docs.dispatch("0.8.16", "token", "alopex-db/other-repo")
            urlopen.assert_not_called()

    def test_rejects_invalid_version_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaises(ValueError):
                dispatch_docs.dispatch("vunknown;bad", "token")
            urlopen.assert_not_called()

    def test_requires_token_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaisesRegex(RuntimeError, "DOCS_REPO_TOKEN"):
                dispatch_docs.dispatch("0.8.17", "")
            urlopen.assert_not_called()

    def test_dispatch_http_failure_is_reported_to_the_publisher(self):
        failure = urllib.error.HTTPError("https://api.github.com", 403,
                                         "Forbidden", {}, None)
        with patch.object(dispatch_docs.urllib.request, "urlopen", side_effect=failure):
            with self.assertRaises(urllib.error.HTTPError):
                dispatch_docs.dispatch("0.8.17", "token", run_id="123",
                                       run_attempt="1", record_kind="verification")


if __name__ == "__main__":
    unittest.main()
