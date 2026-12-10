import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
import urllib.error
from unittest.mock import patch

MODULE = Path(__file__).resolve().parents[1] / "dispatch_docs_ingestion.py"
SPEC = importlib.util.spec_from_file_location("dispatch_docs_ingestion", MODULE)
dispatch_docs = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(dispatch_docs)


class FakeResponse:
    def __init__(self, status, payload=None):
        self.status = status
        self.payload = payload or {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return json.dumps(self.payload).encode() if self.payload else b""


def receiver_run(run_id, display_title, branch, status="completed", conclusion="success"):
    return {
        "id": run_id,
        "display_title": display_title,
        "event": "workflow_dispatch",
        "head_branch": branch,
        "status": status,
        "conclusion": conclusion,
    }


class DispatchDocsIngestionTests(unittest.TestCase):
    def test_sends_exact_main_workflow_dispatch_and_waits_for_receiver(self):
        dispatch_id = "a" * 32
        expected_name = f"Alopex report ingest 123-2-{dispatch_id}"
        responses = [
            FakeResponse(200, {"workflow_runs": [{"id": 40}]}),
            FakeResponse(204),
            FakeResponse(200, {"workflow_runs": [
                receiver_run(40, expected_name, "main"),
                receiver_run(41, expected_name, "main"),
            ]}),
        ]
        with patch.object(dispatch_docs.uuid, "uuid4", return_value=SimpleNamespace(hex=dispatch_id)):
            with patch.object(dispatch_docs.urllib.request, "urlopen", side_effect=responses) as urlopen:
                with patch("builtins.print") as output:
                    result = dispatch_docs.dispatch(
                        "unknown", "token", run_id="123", run_attempt="2",
                        record_kind="verification",
                    )
                self.assertEqual(result, 41)
                output.assert_called_once_with("docs_receiver_run_id=41")

        before, request, after = [call.args[0] for call in urlopen.call_args_list]
        self.assertIn("branch=main", before.full_url)
        self.assertIn("event=workflow_dispatch", before.full_url)
        self.assertEqual(request.full_url, dispatch_docs.dispatch_url("alopex-db/docs"))
        self.assertEqual(json.loads(request.data), {
            "ref": "main",
            "inputs": {"version": "unknown", "run_id": "123",
                            "run_attempt": "2", "record_kind": "verification",
                            "dispatch_id": dispatch_id},
        })
        self.assertIn("branch=main", after.full_url)
        for call in urlopen.call_args_list:
            self.assertEqual(call.args[0].get_header("Authorization"), "Bearer token")

    def test_candidate_dispatch_correlates_failure_identity_on_existing_branch(self):
        dispatch_id = "b" * 32
        expected_name = f"Alopex report ingest 47833218844-1-{dispatch_id}"
        responses = [
            FakeResponse(200, {"workflow_runs": [{"id": 70}]}),
            FakeResponse(204),
            FakeResponse(200, {"workflow_runs": [
                receiver_run(71, expected_name, "fix/431-report-failure-ingest")
            ]}),
        ]
        with patch.object(dispatch_docs.uuid, "uuid4", return_value=SimpleNamespace(hex=dispatch_id)):
            with patch.object(dispatch_docs.urllib.request, "urlopen", side_effect=responses) as urlopen:
                result = dispatch_docs.dispatch(
                    "0.8.16", "token", "alopex-db/docs",
                    "fix/431-report-failure-ingest", "47833218844", "1",
                )
        self.assertEqual(result, 71)
        request = urlopen.call_args_list[1].args[0]
        self.assertEqual(request.full_url,
                         "https://api.github.com/repos/alopex-db/docs/actions/workflows/"
                         "publish-release-verification.yml/dispatches")
        self.assertEqual(json.loads(request.data), {
            "ref": "fix/431-report-failure-ingest",
            "inputs": {"version": "0.8.16", "failure_run_id": "47833218844",
                        "failure_attempt": "1", "dispatch_id": dispatch_id},
        })

    def test_waits_for_exact_new_run_through_queued_and_running_states(self):
        name = "Alopex report ingest 123-2"
        snapshots = [
            {"workflow_runs": [
                receiver_run(10, name, "main"),
                receiver_run(11, name, "other-branch"),
                receiver_run(12, name, "main", status="queued", conclusion=None),
            ]},
            {"workflow_runs": [
                receiver_run(12, name, "main", status="in_progress", conclusion=None)
            ]},
            {"workflow_runs": [receiver_run(12, name, "main")]},
        ]
        with patch.object(dispatch_docs.urllib.request, "urlopen",
                          side_effect=[FakeResponse(200, item) for item in snapshots]):
            with patch.object(dispatch_docs.time, "sleep") as sleep:
                result = dispatch_docs.wait_for_receiver(
                    "token", "alopex-db/docs", "main", name, 10,
                    timeout_seconds=60, poll_seconds=2,
                )
        self.assertEqual(result, 12)
        self.assertEqual(sleep.call_count, 2)

    def test_receiver_failure_does_not_allow_confirmation_or_cleanup(self):
        name = "Alopex report ingest 123-2"
        with patch.object(dispatch_docs.urllib.request, "urlopen",
                          return_value=FakeResponse(200, {"workflow_runs": [
                              receiver_run(13, name, "main", conclusion="failure")
                          ]})):
            with self.assertRaisesRegex(RuntimeError, "completed with failure"):
                dispatch_docs.wait_for_receiver(
                    "token", "alopex-db/docs", "main", name, 12,
                    timeout_seconds=60, poll_seconds=2,
                )

    def test_timeout_keeps_source_branch_by_failing_closed(self):
        name = "Alopex report ingest 123-2"
        with patch.object(dispatch_docs.urllib.request, "urlopen",
                          return_value=FakeResponse(200, {"workflow_runs": []})):
            with patch.object(dispatch_docs.time, "monotonic", side_effect=[0, 61]):
                with patch.object(dispatch_docs.time, "sleep"):
                    with self.assertRaisesRegex(TimeoutError, "did not complete successfully"):
                        dispatch_docs.wait_for_receiver(
                            "token", "alopex-db/docs", "main", name, 12,
                            timeout_seconds=60, poll_seconds=2,
                        )

    def test_rejects_invalid_branch_and_source_identity_before_network(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            cases = (
                ("0.8.16", "token", "alopex-db/docs", "other", "1", "1", "", "", ""),
                ("0.8.16", "token", "alopex-db/docs", "", "", "", "123", "0", "verification"),
                ("0.8.16", "token", "alopex-db/docs", "", "", "", "123", "1", "unknown"),
            )
            for args in cases:
                with self.subTest(args=args), self.assertRaises(ValueError):
                    dispatch_docs.dispatch(*args)
            urlopen.assert_not_called()

    def test_rejects_invalid_repository_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaisesRegex(ValueError, "invalid docs repository"):
                dispatch_docs.dispatch("0.8.16", "token", "alopex-db/other-repo",
                                       run_id="123", run_attempt="1",
                                       record_kind="verification")
            urlopen.assert_not_called()

    def test_rejects_invalid_version_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaises(ValueError):
                dispatch_docs.dispatch("vunknown;bad", "token", run_id="123",
                                       run_attempt="1", record_kind="verification")
            urlopen.assert_not_called()

    def test_requires_token_before_network_call(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            with self.assertRaisesRegex(RuntimeError, "DOCS_REPO_TOKEN"):
                dispatch_docs.dispatch("0.8.17", "", run_id="123",
                                       run_attempt="1", record_kind="verification")
            urlopen.assert_not_called()

    def test_dispatch_http_failure_is_reported_to_the_publisher(self):
        failure = urllib.error.HTTPError("https://api.github.com", 403,
                                         "Forbidden", {}, None)
        with patch.object(dispatch_docs.urllib.request, "urlopen",
                          side_effect=[FakeResponse(200, {"workflow_runs": []}), failure]):
            with self.assertRaises(urllib.error.HTTPError):
                dispatch_docs.dispatch("0.8.17", "token", run_id="123",
                                       run_attempt="1", record_kind="verification")


if __name__ == "__main__":
    unittest.main()
