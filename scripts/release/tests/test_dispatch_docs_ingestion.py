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
    def test_sends_fixed_version_event(self):
        with patch.object(dispatch_docs.urllib.request, "urlopen") as urlopen:
            urlopen.return_value.__enter__.return_value.status = 204
            dispatch_docs.dispatch("unknown", "token")
            request = urlopen.call_args.args[0]
            self.assertEqual(request.full_url, dispatch_docs.API_URL)
            self.assertEqual(json.loads(request.data), {
                "event_type": "release-verification-ready",
                "client_payload": {"version": "unknown"},
            })
            self.assertEqual(request.get_header("Authorization"), "Bearer token")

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
                dispatch_docs.dispatch("0.8.17", "token")


if __name__ == "__main__":
    unittest.main()
