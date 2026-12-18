import json
import os
import unittest
from unittest.mock import patch
from test_closure_live_adapter import Adapter, ROOT
from frozen_closure import verify
from publication_closure import require_closure


class FrozenClosure(unittest.TestCase):
    def test_later_issue_and_api_failure_do_not_split_delivery(self):
        adapter = Adapter()
        rows = adapter.rows()
        tag, sha, run = "v0.8.18-rc.1", "a" * 40, "123"
        receipt = dict(json.loads(adapter.invoke(rows)), core_tag=tag, core_run_id=run)
        rows.append({"number": 9999, "state": "open", "milestone": {"number": 34}})
        for outage in (False, True):
            with self.assertRaises((ValueError, OSError)):
                adapter.invoke(rows, error=outage)
            with patch.dict(os.environ, {
                "GITHUB_ACTIONS": "true", "RELEASE_TRUSTED_CONTROLLER": str(ROOT),
                "RELEASE_TARGET_VERSION": "0.8.18", "RELEASE_TARGET_SHA": sha,
                "RELEASE_CLOSURE_RESULT": json.dumps(receipt),
                "RELEASE_CLOSURE_TAG": tag, "RELEASE_CLOSURE_RUN_ID": run,
            }, clear=True):
                require_closure()

    def test_missing_corrupt_or_replayed_result_fails(self):
        expected = dict(version="0.8.18", source_sha="a"*40, outcome="pass",
                        core_tag="v0.8.18", core_run_id="123")
        for result in ["", "{}", "null", *[json.dumps({**expected, key: "wrong"}) for key in expected]]:
            with self.subTest(result=result), self.assertRaises(ValueError):
                verify(result, tag="v0.8.18", sha="a"*40, run_id="123")
