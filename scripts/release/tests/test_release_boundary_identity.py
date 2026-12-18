import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import patch

import scripts.release.gate as gate
from test_closure_workflow_wiring import ROOT, job


class ReleaseBoundaryIdentity(unittest.TestCase):
    def test_contracts_are_explicit_per_version_and_do_not_inherit_old_scope(self):
        self.assertEqual(gate.release_contract("0.8.18"), {
            "version": "0.8.18", "milestone": 34,
            "required_issues": [431, 682, 684, 686, 690, 712, 722, 820, 892, 915, 916, 921, 922],
        })
        with self.assertRaises(ValueError):
            gate.release_contract("0.8.19")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "reviewed.json"
            path.write_text(json.dumps({"0.8.19": {"milestone": 47, "required_issues": [23]}}))
            with patch.object(gate, "CONTRACTS", path):
                contract = gate.release_contract("0.8.19")
                sha = "a"*40
                rows = [{"number": 23, "state": "closed", "milestone": 47, "pull_request": False},
                        {"number": 31, "state": "open", "milestone": 34, "pull_request": False}]
                snapshot = {"source_sha": sha, "complete": True, "issues": rows}
                self.assertEqual(gate.check("0.8.19", sha, contract, snapshot)["outcome"], "pass")
                rows[-1]["milestone"] = 47
                with self.assertRaises(ValueError):
                    gate.check("0.8.19", sha, contract, snapshot)

    def test_python_release_source_binding(self):
        workflow = (ROOT/".github/workflows/alopex-py-release.yml").read_text()
        step = job(workflow, "core-closure").split("      - id: verify\n")[1]
        script = textwrap.dedent(step.split("        run: |\n")[1])
        sha = "a"*40
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base/"scripts/release").mkdir(parents=True)
            shutil.copy(ROOT/"scripts/release/frozen_closure.py", base/"scripts/release")
            (base/"closure").mkdir()
            # Git's separately supplied commit identities model a tag move between lookups.
            git = base/"git"
            git.write_text('#!/bin/sh\ncase "$*" in\n"rev-parse HEAD") echo "$CORE_SHA";;\n'
                           '"rev-parse --verify --end-of-options refs/tags/' + '${EXPECTED_TAG}^{commit}") echo "$TAG_SHA";;\n*) exit 1;;\nesac\n')
            git.chmod(0o755)
            for mode, tag, requested in (("qualification","v0.8.18-rc.1","v0.8.18-rc.1"),
                                         ("promotion","v0.8.18","alopex-py-v0.8.18"),
                                         ("intel","v0.8.18","v0.8.18")):
                record={"source_sha":sha,"version":"0.8.18","outcome":"pass","core_run_id":"123","core_tag":tag}
                env = {**os.environ, "PATH":str(base)+os.pathsep+os.environ["PATH"], "RUNNER_TEMP":tmp,
                       "CORE_RUN":"123","MODE":mode,"CORE_TAG":tag,"EXPECTED_TAG":requested,"REQUESTED_SOURCE":requested,
                       "CORE_SHA":sha,"TAG_SHA":sha,"GITHUB_SHA":sha,"GITHUB_OUTPUT":str(base/"output")}
                for overrides, record_sha, succeeds in [({},sha,True),({"REQUESTED_SOURCE":"other"},sha,False),
                        ({"TAG_SHA":"b"*40},sha,False),({"GITHUB_SHA":"b"*40},sha,False),({},"b"*40,False)]:
                    (base/"output").unlink(missing_ok=True)
                    (base/"closure/result.json").write_text(json.dumps(dict(record, source_sha=record_sha)))
                    result=subprocess.run(["bash","-c",script],cwd=base,env=env|overrides,capture_output=True)
                    with self.subTest(mode=mode,overrides=overrides,receipt=record_sha):
                        self.assertEqual(result.returncode == 0, succeeds)
                        self.assertEqual((base/"output").is_file(), succeeds)
        for owner in ("linux","macos","windows","sdist","japanese-bundle","candidate-release",
                      "publish-pypi","github-release","final-release-join","intel-qualify","intel-publish"):
            chunk = job(workflow, owner)
            self.assertIn("needs.core-closure.outputs.source_sha",chunk)
            self.assertNotIn("ref: ${{ inputs.source_ref",chunk)
