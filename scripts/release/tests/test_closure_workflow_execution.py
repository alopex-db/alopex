"""Execute the checked-in shell steps with a read-only issue API fixture."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest

from test_closure_workflow_wiring import ROOT, job


def shell_step(workflow, owner, step):
    block = job(workflow, owner).split(f"- name: {step}\n", 1)[1]
    body = block.split("        run: |\n", 1)[1].split("\n      - ", 1)[0]
    return textwrap.dedent(body)


class WorkflowExecution(unittest.TestCase):
    def test_frozen_and_live_release_boundaries(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        producer = shell_step(workflow, "ci-gate", "Stop before release side effects")
        consumer = shell_step(workflow, "publish-crate", "Verify frozen Core closure decision")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            helpers = root / "release-controller/scripts/release"
            helpers.mkdir(parents=True)
            for name in ("gate.py", "live_gate.py", "frozen_closure.py", "issue_closure_contracts.json"):
                shutil.copy(ROOT / "scripts/release" / name, helpers)
            # Independent API responses for the known required issues. A sentinel
            # file counts reads and lets us change the service between jobs.
            (root / "sitecustomize.py").write_text("""
import base64, io, json, os, pathlib, urllib.request
def response(request, timeout):
    with open(os.environ['READS'], 'a') as out: out.write('read\\n')
    mode = pathlib.Path(os.environ['MODE']).read_text()
    if mode == 'offline': raise OSError('fixture outage')
    if '/contents/' in request.full_url:
        result = {'content': base64.b64encode(b'[workspace.package]\\nversion="0.8.18"').decode()}
    elif '/milestones/34' in request.full_url:
        result = {'number':34,'title':'v0.8.18'}
    else:
        result = [{'number': n, 'state':'closed', 'milestone':{'number':34}} for n in
                  (431, 682, 684, 686, 892, 712, 690, 915, 722, 820, 921, 916, 922)]
        if mode == 'added': result.append({'number':9999,'state':'open','milestone':{'number':34}})
    return io.BytesIO(json.dumps(result).encode())
urllib.request.urlopen = response
""")
            env = {**os.environ, "RELEASE_TAG_NAME": "v0.8.18", "RELEASE_TARGET_SHA": "a"*40,
                   "GITHUB_RUN_ID": "123", "GH_TOKEN": "fixture", "PYTHONPATH": tmp,
                   "MODE": str(root / "mode"), "READS": str(root / "reads")}

            def run(script, name, mode, **values):
                runner = root / name
                runner.mkdir()
                (root / "mode").write_text(mode)
                return subprocess.run(["bash", "-c", script], cwd=root, capture_output=True,
                                      env={**env, "RUNNER_TEMP": str(runner), "GITHUB_ENV": str(runner/"env"),
                                           "GITHUB_OUTPUT": str(runner/"output"), **values})

            self.assertEqual(run(producer, "qualified", "closed").returncode, 0)
            raw = (root / "qualified/closure/result.json").read_text().strip()
            self.assertEqual(json.loads(raw)["source_sha"], "a"*40)
            for mode in ("added", "offline"):
                reads = (root / "reads").read_bytes()
                self.assertEqual(run(consumer, mode, mode, RELEASE_CLOSURE_RESULT=raw,
                                     RELEASE_CLOSURE_TAG="v0.8.18", RELEASE_CLOSURE_RUN_ID="123").returncode, 0)
                self.assertEqual((root / "reads").read_bytes(), reads)
                self.assertNotEqual(run(producer, mode+"-new-run", mode).returncode, 0)
                self.assertFalse((root / (mode+"-new-run") / "output").exists())
            self.assertNotEqual(run(consumer, "missing", "offline", RELEASE_CLOSURE_RESULT="",
                                    RELEASE_CLOSURE_TAG="v0.8.18", RELEASE_CLOSURE_RUN_ID="123").returncode, 0)
