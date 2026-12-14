import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
WORKFLOW=Path(__file__).resolve().parents[3]/'.github/workflows/public-release-verification.yml'
class RecoveryRequestScope(unittest.TestCase):
 def run_scope(self,ref,event='workflow_dispatch'):
  text=WORKFLOW.read_text().split('  validate-request:\n',1)[1].split('\n  publish-retained:',1)[0]
  script=textwrap.dedent(text.split('run: |\n',1)[1])
  with tempfile.TemporaryDirectory() as t:
   output=Path(t)/'output';env=dict(os.environ,RECOVERY_RUN_ID='48946449191',PUBLISH_RUN_ID='',BASELINE_RUN_ID='',EVENT_NAME=event,SOURCE_REF=ref,DESTINATION='main',GITHUB_OUTPUT=str(output))
   result=subprocess.run(['bash','-c',script],env=env,capture_output=True,text=True)
   return result.returncode,output.read_text() if output.exists() else ''
 def test_reviewed_main_and_candidate_sources_are_accepted(self):
  for ref in ['refs/heads/main','refs/heads/integration/v0.8.18-candidate','refs/heads/fix/v0817-431-current-ingestion']:
   with self.subTest(ref=ref):
    code,out=self.run_scope(ref);self.assertEqual(code,0);self.assertIn('docs_destination=main',out)
 def test_unrelated_source_or_non_dispatch_event_is_rejected(self):
  for ref,event in [('refs/heads/unrelated','workflow_dispatch'),('refs/heads/main','push')]:
   with self.subTest(ref=ref,event=event):self.assertNotEqual(self.run_scope(ref,event)[0],0)
