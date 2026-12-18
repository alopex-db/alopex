"""Exercise the real read adapter against independent API fixtures; no writes."""
import base64,contextlib,io,json,runpy,sys,unittest
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'scripts/release'))
from gate import release_contract
class Adapter(unittest.TestCase):
 def invoke(self,rows,version='0.8.18',error=False,milestone_title='v0.8.18'):
  manifest=base64.b64encode(('[workspace.package]\nversion="'+version+'"\n').encode()).decode()
  def response(request,timeout):
   if error:raise OSError('private diagnostic sentinel')
   payload={'content':manifest} if '/contents/' in request.full_url else ({'title':milestone_title,'number':34} if '/milestones/' in request.full_url else rows)
   return contextlib.closing(io.BytesIO(json.dumps(payload).encode()))
  output=io.StringIO()
  with patch.dict('os.environ',{'GH_TOKEN':'private-token-sentinel'}),patch.object(sys,'argv',['live_gate.py','--version','0.8.18','--sha','a'*40]),patch('urllib.request.urlopen',side_effect=response),contextlib.redirect_stdout(output):
   runpy.run_path(str(ROOT/'scripts/release/live_gate.py'),run_name='__main__')
  return output.getvalue()
 def rows(self):return [{'number':n,'state':'closed','milestone':{'number':34},'body':'private-body-sentinel'} for n in release_contract('0.8.18')['required_issues']]
 def test_allowlisted_stdout_only(self):
  result=self.invoke(self.rows());self.assertNotIn('sentinel',result)
  self.assertEqual(set(json.loads(result)),{'version','source_sha','outcome'})
 def test_open_real_api_shape_stops(self):
  rows=self.rows();rows[0]['state']='open'
  with self.assertRaises(ValueError):self.invoke(rows)
 def test_manifest_identity_and_api_failure_stop(self):
  with self.assertRaises(ValueError):self.invoke(self.rows(),version='0.8.17')
  with self.assertRaises(OSError):self.invoke(self.rows(),error=True)

 def test_unrelated_milestone_title_stops(self):
  with self.assertRaises(ValueError):self.invoke(self.rows(),milestone_title="v0.8.19")
