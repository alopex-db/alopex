"""Exercise the real read adapter against independent API fixtures; no writes."""
import base64,contextlib,io,json,runpy,sys,unittest
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'scripts/release'))
from gate import REQUIRED
class Adapter(unittest.TestCase):
 def invoke(self,rows,version='0.8.18',error=False):
  manifest=base64.b64encode(('[workspace.package]\nversion="'+version+'"\n').encode()).decode()
  def response(request,timeout):
   if error:raise OSError('private diagnostic sentinel')
   payload={'content':manifest} if '/contents/' in request.full_url else rows
   if request.full_url.endswith('/milestones/34'):payload={'number':34,'title':'v0.8.18','state':'open'}
   return contextlib.closing(io.BytesIO(json.dumps(payload).encode()))
  output=io.StringIO()
  with patch.dict('os.environ',{'GH_TOKEN':'private-token-sentinel'}),patch.object(sys,'argv',['live_gate.py','--version','0.8.18','--sha','a'*40]),patch('urllib.request.urlopen',side_effect=response),contextlib.redirect_stdout(output):
   runpy.run_path(str(ROOT/'scripts/release/live_gate.py'),run_name='__main__')
  return output.getvalue()
 def rows(self):return [{'number':n,'state':'open' if n==915 else 'closed','milestone':{'number':34},'body':'private-body-sentinel'} for n in REQUIRED]
 def test_allowlisted_stdout_only(self):
  result=self.invoke(self.rows());self.assertNotIn('sentinel',result)
  self.assertEqual(set(json.loads(result)),{'version','source_sha','outcome'})
 def test_open_real_api_shape_stops(self):
  rows=self.rows();next(row for row in rows if row['number'] != 915)['state']='open'
  with self.assertRaises(ValueError):self.invoke(rows)
 def test_manifest_identity_and_api_failure_stop(self):
  with self.assertRaises(ValueError):self.invoke(self.rows(),version='0.8.17')
  with self.assertRaises(OSError):self.invoke(self.rows(),error=True)
