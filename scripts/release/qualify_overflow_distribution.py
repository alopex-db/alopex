"""Distribution-only phase: never build, instrument, download or dispatch."""
import argparse,os,subprocess,sys,json
from pathlib import Path
from distribution_preflight import verify,imported_native
HERE=Path(__file__).resolve().parent;ROOT=HERE.parents[1]
def command(python,tests,work):
 # A literal public case file, not the instrumented Rust/Python boundary driver.
 return [str(python),'-I','-m','pytest','-q','-s','--tb=no','-p','no:cacheprovider','-p','no:faulthandler',str(tests),'--basetemp',str(work/'pytest')]
def preflight(python,wheel,digest,version=None):
 result=verify(wheel,digest,imported_native(python),version=version)
 probe=subprocess.check_output([str(python),'-I','-c','from alopex import _alopex,WalOverflowOptions,Database; import json; d=Database.new(); assert d.execute_sql("SELECT 1 AS n")==[{"n":1}]; d.close(); print(json.dumps({"debug_hooks":hasattr(_alopex,"_arm_wal_test_fault"),"writes_supported":WalOverflowOptions.writes_supported()}))'],text=True)
 x=json.loads(probe)
 if x!={'debug_hooks':False,'writes_supported':True}:raise ValueError('ordinary distribution contract mismatch')
 return {**result,'phase':'distribution-only','public_api_preflight':'pass'}
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--python',type=Path,required=True);p.add_argument('--wheel',type=Path,required=True);p.add_argument('--sha256',required=True);p.add_argument('--version',required=True);p.add_argument('--test-file',type=Path);p.add_argument('--execute',action='store_true');p.add_argument('--work',type=Path);a=p.parse_args()
 result=preflight(a.python,a.wheel,a.sha256,version=a.version)
 if a.execute:
  if sys.platform!='win32':raise ValueError('Windows qualification requires native Windows')
  if not a.work or not a.test_file:raise ValueError('disposable work and pinned public test file required')
  env=os.environ.copy();env.pop('PYTHONPATH',None);env['PYTHONNOUSERSITE']='1'
  proc=subprocess.run(command(a.python,a.test_file,a.work),env=env,capture_output=True,text=True)
  (a.work/'debug.private.log').write_text(proc.stdout+proc.stderr)
  import re
  if proc.returncode or not re.search(r'^15 passed(?:, \d+ warnings?)? in ',proc.stdout,re.M) or re.search(r'\b(?:failed|skipped|errors?|xfailed|xpassed|deselected)\b',proc.stdout,re.I):raise ValueError('ordinary 15-case acceptance failed')
  result['ordinary_cases']=15
 else:result['ordinary_cases']='not-executed'
 print(json.dumps(result))
