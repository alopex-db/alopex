import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from legacy_recovery import normalize
FIXTURE=Path(__file__).with_name('fixtures')/'legacy-431'
class LegacyRecovery(unittest.TestCase):
 def invoke(self,mutate=None,run='48946449191',wrong_source=False,observations=None):
  config={'suite':'availability','verifier_commit':'62e890258a775a33f1e7d1fb823a6ac621938a88','product_commit':'62e890258a775a33f1e7d1fb823a6ac621938a88','sha256':{e:hashlib.sha256((FIXTURE/('v0.8.17.'+e)).read_bytes()).hexdigest() for e in ('json','md')}}
  with tempfile.TemporaryDirectory() as t:
   root=Path(t);shutil.copytree(FIXTURE,root/'input')
   if observations:
    source=root/'input/v0.8.17.json';payload=json.loads(source.read_text())
    section,key,value=observations;payload[section][key]=value
    source.write_text(json.dumps(payload))
    config['sha256']['json']=hashlib.sha256(source.read_bytes()).hexdigest()
   if mutate:mutate(root/'input')
   metadata={'id':48946449191,'run_attempt':1,'head_sha':'a'*40 if wrong_source else config['verifier_commit'],'repository':'alopex-db/alopex'}
   with patch.dict('os.environ',{'GITHUB_TOKEN':''}):
    result=normalize(root/'input',root/'output',run,1,{'48946449191':config},metadata)
   for p in (root/'output').rglob('*'):
    if p.is_file():self.assertNotIn(b'private-sentinel',p.read_bytes())
   files=list((root/'output').rglob('*.json'))
   self.assertEqual(len(files),2)
   projected=next(data for path in files if 'environment' in (data:=json.loads(path.read_text())))
   original=json.loads(next((root/'input').rglob('*.json')).read_text())
   self.assertEqual(projected['environment'],original['environment'])
   self.assertEqual(projected['identity']['responsibility'],original['identity']['responsibility'])
   return result
 def test_public_projection_keeps_failure(self):self.assertEqual(self.invoke()['outcome'],'failure')
 def test_unrepresentable_original_observations_block(self):
  for fields in [('identity','responsibility','Public package scenarios'),('environment','python','3.12'),('environment','rust','private-sentinel')]:
   with self.subTest(fields=fields),self.assertRaisesRegex(ValueError,'not representable'):
    self.invoke(observations=fields)
 def test_modified_markdown_is_rejected(self):
  with self.assertRaises(ValueError):self.invoke(lambda p:(p/'v0.8.17.md').write_text('changed'))
 def test_missing_pair_is_rejected(self):
  with self.assertRaises(OSError):self.invoke(lambda p:(p/'v0.8.17.md').unlink())
 def test_modified_json_is_rejected(self):
  with self.assertRaises(ValueError):self.invoke(lambda p:(p/'v0.8.17.json').write_text('private-sentinel'))
 def test_wrong_run_is_rejected(self):
  with self.assertRaises(ValueError):self.invoke(run='999')
 def test_wrong_source_is_rejected(self):
  with self.assertRaises(ValueError):self.invoke(wrong_source=True)
