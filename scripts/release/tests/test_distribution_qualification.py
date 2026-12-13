import hashlib,subprocess,sys,tempfile,unittest,zipfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distribution_preflight import verify
class Distribution(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
  self.native=self.root/'alopex/_alopex.abi3.so';self.native.parent.mkdir();self.native.write_bytes(b'literal-native')
  (self.root/'alopex/__init__.py').write_bytes(b'# literal public Python module\n')
  (self.root/'alopex-0.8.18.dist-info').mkdir();(self.root/'alopex-0.8.18.dist-info/METADATA').write_bytes(b'Metadata-Version: 2.1\nName: alopex\nVersion: 0.8.18\n')
  self.wheel=self.root/'public.whl'
  with zipfile.ZipFile(self.wheel,'w') as z:
   for n in ['alopex/_alopex.abi3.so','alopex/__init__.py','alopex-0.8.18.dist-info/METADATA']:z.write(self.root/n,n)
  self.digest=hashlib.sha256(self.wheel.read_bytes()).hexdigest()
 def test_payload_and_version_match(self):verify(self.wheel,self.digest,self.native,version='0.8.18')
 def test_wrong_asset_rejected(self):
  with self.assertRaises(ValueError):verify(self.wheel,'0'*64,self.native)
 def test_changed_native_rejected(self):
  self.native.write_bytes(b'private sentinel')
  with self.assertRaises(ValueError):verify(self.wheel,self.digest,self.native)
 def test_python_overlay_rejected(self):
  (self.root/'alopex/__init__.py').write_bytes(b'private sentinel')
  with self.assertRaises(ValueError):verify(self.wheel,self.digest,self.native)
 def test_wrong_version_rejected(self):
  with self.assertRaises(ValueError):verify(self.wheel,self.digest,self.native,version='0.8.17')
 def test_public_debug_destination_collision_stops_before_import(self):
  script=Path(__file__).resolve().parents[1]/'qualify_fts_distribution.py'
  command=[sys.executable,str(script)]
  for k,v in {'python':'missing','wheel':'missing','bundle':'missing','corpus':'missing','wheel-sha256':'x','bundle-sha256':'x','source-sha':'a'*40,'target':'aarch64-apple-darwin','version':'0.8.18','public-result':'same','debug-log':'same'}.items():command+=['--'+k,v]
  r=subprocess.run(command,capture_output=True,text=True);self.assertNotEqual(r.returncode,0);self.assertIn('public/debug output collision',r.stderr)

class OverflowPhase(unittest.TestCase):
 def test_ordinary_phase_invokes_public_pytest_only(self):
  from qualify_overflow_distribution import command
  args=command('python',Path('pinned-public-test.py'),Path('owned-work'))
  self.assertEqual(args[1:4],['-I','-m','pytest'])
  self.assertIn('pinned-public-test.py',args)
  self.assertFalse(any(n in ' '.join(args) for n in ['cargo','maturin','instrumented','test_fault','pip']))
