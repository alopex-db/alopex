import argparse,sys,unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from scripts.release import intel_release,release_asset_retry,publish_crate_archive
class Boundaries(unittest.TestCase):
 def test_real_direct_publishers_refuse_before_external_calls(self):
  for action in [lambda:release_asset_retry.upload('owner/repo','v0.8.18',Path('absent')),lambda:intel_release.publication(argparse.Namespace(command='publish')),lambda:publish_crate_archive.upload(Path('absent'),Path('absent'),'https://example.invalid','not-a-token')]:
   with self.subTest(action=action),patch.dict('os.environ',{},clear=True),patch('publication_closure.subprocess.run') as run:
    with self.assertRaises(KeyError):action()
    run.assert_not_called()
 def test_failed_controller_stops_direct_publication(self):
  import subprocess
  with patch.dict('os.environ',{'RELEASE_TRUSTED_CONTROLLER':'controller','RELEASE_TARGET_SHA':'a'*40,'RELEASE_TARGET_VERSION':'0.8.18'},clear=True),patch('publication_closure.subprocess.run',side_effect=subprocess.CalledProcessError(1,['controller'])):
   with self.assertRaises(subprocess.CalledProcessError):release_asset_retry.upload('owner/repo','v0.8.18',Path('absent'))
