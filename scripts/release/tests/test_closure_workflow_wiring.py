"""Fail when a delivery owner loses its independent closure barrier."""
import re,unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[3]
OWNERS={'release.yml':['ci-gate','create-release','package-crates','record-candidate-manifest','promote-release','publish-crate','create-stable-release','dispatch-python-release'],'alopex-py-release.yml':['publish-pypi','github-release','intel-publish','candidate-release']}
def validate(text,owners):
 matches=list(re.finditer(r'^  ([a-z][a-z0-9-]*):\n',text,re.M))
 chunks={m.group(1):text[m.end():matches[i+1].start() if i+1<len(matches) else len(text)] for i,m in enumerate(matches)}
 for owner in owners:
  chunk=chunks[owner]
  for required in ['issues: read','ref: main','path: release-controller','persist-credentials: false','Stop before release side effects','live_gate.py','--version "$closure_version"','RELEASE_TRUSTED_CONTROLLER=']:
   if required not in chunk:raise ValueError(owner+': missing '+required)
  gate=chunk.index('live_gate.py')
  for effect in ['uses: softprops/','uses: pypa/','gh release upload','scripts/release/prepare-python-release.sh','scripts/release/release_asset_retry.py']:
   if effect in chunk and chunk.index(effect)<gate:raise ValueError(owner+': side effect before gate')
class WorkflowWiring(unittest.TestCase):
 def test_every_owner_and_individual_removal_mutants(self):
  for file,owners in OWNERS.items():
   text=(ROOT/'.github/workflows'/file).read_text();validate(text,owners)
   for owner in owners:
    start=text.index('  '+owner+':\n');pos=text.index('live_gate.py',start)
    mutant=text[:pos]+text[pos:].replace('live_gate.py','removed.py',1)
    with self.subTest(file=file,owner=owner),self.assertRaises(ValueError):validate(mutant,owners)
   with self.assertRaises(ValueError):validate(text.replace('ref: main','ref: candidate',1),owners)
 def test_both_tag_paths_stop_before_tag_side_effects(self):
  for file,effect in [('safe-tag.sh','FAILED=0'),('prepare-python-release.sh','git fetch --force')]:
   text=(ROOT/'scripts/release'/file).read_text()
   self.assertIn('set -euo pipefail',text)
   self.assertIn('RELEASE_TRUSTED_CONTROLLER:?',text)
   self.assertLess(text.index('live_gate.py'),text.index(effect))
