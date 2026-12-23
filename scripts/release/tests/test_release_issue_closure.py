import copy,unittest
from scripts.release.gate import check,REQUIRED
class GateTests(unittest.TestCase):
 def setUp(self):
  self.c={'version':'0.8.18','required_issues':sorted(REQUIRED)};self.s={'milestone':{'number':34,'title':'v0.8.18','state':'open'},'source_sha':'a'*40,'complete':True,'issues':[{'number':n,'state':'open' if n==915 else 'closed','milestone':34} for n in REQUIRED]}
 def run_gate(self):return check('0.8.18','a'*40,self.c,self.s)
 def test_complete(self):self.assertEqual(self.run_gate()['outcome'],'pass')
 def test_each_open_issue_blocks(self):
  for i in range(len(self.s['issues'])):
   if self.s['issues'][i]['number']==915:continue
   with self.subTest(i=i):
    self.s['issues'][i]['state']='open'
    with self.assertRaises(ValueError):self.run_gate()
    self.s['issues'][i]['state']='closed'
 def test_tracker_identity_and_state(self):
  tracker = next(row for row in self.s['issues'] if row['number'] == 915)
  for change in ({'state':'closed'}, {'milestone':33}, {'pull_request':True}):
   original = tracker.copy()
   tracker.update(change)
   with self.subTest(change=change), self.assertRaises(ValueError): self.run_gate()
   tracker.clear()
   tracker.update(original)
 def test_milestone_identity_and_state(self):
  for change in ({'state':'closed'}, {'number':33}, {'title':'v0.8.17'}):
   with self.subTest(change=change), self.assertRaises(ValueError):
    snapshot = copy.deepcopy(self.s)
    snapshot['milestone'].update(change)
    check('0.8.18', 'a'*40, self.c, snapshot)
 def test_scope_cannot_be_shrunk(self):
  self.c['required_issues'].pop()
  with self.assertRaises(ValueError):self.run_gate()
 def test_missing_blocks(self):
  self.s['issues'].pop()
  with self.assertRaises(ValueError):self.run_gate()
 def test_new_milestone_issue_blocks(self):
  self.s['issues'].append({'number':999,'state':'open','milestone':34})
  with self.assertRaises(ValueError):self.run_gate()
 def test_stale_source_blocks(self):
  self.s['source_sha']='b'*40
  with self.assertRaises(ValueError):self.run_gate()
 def test_incomplete_api_blocks(self):
  self.s['complete']=False
  with self.assertRaises(ValueError):self.run_gate()
 def test_pr_is_not_issue_acceptance(self):
  self.s['issues'][0]['pull_request']=True
  with self.assertRaises(ValueError):self.run_gate()
if __name__=='__main__':unittest.main()
