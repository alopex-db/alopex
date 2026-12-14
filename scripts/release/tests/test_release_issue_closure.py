import copy,unittest
from scripts.release.gate import check,release_contract
class GateTests(unittest.TestCase):
 def setUp(self):
  self.c=release_contract('0.8.18');self.s={'source_sha':'a'*40,'complete':True,'issues':[{'number':n,'state':'closed','milestone':34,'pull_request':False} for n in self.c['required_issues']]}
 def run_gate(self):return check('0.8.18','a'*40,self.c,self.s)
 def test_complete(self):self.assertEqual(self.run_gate()['outcome'],'pass')
 def test_each_open_issue_blocks(self):
  for i in range(len(self.s['issues'])):
   with self.subTest(i=i):
    self.s['issues'][i]['state']='open'
    with self.assertRaises(ValueError):self.run_gate()
    self.s['issues'][i]['state']='closed'
 def test_scope_cannot_be_shrunk(self):
  self.c['required_issues'].pop()
  with self.assertRaises(ValueError):self.run_gate()
 def test_missing_blocks(self):
  self.s['issues'].pop()
  with self.assertRaises(ValueError):self.run_gate()
 def test_new_milestone_issue_blocks(self):
  self.s['issues'].append({'number':999,'state':'open','milestone':34,'pull_request':False})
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
