import argparse,json,sys
REQUIRED=frozenset((431,682,684,686,892,712,690,915,722,820,921,916,922))
def check(version,sha,contract,snapshot):
    if version!='0.8.18' or contract.get('version')!=version:raise ValueError('version mismatch')
    if len(sha)!=40 or any(c not in '0123456789abcdef' for c in sha):raise ValueError('invalid source')
    if snapshot.get('source_sha')!=sha:raise ValueError('source mismatch')
    if set(contract.get('required_issues',[]))!=REQUIRED:raise ValueError('scope omission or alteration')
    if snapshot.get('complete') is not True:raise ValueError('incomplete API pagination')
    issues=snapshot.get('issues',[])
    by={x['number']:x for x in issues}
    if len(by)!=len(issues):raise ValueError('duplicate issue')
    for n in REQUIRED:
        if n not in by or by[n].get('pull_request') or by[n].get('state')!='closed':raise ValueError('required issue not closed: '+str(n))
    for x in issues:
        if x.get('milestone')==34 and x.get('state')!='closed' and not x.get('pull_request'):raise ValueError('open milestone issue: '+str(x['number']))
    return {'version':version,'source_sha':sha,'outcome':'pass'}
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--contract',required=True);p.add_argument('--snapshot',required=True);p.add_argument('--version',required=True);p.add_argument('--sha',required=True);a=p.parse_args()
    try:print(json.dumps(check(a.version,a.sha,json.load(open(a.contract)),json.load(open(a.snapshot)))))
    except (ValueError,KeyError,TypeError) as e:print('release blocked: '+str(e),file=sys.stderr);sys.exit(1)
