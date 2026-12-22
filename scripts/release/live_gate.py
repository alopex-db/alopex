"""Read-only GitHub adapter. Run from a reviewed controller, never candidate code."""
import argparse,json,os,urllib.request,base64,tomllib
from gate import check,REQUIRED,MILESTONE
p=argparse.ArgumentParser();p.add_argument('--sha',required=True);p.add_argument('--version',required=True);a=p.parse_args()
def get(path):
 req=urllib.request.Request('https://api.github.com/repos/alopex-db/alopex/'+path,headers={'Authorization':'Bearer '+os.environ['GH_TOKEN']})
 with urllib.request.urlopen(req,timeout=20) as r:return json.load(r)
manifest=get("contents/Cargo.toml?ref="+a.sha)
actual=tomllib.loads(base64.b64decode(manifest["content"]).decode())["workspace"]["package"]["version"]
if actual!=a.version:raise ValueError("candidate manifest version mismatch")
issues={}
for page in range(1,100):
 batch=get('issues?state=all&milestone=34&per_page=100&page='+str(page))
 for x in batch:issues[x['number']]=x
 if len(batch)<100:break
else:raise RuntimeError('pagination incomplete')
for n in REQUIRED:
 if n not in issues:issues[n]=get('issues/'+str(n))
snapshot={'milestone':get(f'milestones/{MILESTONE}'),'source_sha':a.sha,'complete':True,'issues':[{'number':x['number'],'state':x['state'],'milestone':(x.get('milestone')or{}).get('number'),'pull_request':bool(x.get('pull_request'))} for x in issues.values()]}
# stdout is only the public result; HTTP/validation failures exit nonzero.
print(json.dumps(check(a.version,a.sha,{'version':'0.8.18','required_issues':sorted(REQUIRED)},snapshot)))
