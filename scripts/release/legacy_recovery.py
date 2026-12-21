"""Project pinned legacy source reports into the current allowlisted public pair."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import urllib.request
import publication_failure as failure


def source_run(run, attempt):
    request = urllib.request.Request(
        f'https://api.github.com/repos/alopex-db/alopex/actions/runs/{run}/attempts/{attempt}',
        headers={'Authorization': 'Bearer ' + os.environ['GITHUB_TOKEN']})
    with urllib.request.urlopen(request, timeout=20) as response:
        data = json.load(response)
    return {'id': data['id'], 'run_attempt': data['run_attempt'],
            'head_sha': data['head_sha'], 'repository': data['head_repository']['full_name']}


def normalize(root, output, run, attempt, inputs, observed=None):
    if run not in inputs or attempt != 1:
        raise ValueError('legacy source not admitted')
    config = inputs[run]
    observed = observed or source_run(run, attempt)
    expected = {'id': int(run), 'run_attempt': attempt,
                'head_sha': config['verifier_commit'], 'repository': 'alopex-db/alopex'}
    if observed != expected:
        raise ValueError('source run mismatch')
    reports = list(Path(root).rglob('v0.8.17.json'))
    if len(reports) != 1:
        raise ValueError('one exact legacy source report required')
    source = reports[0]
    for ext in ('json', 'md'):
        path = source.with_suffix('.' + ext)
        if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != config['sha256'][ext]:
            raise ValueError('immutable source bytes mismatch')
    payload = json.loads(source.read_bytes())
    identity = payload['identity']
    if (payload['version'], identity['run_id'], identity['run_attempt'], identity['commit']) != (
            '0.8.17', run, attempt, config['product_commit']):
        raise ValueError('legacy source identity mismatch')
    if payload.get('verifier_commit', config['verifier_commit']) != config['verifier_commit']:
        raise ValueError('legacy verifier mismatch')
    if payload.get('suite', config['suite']) != config['suite']:
        raise ValueError('legacy suite mismatch')
    # The pinned run and input contract attest these identifiers when the old
    # report did not record them. Environment and purpose are source observations.
    environment = payload['environment']
    admitted = {'package_source': {'crates.io / PyPI'}, 'rust': {'1.96', 'unknown'},
                'nim': {'nimlang/nim:2.2', 'unknown'}, 'python': {'3.11'}}
    if (any(environment.get(key) not in allowed for key, allowed in admitted.items())
            or identity.get('responsibility') != 'Stable Delivery / downstream availability'):
        raise ValueError('legacy observations are not representable by the public receiver')
    payload['verifier_commit'] = config['verifier_commit']
    payload['suite'] = config['suite']
    payload['environment'] = {key: environment[key] for key in admitted}
    for step in payload['steps']:
        step['log_excerpt'] = []
        step['diagnostics'] = []
    if Path(output).exists():
        raise ValueError('fresh public output required')
    with tempfile.TemporaryDirectory(prefix='public-report-projection-') as temp:
        path = Path(temp) / 'v0.8.17.json'
        data = (json.dumps(payload, ensure_ascii=False, indent=2) + '\n').encode()
        path.write_bytes(data)
        public = failure.public_pair(Path(failure.__file__).parent/'verify-release/report.py',
                                     path, payload, data, source.with_suffix('.md').read_bytes())
        path.write_bytes(public['json'])
        path.with_suffix('.md').write_bytes(public['md'])
        failure.prepare(Path(temp), run, attempt, '0.8.17', config['verifier_commit'],
                        'docs_ingestion', Path(output))
    return {'version': '0.8.17', 'run_id': run, 'outcome': payload['outcome']}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--inputs', type=Path, required=True)
    parser.add_argument('--run', required=True)
    parser.add_argument('--attempt', type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(normalize(args.root, args.output, args.run, args.attempt,
                               json.loads(args.inputs.read_text()))))
