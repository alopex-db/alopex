#!/usr/bin/env python3
"""Fail closed on missing, failed, or unexpectedly skipped stage dependencies."""
import json
import os
import re
import sys

HEAVY = ('clippy-beta', 'test', 'coverage', 'v08-release-gate')
PRODUCT = ('fmt', 'formal', 'clippy', 'build')
JOBS = ('release-reuse', 'scope', 'process-checks', 'pr-owner', 'hnsw-contract', 'security-audit') + PRODUCT + HEAVY


def expected_results(event, production, security, hnsw, ref='refs/heads/main',
                     pr_product='false', pr_process='true'):
    if event not in ('push', 'pull_request', 'workflow_dispatch'):
        raise ValueError('unsupported event')
    if any(value not in ('true', 'false') for value in (production, security, hnsw)):
        raise ValueError('unknown scope')
    if any(value not in ('true', 'false') for value in (pr_product, pr_process)):
        raise ValueError('unknown PR ownership')
    if event == 'pull_request' and production != 'false':
        raise ValueError('PR must use owner selection instead of full product matrix')
    if event == 'workflow_dispatch' and production != 'true':
        raise ValueError('composition must run full verification')
    result = dict.fromkeys(JOBS, 'skipped')
    result['release-reuse'] = 'success'
    result['scope'] = 'success'
    result['process-checks'] = 'success' if (pr_process == 'true' if event == 'pull_request' else production == 'false') else 'skipped'
    result['pr-owner'] = 'success' if event == 'pull_request' and pr_product == 'true' else 'skipped'
    result['hnsw-contract'] = 'success' if hnsw == 'true' else 'skipped'
    result['security-audit'] = 'success' if security == 'true' else 'skipped'
    if production == 'true':
        result.update(dict.fromkeys(PRODUCT, 'success'))
        result['security-audit'] = 'success'
        if event != 'pull_request':
            result.update(dict.fromkeys(HEAVY, 'success'))
    return result


def validate(needs, event, source_sha=None, ref='refs/heads/main'):
    try:
        scope = needs['scope']['outputs']
        pr_product = scope['pr_product']
        pr_process = scope['pr_process']
        if pr_product not in ('true', 'false') or pr_process not in ('true', 'false'):
            return False
        if event == 'pull_request':
            domains = json.loads(scope['domains'])
            packages = json.loads(scope['packages'])
            if (
                not isinstance(domains, list) or not isinstance(packages, list)
                or len(domains) != len(set(domains)) or len(packages) != len(set(packages))
                or not domains or not all(isinstance(item, str) for item in domains + packages)
                or (pr_product == 'true') != (bool(packages) or 'build' in domains)
                or (pr_process == 'true') != bool(set(domains) & {'ci', 'release', 'docs', 'harness', 'security'})
                or (scope['security'] == 'true') != ('security' in domains)
                or scope['production'] != 'false' or scope['raw_production'] != 'false'
            ):
                return False
        elif pr_product != 'false' or pr_process != 'false' or scope['packages'] != '[]' or scope['domains'] != '[]':
            return False
        if source_sha is not None and scope['source_sha'] != source_sha:
            return False
        release_job = needs['release-reuse']
        expected_release = 'success'
        if release_job['result'] != expected_release:
            return False
        reuse = release_job.get('outputs', {})
        if reuse.get('reuse') not in ('true', 'false'):
            return False
        if reuse.get('reuse') == 'true':
            if (
                event != 'push' or ref != 'refs/heads/main' or scope['production'] != 'false'
                or scope['raw_production'] != 'true'
                or scope['security'] != 'true' or scope['hnsw_contract'] != 'false'
                or reuse['source_sha'] != scope['source_sha']
                or not re.fullmatch(r'v[0-9]+\.[0-9]+\.[0-9]+', reuse['release_tag'])
                or not re.fullmatch(r'[0-9a-f]{40}', reuse['release_sha'])
                or not re.fullmatch(r'[1-9][0-9]*', reuse['qualification_run'])
                or not re.fullmatch(r'run-[0-9]+-[0-9]+\.json', reuse['report'])
            ):
                return False
        elif event != 'workflow_dispatch' and scope['raw_production'] != scope['production']:
            return False
        expected = expected_results(event, scope['production'], scope['security'], scope['hnsw_contract'],
                                    ref, pr_product, pr_process)
        return set(needs) == set(expected) and all(needs[job]['result'] == result for job, result in expected.items())
    except (KeyError, TypeError, ValueError):
        return False


def main():
    try:
        passed = validate(json.loads(os.environ['CI_NEEDS']), os.environ['CI_EVENT'], os.environ['CI_SOURCE_SHA'], os.environ['CI_REF'])
    except (KeyError, ValueError, TypeError):
        passed = False
    print('Verification stage passed' if passed else 'Verification stage incomplete or failed')
    return 0 if passed else 1


if __name__ == '__main__':
    sys.exit(main())
