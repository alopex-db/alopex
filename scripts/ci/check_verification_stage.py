#!/usr/bin/env python3
"""Fail closed on missing, failed, or unexpectedly skipped stage dependencies."""
import json
import os
import sys

HEAVY = ('clippy-beta', 'test', 'coverage', 'v08-release-gate')
PRODUCT = ('fmt', 'formal', 'clippy', 'build')
JOBS = ('scope', 'process-checks', 'hnsw-contract', 'security-audit') + PRODUCT + HEAVY


def expected_results(event, production, security, hnsw):
    if event not in ('push', 'pull_request', 'workflow_dispatch'):
        raise ValueError('unsupported event')
    if any(value not in ('true', 'false') for value in (production, security, hnsw)):
        raise ValueError('unknown scope')
    if event == 'workflow_dispatch' and production != 'true':
        raise ValueError('composition must run full verification')
    result = dict.fromkeys(JOBS, 'skipped')
    result['scope'] = 'success'
    result['process-checks'] = 'success' if production == 'false' else 'skipped'
    result['hnsw-contract'] = 'success' if hnsw == 'true' else 'skipped'
    result['security-audit'] = 'success' if security == 'true' else 'skipped'
    if production == 'true':
        result.update(dict.fromkeys(PRODUCT, 'success'))
        result['security-audit'] = 'success'
        if event != 'pull_request':
            result.update(dict.fromkeys(HEAVY, 'success'))
    return result


def validate(needs, event, source_sha=None):
    try:
        scope = needs['scope']['outputs']
        if source_sha is not None and scope['source_sha'] != source_sha:
            return False
        expected = expected_results(event, scope['production'], scope['security'], scope['hnsw_contract'])
        return set(needs) == set(expected) and all(needs[job]['result'] == result for job, result in expected.items())
    except (KeyError, TypeError, ValueError):
        return False


def main():
    try:
        passed = validate(json.loads(os.environ['CI_NEEDS']), os.environ['CI_EVENT'], os.environ['CI_SOURCE_SHA'])
    except (KeyError, ValueError, TypeError):
        passed = False
    print('Verification stage passed' if passed else 'Verification stage incomplete or failed')
    return 0 if passed else 1


if __name__ == '__main__':
    sys.exit(main())
