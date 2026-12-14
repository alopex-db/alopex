#!/usr/bin/env python3
"""Accept full completed composition CI, never a lightweight PR success."""
import json
import sys

REQUIRED = frozenset(('CI Success', 'Rustfmt', 'SQL transaction model', 'Clippy',
                      'Clippy (beta)', 'Code Coverage', 'Security Audit',
                      'Test Suite (macos-latest, stable)', 'Test Suite (ubuntu-latest, beta)',
                      'Build (ubuntu-latest)', 'Build (macos-latest)', 'Build (windows-latest)',
                      'v0.8 Implementation Surface Contract (ubuntu-latest)'))


def qualified(run, sha):
    if (run.get('event') not in ('push', 'workflow_dispatch') or run.get('headSha') != sha or
            run.get('status') != 'completed' or run.get('conclusion') != 'success'):
        return False
    jobs = run.get('jobs', [])
    names = [job.get('name') for job in jobs]
    # Duplicate names (e.g. ambiguous attempts) are not reusable evidence.
    return (len(names) == len(set(names)) and REQUIRED <= set(names) and
            all(job.get('conclusion') == 'success' for job in jobs if job.get('name') in REQUIRED))


if __name__ == '__main__':
    try:
        passed = len(sys.argv) == 2 and qualified(json.load(sys.stdin), sys.argv[1])
    except (ValueError, TypeError, AttributeError):
        passed = False
    if not passed:
        print('Full composition CI evidence required', file=sys.stderr)
    sys.exit(0 if passed else 1)
