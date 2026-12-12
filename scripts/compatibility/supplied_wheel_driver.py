"""Explicit supplied wheel entry; ordinary completion never qualifies release."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import release_runtime
from release_artifact_input import _pairs


def load(path):
    raw = Path(path).read_bytes()
    if len(raw) > 1048576:
        raise ValueError('input exceeds 1 MiB')
    value = json.loads(raw, object_pairs_hook=_pairs)
    if not isinstance(value, dict) or raw != (json.dumps(value, sort_keys=True, separators=(',', ':'))+'\n').encode():
        raise ValueError('canonical JSON object required')
    return value


def candidate_source_proof(request, commit, tree, lock_sha256):
    """Bind check-only admission to an independently pinned candidate source."""
    source = Path(request['source_repo'])
    def git(*args):
        return subprocess.check_output(
            ['git', '-C', str(source), *args], stderr=subprocess.DEVNULL, text=True
        ).strip()

    observed_commit = git('rev-parse', 'HEAD')
    observed_tree = git('rev-parse', 'HEAD^{tree}')
    observed_lock = hashlib.sha256(
        subprocess.check_output(
            ['git', '-C', str(source), 'show', 'HEAD:Cargo.lock'],
            stderr=subprocess.DEVNULL,
        )
    ).hexdigest()
    clean = not git('status', '--porcelain', '--untracked-files=all')
    expected = {'commit': commit, 'tree': tree, 'cargo_lock_sha256': lock_sha256}
    observed = {'commit': observed_commit, 'tree': observed_tree,
                'cargo_lock_sha256': observed_lock}
    request_identity = {'commit': request['source_sha'], 'tree': request['source_tree'],
                        'cargo_lock_sha256': request['cargo_lock_sha256']}
    if not clean or observed != expected or request_identity != expected:
        raise ValueError('candidate source identity mismatch')
    return {'identity': observed, 'request_matches': True,
            'checkout_clean': clean, 'qualification_ready': False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True)
    parser.add_argument('--producer-request', required=True)
    parser.add_argument('--check-only', action='store_true')
    parser.add_argument('--candidate-commit')
    parser.add_argument('--candidate-tree')
    parser.add_argument('--candidate-lock-sha256')
    parser.add_argument('--audit-result')
    parser.add_argument('--runtime-sidecar')
    args = parser.parse_args(argv)
    candidate_pins = (args.candidate_commit, args.candidate_tree,
                      args.candidate_lock_sha256)
    if any(candidate_pins) and not all(candidate_pins):
        parser.error('all candidate source pins are required together')
    if any(candidate_pins) and not args.check_only:
        parser.error('candidate source pins are check-only inputs')
    result = dict(input_admitted=False, ordinary_completed=False, release_qualified=False)
    runner = None
    code = 0
    try:
        request = load(args.input)
        if 'producer_request' in request:
            raise ValueError('producer request must be supplied separately')
        request['producer_request'] = load(args.producer_request)
        release_runtime.admit(request)
        result['input_admitted'] = True
        if args.check_only and all(candidate_pins):
            result['candidate_source_proof'] = candidate_source_proof(
                request, args.candidate_commit, args.candidate_tree,
                args.candidate_lock_sha256)
        if args.audit_result:
            if not args.runtime_sidecar:
                raise ValueError('--runtime-sidecar required with --audit-result')
            import supplied_phase
            supplied_phase.audit_files(args.audit_result, args.input,
                                       args.producer_request, args.runtime_sidecar)
            result['published_result_accepted'] = True
            print(json.dumps(result, sort_keys=True))
            return 0
        result['unknown_native_prerequisites'] = [
            'hosted Windows workflow identity and runner admission',
            'queue deadline and complete execution time budget',
            'physical volumes and available storage',
            'native offline dependency inventory and digests',
            'six controlled conditions and paired public-API cost inputs',
        ]
        if not args.check_only:
            from windows_overflow_public import PublicAcceptance
            runner = PublicAcceptance('normal')
            runner.prepare()
            release_runtime.ordinary(runner, request)
            result['ordinary_completed'] = True
    except Exception as exc:
        result['error'] = str(exc)
        code = 1
    finally:
        if runner is not None and runner.state['owned'] and runner.work.exists():
            shutil.rmtree(runner.work)
    print(json.dumps(result, sort_keys=True))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
