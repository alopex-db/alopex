#!/usr/bin/env python3
"""Execute development verification locally; receipts are private preparation evidence."""
from __future__ import annotations
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.ci.local_tool_identity import pin_parser_tools, rust_tools
PROFILES = ('contracts', 'clippy', 'workspace', 'isolated-python', 'coverage', 'surface', 'focused')


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT).strip()


def identity():
    # Include dirty tracked bytes and untracked source, not merely HEAD/mtime.
    value = hashlib.sha256()
    for name in sorted(set(git('ls-files', '-z', '--cached', '--others', '--exclude-standard').split(b'\0'))):
        if not name:
            continue
        path = ROOT / os.fsdecode(name)
        value.update(name + b'\0')
        if path.is_symlink():
            value.update(b'link:' + os.fsencode(os.readlink(path)))
        elif path.is_file():
            value.update(str(path.stat().st_mode).encode())
            with path.open('rb') as source:
                for block in iter(lambda: source.read(1024 * 1024), b''):
                    value.update(block)
        elif path.is_dir():
            # Gitlinks: require clean exact submodule source.
            status = subprocess.check_output(['git', '-C', str(path), 'status', '--porcelain'])
            if status.strip():
                raise ValueError('dirty submodule')
            value.update(subprocess.check_output(['git', '-C', str(path), 'rev-parse', 'HEAD']))
        else:
            value.update(b'missing')
    return {'head': git('rev-parse', 'HEAD').decode(), 'source_digest': value.hexdigest()}


@contextmanager
def target_lock(target):
    target.mkdir(parents=True, exist_ok=True)
    lock = target / '.alopex-verification-lock'
    lock.mkdir()  # Existing lock fails closed, including an unresolved crashed run.
    try:
        yield
    finally:
        lock.rmdir()


def command(profile, extra):
    if profile not in PROFILES or (profile == 'focused' and not extra):
        raise ValueError('invalid profile')
    if profile != 'focused' and extra:
        raise ValueError('unexpected arguments')
    shared = ['bash', 'scripts/ci/run-verification.sh', profile, *extra]
    if profile == 'contracts':
        return shared
    return ['bash', 'scripts/run-lane-ci.sh', '--python-command',
            'python3', 'scripts/ci/run-local-verification.py', profile, *extra]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=PROFILES)
    parser.add_argument('--receipt', type=Path, required=True)
    parser.add_argument('--target-dir', type=Path)
    parser.add_argument('--toolchain', help='defaults to 1.90.0 for clippy, stable for other Rust profiles')
    parser.add_argument('extra', nargs='*')
    args = parser.parse_args()
    receipt = args.receipt.resolve()
    try:
        # Prevent receipts from changing the very source they attest.
        common = Path(os.fsdecode(git('rev-parse', '--git-common-dir')))
        if not common.is_absolute():
            common = ROOT / common
        if receipt.is_relative_to(ROOT) and not receipt.is_relative_to(common.resolve()):
            raise ValueError('receipt must be outside source')
        receipt.unlink(missing_ok=True)
        invocation = command(args.profile, args.extra)
        env = dict(os.environ, CARGO_INCREMENTAL='0', CARGO_PROFILE_DEV_DEBUG='0',
                   CARGO_PROFILE_TEST_DEBUG='0', CARGO_BUILD_JOBS='2', PYTHONDONTWRITEBYTECODE='1')
        if args.target_dir:
            target = args.target_dir.resolve()
        elif env.get('CARGO_TARGET_DIR'):
            target = Path(env['CARGO_TARGET_DIR']).resolve()
        else:
            primary = next(line[9:] for line in os.fsdecode(git('worktree', 'list', '--porcelain')).splitlines() if line.startswith('worktree '))
            target = Path(primary) / 'target'
        env['CARGO_TARGET_DIR'] = str(target)
        env.setdefault('RUSTFLAGS', '-D warnings')
        env.setdefault('NIM_PARSER_BACKEND', 'host')
        env['ALOPEX_VERIFY_REBUILD_PARSER'] = '1'
        runtime_file = receipt.with_suffix('.runtime.json')
        runtime_file.unlink(missing_ok=True)
        env['ALOPEX_VERIFICATION_RUNTIME'] = str(runtime_file)
        if args.profile != 'contracts':
            env['RUSTUP_TOOLCHAIN'] = args.toolchain or ('1.90.0' if args.profile == 'clippy' else 'stable')
            pin_parser_tools(env)
            rust_tools(env)
        tools = {}
        for tool, flags in (('python3', ['--version']), ('cargo', ['--version']), ('rustc', ['-vV'])):
            if args.profile == 'contracts' and tool != 'python3':
                continue
            executable = shutil.which(tool, path=env.get('PATH'))
            if not executable:
                raise ValueError('required tool missing')
            tools[tool] = {'executable': executable, 'version': subprocess.check_output([executable, *flags], env=env, text=True).strip()}
        before = identity()
        started = time.monotonic()
        with target_lock(target):
            subprocess.run(invocation, cwd=ROOT, env=env, check=True)
            if identity() != before:
                raise ValueError('source changed during verification')
            effective = json.loads(runtime_file.read_text()) if args.profile != 'contracts' else {'tools': tools, 'environment': {}}
            result = {'schema': 'alopex-local-verification-v1', 'source': before,
                      'profile': args.profile, 'command': invocation, 'runtime': effective,
                      'environment': {key: env.get(key) for key in ('CARGO_INCREMENTAL', 'CARGO_PROFILE_DEV_DEBUG', 'CARGO_PROFILE_TEST_DEBUG', 'CARGO_BUILD_JOBS', 'RUSTFLAGS', 'RUSTUP_TOOLCHAIN', 'PYO3_PYTHON', 'NIM_PARSER_BACKEND')},
                      'elapsed_seconds': round(time.monotonic() - started, 3), 'result': 'passed'}
            runtime_file.unlink(missing_ok=True)
            receipt.parent.mkdir(parents=True, exist_ok=True)
            with receipt.open('x') as output:
                json.dump(result, output, indent=2)
        print('Local verification passed; private receipt recorded')
        return 0
    except (OSError, ValueError, subprocess.CalledProcessError):
        print('Local verification incomplete; no passing receipt', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
