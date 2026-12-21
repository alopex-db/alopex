#!/usr/bin/env python3
"""Qualify pinned Intel candidate artifacts without any publication operation."""
import argparse
import ctypes
import errno
import os
import hashlib
import json
import platform
import re
import subprocess
import sys
from pathlib import Path

TARGET = 'x86_64-apple-darwin'


def preflight(source, artifacts, system=None, machine=None):
    if not re.fullmatch(r'[0-9a-f]{40}', source):
        raise ValueError('invalid_source')
    if (system or platform.system()) != 'Darwin' or (machine or platform.machine()) != 'x86_64':
        raise ValueError('native_intel_required')
    for path, expected in artifacts.values():
        if not re.fullmatch(r'[0-9a-f]{64}', expected):
            raise ValueError('invalid_digest')
        if path.is_symlink() or not path.is_file():
            raise ValueError('regular_artifact_required')
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError('artifact_digest_mismatch')


def translated_state(value, error=0):
    # Apple documents ENOENT as native; other sysctl failures are not evidence.
    if error == errno.ENOENT:
        return 0
    if error or value not in (0, 1):
        raise ValueError('translation_probe_failed')
    return value


def require_native_intel():
    if platform.system() != 'Darwin' or platform.machine() != 'x86_64':
        raise ValueError('native_intel_required')
    libc = ctypes.CDLL(None, use_errno=True)
    value = ctypes.c_int()
    size = ctypes.c_size_t(ctypes.sizeof(value))
    call = libc.sysctlbyname
    call.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
    call.restype = ctypes.c_int
    rc = call(b'sysctl.proc_translated', ctypes.byref(value), ctypes.byref(size), None, 0)
    if translated_state(value.value, ctypes.get_errno() if rc == -1 else 0) != 0:
        raise ValueError('native_intel_required')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source', required=True)
    p.add_argument('--version', required=True)
    for name in ('cli', 'parser', 'wheel'):
        p.add_argument('--' + name, type=Path, required=True)
        p.add_argument('--' + name + '-sha256', required=True)
    p.add_argument('--public-output', type=Path, required=True)
    p.add_argument('--debug-directory', type=Path, required=True)
    a = p.parse_args()
    os.umask(0o077)
    artifacts = {n: (getattr(a, n).resolve(), getattr(a, n + '_sha256')) for n in ('cli', 'parser', 'wheel')}
    # Validate the original paths too, before resolve could hide a symlink.
    if any(getattr(a, n).is_symlink() for n in artifacts):
        raise ValueError('regular_artifact_required')
    preflight(a.source, artifacts)
    require_native_intel()
    if not re.fullmatch(r'0\.8\.(?:17|18)(?:-rc\.[1-9][0-9]*)?', a.version):
        raise ValueError('unsupported_version')
    if a.public_output.exists() or a.public_output.resolve().is_relative_to(a.debug_directory.resolve()):
        raise ValueError('separate_fresh_public_output_required')
    a.debug_directory.mkdir(parents=True, exist_ok=False)

    def run(name, command):
        with (a.debug_directory / (name + '.log')).open('xb') as stream:
            subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=300)

    run('cli', [str(a.cli.resolve()), '--version'])
    if a.version not in (a.debug_directory / 'cli.log').read_text():
        raise ValueError('cli_version_mismatch')
    run('parser', [sys.executable, '-c',
        'import ctypes,sys; p=ctypes.CDLL(sys.argv[1]); p.alopex_parser_version.restype=ctypes.c_char_p; assert p.alopex_parser_version()==b"0.28.0"', str(a.parser.resolve())])
    library_sha = a.parser_sha256
    run('wheel_structure', [sys.executable, str(Path(__file__).with_name('verify_wheel_contents.py')),
        str(a.wheel.resolve()), '--expected-library-path', 'alopex/native/libalopex_sql_parser.dylib',
        '--expected-library-sha256', library_sha, '--expected-contract-version', '0.28.0'])
    run('wheel_linkedit', [sys.executable, str(Path(__file__).with_name('verify_macos_wheel_linkedit.py')), str(a.wheel.resolve())])
    venv = a.debug_directory / 'venv'
    run('venv', [sys.executable, '-m', 'venv', str(venv)])
    python = str(venv / 'bin/python')
    run('numpy', [python, '-m', 'pip', 'install', '--only-binary=:all:', 'numpy==2.2.1'])
    run('install', [python, '-m', 'pip', 'install', '--no-index', '--no-deps', str(a.wheel.resolve())])
    run('installed_version', [python, '-I', '-c', 'from importlib.metadata import version; import sys; assert version("alopex")==sys.argv[1]', a.version])
    run('wheel_api', [python, '-I', str(Path(__file__).with_name('verify_python_vector_api.py').resolve())])
    result = {'schema': 'alopex.intel-candidate-qualification/v1', 'source': a.source,
              'version': a.version, 'target': TARGET, 'outcome': 'passed',
              'artifacts': {name: digest for name, (_, digest) in artifacts.items()}}
    with a.public_output.open('x') as stream:
        json.dump(result, stream, sort_keys=True)
        stream.write('\n')


if __name__ == '__main__':
    main()
