#!/usr/bin/env python3
"""Capture the effective prepared runtime, then run the shared local profile."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.ci.local_tool_identity import parser_tool, rust_tools


def runtime(profile):
    tools = {}
    commands = [('python', [os.environ['PYO3_PYTHON'], '--version'])]
    if profile == 'coverage':
        commands.append(('llvm-cov', ['cargo', 'llvm-cov', '--version']))
    if profile == 'isolated-python':
        commands.append(('nextest', ['cargo', 'nextest', '--version']))
    backend = os.environ['NIM_PARSER_BACKEND']
    if backend == 'host':
        tools.update({name: parser_tool(name, os.environ) for name in ('nim', 'nimble')})
    elif backend == 'docker':
        commands.append(('docker', ['docker', '--version']))
    else:
        raise ValueError('explicit parser backend required')
    for name, argv in commands:
        tools[name] = {'executable': shutil.which(argv[0]),
                       'version': subprocess.check_output(argv, text=True).strip()}
    tools.update(rust_tools(os.environ))
    parser = Path(os.environ['NIM_SQL_PARSER_LIB_DIR'])
    files = ('CONTRACT_VERSION', 'SHA256SUMS',
             'libalopex_sql_parser.dylib' if sys.platform == 'darwin' else 'libalopex_sql_parser.so',
             'libalopex_sql_parser.a')
    artifacts = {}
    for name in files:
        path = parser / name
        if path.is_symlink() or not path.is_file():
            raise ValueError('parser artifact missing or not regular')
        artifacts[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    keys = ('RUSTFLAGS', 'RUSTUP_TOOLCHAIN', 'ALOPEX_NIM_BIN', 'ALOPEX_NIMBLE_BIN',
            'PYO3_PYTHON', 'PYTHON_SYS_EXECUTABLE',
            'PYTHONPATH', 'NIM_PARSER_BACKEND', 'NIM_IMAGE', 'LD_LIBRARY_PATH',
            'DYLD_FALLBACK_LIBRARY_PATH', 'CARGO_INCREMENTAL', 'CARGO_PROFILE_DEV_DEBUG',
            'CARGO_PROFILE_TEST_DEBUG', 'CARGO_BUILD_JOBS')
    return {'tools': tools, 'environment': {key: os.environ.get(key) for key in keys},
            'parser_artifacts': artifacts, 'parser_rebuilt_for_source': True}


def main():
    profile = sys.argv[1]
    result = runtime(profile)
    destination = Path(os.environ['ALOPEX_VERIFICATION_RUNTIME'])
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open('x') as output:
        json.dump(result, output)
    command = ['bash', 'scripts/ci/run-verification.sh', profile, *sys.argv[2:]]
    if profile == 'surface':
        command = ['bash', 'scripts/ci/prepare-local-surface.sh']
    completed = subprocess.run(command, check=False)
    # Reject ignored artifact or effective-tool changes during checks as well.
    if completed.returncode == 0 and runtime(profile) != result:
        return 2
    return completed.returncode


if __name__ == '__main__':
    sys.exit(main())
