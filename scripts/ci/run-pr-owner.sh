#!/usr/bin/env bash
# The selected owner job and local preflight use this verification command.
set -euo pipefail
packages="${1:?JSON package list required}"
domains="${2:?JSON domain list required}"
if [[ "${domains}" == *'"build:rust-workspace"'* ]]; then
  bash scripts/ci/run-verification.sh fmt
  bash scripts/ci/run-verification.sh workspace
elif [[ "${packages}" != '[]' ]]; then
  bash scripts/ci/run-verification.sh fmt
  python3 scripts/ci/affected_consumers.py "${packages}"
fi
if [[ "${domains}" == *':alopex-py-python"'* ||
      "${domains}" == *':alopex-py-extension"'* ||
      "${domains}" == *':alopex-py-wheel"'* ||
      "${domains}" == *':alopex-py"'* ]]; then
  maturin develop -m crates/alopex-py/Cargo.toml
  python3 -m pytest crates/alopex-py/tests \
    --ignore=crates/alopex-py/tests/benchmarks \
    --ignore=crates/alopex-py/tests/test_benchmark_nfr13.py -m 'not requires_server'
fi
if [[ "${domains}" == *':alopex-fts-japanese"'* ]]; then
  python3 plugins/alopex-fts-japanese/tests/test_package_offline.py
fi
