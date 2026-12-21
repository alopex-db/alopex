#!/usr/bin/env bash
# Source this in the temporary preflight shell before run-pr-owner.sh.
set -euo pipefail
preflight_temp="${1:?temporary directory required}"
preflight_python="${2:?Python 3.11 required}"
preflight_packages="${3:?package selection required}"
preflight_domains="${4:?domain selection required}"
needs_nim=0
needs_python=0
if [[ "${preflight_domains}" == *':nim-parser"'* || "${preflight_packages}" != '[]' ||
      "${preflight_domains}" == *':alopex-py"'* ||
      "${preflight_domains}" == *':alopex-py-python"'* ||
      "${preflight_domains}" == *':alopex-py-extension"'* ||
      "${preflight_domains}" == *':alopex-py-wheel"'* ]]; then
  needs_nim=1
fi
if [[ "${preflight_domains}" == *':alopex-py"'* ||
      "${preflight_domains}" == *':alopex-py-python"'* ||
      "${preflight_domains}" == *':alopex-py-extension"'* ||
      "${preflight_domains}" == *':alopex-py-wheel"'* ||
      "${preflight_packages}" == *'"alopex-py"'* ]]; then
  needs_python=1
fi
if [[ "${needs_nim}" != 1 ]]; then
  return 0
fi
export PATH="${HOME}/.nimble/bin:${PATH}"
# choosenim's shim reads HOME; the exact compiler must also work when the
# official action isolates HOME while building its pinned Nimble binary.
if [[ -x "${HOME}/.choosenim/toolchains/nim-2.2.10/bin/nim" ]]; then
  export PATH="${HOME}/.choosenim/toolchains/nim-2.2.10/bin:${PATH}"
fi
if [[ "$(nim --version | sed -n 's/.*Version \([0-9][0-9.]*\).*/\1/p' | head -1)" != '2.2.10' ]]; then
  echo 'Nim 2.2.10 is required for package preflight' >&2
  exit 2
fi
export RUNNER_TEMP="${preflight_temp}"
export GITHUB_ENV="${preflight_temp}/github-env"
export GITHUB_PATH="${preflight_temp}/github-path"
export GITHUB_OUTPUT="${preflight_temp}/github-output"
touch "${GITHUB_ENV}" "${GITHUB_PATH}" "${GITHUB_OUTPUT}"
export NIMBLE_SOURCE_OVERRIDE='' NIMBLE_PACKAGE_SEED_OVERRIDE=''
export NIMBLE_BINARY_OVERRIDE='' NIM_BINARY_OVERRIDE=''
bash .github/actions/setup-nim-parser-toolchain/setup.sh
set -a
source "${GITHUB_ENV}"
set +a
export PATH="$(paste -sd: "${GITHUB_PATH}"):${PATH}"
if [[ "${preflight_packages}" != '[]' || "${needs_python}" == 1 ]]; then
  bash scripts/build-nim-parser.sh --backend host
fi
if [[ "${needs_python}" != 1 ]]; then
  export NIM_SQL_PARSER_LIB_DIR="${PWD}/crates/alopex-sql/nim-sql-parser"
  export ALOPEX_NIM_PARSER_ALLOW_LOCAL_BUILD=1
  export LD_LIBRARY_PATH="${NIM_SQL_PARSER_LIB_DIR}:${LD_LIBRARY_PATH:-}"
  export DYLD_LIBRARY_PATH="${NIM_SQL_PARSER_LIB_DIR}:${DYLD_LIBRARY_PATH:-}"
  return 0
fi
if command -v uv >/dev/null 2>&1; then
  uv venv --python "${preflight_python}" "${preflight_temp}/venv"
  uv pip install --python "${preflight_temp}/venv/bin/python" 'numpy<2' pytest maturin
else
  "${preflight_python}" -m venv "${preflight_temp}/venv"
  "${preflight_temp}/venv/bin/python" -m pip install 'numpy<2' pytest maturin
fi
export PATH="${preflight_temp}/venv/bin:${PATH}"
export PYO3_PYTHON="${preflight_temp}/venv/bin/python"
export PYTHON_SYS_EXECUTABLE="${PYO3_PYTHON}"
export NIM_SQL_PARSER_LIB_DIR="${PWD}/crates/alopex-sql/nim-sql-parser"
export ALOPEX_NIM_PARSER_ALLOW_LOCAL_BUILD=1
export LD_LIBRARY_PATH="${NIM_SQL_PARSER_LIB_DIR}:${LD_LIBRARY_PATH:-}"
export DYLD_LIBRARY_PATH="${NIM_SQL_PARSER_LIB_DIR}:${DYLD_LIBRARY_PATH:-}"
