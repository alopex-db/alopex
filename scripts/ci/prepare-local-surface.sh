#!/usr/bin/env bash
# Run only after run-lane-ci's native/Python preparation, under the host build lock.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
proof_dir="$(mktemp -d)"
trap 'rm -rf "${proof_dir}"' EXIT
export ALOPEX_NIM_CONTROLLED_FAILURE_PROOF="${proof_dir}/controlled-failure.txt"
bash scripts/test-nim-parser.sh --backend "${NIM_PARSER_BACKEND:-host}"
if bash scripts/test-nim-parser.sh --backend "${NIM_PARSER_BACKEND:-host}" --controlled-failure; then
  echo 'controlled failure unexpectedly passed' >&2
  exit 1
fi
export ALOPEX_NIM_CONTROLLED_FAILURE_OUTCOME=failure
export ALOPEX_PYTHON="${PYO3_PYTHON:?Python preparation required}"
parser_dir="${NIM_SQL_PARSER_LIB_DIR:?parser preparation required}"
case "$(uname -s)" in
  Darwin*) library=libalopex_sql_parser.dylib ;;
  Linux*) library=libalopex_sql_parser.so ;;
  *) echo 'use native platform qualification for this OS' >&2; exit 2 ;;
esac
(cd "${parser_dir}" && shasum -a 256 -c SHA256SUMS)
mkdir -p crates/alopex-py/python/alopex/native
for file in "${library}" CONTRACT_VERSION SHA256SUMS; do
  test -f "${parser_dir}/${file}" && test ! -L "${parser_dir}/${file}"
  cp "${parser_dir}/${file}" "crates/alopex-py/python/alopex/native/${file}"
  cmp "${parser_dir}/${file}" "crates/alopex-py/python/alopex/native/${file}"
done
maturin develop -m crates/alopex-py/Cargo.toml
bash scripts/ci/run-verification.sh surface
