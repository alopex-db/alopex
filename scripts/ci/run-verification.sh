#!/usr/bin/env bash
# Shared local/official commands. Provisioning belongs to the caller.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
profile="${1:?verification profile required}"
shift
case "${profile}" in
  contracts)
    python3 -B -m unittest scripts.ci.test_check_parser_wire_contract scripts.ci.test_pinned_tool_download scripts.ci.test_candidate_macos_runner_contract scripts.ci.test_verification_stages scripts.ci.test_local_tool_identity scripts.ci.test_build_evidence
    python3 -B -m unittest scripts.ci.test_pr_preflight
    python3 -B -m unittest scripts.ci.test_select_verification_domains scripts.ci.test_affected_consumers
    python3 -B -m unittest discover -s scripts/release/tests -p 'test_*.py'
    bash scripts/release/tests/test_safe_tag.sh
    bash scripts/release/tests/test_prepare_python_release.sh
    bash scripts/release/tests/test_verify_release_reporting.sh
    bash scripts/release/tests/test_verify_release_rootless_mount.sh
    bash scripts/release/tests/test_verify_release_join.sh
    ;;
  fmt) exec cargo fmt --all -- --check ;;
  clippy) exec cargo clippy --all-targets --all-features -- -D warnings ;;
  workspace) exec cargo test --workspace --features lane_ci --timings ;;
  isolated-python) exec cargo nextest run -p alopex-py --features lane_ci --no-fail-fast ;;
  coverage) exec cargo llvm-cov --workspace --features lane_ci --lcov --output-path lcov.info -- --skip e2e_ ;;
  surface) exec bash crates/alopex-tools/v08/verify-v08-surfaces.sh ;;
  focused)
    [[ $# -ge 1 ]] || { echo 'focused requires a package' >&2; exit 2; }
    exec cargo test -p "$@" --features lane_ci
    ;;
  *) echo 'unknown verification profile' >&2; exit 2 ;;
esac
