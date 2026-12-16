#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
fixture="$(mktemp -d)"
trap 'rm -rf "${fixture}"' EXIT
git -C "${fixture}" init --quiet
git -C "${fixture}" config user.email ci@example.invalid
git -C "${fixture}" config user.name CI
mkdir -p "${fixture}/scripts/ci" "${fixture}/scripts/parity/runner" "${fixture}/scripts/performance" "${fixture}/scripts/release" "${fixture}/docs" "${fixture}/.github/workflows" "${fixture}/.github/actions/cargo-deny" "${fixture}/crates/alopex-core"
cp "${repo_root}/scripts/ci/classify-change-scope.sh" "${fixture}/scripts/ci/"
cp "${repo_root}/scripts/ci/classify_change_scope.py" "${fixture}/scripts/ci/"
cp "${repo_root}/scripts/ci/check_process_intent.py" "${fixture}/scripts/ci/"
printf 'base\n' > "${fixture}/README.md"
git -C "${fixture}" add .
git -C "${fixture}" commit --quiet -m base
base="$(git -C "${fixture}" rev-parse HEAD)"

classify() { (cd "${fixture}" && bash scripts/ci/classify-change-scope.sh "$1" "$2"); }
process_intent() {
  local production
  production="$(classify "$1" "$2" | sed -n 's/^production=//p')"
  (cd "${fixture}" && python3 scripts/ci/check_process_intent.py pull_request true "${production}")
}
commit() { git -C "${fixture}" add -A && git -C "${fixture}" commit --quiet -m "$1" && git -C "${fixture}" rev-parse HEAD; }
expect() {
  local actual
  actual="$(classify "$1" "$2")"
  [[ "${actual}" == "$(printf 'production=%s\nsecurity=%s\nhnsw_contract=%s' "$3" "$4" "$5")" ]] || {
    printf 'unexpected scope for %s..%s: %s\n' "$1" "$2" "${actual}" >&2
    exit 1
  }
}

printf 'name: CI\n' > "${fixture}/.github/workflows/ci.yml"
first="$(commit workflow)"
printf 'name: CI v2\n' > "${fixture}/.github/workflows/ci.yml"
second="$(commit workflow-again)"
expect "${base}" "${first}" false true false
expect "${base}" "${second}" false true false
printf 'name: advisory\n' > "${fixture}/.github/workflows/alopex-py-advisory.yml"
advisory="$(commit advisory-workflow)"
expect "${second}" "${advisory}" false true false

printf '# Process procedure\n' > "${fixture}/docs/ci-build-responsibility.md"
procedure="$(commit procedure)"
expect "${advisory}" "${procedure}" false false false
printf 'harness\n' > "${fixture}/scripts/parity/runner/report.py"
harness="$(commit harness)"
expect "${procedure}" "${harness}" false false false
process_intent "${procedure}" "${harness}"

printf 'pub fn changed() {}\n' > "${fixture}/crates/alopex-core/lib.rs"
product="$(commit 'development performance process, PR #902 regression')"
expect "${harness}" "${product}" true true false
expect "${base}" "${product}" true true false
PROCESS_LABEL=development-process expect "${harness}" "${product}" true true false
if process_intent "${harness}" "${product}"; then
  printf 'process-labeled product change was admitted\n' >&2
  exit 1
fi
if process_intent "${base}" "${product}"; then
  printf 'process-labeled mixed change was admitted\n' >&2
  exit 1
fi
if process_intent invalid "${product}"; then
  printf 'process-labeled malformed diff was admitted\n' >&2
  exit 1
fi

git -C "${fixture}" mv .github/workflows/ci.yml .github/workflows/alopex-cli.yml
renamed="$(commit process-rename)"
expect "${product}" "${renamed}" false true false
git -C "${fixture}" mv .github/workflows/alopex-cli.yml crates/alopex-core/workflow.yml
escaped="$(commit cross-boundary-rename)"
expect "${renamed}" "${escaped}" true true false

printf 'unknown\n' > "${fixture}/scripts/ci/unknown.sh"
unknown="$(commit unknown)"
expect "${escaped}" "${unknown}" true true false
printf 'product test\n' > "${fixture}/scripts/parity/corpus.sql"
test_input="$(commit product-test-input)"
expect "${unknown}" "${test_input}" true true false
printf 'release input\n' > "${fixture}/scripts/release/input.py"
release_input="$(commit release-input)"
expect "${test_input}" "${release_input}" true true false

printf 'workflow\n' > "${fixture}/.github/workflows/release-process.yml"
parser_input="$(commit parser-workflow-input)"
expect "${release_input}" "${parser_input}" true true false
printf 'release publication\n' > "${fixture}/.github/workflows/release.yml"
release_workflow="$(commit release-publication-workflow)"
expect "${parser_input}" "${release_workflow}" true true false
printf 'audit action\n' > "${fixture}/.github/actions/cargo-deny/action.yml"
action="$(commit audit-action)"
expect "${release_workflow}" "${action}" true true false
printf 'lock\n' > "${fixture}/Cargo.lock"
lock="$(commit dependency-lockfile)"
expect "${action}" "${lock}" true true false

printf 'hnsw harness\n' > "${fixture}/scripts/performance/issue681_contract.py"
hnsw="$(commit hnsw-harness)"
expect "${lock}" "${hnsw}" false false true
printf 'hnsw workflow\n' > "${fixture}/.github/workflows/issue681-contract.yml"
hnsw_workflow="$(commit hnsw-workflow)"
expect "${hnsw}" "${hnsw_workflow}" true true true

expect 0000000000000000000000000000000000000000 "${hnsw_workflow}" true true true
expect "${hnsw_workflow}" "${hnsw_workflow}" true true true
expect invalid "${hnsw_workflow}" true true true
expect "${hnsw_workflow}" invalid true true true
