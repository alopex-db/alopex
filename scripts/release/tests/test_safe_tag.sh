#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
SAFE_TAG="${REPO_ROOT}/scripts/release/safe-tag.sh"
TEMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/alopex-safe-tag.XXXXXX")"
trap 'rm -rf "${TEMP_ROOT}"' EXIT

# Identity/retry tests isolate the closure boundary. Real API predicate and
# allowlist tests live in test_closure_live_adapter.py; no network is used here.
mkdir -p "${TEMP_ROOT}/controller/scripts/release"
cat >"${TEMP_ROOT}/controller/scripts/release/live_gate.py" <<'PYFIXTURE'
import os
raise SystemExit(int(os.environ.get("TEST_CLOSURE_EXIT", "0")))
PYFIXTURE
export RELEASE_TRUSTED_CONTROLLER="${TEMP_ROOT}/controller"

assert_fail() {
    if "$@" >"${TEMP_ROOT}/out" 2>&1; then
        echo "expected failure: $*" >&2
        cat "${TEMP_ROOT}/out" >&2
        exit 1
    fi
}

assert_success() {
    if ! "$@" >"${TEMP_ROOT}/out" 2>&1; then
        echo "expected success: $*" >&2
        cat "${TEMP_ROOT}/out" >&2
        exit 1
    fi
}

run_safe_tag() {
    (cd "${TEMP_ROOT}/repo" && SAFE_TAG_REPO_ROOT="${TEMP_ROOT}/repo" \
        bash "${SAFE_TAG}" "$@")
}

git init --bare "${TEMP_ROOT}/origin.git" >/dev/null
git init -b main "${TEMP_ROOT}/repo" >/dev/null
git -C "${TEMP_ROOT}/repo" config user.email test@example.invalid
git -C "${TEMP_ROOT}/repo" config user.name test
printf 'baseline\n' >"${TEMP_ROOT}/repo/file"
git -C "${TEMP_ROOT}/repo" add file
git -C "${TEMP_ROOT}/repo" commit -m baseline >/dev/null
git -C "${TEMP_ROOT}/repo" remote add origin "${TEMP_ROOT}/origin.git"
git -C "${TEMP_ROOT}/repo" push origin main >/dev/null
git -C "${TEMP_ROOT}/repo" fetch origin main >/dev/null
TARGET="$(git -C "${TEMP_ROOT}/repo" rev-parse HEAD)"

# Closure failure must stop the actual helper before a caller can create a tag.
export TEST_CLOSURE_EXIT=1
assert_fail run_safe_tag v0.8.4 "${TARGET}"
test -z "$(git -C "${TEMP_ROOT}/repo" tag --list v0.8.4)"
export TEST_CLOSURE_EXIT=0
assert_success run_safe_tag v0.8.4 "${TARGET}"

git -C "${TEMP_ROOT}/repo" switch -c feature/candidate >/dev/null
assert_success run_safe_tag v0.8.12-rc.1 "${TARGET}"
printf 'later\n' >>"${TEMP_ROOT}/repo/file"
git -C "${TEMP_ROOT}/repo" add file
git -C "${TEMP_ROOT}/repo" commit -m later >/dev/null
assert_success run_safe_tag v0.8.12-rc.2 "${TARGET}"
git -C "${TEMP_ROOT}/repo" switch --detach >/dev/null
assert_success run_safe_tag v0.8.12-rc.3 "${TARGET}"

assert_fail run_safe_tag v0.8.4
assert_fail run_safe_tag v0.8.4 "$(printf '0%.0s' {1..40})"

git -C "${TEMP_ROOT}/repo" tag v0.8.4
assert_fail run_safe_tag v0.8.4 "${TARGET}"
git -C "${TEMP_ROOT}/repo" tag -d v0.8.4 >/dev/null

git -C "${TEMP_ROOT}/repo" push origin "${TARGET}:refs/tags/v0.8.4" >/dev/null
assert_fail run_safe_tag v0.8.4 "${TARGET}"

# An unobservable origin is unknown, not proof that a tag name is unused.
# Use a missing local path so this regression needs neither network nor secrets.
git -C "${TEMP_ROOT}/repo" remote set-url origin "${TEMP_ROOT}/missing-origin.git"
assert_fail run_safe_tag v0.8.17-rc.1 "${TARGET}"
grep -q 'cannot verify tag availability on origin' "${TEMP_ROOT}/out"
if grep -q 'create the tag only' "${TEMP_ROOT}/out"; then
    echo "failed remote verification must not recommend tag creation" >&2
    exit 1
fi
test -z "$(git -C "${TEMP_ROOT}/repo" tag --list v0.8.17-rc.1)"
git -C "${TEMP_ROOT}/repo" remote set-url origin "${TEMP_ROOT}/origin.git"
assert_success run_safe_tag v0.8.17-rc.1 "${TARGET}"

echo "safe-tag checks passed"
