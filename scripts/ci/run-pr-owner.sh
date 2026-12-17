#!/usr/bin/env bash
# The PR job and pre-push SSH gate use this exact verification command.
set -euo pipefail
packages="${1:?JSON package list required}"
domains="${2:?JSON domain list required}"
bash scripts/ci/run-verification.sh fmt
if [[ "${domains}" == *'"build"'* ]]; then
  bash scripts/ci/run-verification.sh workspace
else
  python3 scripts/ci/affected_consumers.py "${packages}"
fi
