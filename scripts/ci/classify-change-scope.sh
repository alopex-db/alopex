#!/usr/bin/env bash
set -euo pipefail

if python3 scripts/ci/classify_change_scope.py "${1:-}" "${2:-}"; then
  exit 0
fi
printf 'production=true\nsecurity=true\nhnsw_contract=true\n'
