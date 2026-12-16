#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
common="$(git rev-parse --git-common-dir)"
hook="$common/hooks/pre-push"
if [[ -e "$hook" ]] && ! cmp -s "$hook" .githooks/pre-push && \
   ! grep -Fqx '# Alopex PR contract preflight hook' "$hook"; then
  echo "Existing pre-push hook is different; integrate the preflight manually: $hook" >&2
  exit 1
fi
mkdir -p "$common/hooks"
cp .githooks/pre-push "$hook"
chmod 755 "$hook"
echo "Installed $hook"
